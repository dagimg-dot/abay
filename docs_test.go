package abay_test

import (
	"bytes"
	"go/ast"
	"go/parser"
	"go/printer"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
)

// docsDir holds the pages of the docs site (docs/, built with Astro Starlight).
const docsDir = "docs/src/content/docs"

// docsPage returns the text of the docs page at docsDir/rel.
func docsPage(t *testing.T, rel string) string {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(docsDir, rel))
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

// configFields reads the exported fields of Config from config.go, with their types as written.
func configFields(t *testing.T) map[string]string {
	t.Helper()
	fset := token.NewFileSet()
	f, err := parser.ParseFile(fset, "config.go", nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	fields := map[string]string{}
	ast.Inspect(f, func(n ast.Node) bool {
		ts, ok := n.(*ast.TypeSpec)
		if !ok || ts.Name.Name != "Config" {
			return true
		}
		st, ok := ts.Type.(*ast.StructType)
		if !ok {
			t.Fatal("Config is not a struct")
		}
		for _, fld := range st.Fields.List {
			var typ bytes.Buffer
			if err := printer.Fprint(&typ, fset, fld.Type); err != nil {
				t.Fatal(err)
			}
			for _, name := range fld.Names {
				if name.IsExported() {
					fields[name.Name] = typ.String()
				}
			}
		}
		return false
	})
	if len(fields) == 0 {
		t.Fatal("found no Config fields in config.go")
	}
	return fields
}

// tableRow matches a configuration table row: | `Name` | `type` | ...
var tableRow = regexp.MustCompile("^\\| `([A-Za-z0-9_]+)` \\| `([^`]+)` \\|")

// The configuration page's table lists exactly the exported fields of Config, each with the type
// config.go declares.
func TestDocsConfigTable(t *testing.T) {
	want := configFields(t)
	got := map[string]string{}
	for _, line := range strings.Split(docsPage(t, "reference/configuration.md"), "\n") {
		m := tableRow.FindStringSubmatch(line)
		if m == nil {
			continue
		}
		if _, dup := got[m[1]]; dup {
			t.Errorf("the configuration page lists Config.%s twice", m[1])
		}
		got[m[1]] = m[2]
	}
	for name, typ := range want {
		switch g, ok := got[name]; {
		case !ok:
			t.Errorf("the configuration page is missing Config.%s", name)
		case g != typ:
			t.Errorf("the configuration page gives Config.%s type %q, config.go has %q", name, g, typ)
		}
	}
	for name := range got {
		if _, ok := want[name]; !ok {
			t.Errorf("the configuration page lists Config.%s, which config.go does not declare", name)
		}
	}
}

// programMarker precedes a Go code block in a docs page that is a complete program kept in an
// example file: <!-- program: example_quickstart_test.go -->
var programMarker = regexp.MustCompile("<!-- program: ([A-Za-z0-9_]+_test\\.go) -->\\s*\n```go\n")

// programFromExample is the program an example file holds: the file with "package main" as its
// first line and without the Example function at its end, whose doc comment starts the first line
// beginning with "// Example".
func programFromExample(t *testing.T, file string) string {
	t.Helper()
	b, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	src, ok := strings.CutPrefix(string(b), "package abay_test\n")
	if !ok {
		t.Fatalf("%s does not start with package abay_test", file)
	}
	end := strings.Index(src, "\n// Example")
	if end < 0 {
		t.Fatalf("%s has no line starting with // Example", file)
	}
	return "package main\n" + strings.TrimRight(src[:end], "\n") + "\n"
}

// Every Go block in a docs page marked as a complete program is its example file's program, byte
// for byte, so the docs show code that compiles and runs in the test suite.
func TestDocsPrograms(t *testing.T) {
	var files []string
	err := filepath.WalkDir(docsDir, func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() || !(strings.HasSuffix(path, ".md") || strings.HasSuffix(path, ".mdx")) {
			return err
		}
		b, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		text := string(b)
		for _, loc := range programMarker.FindAllStringSubmatchIndex(text, -1) {
			file := text[loc[2]:loc[3]]
			body := text[loc[1]:]
			end := strings.Index(body, "```")
			if end < 0 {
				t.Fatalf("%s: block for %s is not closed", path, file)
			}
			if got, want := body[:end], programFromExample(t, file); got != want {
				t.Errorf("%s: block for %s differs from the example file's program.\n--- %s ---\n%s\n--- %s ---\n%s",
					path, file, path, got, file, want)
			}
			files = append(files, file)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Contains(files, "example_quickstart_test.go") {
		t.Error("no docs page marks a block as the program of example_quickstart_test.go")
	}
}

// exampleMarker precedes a Go code block in a docs page that shows part of an example function: the
// lines between "// docs:begin <name>" and "// docs:end <name>" in the example file, with their
// common indentation removed. <!-- example: example_flow_test.go flow -->
var exampleMarker = regexp.MustCompile("<!-- example: ([A-Za-z0-9_]+_test\\.go) ([a-z0-9-]+) -->\\s*\n```go\n")

// outputMarker precedes a text code block in a docs page that shows an example function's checked
// output, its "// Output:" lines. <!-- output: example_flow_test.go ExampleClient_Flow -->
var outputMarker = regexp.MustCompile("<!-- output: ([A-Za-z0-9_]+_test\\.go) (Example[A-Za-z0-9_]*) -->\\s*\n```text\n")

// exampleRegion returns the lines of file between "// docs:begin name" and "// docs:end name",
// without their common leading tabs and without any other docs: marker line.
func exampleRegion(t *testing.T, file, name string) string {
	t.Helper()
	b, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	var lines []string
	in, found := false, false
	for _, line := range strings.Split(string(b), "\n") {
		switch strings.TrimSpace(line) {
		case "// docs:begin " + name:
			in, found = true, true
			continue
		case "// docs:end " + name:
			in = false
		}
		if in && !strings.HasPrefix(strings.TrimSpace(line), "// docs:") {
			lines = append(lines, line)
		}
	}
	if !found {
		t.Fatalf("%s has no region %q (// docs:begin %s)", file, name, name)
	}
	indent := -1
	for _, l := range lines {
		if strings.TrimSpace(l) == "" {
			continue
		}
		n := len(l) - len(strings.TrimLeft(l, "\t"))
		if indent < 0 || n < indent {
			indent = n
		}
	}
	for i, l := range lines {
		if len(l) >= indent && indent > 0 {
			lines[i] = l[indent:]
		}
	}
	return strings.Join(lines, "\n") + "\n"
}

// exampleOutput returns the "// Output:" lines of the example function fn in file.
func exampleOutput(t *testing.T, file, fn string) string {
	t.Helper()
	b, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	src := string(b)
	start := strings.Index(src, "\nfunc "+fn+"() {\n")
	if start < 0 {
		t.Fatalf("%s has no function %s", file, fn)
	}
	body := src[start:]
	if end := strings.Index(body, "\n}\n"); end >= 0 {
		body = body[:end]
	}
	_, out, ok := strings.Cut(body, "\t// Output:\n")
	if !ok {
		t.Fatalf("%s: %s has no // Output: block", file, fn)
	}
	var lines []string
	for _, l := range strings.Split(out, "\n") {
		if l == "\t//" {
			lines = append(lines, "")
			continue
		}
		text, ok := strings.CutPrefix(l, "\t// ")
		if !ok {
			break
		}
		lines = append(lines, text)
	}
	return strings.Join(lines, "\n") + "\n"
}

// Every docs block marked as an example region or an example's output is that region or output,
// byte for byte, so the guides show code the test suite runs and the output it checks.
func TestDocsExamples(t *testing.T) {
	err := filepath.WalkDir(docsDir, func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() || !(strings.HasSuffix(path, ".md") || strings.HasSuffix(path, ".mdx")) {
			return err
		}
		b, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		text := string(b)
		check := func(re *regexp.Regexp, want func(file, name string) string) {
			for _, loc := range re.FindAllStringSubmatchIndex(text, -1) {
				file, name := text[loc[2]:loc[3]], text[loc[4]:loc[5]]
				body := text[loc[1]:]
				end := strings.Index(body, "```")
				if end < 0 {
					t.Fatalf("%s: block for %s %s is not closed", path, file, name)
				}
				if got, w := body[:end], want(file, name); got != w {
					t.Errorf("%s: block for %s %s differs from the example file.\n--- page ---\n%s\n--- %s ---\n%s",
						path, file, name, got, file, w)
				}
			}
		}
		check(exampleMarker, func(file, name string) string { return exampleRegion(t, file, name) })
		check(outputMarker, func(file, name string) string { return exampleOutput(t, file, name) })
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

// Every guide has at least two section headings, so Starlight's "On this page" box lists its
// sections. A bold-lead paragraph looks like a heading but does not appear there.
func TestDocsGuideHeadings(t *testing.T) {
	pages, err := filepath.Glob(filepath.Join(docsDir, "guides", "*.md"))
	if err != nil || len(pages) == 0 {
		t.Fatalf("no guide pages: %v", err)
	}
	for _, p := range pages {
		b, err := os.ReadFile(p)
		if err != nil {
			t.Fatal(err)
		}
		n, fenced := 0, false
		for _, line := range strings.Split(string(b), "\n") {
			if strings.HasPrefix(line, "```") {
				fenced = !fenced
			}
			if !fenced && strings.HasPrefix(line, "## ") {
				n++
			}
		}
		if n < 2 {
			t.Errorf("%s has %d section headings (## ...), want at least 2", p, n)
		}
	}
}

// The SQL guide shows the trigger that Example_sqlTrigger runs, in a sql block the example markers
// do not cover, so check it here.
func TestDocsSQLTrigger(t *testing.T) {
	b, err := os.ReadFile(filepath.Join(docsDir, "guides", "sql.md"))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(b), "```sql\n"+strings.TrimRight(enqueueOrderSQL, "\n")+"\n```") {
		t.Errorf("guides/sql.md does not show enqueueOrderSQL from example_sql_test.go in a sql block")
	}
}

// The API page lists every exported function and every exported method of Client and TypedQueue,
// each with the signature its declaration has, so the page an agent reads cannot drift from the code.
func TestDocsAPIPage(t *testing.T) {
	files, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	declared := map[string]bool{}
	for _, f := range files {
		if strings.HasSuffix(f, "_test.go") {
			continue
		}
		b, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		for _, line := range strings.Split(string(b), "\n") {
			sig, _, ok := strings.Cut(line, " {")
			if !ok || !apiDecl.MatchString(sig) {
				continue
			}
			declared[sig] = true
		}
	}
	listed := map[string]bool{}
	for _, line := range strings.Split(docsPage(t, "reference/api.md"), "\n") {
		if strings.HasPrefix(line, "func ") {
			listed[line] = true
		}
	}
	for sig := range listed {
		if !declared[sig] {
			t.Errorf("reference/api.md lists %q, which no declaration matches", sig)
		}
	}
	for sig := range declared {
		if !listed[sig] {
			t.Errorf("reference/api.md does not list %q", sig)
		}
	}
}

// apiDecl matches the declaration line of an exported function, or of an exported method of Client
// or TypedQueue.
var apiDecl = regexp.MustCompile(`^func ((\(c \*Client\)|\(q \*TypedQueue\[T\]\)) )?[A-Z]\w*(\[[^\]]*\])?\(`)
