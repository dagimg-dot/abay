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
