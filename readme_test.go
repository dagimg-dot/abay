package abay_test

import (
	"bytes"
	"go/ast"
	"go/parser"
	"go/printer"
	"go/token"
	"os"
	"regexp"
	"slices"
	"strings"
	"testing"
)

// readme returns README.md's text.
func readme(t *testing.T) string {
	t.Helper()
	b, err := os.ReadFile("README.md")
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

// section returns the text of the README section under heading (a full "## ..." line), up to the
// next heading of the same level.
func section(t *testing.T, text, heading string) string {
	t.Helper()
	start := strings.Index(text, "\n"+heading+"\n")
	if start < 0 {
		t.Fatalf("README has no %q heading", heading)
	}
	rest := text[start+len(heading)+2:]
	if end := strings.Index(rest, "\n## "); end >= 0 {
		rest = rest[:end]
	}
	return rest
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

// The README's configuration table lists exactly the exported fields of Config, each with the
// type config.go declares.
func TestReadmeConfigTable(t *testing.T) {
	want := configFields(t)
	got := map[string]string{}
	for _, line := range strings.Split(section(t, readme(t), "## Configuration reference"), "\n") {
		m := tableRow.FindStringSubmatch(line)
		if m == nil {
			continue
		}
		if _, dup := got[m[1]]; dup {
			t.Errorf("README lists Config.%s twice", m[1])
		}
		got[m[1]] = m[2]
	}
	for name, typ := range want {
		switch g, ok := got[name]; {
		case !ok:
			t.Errorf("README configuration table is missing Config.%s", name)
		case g != typ:
			t.Errorf("README gives Config.%s type %q, config.go has %q", name, g, typ)
		}
	}
	for name := range got {
		if _, ok := want[name]; !ok {
			t.Errorf("README configuration table lists Config.%s, which config.go does not declare", name)
		}
	}
}

// programMarker precedes a Go code block in the README that is a complete program kept in an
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

// Every Go block in the README marked as a complete program is its example file's program, byte for
// byte, so the README shows code that compiles and runs in the test suite.
func TestReadmePrograms(t *testing.T) {
	text := readme(t)
	locs := programMarker.FindAllStringSubmatchIndex(text, -1)
	if len(locs) == 0 {
		t.Fatal("README marks no Go block as a complete program")
	}
	var files []string
	for _, loc := range locs {
		file := text[loc[2]:loc[3]]
		body := text[loc[1]:]
		end := strings.Index(body, "```")
		if end < 0 {
			t.Fatalf("README block for %s is not closed", file)
		}
		got := body[:end]
		if want := programFromExample(t, file); got != want {
			t.Errorf("README block for %s differs from the example file's program.\n--- README ---\n%s\n--- %s ---\n%s",
				file, got, file, want)
		}
		files = append(files, file)
	}
	if !slices.Contains(files, "example_quickstart_test.go") {
		t.Error("README does not mark the quick start as the program of example_quickstart_test.go")
	}
}
