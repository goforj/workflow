package main

import (
	"bytes"
	"errors"
	"flag"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"log"
	"os"
	"strings"
	"text/template"
)

// main regenerates the README from its template and the executable examples.
func main() {
	check := flag.Bool("check", false, "check that README.md matches the template and examples")
	flag.Parse()
	if err := generate("..", *check); err != nil {
		log.Fatal(err)
	}
}

// generate renders a projection and can compare it without modifying the checkout.
func generate(root string, check bool) error {
	regions := make(map[string]string)
	for _, name := range []string{
		"/examples/quickstart/approval/main.go",
		"/examples/quickstart/main.go",
		"/examples/database/approval.go",
		"/examples/database/worker.go",
		"/examples/database/operations_test.go",
		"/examples/database/operator.go",
		"/examples/queue/main.go",
		"/engine_test.go",
		"/signal_test.go",
		"/examples/inbox/main.go",
		"/examples/operations/main.go",
		"/examples/temporal/approval/diagnose.go",
		"/examples/temporal/approval/recover.go",
		"/workflowtest/harness_test.go",
		"/workflowtest/step_test.go",
		"/workflowtest/starts_test.go",
	} {
		source, err := os.ReadFile(root + name)
		if err != nil {
			return err
		}
		additionalRegions, err := snippets(source)
		if err != nil {
			return fmt.Errorf("%s: %w", name, err)
		}
		for name, body := range additionalRegions {
			if _, exists := regions[name]; exists {
				return fmt.Errorf("duplicate example region %q", name)
			}
			regions[name] = body
		}
	}
	funcs := template.FuncMap{
		"snippet": func(name string, symbols ...string) (string, error) {
			body, ok := regions[name]
			if !ok {
				return "", fmt.Errorf("missing example region %q", name)
			}
			for _, symbol := range symbols {
				if !calls(body, symbol) {
					return "", fmt.Errorf("example region %q does not call %s", name, symbol)
				}
			}
			return body, nil
		},
	}
	tmpl, err := template.New("README.tmpl").Funcs(funcs).ParseFiles(root + "/docs/readme/README.tmpl")
	if err != nil {
		return err
	}
	var rendered bytes.Buffer
	if err := tmpl.Execute(&rendered, nil); err != nil {
		return err
	}
	path := root + "/README.md"
	if check {
		actual, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		if !bytes.Equal(actual, rendered.Bytes()) {
			return errors.New("README.md is stale. Run make generate")
		}
		return nil
	}
	return os.WriteFile(path, rendered.Bytes(), 0o644)
}

// snippets extracts named regions while keeping the indentation inside each example.
func snippets(program []byte) (map[string]string, error) {
	regions := make(map[string]string)
	var active, indent string
	var lines []string
	for line := range strings.SplitSeq(string(program), "\n") {
		trimmed := strings.TrimSpace(line)
		if name, ok := strings.CutPrefix(trimmed, "// begin "); ok {
			if _, exists := regions[name]; active != "" || name == "" || exists {
				return nil, fmt.Errorf("invalid start for example region %q", name)
			}
			active = name
			indent = line[:strings.Index(line, "//")]
			lines = nil
			continue
		}
		if name, ok := strings.CutPrefix(trimmed, "// end "); ok {
			if active == "" || active != name || len(lines) == 0 {
				return nil, fmt.Errorf("invalid end for example region %q", name)
			}
			body := strings.Trim(strings.Join(lines, "\n"), "\n")
			if strings.TrimSpace(body) == "" {
				return nil, fmt.Errorf("empty example region %q", active)
			}
			regions[active] = body
			active = ""
			continue
		}
		if active != "" {
			lines = append(lines, strings.TrimPrefix(line, indent))
		}
	}
	if active != "" {
		return nil, fmt.Errorf("unclosed example region %q", active)
	}
	return regions, nil
}

// calls verifies the advertised symbol appears as a call in the extracted example.
func calls(source, symbol string) bool {
	file, err := parser.ParseFile(token.NewFileSet(), "snippet.go", "package example\n"+source, 0)
	if err != nil {
		wrapped := "package example\nfunc example() {\n" + source + "\n}"
		file, err = parser.ParseFile(token.NewFileSet(), "snippet.go", wrapped, 0)
		if err != nil {
			return false
		}
	}
	found := false
	ast.Inspect(file, func(node ast.Node) bool {
		if call, ok := node.(*ast.CallExpr); ok {
			fun := call.Fun
			switch generic := fun.(type) {
			case *ast.IndexExpr:
				fun = generic.X
			case *ast.IndexListExpr:
				fun = generic.X
			}
			switch name := fun.(type) {
			case *ast.SelectorExpr:
				found = found || name.Sel.Name == symbol
			case *ast.Ident:
				found = found || name.Name == symbol
			}
		}
		return !found
	})
	return found
}
