package examples_test

import (
	"bytes"
	"context"
	"go/parser"
	"go/token"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// TestExamples executes the canonical example programs and checks their output.
func TestExamples(t *testing.T) {
	var files []string
	for _, pattern := range []string{"*/main.go", "quickstart/*/main.go"} {
		matched, err := filepath.Glob(pattern)
		if err != nil || len(matched) == 0 {
			t.Fatalf("find examples matching %s: %v", pattern, err)
		}
		files = append(files, matched...)
	}
	for _, filename := range files {
		t.Run(filepath.Dir(filename), func(t *testing.T) {
			file, err := parser.ParseFile(token.NewFileSet(), filename, nil, parser.ParseComments)
			if err != nil {
				t.Fatal(err)
			}
			var want string
			count := 0
			for _, group := range file.Comments {
				if output, ok := strings.CutPrefix(group.Text(), "Output:\n"); ok {
					want = output
					count++
				}
			}
			if count != 1 {
				t.Fatalf("found %d Output comments", count)
			}
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
			defer cancel()
			args := []string{"run"}
			if raceEnabled {
				args = append(args, "-race")
			}
			args = append(args, ".")
			cmd := exec.CommandContext(ctx, "go", args...)
			cmd.Dir = filepath.Dir(filename)
			var stderr bytes.Buffer
			cmd.Stderr = &stderr
			output, err := cmd.Output()
			if err != nil {
				t.Fatalf("run example: %v\n%s", err, stderr.String())
			}
			if string(output) != want {
				t.Fatalf("output = %q, want %q", output, want)
			}
		})
	}
}
