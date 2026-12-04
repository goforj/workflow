package main

import "testing"

// TestREADME verifies that the checked-in README matches the example sources.
func TestREADME(t *testing.T) {
	if err := generate("../..", true); err != nil {
		t.Fatal(err)
	}
}

// TestSnippets checks that extraction preserves the code and rejects mixed regions.
func TestSnippets(t *testing.T) {
	regions, err := snippets([]byte("\t// begin test\n\tif err := engine.Advance(ctx, id); err != nil {\n\t\treturn err\n\t}\n\t// end test"))
	if err != nil {
		t.Fatal(err)
	}
	if want := "if err := engine.Advance(ctx, id); err != nil {\n\treturn err\n}"; regions["test"] != want {
		t.Fatalf("region = %q, want %q", regions["test"], want)
	}
	for _, invalid := range []string{
		"// begin a",
		"// end a",
		"// begin a\n// end a",
		"// begin a\n\n// end a",
		"// begin a\n// begin b",
		"// begin a\nengine.Advance(ctx, id)\n// end b",
		"// begin a\nengine.Advance(ctx, id)\n// end a\n// begin a",
	} {
		if _, err := snippets([]byte(invalid)); err == nil {
			t.Fatalf("accepted malformed region %q", invalid)
		}
	}
}

// TestCalls verifies that code, including generic calls, demonstrates the advertised API.
func TestCalls(t *testing.T) {
	for _, tc := range []struct {
		code   string
		symbol string
		want   bool
	}{
		{`worker.Run(ctx)`, "Run", true},
		{`run.Do("export", send, workflow.WithRetry(2, time.Second), workflow.WithTimeout(time.Second))`, "WithRetry", true},
		{`workflow.Wait[bool](run, "decision", time.Hour)`, "Wait", true},
		{`const approval = workflow.Definition[string, string]("approval.v1")`, "Definition", true},
		{`New(t)`, "New", true},
		{`// worker.Run(ctx)`, "Run", false},
		{`run := worker.Run`, "Run", false},
		{`worker.Run(`, "Run", false},
	} {
		if got := calls(tc.code, tc.symbol); got != tc.want {
			t.Errorf("calls(%q, %q) = %t, want %t", tc.code, tc.symbol, got, tc.want)
		}
	}
}
