package main

import "testing"

// TestREADME verifies the checked-in README against the actual example.
func TestREADME(t *testing.T) {
	if err := generate("../..", true); err != nil {
		t.Fatal(err)
	}
}

// TestRegionsAndCalls checks that named snippets demonstrate the advertised API.
func TestRegionsAndCalls(t *testing.T) {
	regions, err := snippets([]byte("\t// begin test\n\tvalue, err := workflow.Wait[bool](run, \"decision\", time.Hour)\n\t// end test"))
	if err != nil {
		t.Fatal(err)
	}
	if !calls(regions["test"], "Wait") || calls(regions["test"], "Advance") {
		t.Fatalf("unexpected calls in %q", regions["test"])
	}
	for _, invalid := range []string{
		"// begin a",
		"// end a",
		"// begin a\n// end a",
		"// begin a\n// begin b",
		"// begin a\nq.Run()\n// end b",
	} {
		if _, err := snippets([]byte(invalid)); err == nil {
			t.Fatalf("accepted malformed region %q", invalid)
		}
	}
}
