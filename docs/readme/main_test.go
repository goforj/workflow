package main

import "testing"

// TestREADME verifies that the checked-in README matches its source template.
func TestREADME(t *testing.T) {
	if err := generate("../..", true); err != nil {
		t.Fatal(err)
	}
}
