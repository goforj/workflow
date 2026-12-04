package main

import (
	"bytes"
	"errors"
	"flag"
	"log"
	"os"
)

// main synchronizes the README with its source template.
func main() {
	check := flag.Bool("check", false, "check that README.md matches its template")
	flag.Parse()
	if err := generate("..", *check); err != nil {
		log.Fatal(err)
	}
}

// generate writes the README or checks that it matches the template.
func generate(root string, check bool) error {
	source, err := os.ReadFile(root + "/docs/readme/README.tmpl")
	if err != nil {
		return err
	}
	path := root + "/README.md"
	if check {
		actual, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		if !bytes.Equal(actual, source) {
			return errors.New("README.md is stale. Run make generate")
		}
		return nil
	}
	return os.WriteFile(path, source, 0o644)
}
