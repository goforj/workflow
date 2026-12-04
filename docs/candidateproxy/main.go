// Command candidateproxy packages a Workflow commit into an isolated Go module proxy.
package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"strings"
	"time"

	"golang.org/x/mod/modfile"
	"golang.org/x/mod/module"
	"golang.org/x/mod/zip"
)

// main accepts the repository and its extracted revision from the release-check script.
func main() {
	if len(os.Args) != 7 {
		log.Fatal("usage: candidateproxy REPOSITORY REVISION EXTRACTED_SOURCE PROXY VERSION COMMIT_TIME")
	}
	repo, rev, source, proxy, version := os.Args[1], os.Args[2], os.Args[3], os.Args[4], os.Args[5]
	at, err := time.Parse(time.RFC3339, os.Args[6])
	if err != nil {
		log.Fatal(err)
	}
	manifest, err := os.ReadFile(filepath.Join(source, "scripts", "module-manifest.txt"))
	if err != nil {
		log.Fatal(err)
	}
	for _, line := range strings.Split(string(manifest), "\n") {
		fields := strings.Fields(line)
		if len(fields) == 2 && fields[0] == "published" {
			if err := packageModule(repo, rev, source, proxy, fields[1], version, at); err != nil {
				log.Fatal(err)
			}
		}
	}
}

// packageModule writes the archived Go module and its proxy metadata without rewriting go.mod.
func packageModule(repo, rev, source, proxy, subdir, version string, at time.Time) error {
	data, err := os.ReadFile(filepath.Join(source, subdir, "go.mod"))
	if err != nil {
		return err
	}
	mod := module.Version{Path: modfile.ModulePath(data), Version: version}
	if err := module.Check(mod.Path, mod.Version); err != nil {
		return err
	}
	escapedPath, err := module.EscapePath(mod.Path)
	if err != nil {
		return err
	}
	escapedVersion, err := module.EscapeVersion(mod.Version)
	if err != nil {
		return err
	}
	dest := filepath.Join(proxy, escapedPath, "@v")
	if err := os.MkdirAll(dest, 0o755); err != nil {
		return err
	}
	base := filepath.Join(dest, escapedVersion)
	archive, err := os.Create(base + ".zip")
	if err != nil {
		return err
	}
	if subdir == "." {
		subdir = ""
	}
	if err := errors.Join(zip.CreateFromVCS(archive, mod, repo, rev, subdir), archive.Close()); err != nil {
		return fmt.Errorf("archive %s: %w", mod, err)
	}
	info, err := json.Marshal(struct {
		Version string
		Time    time.Time
	}{version, at.UTC()})
	if err != nil {
		return err
	}
	return errors.Join(
		os.WriteFile(base+".mod", data, 0o644),
		os.WriteFile(base+".info", info, 0o644),
		os.WriteFile(filepath.Join(dest, "list"), []byte(version+"\n"), 0o644),
	)
}
