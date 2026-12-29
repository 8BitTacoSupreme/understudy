package report

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

func TestLatest(t *testing.T) {
	const notALink = "it exists and isn't a link"
	link := func(to string) func(string) error {
		return func(latest string) error { return os.Symlink(to, latest) }
	}
	for _, c := range []struct {
		name string
		make func(latest string) error // what is there before
		fail string                    // the error, "" when latest is to point at r2
		keep string                    // the file that is to be unchanged
	}{
		{"nothing there", func(string) error { return nil }, "", ""},
		{"a link to an older run", link("r1"), "", ""},
		{"a link to a folder that is gone", link("r0"), "", ""},
		{"a folder", func(latest string) error {
			if err := os.Mkdir(latest, 0o755); err != nil {
				return err
			}
			return os.WriteFile(filepath.Join(latest, "mine.txt"), []byte("mine"), 0o644)
		}, notALink, "latest/mine.txt"},
		{"a file", func(latest string) error { return os.WriteFile(latest, []byte("mine"), 0o644) }, notALink, "latest"},
	} {
		t.Run(c.name, func(t *testing.T) {
			out := t.TempDir()
			for _, id := range []string{"r1", "r2"} {
				if err := os.Mkdir(filepath.Join(out, id), 0o755); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(filepath.Join(out, id, "run.json"), []byte(id), 0o644); err != nil {
					t.Fatal(err)
				}
			}
			latest := filepath.Join(out, "latest")
			if err := c.make(latest); err != nil {
				t.Fatal(err)
			}

			err := Latest(out, "r2")
			if c.fail != "" {
				if err == nil || err.Error() != c.fail {
					t.Errorf("Latest = %v, want %q", err, c.fail)
				}
				if got := string(readFile(t, filepath.Join(out, c.keep))); got != "mine" {
					t.Errorf("%s holds %q now", c.keep, got)
				}
			} else {
				if err != nil {
					t.Errorf("Latest = %v", err)
				}
				// Relative, so that the folder can be moved or mounted elsewhere.
				if to, err := os.Readlink(latest); err != nil || to != "r2" {
					t.Errorf("latest points at %q (%v), want r2", to, err)
				}
				if b, err := os.ReadFile(filepath.Join(latest, "run.json")); err != nil || string(b) != "r2" {
					t.Errorf("latest/run.json reads %q (%v), want r2's", b, err)
				}
			}
			if got, want := filesIn(t, out), []string{"latest", "r1", "r2"}; !slices.Equal(got, want) {
				t.Errorf("the output folder holds %q, want %q", got, want)
			}
		})
	}

	out := filepath.Join(t.TempDir(), "gone")
	if err := Latest(out, "r2"); err == nil || strings.Contains(err.Error(), "/") {
		t.Errorf("without an output folder Latest = %v, want an error without a path", err)
	}
}
