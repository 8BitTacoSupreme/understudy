package report

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/8BitTacoSupreme/understudy/internal/run"
)

func TestFollow(t *testing.T) {
	out, err := filepath.EvalSymlinks(t.TempDir()) // on a Mac, a temporary folder is behind a link
	if err != nil {
		t.Fatal(err)
	}
	at := func(name string) string { return filepath.Join(out, name) }
	for _, dir := range []string{"disk/results/r1", "disk/archive/r0"} {
		if err := os.MkdirAll(at(dir), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(at("disk/results/notes.txt"), nil, 0o644); err != nil {
		t.Fatal(err)
	}
	for name, to := range map[string]string{
		"results":              "disk/results",
		"volume":               "disk",
		"disk/results/latest":  "r1",
		"disk/results/again":   "latest/",
		"disk/results/kept":    at("disk/archive/r0"),
		"disk/results/sibling": "../archive/r0",
		"disk/results/gone":    "r9",
		"mine":                 at("results/latest") + "/",
		"disk/archive/mine":    "../results/again",
		"beside":               "results/../archive/r0",
		"beside, absolute":     at("results") + "/../archive/r0",
		"lost":                 "results/gone/../r1",
		"lost, no link":        "results/r9/../r1",
		"out of a file":        "results/notes.txt/../r1",
		"circle":               "circle, 2",
		"circle, 2":            "circle, 3",
		"circle, 3":            "circle",
		"knot":                 "knot/../disk",
	} {
		if err := os.Symlink(to, at(name)); err != nil {
			t.Fatal(err)
		}
	}
	for _, c := range []struct{ name, dir, want string }{
		{"a link", at("results/latest"), at("results/r1")},
		{"a link, with a slash", at("results/latest") + "/", at("results/r1")},
		{"a link to an absolute path", at("results/kept"), at("disk/archive/r0")},
		{"a link to a link", at("results/again"), at("results/r1")},
		{"a link to an absolute path, with a slash, that is a link", at("mine"), at("results/r1")},
		{"a link to a folder that is gone", at("results/gone"), at("results/r9")},
		// Beside the link results/, "../archive" is nothing. Beside the folder that it points at, it is one.
		{"a link up and out of a folder that is a link too", at("results/sibling"), at("disk/archive/r0")},
		{"the same further on in a link", at("beside"), at("disk/archive/r0")},
		{"the same in an absolute path", at("beside, absolute"), at("disk/archive/r0")},
		{"a link up and out of a folder that isn't a link", at("volume/results/sibling"), at("volume/archive/r0")},
		{"three links, one of them up and out", at("volume/archive/mine"), at("volume/results/r1")},
		{"a link up and out of a link to a folder that is gone", at("lost"), at("lost")},
		{"a link up and out of a folder that is gone", at("lost, no link"), at("lost, no link")},
		{"a link up and out of a file", at("out of a file"), at("out of a file")},
		{"a circle of links", at("circle"), at("circle")},
		{"a link through itself", at("knot"), at("knot")},
		{"a folder", at("results/r1"), at("results/r1")},
		{"a folder, with a slash", at("results/r1") + "/", at("results/r1") + "/"},
		{"nothing there", at("results/r8"), at("results/r8")},
		{"no name", "", ""}, // not the folder that the command runs in
	} {
		if got := Follow(c.dir); got != c.want {
			t.Errorf("%s: Follow(%q) = %q, want %q", c.name, c.dir, got, c.want)
		}
	}

	// From the folder that the command runs in, a path stays relative.
	t.Chdir(at("disk/archive"))
	for dir, want := range map[string]string{"mine": "../results/r1", "./mine/": "../results/r1", "r0": "r0", "./r0": "./r0", ".": "."} {
		if got := Follow(dir); got != want {
			t.Errorf("Follow(%q) = %q, want %q", dir, got, want)
		}
	}

	// Linux reads through 40 links in a row, so none of them may be left.
	to := "r0"
	for i := range 40 {
		name := fmt.Sprintf("chain%d", i+1)
		if err := os.Symlink(to, name); err != nil {
			t.Fatal(err)
		}
		to = name
	}
	if got := Follow("chain40"); got != "r0" {
		t.Errorf("Follow of 40 links in a row = %q, want r0", got)
	}
}

// What is wrong with a link is said in words, with a path that leads to it.
func TestLoadThroughABadLink(t *testing.T) {
	out := t.TempDir()
	for name, to := range map[string]string{"latest": "r9", "mine": "latest", "circle": "circle, 2", "circle, 2": "circle, 3", "circle, 3": "circle"} {
		if err := os.Symlink(to, filepath.Join(out, name)); err != nil {
			t.Fatal(err)
		}
	}
	for name, want := range map[string]string{
		"latest": "r9: no such folder",
		"mine":   "r9: no such folder",
		"circle": "circle: too many levels of symbolic links",
	} {
		if _, _, err := Rebuild(filepath.Join(out, name)); err == nil || err.Error() != filepath.Join(out, want) {
			t.Errorf("Rebuild(%s) = %v, want %s", name, err, filepath.Join(out, want))
		}
	}
}

// A run that ends while results/latest is rebuilt moves the link. The files go to the folder that run.json
// was read from, also when a link of the user's own leads to results/latest.
func TestRebuildThroughAMovingLink(t *testing.T) {
	for name, to := range map[string]string{"latest": "", "a link to it": "latest", "one from another folder": "../results/latest"} {
		t.Run(name, func(t *testing.T) {
			out := filepath.Join(t.TempDir(), "results")
			dir := filepath.Join(out, "latest")
			if to != "" {
				dir = filepath.Join(filepath.Dir(out), "mine", "link")
				if filepath.IsLocal(to) {
					dir = filepath.Join(out, "link")
				}
				if err := os.MkdirAll(filepath.Dir(dir), 0o755); err != nil {
					t.Fatal(err)
				}
				if err := os.Symlink(to, dir); err != nil {
					t.Fatal(err)
				}
			}
			rebuildWhileLatestMoves(t, out, dir)
		})
	}
}

// rebuildWhileLatestMoves rebuilds dir, which leads to out/latest, while that link moves to a newer run.
func rebuildWhileLatestMoves(t *testing.T, out, dir string) {
	t.Helper()
	older, newer := filepath.Join(out, "older"), filepath.Join(out, "newer")
	for _, dir := range []string{older, newer} {
		r := fixture(t, "mirror, every test")
		r.RunID, r.SchemaVersion = filepath.Base(dir), run.ResultSchemaVersion
		if _, err := Write(dir, r); err != nil {
			t.Fatal(err)
		}
	}
	whole := copyDir(t, older)
	untouched := copyDir(t, newer)
	removeDerived(t, older)
	if err := Latest(out, "older"); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { makePage = page })
	moved := 0
	makePage = func(r *run.Result, files map[string][]byte) ([]byte, error) {
		moved++
		if err := Latest(out, "newer"); err != nil {
			t.Error(err)
		}
		return page(r, files)
	}

	r, states, err := Rebuild(dir)
	if err != nil {
		t.Fatal(err)
	}
	if to, err := os.Readlink(filepath.Join(out, "latest")); moved != 1 || err != nil || to != "newer" {
		t.Fatalf("setup: latest was moved %d times and points at %q (%v), want once, at newer", moved, to, err)
	}
	if r.RunID != "older" || !slices.Equal(states, statesOf(Written)) {
		t.Errorf("Rebuild = %s, %v; want older, with every file written", r.RunID, states)
	}
	sameBytes(t, Files, untouched, newer)
	sameBytes(t, Files, whole, older)
}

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
