package report

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"

	"github.com/8BitTacoSupreme/understudy/internal/run"
)

// Derived is Files without run.json: what Write derives from the result and Rebuild
// rewrites, in Files' order.
func Derived() []string {
	return slices.DeleteFunc(slices.Clone(Files), func(name string) bool { return name == "run.json" })
}

// FileState is what a rebuild did to one derived file.
type FileState struct{ Name, State string }

const (
	Same    = "same"    // the bytes on disk were already these; the file isn't rewritten
	Updated = "updated" // they differed
	Written = "written" // the file was missing
)

// Rebuild rewrites dir's derived files from dir/run.json alone and never writes run.json.
// A refusal (load or render) returns a nil result and writes nothing. A failed write returns
// the result, the states so far, and an error naming the file.
func Rebuild(dir string) (*run.Result, []FileState, error) {
	r, err := load(dir)
	if err != nil {
		return nil, nil, err
	}
	// Every file is rendered before any is written, so a refusal writes nothing (R3).
	out, err := safeRender(r)
	if err != nil {
		return nil, nil, fmt.Errorf("%s: %w", filepath.Join(dir, "run.json"), err)
	}
	states, err := writeDerived(dir, out)
	return r, states, err
}

// writeDerived writes out's files into dir in Derived's order: it reads each old file,
// leaves it alone when equal, writes it otherwise. A read error other than not-exist, or a
// write error, stops it, naming dir/<name>.
func writeDerived(dir string, out map[string][]byte) ([]FileState, error) {
	var states []FileState
	for _, name := range Derived() {
		p := filepath.Join(dir, name)
		state := Updated
		switch old, err := os.ReadFile(p); {
		case errors.Is(err, fs.ErrNotExist):
			state = Written
		case err != nil:
			return states, pathError(p, err)
		case bytes.Equal(old, out[name]):
			state = Same
		}
		if state != Same {
			if err := os.WriteFile(p, out[name], 0o644); err != nil {
				return states, pathError(p, err)
			}
		}
		states = append(states, FileState{name, state})
	}
	return states, nil
}

// pathError is err after "p: ", without the path an *fs.PathError already carries, so the
// message names the file once.
func pathError(p string, err error) error {
	var pe *fs.PathError
	if errors.As(err, &pe) {
		err = pe.Err
	}
	return fmt.Errorf("%s: %w", p, err)
}

// load reads and strictly decodes dir/run.json (D4).
func load(dir string) (*run.Result, error) {
	switch st, err := os.Stat(dir); {
	case errors.Is(err, fs.ErrNotExist):
		return nil, fmt.Errorf("%s: no such folder", dir)
	case err != nil:
		return nil, pathError(dir, err)
	case !st.IsDir():
		return nil, fmt.Errorf("%s: is a file, not a results folder: give report the folder that holds run.json", dir)
	}
	p := filepath.Join(dir, "run.json")
	b, err := os.ReadFile(p)
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return nil, fmt.Errorf("%s: not found: report rebuilds a results folder from the run.json in it", p)
	case err != nil:
		return nil, pathError(p, err)
	}

	dec := json.NewDecoder(bytes.NewReader(b))
	var raw json.RawMessage // the first value, without the space around it
	if err := dec.Decode(&raw); err != nil {
		return nil, fmt.Errorf("%s: not valid JSON: %w", p, err)
	}
	if raw[0] != '{' || len(bytes.TrimSpace(b[dec.InputOffset():])) > 0 {
		return nil, fmt.Errorf("%s: not one JSON object", p)
	}

	// The version is read leniently first, so a newer build's file is refused for its
	// version, not for its first unknown field (R2).
	var peek struct {
		SchemaVersion *int `json:"schema_version"`
	}
	if err := json.Unmarshal(raw, &peek); err != nil {
		return nil, fmt.Errorf("%s: schema_version isn't a number: %w", p, err)
	}
	switch v := peek.SchemaVersion; {
	case v == nil:
		return nil, fmt.Errorf("%s: has no schema_version: it isn't a run.json Understudy wrote", p)
	case *v > run.ResultSchemaVersion:
		return nil, fmt.Errorf("%s: schema_version %d was written by a newer Understudy: this build rebuilds schema %d only", p, *v, run.ResultSchemaVersion)
	case *v < run.ResultSchemaVersion:
		return nil, fmt.Errorf("%s: schema_version %d predates schema %d, which first holds every fact the outputs state; this build doesn't rebuild it, and its own outputs are still in the folder", p, *v, run.ResultSchemaVersion)
	}

	// A field this build doesn't know would be dropped, and the report rendered short.
	strict := json.NewDecoder(bytes.NewReader(raw))
	strict.DisallowUnknownFields()
	var r run.Result
	if err := strict.Decode(&r); err != nil {
		return nil, fmt.Errorf("%s: %w: this build can't decode it faithfully, so it doesn't rebuild it", p, err)
	}
	return &r, nil
}

// safeRender is render under a recover: a panic becomes a refusal (R3). A run.json edited by
// hand can leave a pointer the renderer dereferences unguarded, such as "config": null.
func safeRender(r *run.Result) (out map[string][]byte, err error) {
	defer func() {
		if v := recover(); v != nil {
			out, err = nil, fmt.Errorf("can't render it (%v): it was likely edited by hand", v)
		}
	}()
	return render(r), nil
}
