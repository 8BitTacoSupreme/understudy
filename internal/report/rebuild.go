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
	"strconv"
	"strings"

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
	dir = Follow(dir)
	r, err := reportReader.Load(dir)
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
			write := os.WriteFile
			if name == "report.html" {
				write = replaceFile
			}
			if err := write(p, out[name], 0o644); err != nil {
				return states, pathError(p, err)
			}
		}
		states = append(states, FileState{name, state})
	}
	return states, nil
}

// pathError is err after "p: ", without the path that err already carries, so the message names
// the file once.
func pathError(p string, err error) error {
	return fmt.Errorf("%s: %w", p, bare(err))
}

// bare is err without the paths that package os puts into it.
func bare(err error) error {
	var pe *fs.PathError
	var le *os.LinkError
	switch {
	case errors.As(err, &pe):
		return pe.Err
	case errors.As(err, &le):
		return le.Err
	}
	return err
}

// Reader is how a command reads a results folder's run.json: report rebuilds folders,
// rerun repeats them. Its messages name the command and verb.
type Reader struct {
	Cmd     string // "report" or "rerun": the command, as messages name it
	Verb    string // "rebuild" or "rerun": what it does with a folder
	Schemas []int  // the run.json versions it accepts, ascending
	Older   string // why a version below Schemas[0] is refused, after "predates schema N, "
}

var reportReader = Reader{Cmd: "report", Verb: "rebuild", Schemas: []int{12, 13, 14},
	Older: "which first holds every fact the outputs state; this build doesn't rebuild it, and its own outputs are still in the folder"}

// schemaList names versions for a message: "schema 13", "schemas 12 and 13",
// "schemas 11, 12 and 13".
func schemaList(vs []int) string {
	s := make([]string, len(vs))
	for i, v := range vs {
		s[i] = strconv.Itoa(v)
	}
	last := len(s) - 1
	if last == 0 {
		return "schema " + s[0]
	}
	return "schemas " + strings.Join(s[:last], ", ") + " and " + s[last]
}

// Load reads and strictly decodes dir/run.json (6.1's D4), accepting rd.Schemas.
func (rd Reader) Load(dir string) (*run.Result, error) {
	switch st, err := os.Stat(dir); {
	case errors.Is(err, fs.ErrNotExist):
		return nil, fmt.Errorf("%s: no such folder", dir)
	case err != nil:
		return nil, pathError(dir, err)
	case !st.IsDir():
		return nil, fmt.Errorf("%s: is a file, not a results folder: give %s the folder that holds run.json", dir, rd.Cmd)
	}
	p := filepath.Join(dir, "run.json")
	b, err := os.ReadFile(p)
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return nil, fmt.Errorf("%s: not found: %s %ss a results folder from the run.json in it", p, rd.Cmd, rd.Verb)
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
	case *v > rd.Schemas[len(rd.Schemas)-1]:
		return nil, fmt.Errorf("%s: schema_version %d was written by a newer Understudy: this build %ss %s only", p, *v, rd.Verb, schemaList(rd.Schemas))
	case !slices.Contains(rd.Schemas, *v):
		return nil, fmt.Errorf("%s: schema_version %d predates schema %d, %s", p, *v, rd.Schemas[0], rd.Older)
	}

	// A field this build doesn't know would be dropped, and the report rendered short.
	strict := json.NewDecoder(bytes.NewReader(raw))
	strict.DisallowUnknownFields()
	var r run.Result
	if err := strict.Decode(&r); err != nil {
		return nil, fmt.Errorf("%s: %w: this build can't decode it faithfully, so it doesn't %s it", p, err, rd.Verb)
	}
	return &r, nil
}

// safeRender is render and the page made from it, under a recover: an error or a panic becomes a
// refusal (R3). A run.json edited by hand can leave a pointer the renderer dereferences unguarded,
// such as "config": null.
func safeRender(r *run.Result) (out map[string][]byte, err error) {
	defer func() {
		if v := recover(); v != nil {
			err = fmt.Errorf("%v", v)
		}
		if err != nil {
			out, err = nil, fmt.Errorf("can't render it (%w): it was likely edited by hand", err)
		}
	}()
	out = render(r)
	out["report.html"], err = makePage(r, out)
	return out, err
}
