package report

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
)

// Follow is where dir points when dir itself is a link, as results/latest is, and dir when it isn't. A run
// that ends moves that link, so a command that comes back to a folder follows it once, before it reads.
func Follow(dir string) string {
	link := filepath.Clean(dir)
	to, err := os.Readlink(link)
	switch {
	case err != nil: // not a link, or not there
		return dir
	case filepath.IsAbs(to):
		return to
	case filepath.IsLocal(to):
		return filepath.Join(filepath.Dir(link), to)
	}
	return dir // up through "..": when the link's folder is a link too, the joined path leads elsewhere
}

// Latest points outputDir/latest at outputDir/runID. The link is relative, so it stays right when the
// folder is moved or mounted elsewhere, and it is made under another name and moved into place, so there
// is always one. What isn't a link is somebody's own and is left alone. The error names no path.
func Latest(outputDir, runID string) error {
	latest := filepath.Join(outputDir, "latest")
	switch st, err := os.Lstat(latest); {
	case errors.Is(err, fs.ErrNotExist):
	case err != nil:
		return bare(err)
	case st.Mode()&fs.ModeSymlink == 0: // the move would replace a file without an error
		return errors.New("it exists and isn't a link")
	}
	next := filepath.Join(outputDir, ".latest-"+runID)
	if err := os.Symlink(runID, next); err != nil {
		return bare(err)
	}
	if err := os.Rename(next, latest); err != nil {
		os.Remove(next)
		return bare(err)
	}
	return nil
}
