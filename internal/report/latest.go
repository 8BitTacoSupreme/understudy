package report

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
)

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
