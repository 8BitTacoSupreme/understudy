package report

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
)

// Follow is the folder that dir leads to when dir itself is a link, as results/latest is, or a user's own link
// to that, and dir as it was typed when it isn't a link. A run that ends moves results/latest, so a command
// that comes back to a folder follows its links once, before it reads. Only links that have to be followed
// are: filepath.EvalSymlinks would also write out the folders above, and name nothing when the last is gone.
func Follow(dir string) string {
	at := dir
	for range 50 { // Linux follows 40 links and macOS 32, so what is left after these can't be read either
		link := filepath.Clean(at)
		to, err := os.Readlink(link)
		if err != nil { // not a link, or not there
			return at
		}
		if at = filepath.Dir(link); filepath.IsAbs(to) {
			at = "/"
		}
		for _, name := range strings.Split(to, "/") {
			// For "..", Join takes the last name off. Whether there is a way up the system says: there is none
			// out of a file, or out of a folder that is gone or that we may not enter. When the last name is a
			// link, the way up starts where it leads.
			if name == ".." {
				if _, err := os.Stat(at + "/.."); err != nil {
					return dir
				}
				if _, err := os.Readlink(at); err == nil {
					if at, err = filepath.EvalSymlinks(at); err != nil {
						return dir
					}
				}
			}
			at = filepath.Join(at, name)
		}
	}
	return dir // a circle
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
