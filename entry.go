package workload

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
)

// runPath is the PATH a run gets unless it inherits the host environment.
const runPath = "/usr/bin:/bin"

// checkEntryName accepts a program entry that is a relative, slash-separated
// path with no hidden segments, as Gateway's shell engine requires of hooks.
func checkEntryName(entry string) error {
	if entry == "" || !fs.ValidPath(entry) || entry == "." || strings.Contains(entry, "\\") {
		return fmt.Errorf("program entry %q must be a relative path inside the working directory", entry)
	}
	for _, segment := range strings.Split(entry, "/") {
		if strings.HasPrefix(segment, ".") {
			return fmt.Errorf("program entry %q must not name a hidden file or directory", entry)
		}
	}
	return nil
}

// resolveEntry returns the absolute path of a program's entry file on the
// host. It refuses an entry that leaves workingDirectory, by its name or
// through symlinks, and one that is not a regular file.
func resolveEntry(workingDirectory, entry string) (string, error) {
	if err := checkEntryName(entry); err != nil {
		return "", err
	}
	if workingDirectory == "" {
		return "", errors.New("program entry on the host requires a working directory")
	}
	root, err := filepath.EvalSymlinks(workingDirectory)
	if err != nil {
		return "", fmt.Errorf("resolve working directory: %w", err)
	}
	path, err := filepath.EvalSymlinks(filepath.Join(root, filepath.FromSlash(entry)))
	if err != nil {
		return "", fmt.Errorf("resolve program entry %q: %w", entry, err)
	}
	relative, err := filepath.Rel(root, path)
	if err != nil || relative == ".." || strings.HasPrefix(relative, ".."+string(filepath.Separator)) {
		return "", fmt.Errorf("program entry %q resolves outside the working directory", entry)
	}
	info, err := os.Stat(path)
	if err != nil {
		return "", fmt.Errorf("stat program entry %q: %w", entry, err)
	}
	if !info.Mode().IsRegular() {
		return "", fmt.Errorf("program entry %q must be a regular file", entry)
	}
	return path, nil
}

// runEnvironment is the environment of a run: PATH=/usr/bin:/bin, with the
// chosen interpreter's directory first, or the host environment when the
// caller asks for it. The program's own entries come last and win.
func runEnvironment(inherit bool, interpreter string, program []string) []string {
	var env []string
	if inherit {
		env = os.Environ()
	} else {
		path := runPath
		if dir := filepath.Dir(interpreter); dir != "/usr/bin" && dir != "/bin" {
			path = dir + string(os.PathListSeparator) + path
		}
		env = []string{"PATH=" + path}
	}
	return append(env, program...)
}
