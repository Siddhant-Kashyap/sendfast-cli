// Package files turns paths into things to send, and incoming names into safe
// destinations.
package files

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"

	"github.com/Siddhant-Kashyap/sendfast-cli/internal/transfer"
)

// Collect expands the given paths: files are sent under their base name,
// folders recursively as "folder/sub/file". Symlinks and special files inside
// folders are skipped.
func Collect(paths []string) ([]transfer.File, error) {
	var out []transfer.File
	for _, p := range paths {
		st, err := os.Stat(p)
		if err != nil {
			return nil, err
		}
		if st.Mode().IsRegular() {
			out = append(out, transfer.File{Path: p, Name: filepath.Base(p)})
			continue
		}
		if !st.IsDir() {
			return nil, fmt.Errorf("%s: not a file or folder", p)
		}
		root := filepath.Clean(p)
		base := filepath.Base(root)
		err = filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if !d.Type().IsRegular() {
				return nil
			}
			rel, err := filepath.Rel(root, path)
			if err != nil {
				return err
			}
			out = append(out, transfer.File{Path: path, Name: base + "/" + filepath.ToSlash(rel)})
			return nil
		})
		if err != nil {
			return nil, err
		}
	}
	if len(out) == 0 {
		return nil, errors.New("nothing to send")
	}
	return out, nil
}

// SafeJoin maps a name chosen by the other peer to a path inside dir. "/" in
// the name becomes sub-folders; "..", absolute paths, drive letters and
// characters that are invalid on common file systems are neutralised, so the
// result can never point outside dir.
func SafeJoin(dir, name string) (string, error) {
	var parts []string
	for _, seg := range strings.FieldsFunc(name, func(r rune) bool { return r == '/' || r == '\\' }) {
		seg = strings.Map(func(r rune) rune {
			if r < 0x20 || r == 0x7f || strings.ContainsRune(`<>:"|?*`, r) {
				return '_'
			}
			return r
		}, seg)
		seg = strings.TrimRight(strings.TrimSpace(seg), ".")
		if seg == "" || seg == "." || seg == ".." {
			continue
		}
		if len(seg) > 200 {
			seg = seg[:200]
		}
		parts = append(parts, seg)
	}
	if len(parts) == 0 {
		parts = []string{"file"}
	}
	root, err := filepath.Abs(dir)
	if err != nil {
		return "", err
	}
	p := filepath.Join(append([]string{root}, parts...)...)
	if rel, err := filepath.Rel(root, p); err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return "", fmt.Errorf("unsafe file name %q", name)
	}
	return p, nil
}
