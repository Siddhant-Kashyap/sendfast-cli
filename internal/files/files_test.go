package files

import (
	"path/filepath"
	"testing"
)

func TestSafeJoin(t *testing.T) {
	dir := t.TempDir()
	for name, want := range map[string]string{
		"a.txt":                "a.txt",
		"folder/sub/b.txt":     "folder/sub/b.txt",
		"../../etc/passwd":     "etc/passwd",
		"/etc/passwd":          "etc/passwd",
		`..\..\win.ini`:        "win.ini",
		"C:/Windows/x.dll":     "C_/Windows/x.dll",
		"a/../../b":            "a/b",
		"":                     "file",
		"..":                   "file",
		"we?ird*na:me\x01.txt": "we_ird_na_me_.txt",
		"trailing. ":           "trailing",
	} {
		got, err := SafeJoin(dir, name)
		if err != nil {
			t.Fatalf("%q: %v", name, err)
		}
		if got != filepath.Join(dir, filepath.FromSlash(want)) {
			t.Errorf("%q -> %q, want %q", name, got, want)
		}
	}
}
