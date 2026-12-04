package maintenance

import (
	"os"
	"path/filepath"
	"testing"
)

func TestOrphanScheme(t *testing.T) {
	run := "11111111-1111-1111-1111-111111111111"
	artifact := "22222222-2222-2222-2222-222222222222"

	tests := []struct {
		name   string
		rel    string
		wantID string
		wantOK bool
	}{
		{"artifact", filepath.Join(run, artifact), artifact, true},
		{"upload", filepath.Join(run, ".upload-123"), "", true},
		{"bare upload", ".upload-123", "", false},
		{"nested", filepath.Join(run, artifact, "extra"), "", false},
		{"non uuid run", filepath.Join("not-a-uuid", artifact), "", false},
		{"non uuid artifact", filepath.Join(run, "content.txt"), "", false},
		{"empty upload", filepath.Join(run, ".upload-"), "", false},
		{"root", ".", "", false},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			id, ok := orphanScheme(test.rel)
			if ok != test.wantOK || id != test.wantID {
				t.Fatalf("orphanScheme(%q) = (%q, %t), want (%q, %t)",
					test.rel, id, ok, test.wantID, test.wantOK)
			}
		})
	}
}

func TestRelativePathRejectsEscape(t *testing.T) {
	root := filepath.Join(t.TempDir(), "artifacts")
	service := &Service{root: filepath.Clean(root)}

	inside := filepath.Join(root, "sub", "file")
	if rel, ok := service.relativePath(inside); !ok || rel != filepath.Join("sub", "file") {
		t.Fatalf("relativePath(%q) = (%q, %t)", inside, rel, ok)
	}
	for _, path := range []string{
		root,
		filepath.Join(root, "..", "outside"),
		"/etc/passwd",
		filepath.Join(root, ".."),
	} {
		if _, ok := service.relativePath(path); ok {
			t.Fatalf("relativePath(%q) must be rejected", path)
		}
	}
}

func TestExpectedPathRejectsArbitraryValues(t *testing.T) {
	service := &Service{root: "/var/lib/taskmesh/artifacts"}
	run := "11111111-1111-1111-1111-111111111111"
	artifact := "22222222-2222-2222-2222-222222222222"

	path, ok := service.expectedPath(run, artifact)
	if !ok || path != filepath.Join(service.root, run, artifact) {
		t.Fatalf("expectedPath = (%q, %t)", path, ok)
	}
	if _, ok := service.expectedPath(run, "../../etc/passwd"); ok {
		t.Fatal("a traversal artifact identifier must be rejected")
	}
	if _, ok := service.expectedPath("not-a-uuid", artifact); ok {
		t.Fatal("a non UUID run identifier must be rejected")
	}
}

func TestInspectRejectsSymlink(t *testing.T) {
	directory := t.TempDir()
	outside := filepath.Join(t.TempDir(), "outside.txt")
	if err := os.WriteFile(outside, []byte("data"), 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	link := filepath.Join(directory, "content")
	if err := os.Symlink(outside, link); err != nil {
		t.Fatalf("Symlink: %v", err)
	}

	service := &Service{root: directory}
	safe, exists, _, err := service.inspect(link)
	if err != nil {
		t.Fatalf("inspect: %v", err)
	}
	if safe || !exists {
		t.Fatalf("inspect(symlink) = (safe=%t, exists=%t), want a rejected existing file",
			safe, exists)
	}

	regular := filepath.Join(directory, "regular")
	if err := os.WriteFile(regular, []byte("data"), 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	safe, exists, size, err := service.inspect(regular)
	if err != nil || !safe || !exists || size != 4 {
		t.Fatalf("inspect(regular) = (%t, %t, %d, %v)", safe, exists, size, err)
	}
}
