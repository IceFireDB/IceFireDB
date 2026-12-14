package main

import (
	"os"
	"path/filepath"
	"runtime"
	"testing"

	rafthub "github.com/tidwall/uhaha"
)

func skipOnWindows(t *testing.T) {
	t.Helper()
	if runtime.GOOS == "windows" {
		t.Skip("directory fsync is not available on Windows")
	}
}

func TestFsyncDirExistingDirectory(t *testing.T) {
	skipOnWindows(t)
	dir := t.TempDir()
	if err := fsyncDir(dir); err != nil {
		t.Fatalf("fsyncDir(%q) = %v, want nil", dir, err)
	}
}

func TestFsyncDirMissingDirectoryReturnsError(t *testing.T) {
	skipOnWindows(t)
	missing := filepath.Join(t.TempDir(), "missing")
	if err := fsyncDir(missing); err == nil {
		t.Fatalf("fsyncDir(%q) = nil error, want error", missing)
	}
}

// TestSyncRaftStorageLayoutSyncsEveryAncestor pins the directory entries that
// the upstream libraries leave unsynced: the store directories one level deeper
// (`store`, `main.db`), the nested node directory holding the
// store/snapshots/main.db entries, the `<Name>`/`<NodeID>` parents created by
// uhaha's single os.MkdirAll, and the parent of the `-d` path. Issue #1082:
// losing any of them makes a restart bootstrap a brand-new cluster.
func TestSyncRaftStorageLayoutSyncsEveryAncestor(t *testing.T) {
	skipOnWindows(t)
	root := t.TempDir()
	dataDir := filepath.Join(root, "data", "IceFireDB", "1")
	for _, sub := range []string{"store", "snapshots", "main.db"} {
		if err := os.MkdirAll(filepath.Join(dataDir, sub), 0o755); err != nil {
			t.Fatalf("mkdir %s: %v", sub, err)
		}
	}

	var synced []string
	orig := fsyncDirHook
	fsyncDirHook = func(path string) error {
		synced = append(synced, path)
		return orig(path)
	}
	t.Cleanup(func() { fsyncDirHook = orig })

	if err := syncRaftStorageLayout(dataDir); err != nil {
		t.Fatalf("syncRaftStorageLayout(%q) = %v, want nil", dataDir, err)
	}

	want := []string{filepath.Join(dataDir, "store"), filepath.Join(dataDir, "main.db")}
	for path := filepath.Clean(dataDir); ; path = filepath.Dir(path) {
		want = append(want, path)
		if filepath.Dir(path) == path {
			break
		}
	}
	if len(synced) != len(want) {
		t.Fatalf("synced %v, want %v", synced, want)
	}
	for i := range want {
		if synced[i] != want[i] {
			t.Fatalf("synced[%d] = %q, want %q", i, synced[i], want[i])
		}
	}
}

// TestSyncRaftStorageLayoutToleratesBoltStore covers --raft-backend=bolt, where
// `store` is a regular file instead of a directory: it must not be fsynced as a
// directory and must not fail the barrier.
func TestSyncRaftStorageLayoutToleratesBoltStore(t *testing.T) {
	skipOnWindows(t)
	root := t.TempDir()
	dataDir := filepath.Join(root, "data", "IceFireDB", "1")
	for _, sub := range []string{"snapshots", "main.db"} {
		if err := os.MkdirAll(filepath.Join(dataDir, sub), 0o755); err != nil {
			t.Fatalf("mkdir %s: %v", sub, err)
		}
	}
	if err := os.WriteFile(filepath.Join(dataDir, "store"), []byte("bolt"), 0o600); err != nil {
		t.Fatalf("write bolt store file: %v", err)
	}

	var synced []string
	orig := fsyncDirHook
	fsyncDirHook = func(path string) error {
		synced = append(synced, path)
		return orig(path)
	}
	t.Cleanup(func() { fsyncDirHook = orig })

	if err := syncRaftStorageLayout(dataDir); err != nil {
		t.Fatalf("syncRaftStorageLayout(%q) = %v, want nil", dataDir, err)
	}
	for _, path := range synced {
		if path == filepath.Join(dataDir, "store") {
			t.Fatalf("%q was fsynced as a directory, want it skipped", path)
		}
	}
}

func TestFsyncDirIfDirSkipsMissingAndFiles(t *testing.T) {
	skipOnWindows(t)
	dir := t.TempDir()
	called := false
	orig := fsyncDirHook
	fsyncDirHook = func(string) error {
		called = true
		return nil
	}
	t.Cleanup(func() { fsyncDirHook = orig })

	if err := fsyncDirIfDir(filepath.Join(dir, "missing")); err != nil {
		t.Fatalf("fsyncDirIfDir(missing) = %v, want nil", err)
	}
	file := filepath.Join(dir, "file")
	if err := os.WriteFile(file, []byte("x"), 0o600); err != nil {
		t.Fatalf("write file: %v", err)
	}
	if err := fsyncDirIfDir(file); err != nil {
		t.Fatalf("fsyncDirIfDir(file) = %v, want nil", err)
	}
	if called {
		t.Fatalf("missing path or regular file was fsynced as a directory")
	}
}

func TestSyncRaftStorageLayoutPropagatesSyncError(t *testing.T) {
	skipOnWindows(t)
	dataDir := filepath.Join(t.TempDir(), "data", "IceFireDB", "1")
	orig := fsyncDirHook
	fsyncDirHook = func(path string) error {
		return &os.PathError{Op: "fsync", Path: path, Err: os.ErrInvalid}
	}
	t.Cleanup(func() { fsyncDirHook = orig })

	if err := syncRaftStorageLayout(dataDir); err == nil {
		t.Fatalf("syncRaftStorageLayout(%q) = nil error, want error", dataDir)
	}
}

func TestRaftStateChangeIgnoresNonShutdownStates(t *testing.T) {
	orig := fsyncDirHook
	fsyncDirHook = func(string) error {
		t.Fatalf("unexpected directory fsync for a non-shutdown state")
		return nil
	}
	t.Cleanup(func() { fsyncDirHook = orig })

	raftDataDir.Store(t.TempDir())
	for _, state := range []rafthub.State{rafthub.Follower, rafthub.Candidate, rafthub.Leader} {
		raftStateChange(state)
	}
}
