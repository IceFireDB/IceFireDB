package main

import (
	"fmt"
	"log"
	"os"
	"path/filepath"
	"runtime"
	"sync/atomic"

	rafthub "github.com/tidwall/uhaha"
)

// raftDataDir is the data directory actually used by uhaha, as reported by
// DataDirReady. The package-level conf is passed to uhaha.Main by value, so the
// defaults uhaha applies (e.g. "data" when -d is omitted) are not visible
// through conf.DataDir.
var raftDataDir atomic.Value // string

// fsyncDir fsyncs the directory handle at path.
//
// fsync(2) on a directory persists the directory entries it holds — files and
// sub-directories that were created, renamed or removed — while fsync(2) on a
// file only persists that file's contents and inode. Without the directory
// fsync a newly created file (or directory) can be missing after a power loss
// even though its contents were fsync'd, which is exactly how the raft log
// store, the snapshot directory and the FSM database directory can disappear
// from an otherwise healthy `-d` data directory.
func fsyncDir(path string) error {
	fh, err := os.Open(path)
	if err != nil {
		return fmt.Errorf("open directory %q: %w", path, err)
	}
	defer fh.Close()
	if err := fh.Sync(); err != nil {
		return fmt.Errorf("fsync directory %q: %w", path, err)
	}
	return nil
}

// fsyncDirHook is the directory fsync used by syncRaftStorageLayout. It is a
// variable so tests can observe which directories are synced.
var fsyncDirHook = fsyncDir

// fsyncDirIfDir fsyncs path when it is an existing directory and does nothing
// when it is missing or a regular file. The raft backends differ here: the
// default leveldb backend keeps `store` as a directory, while --raft-backend=bolt
// keeps it as a single file whose contents bbolt already fsyncs.
func fsyncDirIfDir(path string) error {
	info, err := os.Stat(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return fmt.Errorf("stat %q: %w", path, err)
	}
	if !info.IsDir() {
		return nil
	}
	return fsyncDirHook(path)
}

// syncRaftStorageLayout makes the on-disk layout of the raft data directory
// durable.
//
// uhaha nests the stores below `<dir>/<Name>/<NodeID>` and creates the whole
// chain with a single os.MkdirAll, so every directory entry on the way down to
// the store has to be persisted: the data directory itself (holding the
// store/snapshots/main.db entries), the `<Name>`/`<NodeID>` parents created by
// MkdirAll, and the parent of the `-d` path. Each of those entries is a
// separate unsynced directory operation, so all of them are fsync'd.
//
// Two store directories sit one level deeper and are synced as well, because
// their own entries (leveldb's `store` directory and the FSM backend directory
// such as `main.db/goleveldb_data`) are created in a parent that no library
// ever fsyncs:
//
//	<dir>/store              raft log + stable store
//	<dir>/main.db            FSM (ledis) database directory
//
// Losing the FSM cache directory is not a durability hole for acknowledged
// writes — the raft snapshot or log replay rebuilds the FSM — but syncing it
// keeps the whole layout durable and avoids a full replay on every power loss.
//
// Syncing the whole layout once, after those entries exist and before the node
// accepts (or acknowledges) its first write, closes the gap. Runtime file
// creation *inside* the stores (leveldb journals/manifests/tables, snapshot
// directories) is already covered by the libraries themselves: goleveldb syncs
// its own directory on manifest writes and hashicorp/raft syncs the snapshot
// parent directory on rename.
//
// Windows has no directory fsync; the call is a no-op there, matching
// hashicorp/raft's own snapshot store behaviour.
func syncRaftStorageLayout(dir string) error {
	if runtime.GOOS == "windows" {
		return nil
	}
	dir = filepath.Clean(dir)
	for _, storeDir := range []string{"store", "main.db"} {
		if err := fsyncDirIfDir(filepath.Join(dir, storeDir)); err != nil {
			return err
		}
	}
	for {
		if err := fsyncDirHook(dir); err != nil {
			return err
		}
		parent := filepath.Dir(dir)
		if parent == dir { // reached "/" or "."
			return nil
		}
		dir = parent
	}
}

// raftStateChange is installed as uhaha's StateChange hook.
//
// uhaha invokes it synchronously from raftInit — right after raft.NewRaft has
// opened the log/stable/snapshot stores and before the cluster is bootstrapped
// and before the server socket starts accepting clients — so it is the earliest
// point where the full storage layout exists and syncing it still happens
// before any write can be acknowledged. Later state changes are ignored.
//
// In --nosync mode the durability barrier is skipped: that mode explicitly
// trades power-loss durability for throughput (see README "Durability &
// --nosync").
func raftStateChange(state rafthub.State) {
	if state != rafthub.Shutdown || conf.NoSync {
		return
	}
	value := raftDataDir.Load()
	dir, _ := value.(string)
	if dir == "" {
		return
	}
	if err := syncRaftStorageLayout(dir); err != nil {
		// Be loud but keep serving: some filesystems (certain FUSE/network
		// mounts) reject fsync on a directory. Silently continuing would hide
		// that acknowledged writes are no longer power-loss safe.
		log.Printf("warning: raft storage durability barrier: %v", err)
	}
}
