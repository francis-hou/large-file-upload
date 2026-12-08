package store

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

func TestSaveSessionReplacesMetadataAtomically(t *testing.T) {
	dir := t.TempDir()
	st, err := Open(dir)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	session := sampleSession()
	if err := os.WriteFile(mustChunk(t, st, session.UploadID, 0), []byte("abc"), 0o600); err != nil {
		t.Fatal(err)
	}
	session.Size = 3
	session.Received = []int{0}
	session.FileName = "old-name.bin"
	if err := st.SaveSession(session); err != nil {
		t.Fatal(err)
	}
	names := []string{"old-name.bin", "new-name.bin"}
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for i := 0; i < 100; i++ {
			session.FileName = names[i%2]
			session.UpdatedAt = time.Unix(int64(i+1), 0).UTC()
			if err := st.SaveSession(session); err != nil {
				t.Errorf("save: %v", err)
				return
			}
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < 100; i++ {
			got, err := st.LoadSession(session.UploadID)
			if err != nil {
				t.Errorf("load: %v", err)
				return
			}
			if got.FileName != names[0] && got.FileName != names[1] {
				t.Errorf("torn file name %q", got.FileName)
				return
			}
			if got.SHA256 != session.SHA256 || len(got.Received) != 1 {
				t.Errorf("torn session %+v", got)
				return
			}
		}
	}()
	wg.Wait()
}

func TestRecoverKeepsOnlyCommittedChunks(t *testing.T) {
	dir := t.TempDir()
	st, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	session := sampleSession()
	session.Size = ChunkSize + 4
	if err := writeChunk(st, session.UploadID, 0, bytes.Repeat([]byte("a"), int(ChunkSize))); err != nil {
		t.Fatal(err)
	}
	if err := writeChunk(st, session.UploadID, 1, []byte("tail")); err != nil {
		t.Fatal(err)
	}
	session.Received = []int{0, 1}
	if err := st.SaveSession(session); err != nil {
		t.Fatal(err)
	}
	session.Received = []int{0, 1, 2}
	body, err := json.Marshal(session)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "sessions", session.UploadID, "meta.json"), body, 0o600); err != nil {
		t.Fatal(err)
	}
	partial, err := st.PartialPath(session.UploadID, 1, "abcdef12")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(partial, []byte("temp"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := writeChunk(st, session.UploadID, 3, []byte("extra")); err != nil {
		t.Fatal(err)
	}
	short := mustChunk(t, st, session.UploadID, 1)
	if err := os.WriteFile(short, []byte("no"), 0o600); err != nil {
		t.Fatal(err)
	}

	recovered, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	got, err := recovered.LoadSession(session.UploadID)
	if err != nil {
		t.Fatal(err)
	}
	if len(got.Received) != 1 || got.Received[0] != 0 {
		t.Fatalf("received = %v", got.Received)
	}
	if _, err := os.Lstat(partial); !os.IsNotExist(err) {
		t.Fatalf("partial remains: %v", err)
	}
	if _, err := os.Lstat(mustChunk(t, recovered, session.UploadID, 3)); !os.IsNotExist(err) {
		t.Fatalf("unlisted chunk remains: %v", err)
	}
	if _, err := os.Lstat(short); !os.IsNotExist(err) {
		t.Fatalf("short chunk remains: %v", err)
	}
}

func TestRecoverMergingPublishesWhenFileMatches(t *testing.T) {
	dir := t.TempDir()
	st, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	session := sampleSession()
	session.Status = StatusMerging
	session.Size = 4
	body := []byte("data")
	if err := writeChunk(st, session.UploadID, 0, body); err != nil {
		t.Fatal(err)
	}
	session.Received = []int{0}
	if err := st.SaveSession(session); err != nil {
		t.Fatal(err)
	}
	if err := st.SavePublished(Published{FileName: session.FileName, Size: 4, SHA256: session.SHA256}, bytes.NewReader(body)); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(dir); err != nil {
		t.Fatal(err)
	}
	got, err := st.LoadSession(session.UploadID)
	if err != nil {
		t.Fatal(err)
	}
	if got.Status != StatusCompleted {
		t.Fatalf("status = %s", got.Status)
	}
	if _, err := os.Lstat(mustChunk(t, st, session.UploadID, 0)); !os.IsNotExist(err) {
		t.Fatalf("chunk remains after complete: %v", err)
	}
}

func TestRecoverMergingReturnsToUploading(t *testing.T) {
	dir := t.TempDir()
	st, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	session := sampleSession()
	session.Status = StatusMerging
	session.Size = 4
	if err := writeChunk(st, session.UploadID, 0, []byte("data")); err != nil {
		t.Fatal(err)
	}
	session.Received = []int{0}
	if err := st.SaveSession(session); err != nil {
		t.Fatal(err)
	}
	assembly, err := st.AssemblyPath(session.UploadID)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(assembly, []byte("half"), 0o600); err != nil {
		t.Fatal(err)
	}
	published := filepath.Join(dir, "published", mustFileID(t, session.SHA256, 4))
	if err := os.WriteFile(published, []byte("nope"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(published+".json", []byte(`{"id":"bad","fileName":"a.bin","size":4,"sha256":"`+session.SHA256+`"}`), 0o600); err != nil {
		t.Fatal(err)
	}

	if _, err := Open(dir); err != nil {
		t.Fatal(err)
	}
	got, err := st.LoadSession(session.UploadID)
	if err != nil {
		t.Fatal(err)
	}
	if got.Status != StatusUploading {
		t.Fatalf("status = %s", got.Status)
	}
	if _, err := os.Lstat(assembly); !os.IsNotExist(err) {
		t.Fatalf("assembly remains: %v", err)
	}
	if _, err := os.Lstat(mustChunk(t, st, session.UploadID, 0)); err != nil {
		t.Fatalf("committed chunk missing: %v", err)
	}
	if _, err := os.Lstat(published); !os.IsNotExist(err) {
		t.Fatalf("invalid published file remains: %v", err)
	}
	found, err := filepath.Glob(filepath.Join(dir, "published", "invalid", "*", filepath.Base(published)))
	if err != nil {
		t.Fatal(err)
	}
	if len(found) != 1 {
		t.Fatalf("quarantine count = %d", len(found))
	}
}

func TestSavePublishedRejectsShortBody(t *testing.T) {
	st, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	err = st.SavePublished(Published{FileName: "a.bin", Size: 4, SHA256: sampleSHA()}, bytes.NewReader([]byte("ab")))
	if err == nil {
		t.Fatal("expected size error")
	}
	matches, err := filepath.Glob(filepath.Join(st.root, "published", "*"))
	if err != nil {
		t.Fatal(err)
	}
	for _, match := range matches {
		if filepath.Base(match) == "invalid" {
			continue
		}
		t.Fatalf("unexpected published file %s", match)
	}
}

func TestRecoverDropsUncommittedSessionDirectory(t *testing.T) {
	dir := t.TempDir()
	if _, err := Open(dir); err != nil {
		t.Fatal(err)
	}
	uploadID := "0123456789abcdef0123456789abcdef"
	chunkDir := filepath.Join(dir, "sessions", uploadID, "chunks")
	if err := os.MkdirAll(chunkDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(chunkDir, "0"), []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(dir); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Lstat(filepath.Join(dir, "sessions", uploadID)); !os.IsNotExist(err) {
		t.Fatalf("uncommitted session remains: %v", err)
	}
}

func sampleSession() Session {
	return Session{
		UploadID:  "0123456789abcdef0123456789abcdef",
		FileName:  "a.bin",
		Size:      3,
		SHA256:    sampleSHA(),
		ChunkSize: ChunkSize,
		Received:  []int{},
		Status:    StatusUploading,
		UpdatedAt: time.Unix(10, 0).UTC(),
	}
}

func sampleSHA() string {
	return "2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824"
}

func writeChunk(st *Store, uploadID string, index int, body []byte) error {
	path, err := st.ChunkPath(uploadID, index)
	if err != nil {
		return err
	}
	return os.WriteFile(path, body, 0o600)
}

func mustChunk(t *testing.T, st *Store, uploadID string, index int) string {
	t.Helper()
	path, err := st.ChunkPath(uploadID, index)
	if err != nil {
		t.Fatal(err)
	}
	return path
}

func mustFileID(t *testing.T, sha string, size int64) string {
	t.Helper()
	id, err := FileID(sha, size)
	if err != nil {
		t.Fatal(err)
	}
	return id
}
