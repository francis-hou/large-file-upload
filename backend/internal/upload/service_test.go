package upload

import (
	"bytes"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/francis-hou/large-file-upload/backend/internal/store"
)

func TestBeginReusesMergingSession(t *testing.T) {
	svc := newService(t)
	first, err := svc.Begin("dir/a.bin", sampleSHA(), 4)
	if err != nil {
		t.Fatal(err)
	}
	session := first.Session
	session.Status = store.StatusMerging
	if err := svc.st.SaveSession(session); err != nil {
		t.Fatal(err)
	}
	second, err := svc.Begin("b.bin", sampleSHA(), 4)
	if err != nil {
		t.Fatal(err)
	}
	if second.Outcome != OutcomeResumed || second.Session.UploadID != first.Session.UploadID {
		t.Fatalf("second = %+v", second)
	}
	if second.Session.Status != store.StatusMerging {
		t.Fatalf("status = %s", second.Session.Status)
	}
	sessions, err := svc.st.ListSessions()
	if err != nil {
		t.Fatal(err)
	}
	if len(sessions) != 1 {
		t.Fatalf("sessions = %d", len(sessions))
	}
}

func TestPutChunkUsesDistinctPartialsAndIsIdempotent(t *testing.T) {
	svc := newService(t)
	begun, err := svc.Begin("a.bin", sampleSHA(), 4)
	if err != nil {
		t.Fatal(err)
	}
	release := make(chan struct{})
	var wg sync.WaitGroup
	errCh := make(chan error, 2)
	for range 2 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := svc.PutChunk(begun.Session.UploadID, 0, &blockReader{body: []byte("data"), release: release})
			errCh <- err
		}()
	}
	waitForPartials(t, svc, begun.Session.UploadID, 2)
	close(release)
	wg.Wait()
	close(errCh)
	for err := range errCh {
		if err != nil {
			t.Fatal(err)
		}
	}
	again, err := svc.PutChunk(begun.Session.UploadID, 0, bytes.NewReader([]byte("data")))
	if err != nil || !again {
		t.Fatalf("duplicate = %v, %v", again, err)
	}
	_, err = svc.PutChunk(begun.Session.UploadID, 0, bytes.NewReader([]byte("DAAA")))
	if err != ErrConflict {
		t.Fatalf("conflict err = %v", err)
	}
	body, err := os.ReadFile(chunkPath(t, svc, begun.Session.UploadID, 0))
	if err != nil {
		t.Fatal(err)
	}
	if string(body) != "data" {
		t.Fatalf("chunk = %q", body)
	}
	if partials(t, svc, begun.Session.UploadID) != 0 {
		t.Fatal("partials remain")
	}
}

func TestMetadataFailureRemovesUncommittedChunk(t *testing.T) {
	svc := newService(t)
	begun, err := svc.Begin("a.bin", sampleSHA(), 4)
	if err != nil {
		t.Fatal(err)
	}
	svc.persist = func(store.Session) error { return os.ErrPermission }
	_, err = svc.PutChunk(begun.Session.UploadID, 0, bytes.NewReader([]byte("data")))
	if err == nil {
		t.Fatal("expected metadata error")
	}
	if _, statErr := os.Lstat(chunkPath(t, svc, begun.Session.UploadID, 0)); !os.IsNotExist(statErr) {
		t.Fatalf("formal chunk remains: %v", statErr)
	}
	got, err := svc.st.LoadSession(begun.Session.UploadID)
	if err != nil {
		t.Fatal(err)
	}
	if len(got.Received) != 0 {
		t.Fatalf("received = %v", got.Received)
	}
}

func TestStaleGenerationDropsPartial(t *testing.T) {
	svc := newService(t)
	begun, err := svc.Begin("a.bin", sampleSHA(), 4)
	if err != nil {
		t.Fatal(err)
	}
	_, err = svc.PutChunk(begun.Session.UploadID, 0, &bumpReader{
		body: []byte("data"),
		bump: func() {
			if err := svc.BeginClear(); err != nil {
				t.Errorf("clear: %v", err)
			}
		},
	})
	if err != ErrBusy {
		t.Fatalf("err = %v", err)
	}
	if _, statErr := os.Lstat(chunkPath(t, svc, begun.Session.UploadID, 0)); !os.IsNotExist(statErr) {
		t.Fatalf("chunk written after clear: %v", statErr)
	}
	if partials(t, svc, begun.Session.UploadID) != 0 {
		t.Fatal("stale partial remains")
	}
}

func newService(t *testing.T) *Service {
	t.Helper()
	st, err := store.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	svc, err := New(st)
	if err != nil {
		t.Fatal(err)
	}
	return svc
}

func chunkPath(t *testing.T, svc *Service, uploadID string, index int) string {
	t.Helper()
	path, err := svc.st.ChunkPath(uploadID, index)
	if err != nil {
		t.Fatal(err)
	}
	return path
}

func partials(t *testing.T, svc *Service, uploadID string) int {
	t.Helper()
	dir := filepath.Dir(chunkPath(t, svc, uploadID, 0))
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	n := 0
	for _, entry := range entries {
		if strings.HasSuffix(entry.Name(), ".partial") {
			n++
		}
	}
	return n
}

func waitForPartials(t *testing.T, svc *Service, uploadID string, want int) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if partials(t, svc, uploadID) >= want {
			return
		}
	}
	t.Fatalf("saw %d partials, want %d", partials(t, svc, uploadID), want)
}

func sampleSHA() string {
	return "2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824"
}

type blockReader struct {
	body    []byte
	release <-chan struct{}
	once    sync.Once
	offset  int
}

func (b *blockReader) Read(p []byte) (int, error) {
	b.once.Do(func() { <-b.release })
	if b.offset >= len(b.body) {
		return 0, io.EOF
	}
	n := copy(p, b.body[b.offset:])
	b.offset += n
	return n, nil
}

type bumpReader struct {
	body   []byte
	bump   func()
	once   sync.Once
	offset int
}

func (b *bumpReader) Read(p []byte) (int, error) {
	b.once.Do(b.bump)
	if b.offset >= len(b.body) {
		return 0, io.EOF
	}
	n := copy(p, b.body[b.offset:])
	b.offset += n
	return n, nil
}
