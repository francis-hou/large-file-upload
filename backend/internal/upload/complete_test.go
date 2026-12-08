package upload

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/francis-hou/large-file-upload/backend/internal/store"
)

func TestCompletePublishesOnceAndRepeats(t *testing.T) {
	svc := newService(t)
	body := []byte("data")
	sum := shaHex(body)
	begun, err := svc.Begin("a.bin", sum, int64(len(body)))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := svc.PutChunk(begun.Session.UploadID, 0, bytes.NewReader(body)); err != nil {
		t.Fatal(err)
	}
	entered := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	svc.onMerging = func() {
		once.Do(func() { close(entered) })
		<-release
	}
	type result struct {
		file store.Published
		err  error
	}
	results := make(chan result, 2)
	go func() {
		file, err := svc.Complete(begun.Session.UploadID)
		results <- result{file, err}
	}()
	<-entered
	go func() {
		file, err := svc.Complete(begun.Session.UploadID)
		results <- result{file, err}
	}()
	time.Sleep(20 * time.Millisecond)
	close(release)
	first := <-results
	second := <-results
	if first.err != nil || second.err != nil {
		t.Fatalf("complete errors: %v %v", first.err, second.err)
	}
	if first.file.ID != second.file.ID || first.file.SHA256 != sum {
		t.Fatalf("files = %+v %+v", first.file, second.file)
	}
	again, err := svc.Complete(begun.Session.UploadID)
	if err != nil || again.ID != first.file.ID {
		t.Fatalf("repeat = %+v %v", again, err)
	}
	if _, err := os.Lstat(chunkPath(t, svc, begun.Session.UploadID, 0)); !os.IsNotExist(err) {
		t.Fatalf("chunks remain: %v", err)
	}
}

func TestCompleteRejectsMismatchedBytes(t *testing.T) {
	svc := newService(t)
	other := []byte("keep")
	otherSum := shaHex(other)
	if err := svc.st.SavePublished(store.Published{FileName: "other.bin", Size: int64(len(other)), SHA256: otherSum}, bytes.NewReader(other)); err != nil {
		t.Fatal(err)
	}
	begun, err := svc.Begin("a.bin", sampleSHA(), 4)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := svc.PutChunk(begun.Session.UploadID, 0, bytes.NewReader([]byte("data"))); err != nil {
		t.Fatal(err)
	}
	_, err = svc.Complete(begun.Session.UploadID)
	if err != ErrVerify {
		t.Fatalf("err = %v", err)
	}
	session, err := svc.st.LoadSession(begun.Session.UploadID)
	if err != nil {
		t.Fatal(err)
	}
	if session.Status != store.StatusFailed {
		t.Fatalf("status = %s", session.Status)
	}
	kept, err := svc.st.LoadPublished(mustPublishedID(t, otherSum, int64(len(other))))
	if err != nil || kept.SHA256 != otherSum {
		t.Fatalf("other publish changed: %+v %v", kept, err)
	}
}

func TestCompleteIOErrorResumesUploading(t *testing.T) {
	svc := newService(t)
	body := []byte("data")
	begun, err := svc.Begin("a.bin", shaHex(body), int64(len(body)))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := svc.PutChunk(begun.Session.UploadID, 0, bytes.NewReader(body)); err != nil {
		t.Fatal(err)
	}
	path := chunkPath(t, svc, begun.Session.UploadID, 0)
	if err := os.Chmod(path, 0); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.Chmod(path, 0o600) })
	_, err = svc.Complete(begun.Session.UploadID)
	if err == nil || err == ErrVerify {
		t.Fatalf("err = %v", err)
	}
	session, err := svc.st.LoadSession(begun.Session.UploadID)
	if err != nil {
		t.Fatal(err)
	}
	if session.Status != store.StatusUploading {
		t.Fatalf("status = %s", session.Status)
	}
	assembly, err := svc.st.AssemblyPath(begun.Session.UploadID)
	if err != nil {
		t.Fatal(err)
	}
	if _, statErr := os.Lstat(assembly); !os.IsNotExist(statErr) {
		t.Fatalf("assembly remains: %v", statErr)
	}
}

func TestCompleteTimeoutResumesUploading(t *testing.T) {
	svc := newService(t)
	svc.mergeTimeout = -time.Nanosecond
	body := []byte("data")
	begun, err := svc.Begin("a.bin", shaHex(body), int64(len(body)))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := svc.PutChunk(begun.Session.UploadID, 0, bytes.NewReader(body)); err != nil {
		t.Fatal(err)
	}
	_, err = svc.Complete(begun.Session.UploadID)
	if err == nil {
		t.Fatal("expected timeout")
	}
	session, err := svc.st.LoadSession(begun.Session.UploadID)
	if err != nil {
		t.Fatal(err)
	}
	if session.Status != store.StatusUploading {
		t.Fatalf("status = %s", session.Status)
	}
}

func shaHex(body []byte) string {
	sum := sha256.Sum256(body)
	return hex.EncodeToString(sum[:])
}

func mustPublishedID(t *testing.T, sha string, size int64) string {
	t.Helper()
	id, err := store.FileID(sha, size)
	if err != nil {
		t.Fatal(err)
	}
	return id
}
