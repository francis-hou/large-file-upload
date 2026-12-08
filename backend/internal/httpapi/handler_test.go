package httpapi

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/francis-hou/large-file-upload/backend/internal/store"
	"github.com/francis-hou/large-file-upload/backend/internal/upload"
)

func TestUploadResumeInstantAndStatus(t *testing.T) {
	h := newHandler(t, Options{})
	body := []byte("data")
	sum := shaHex(body)
	created := h.json(t, http.MethodPost, "/api/uploads", map[string]any{
		"fileName": "dir/a.bin",
		"size":     len(body),
		"sha256":   sum,
	}, http.StatusOK)
	if created["result"] != "created" || created["status"] != "uploading" || created["uploadId"] == "" {
		t.Fatalf("created = %#v", created)
	}
	uploadID := created["uploadId"].(string)
	put := h.raw(t, http.MethodPut, "/api/uploads/"+uploadID+"/chunks/0", body, int64(len(body)), nil, http.StatusOK)
	var chunk map[string]any
	decode(t, put, &chunk)
	if chunk["duplicate"] != false {
		t.Fatalf("chunk = %#v", chunk)
	}
	again := h.raw(t, http.MethodPut, "/api/uploads/"+uploadID+"/chunks/0", body, int64(len(body)), nil, http.StatusOK)
	decode(t, again, &chunk)
	if chunk["duplicate"] != true {
		t.Fatalf("duplicate = %#v", chunk)
	}
	conflict := h.raw(t, http.MethodPut, "/api/uploads/"+uploadID+"/chunks/0", []byte("DAAA"), 4, nil, http.StatusConflict)
	if codeOf(t, conflict) != "chunk_conflict" {
		t.Fatalf("conflict = %s", conflict.Body)
	}

	completed := h.json(t, http.MethodPost, "/api/uploads/"+uploadID+"/complete", nil, http.StatusOK)
	if completed["status"] != "completed" {
		t.Fatalf("complete = %#v", completed)
	}
	status := h.json(t, http.MethodGet, "/api/uploads/"+uploadID, nil, http.StatusOK)
	if status["status"] != "completed" || status["file"] == nil {
		t.Fatalf("status after complete = %#v", status)
	}

	resumed := h.json(t, http.MethodPost, "/api/uploads", map[string]any{
		"fileName": "a.bin",
		"size":     len(body),
		"sha256":   sum,
	}, http.StatusOK)
	if resumed["result"] != "instant" || resumed["uploadId"] != nil {
		t.Fatalf("instant = %#v", resumed)
	}

	mergingBody := []byte("wait")
	mergingSum := shaHex(mergingBody)
	merging := h.json(t, http.MethodPost, "/api/uploads", map[string]any{
		"fileName": "m.bin",
		"size":     len(mergingBody),
		"sha256":   mergingSum,
	}, http.StatusOK)
	mergingID := merging["uploadId"].(string)
	h.raw(t, http.MethodPut, "/api/uploads/"+mergingID+"/chunks/0", mergingBody, int64(len(mergingBody)), nil, http.StatusOK)
	session, err := h.st.LoadSession(mergingID)
	if err != nil {
		t.Fatal(err)
	}
	session.Status = store.StatusMerging
	if err := h.st.SaveSession(session); err != nil {
		t.Fatal(err)
	}
	againMerge := h.json(t, http.MethodPost, "/api/uploads", map[string]any{
		"fileName": "m.bin",
		"size":     len(mergingBody),
		"sha256":   mergingSum,
	}, http.StatusOK)
	if againMerge["result"] != "resumed" || againMerge["status"] != "merging" || againMerge["uploadId"] != mergingID {
		t.Fatalf("merging = %#v", againMerge)
	}
}

func TestRangeDownload(t *testing.T) {
	h := newHandler(t, Options{})
	body := []byte("abcd")
	sum := shaHex(body)
	created := h.json(t, http.MethodPost, "/api/uploads", map[string]any{
		"fileName": "a.bin", "size": len(body), "sha256": sum,
	}, http.StatusOK)
	id := created["uploadId"].(string)
	h.raw(t, http.MethodPut, "/api/uploads/"+id+"/chunks/0", body, int64(len(body)), nil, http.StatusOK)
	h.json(t, http.MethodPost, "/api/uploads/"+id+"/complete", nil, http.StatusOK)
	fileID, _ := store.FileID(sum, int64(len(body)))

	part := httptest.NewRequest(http.MethodGet, "/api/files/"+fileID, nil)
	part.Header.Set("Range", "bytes=0-1")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, part)
	if rec.Code != http.StatusPartialContent {
		t.Fatalf("status = %d body %s", rec.Code, rec.Body)
	}
	if rec.Header().Get("Content-Range") != "bytes 0-1/4" || rec.Body.String() != "ab" {
		t.Fatalf("range = %s %q", rec.Header().Get("Content-Range"), rec.Body.String())
	}

	bad := httptest.NewRequest(http.MethodGet, "/api/files/"+fileID, nil)
	bad.Header.Set("Range", "bytes=10-20")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, bad)
	if rec.Code != http.StatusRequestedRangeNotSatisfiable {
		t.Fatalf("unsatisfiable = %d", rec.Code)
	}
}

func TestBusyRetryAfterAndDisk(t *testing.T) {
	h := newHandler(t, Options{GlobalLimit: 1, Free: func(string) (int64, error) { return 1 << 40, nil }})
	body := []byte("data")
	sum := shaHex(body)
	created := h.json(t, http.MethodPost, "/api/uploads", map[string]any{
		"fileName": "a.bin", "size": len(body), "sha256": sum,
	}, http.StatusOK)
	uploadID := created["uploadId"].(string)

	started := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	go func() {
		req := httptest.NewRequest(http.MethodPut, "/api/uploads/"+uploadID+"/chunks/0", &signalReader{
			body: body,
			onRead: func() {
				once.Do(func() { close(started) })
				<-release
			},
		})
		req.ContentLength = int64(len(body))
		h.ServeHTTP(httptest.NewRecorder(), req)
	}()
	<-started
	limited := httptest.NewRequest(http.MethodPut, "/api/uploads/"+uploadID+"/chunks/0", bytes.NewReader(body))
	limited.ContentLength = int64(len(body))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, limited)
	if rec.Code != http.StatusTooManyRequests || rec.Header().Get("Retry-After") != "1" {
		t.Fatalf("limit = %d retry %q", rec.Code, rec.Header().Get("Retry-After"))
	}

	if err := h.up.BeginClear(); err != nil {
		t.Fatal(err)
	}
	busy := h.json(t, http.MethodPost, "/api/uploads", map[string]any{
		"fileName": "a.bin", "size": len(body), "sha256": sum,
	}, http.StatusConflict)
	if busy["error"].(map[string]any)["code"] != "busy" {
		t.Fatalf("busy = %#v", busy)
	}
	h.up.EndClear()
	close(release)

	low := newHandler(t, Options{Free: func(string) (int64, error) { return 0, nil }})
	denied := low.json(t, http.MethodPost, "/api/uploads", map[string]any{
		"fileName": "a.bin", "size": len(body), "sha256": shaHex(body),
	}, http.StatusInsufficientStorage)
	if denied["error"].(map[string]any)["code"] != "insufficient_storage" {
		t.Fatalf("disk = %#v", denied)
	}
}

func TestDebugResetAndHiddenWhenDisabled(t *testing.T) {
	h := newHandler(t, Options{SlowDelay: time.Millisecond})
	body := []byte("data")
	sum := shaHex(body)
	created := h.json(t, http.MethodPost, "/api/uploads", map[string]any{
		"fileName": "a.bin", "size": len(body), "sha256": sum,
	}, http.StatusOK)
	uploadID := created["uploadId"].(string)
	failed := h.raw(t, http.MethodPut, "/api/uploads/"+uploadID+"/chunks/0", body, int64(len(body)), map[string]string{"X-Debug-Fail": "true"}, http.StatusServiceUnavailable)
	if codeOf(t, failed) != "injected_failure" {
		t.Fatalf("inject = %s", failed.Body)
	}
	h.json(t, http.MethodPut, "/api/debug/settings", map[string]any{"failureRate": 0, "slow": true}, http.StatusOK)
	started := time.Now()
	h.raw(t, http.MethodPut, "/api/uploads/"+uploadID+"/chunks/0", body, int64(len(body)), nil, http.StatusOK)
	if time.Since(started) < time.Millisecond {
		t.Fatal("slow delay was not applied")
	}
	h.json(t, http.MethodPost, "/api/debug/reset", map[string]any{"confirm": false}, http.StatusBadRequest)
	h.json(t, http.MethodPost, "/api/debug/reset", map[string]any{"confirm": true}, http.StatusOK)
	h.json(t, http.MethodGet, "/api/uploads/"+uploadID, nil, http.StatusNotFound)
	free, err := freeBytes(h.root)
	if err != nil || free <= 0 {
		t.Fatalf("statfs = %d %v", free, err)
	}
}

type api struct {
	*Handler
}

func newHandler(t *testing.T, opts Options) *api {
	t.Helper()
	root := t.TempDir()
	st, err := store.Open(root)
	if err != nil {
		t.Fatal(err)
	}
	svc, err := upload.New(st)
	if err != nil {
		t.Fatal(err)
	}
	if opts.Root == "" {
		opts.Root = root
	}
	if opts.Free == nil {
		opts.Free = func(string) (int64, error) { return 1 << 40, nil }
	}
	if !opts.EnableDebug {
		opts.EnableDebug = true
	}
	if opts.SlowDelay == 0 {
		opts.SlowDelay = time.Millisecond
	}
	return &api{New(st, svc, opts)}
}

func (a *api) json(t *testing.T, method, url string, body any, want int) map[string]any {
	t.Helper()
	var reader io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			t.Fatal(err)
		}
		reader = bytes.NewReader(raw)
	}
	req := httptest.NewRequest(method, url, reader)
	rec := httptest.NewRecorder()
	a.ServeHTTP(rec, req)
	if rec.Code != want {
		t.Fatalf("%s %s = %d %s", method, url, rec.Code, rec.Body)
	}
	if rec.Body.Len() == 0 {
		return nil
	}
	var out map[string]any
	decode(t, rec, &out)
	return out
}

func (a *api) raw(t *testing.T, method, url string, body []byte, length int64, headers map[string]string, want int) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(method, url, bytes.NewReader(body))
	req.ContentLength = length
	for key, value := range headers {
		req.Header.Set(key, value)
	}
	rec := httptest.NewRecorder()
	a.ServeHTTP(rec, req)
	if rec.Code != want {
		t.Fatalf("%s %s = %d %s", method, url, rec.Code, rec.Body)
	}
	return rec
}

func decode(t *testing.T, rec *httptest.ResponseRecorder, dest any) {
	t.Helper()
	if err := json.Unmarshal(rec.Body.Bytes(), dest); err != nil {
		t.Fatal(err)
	}
}

func codeOf(t *testing.T, rec *httptest.ResponseRecorder) string {
	t.Helper()
	var body map[string]any
	decode(t, rec, &body)
	return body["error"].(map[string]any)["code"].(string)
}

func shaHex(body []byte) string {
	sum := sha256.Sum256(body)
	return hex.EncodeToString(sum[:])
}

type signalReader struct {
	body   []byte
	onRead func()
	once   sync.Once
	offset int
}

func (s *signalReader) Read(p []byte) (int, error) {
	s.once.Do(s.onRead)
	if s.offset >= len(s.body) {
		return 0, io.EOF
	}
	n := copy(p, s.body[s.offset:])
	s.offset += n
	return n, nil
}

func TestDebugFailDrainsBodyAndDoesNotStoreChunk(t *testing.T) {
	h := newHandler(t, Options{})
	const size = 5 * 1024 * 1024
	body := bytes.Repeat([]byte{7}, size)
	sum := shaHex(body)
	created := h.json(t, http.MethodPost, "/api/uploads", map[string]any{
		"fileName": "five.bin",
		"size":     size,
		"sha256":   sum,
	}, http.StatusOK)
	uploadID := created["uploadId"].(string)
	rec := h.raw(t, http.MethodPut, "/api/uploads/"+uploadID+"/chunks/0", body, int64(size), map[string]string{"X-Debug-Fail": "true"}, http.StatusServiceUnavailable)
	if codeOf(t, rec) != "injected_failure" {
		t.Fatalf("code = %s", codeOf(t, rec))
	}
	status := h.json(t, http.MethodGet, "/api/uploads/"+uploadID, nil, http.StatusOK)
	received, _ := status["received"].([]any)
	if len(received) != 0 {
		t.Fatalf("received = %#v", status["received"])
	}
}

func TestDebugDisabledOption(t *testing.T) {
	root := t.TempDir()
	st, err := store.Open(root)
	if err != nil {
		t.Fatal(err)
	}
	svc, err := upload.New(st)
	if err != nil {
		t.Fatal(err)
	}
	h := New(st, svc, Options{Root: root, EnableDebug: false, Free: func(string) (int64, error) { return 1 << 40, nil }})
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/debug/settings", nil))
	if rec.Code != http.StatusNotFound {
		t.Fatalf("status = %d", rec.Code)
	}
}
