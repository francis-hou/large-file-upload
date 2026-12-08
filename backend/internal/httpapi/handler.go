// Package httpapi exposes the upload contract over HTTP.
package httpapi

import (
	"crypto/rand"
	"encoding/json"
	"errors"
	"io"
	"math/big"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/francis-hou/large-file-upload/backend/internal/store"
	"github.com/francis-hou/large-file-upload/backend/internal/upload"
)

const (
	defaultReserve      int64 = 1 << 30
	defaultGlobalLimit        = 16
	defaultSessionLimit       = 6
	defaultSlowDelay          = 2 * time.Second
	retryAfterSeconds         = 1
)

var shaPattern = regexp.MustCompile(`^[a-f0-9]{64}$`)

// Options configures limits. Zero values use the contract defaults.
type Options struct {
	Root         string
	EnableDebug  bool
	Free         func(path string) (int64, error)
	Reserve      int64
	GlobalLimit  int
	SessionLimit int
	SlowDelay    time.Duration
}

// Handler serves the upload and download routes.
type Handler struct {
	st           *store.Store
	up           *upload.Service
	root         string
	enableDebug  bool
	free         func(string) (int64, error)
	reserve      int64
	global       chan struct{}
	sessionLimit int
	slowDelay    time.Duration
	mu           sync.Mutex
	slots        map[string]chan struct{}
	failureRate  int
	slow         bool
	mux          *http.ServeMux
}

// New registers the contract routes. Debug routes exist only when EnableDebug is set.
func New(st *store.Store, up *upload.Service, opts Options) *Handler {
	h := &Handler{
		st:           st,
		up:           up,
		root:         opts.Root,
		enableDebug:  opts.EnableDebug,
		free:         opts.Free,
		reserve:      opts.Reserve,
		sessionLimit: opts.SessionLimit,
		slowDelay:    opts.SlowDelay,
		slots:        make(map[string]chan struct{}),
	}
	if h.free == nil {
		h.free = freeBytes
	}
	if h.reserve == 0 {
		h.reserve = defaultReserve
	}
	if opts.GlobalLimit <= 0 {
		opts.GlobalLimit = defaultGlobalLimit
	}
	if h.sessionLimit <= 0 {
		h.sessionLimit = defaultSessionLimit
	}
	if h.slowDelay == 0 {
		h.slowDelay = defaultSlowDelay
	}
	h.global = make(chan struct{}, opts.GlobalLimit)
	mux := http.NewServeMux()
	mux.HandleFunc("POST /api/uploads", h.createUpload)
	mux.HandleFunc("GET /api/uploads/{uploadId}", h.getUpload)
	mux.HandleFunc("PUT /api/uploads/{uploadId}/chunks/{index}", h.putChunk)
	mux.HandleFunc("POST /api/uploads/{uploadId}/complete", h.completeUpload)
	mux.HandleFunc("GET /api/files/{fileId}", h.download)
	mux.HandleFunc("HEAD /api/files/{fileId}", h.download)
	if h.enableDebug {
		mux.HandleFunc("GET /api/debug/settings", h.getDebug)
		mux.HandleFunc("PUT /api/debug/settings", h.putDebug)
		mux.HandleFunc("POST /api/debug/reset", h.reset)
	}
	h.mux = mux
	return h
}

// ServeHTTP dispatches a request.
func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	h.mux.ServeHTTP(w, r)
}

func (h *Handler) createUpload(w http.ResponseWriter, r *http.Request) {
	var req struct {
		FileName string `json:"fileName"`
		Size     int64  `json:"size"`
		SHA256   string `json:"sha256"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid_identity", "请求格式不正确")
		return
	}
	if req.Size == 0 {
		writeError(w, http.StatusBadRequest, "empty_file", "不接受空文件")
		return
	}
	if req.Size > store.MaxFileSize {
		writeError(w, http.StatusBadRequest, "file_too_large", "文件超过 5 GiB")
		return
	}
	if !shaPattern.MatchString(req.SHA256) {
		writeError(w, http.StatusBadRequest, "invalid_identity", "SHA-256 必须是 64 位小写十六进制")
		return
	}
	fileID, err := store.FileID(req.SHA256, req.Size)
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid_identity", "文件身份不正确")
		return
	}
	if _, err := h.st.LoadPublished(fileID); err != nil {
		if !h.enoughSpace(req.Size*2 + h.reserve) {
			writeError(w, http.StatusInsufficientStorage, "insufficient_storage", "磁盘可用空间不足")
			return
		}
	}
	result, err := h.up.Begin(req.FileName, req.SHA256, req.Size)
	if err != nil {
		writeUploadError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, initJSON(result))
}

func (h *Handler) getUpload(w http.ResponseWriter, r *http.Request) {
	session, err := h.st.LoadSession(r.PathValue("uploadId"))
	if err != nil {
		writeError(w, http.StatusNotFound, "upload_not_found", "上传会话不存在")
		return
	}
	writeJSON(w, http.StatusOK, statusJSON(session, h.publishedFile(session)))
}

func (h *Handler) putChunk(w http.ResponseWriter, r *http.Request) {
	uploadID := r.PathValue("uploadId")
	index, err := strconv.Atoi(r.PathValue("index"))
	if err != nil || index < 0 {
		writeError(w, http.StatusBadRequest, "invalid_chunk", "分片编号不正确")
		return
	}
	session, err := h.st.LoadSession(uploadID)
	if err != nil {
		writeError(w, http.StatusNotFound, "upload_not_found", "上传会话不存在")
		return
	}
	want, err := store.ExpectedChunkLength(session.Size, index)
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid_chunk", "分片编号或长度不符合布局")
		return
	}
	if r.ContentLength < 0 {
		writeError(w, http.StatusBadRequest, "invalid_chunk", "缺少 Content-Length")
		return
	}
	if r.ContentLength > want {
		writeError(w, http.StatusRequestEntityTooLarge, "body_too_large", "分片长度超出布局")
		return
	}
	if r.ContentLength != want {
		writeError(w, http.StatusBadRequest, "invalid_chunk", "分片长度不符合布局")
		return
	}
	if !h.acquire(uploadID) {
		w.Header().Set("Retry-After", strconv.Itoa(retryAfterSeconds))
		writeError(w, http.StatusTooManyRequests, "too_many_requests", "分片并发已达上限")
		return
	}
	defer h.release(uploadID)
	if !h.enoughSpace(want + h.reserve) {
		writeError(w, http.StatusInsufficientStorage, "insufficient_storage", "磁盘可用空间不足")
		return
	}
	// Why: returning before the body is consumed makes the Vite proxy write into
	// a closed upstream socket (EPIPE) and surface a 502 instead of this 503.
	if r.Header.Get("X-Debug-Fail") == "true" || h.injectFailure() {
		_, _ = io.Copy(io.Discard, io.LimitReader(r.Body, want))
		writeError(w, http.StatusServiceUnavailable, "injected_failure", "调试设置使这次分片失败")
		return
	}
	duplicate, err := h.up.PutChunk(uploadID, index, r.Body)
	if err != nil {
		writeUploadError(w, err)
		return
	}
	if h.slowEnabled() {
		time.Sleep(h.slowDelay)
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"uploadId":  uploadID,
		"index":     index,
		"duplicate": duplicate,
	})
}

func (h *Handler) completeUpload(w http.ResponseWriter, r *http.Request) {
	uploadID := r.PathValue("uploadId")
	session, err := h.st.LoadSession(uploadID)
	if err != nil {
		writeError(w, http.StatusNotFound, "upload_not_found", "上传会话不存在")
		return
	}
	if session.Status != store.StatusCompleted {
		if !h.enoughSpace(session.Size + h.reserve) {
			writeError(w, http.StatusInsufficientStorage, "insufficient_storage", "磁盘可用空间不足")
			return
		}
	}
	published, err := h.up.Complete(uploadID)
	if err != nil {
		writeUploadError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"status": "completed",
		"file":   fileJSON(published),
	})
}

func (h *Handler) download(w http.ResponseWriter, r *http.Request) {
	fileID := r.PathValue("fileId")
	meta, err := h.st.LoadPublished(fileID)
	if err != nil {
		writeError(w, http.StatusNotFound, "file_not_found", "文件不存在或已不可用")
		return
	}
	file, err := os.Open(filepath.Join(h.root, "published", fileID))
	if err != nil {
		writeError(w, http.StatusNotFound, "file_not_found", "文件不存在或已不可用")
		return
	}
	defer file.Close()
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Content-Disposition", contentDisposition(meta.FileName))
	http.ServeContent(w, r, meta.FileName, time.Time{}, file)
}

func (h *Handler) getDebug(w http.ResponseWriter, r *http.Request) {
	h.mu.Lock()
	body := map[string]any{"failureRate": h.failureRate, "slow": h.slow}
	h.mu.Unlock()
	writeJSON(w, http.StatusOK, body)
}

func (h *Handler) putDebug(w http.ResponseWriter, r *http.Request) {
	var req struct {
		FailureRate *int  `json:"failureRate"`
		Slow        *bool `json:"slow"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.FailureRate == nil || req.Slow == nil {
		writeError(w, http.StatusBadRequest, "invalid_debug_setting", "调试设置不正确")
		return
	}
	if *req.FailureRate < 0 || *req.FailureRate > 100 {
		writeError(w, http.StatusBadRequest, "invalid_debug_setting", "失败率必须在 0 到 100 之间")
		return
	}
	h.mu.Lock()
	h.failureRate = *req.FailureRate
	h.slow = *req.Slow
	h.mu.Unlock()
	writeJSON(w, http.StatusOK, map[string]any{"failureRate": *req.FailureRate, "slow": *req.Slow})
}

func (h *Handler) reset(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Confirm bool `json:"confirm"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || !req.Confirm {
		writeError(w, http.StatusBadRequest, "invalid_debug_setting", "清空需要确认")
		return
	}
	if err := h.up.BeginClear(); err != nil {
		writeError(w, http.StatusConflict, "busy", "有上传正在写入或合并，稍后再清空")
		return
	}
	defer h.up.EndClear()
	for _, name := range []string{"sessions", "published"} {
		if err := os.RemoveAll(filepath.Join(h.root, name)); err != nil {
			writeError(w, http.StatusInternalServerError, "internal_error", "服务暂时不能完成这次请求")
			return
		}
	}
	for _, name := range []string{"sessions", "published", filepath.Join("published", "invalid")} {
		if err := os.MkdirAll(filepath.Join(h.root, name), 0o700); err != nil {
			writeError(w, http.StatusInternalServerError, "internal_error", "服务暂时不能完成这次请求")
			return
		}
	}
	h.mu.Lock()
	h.slots = make(map[string]chan struct{})
	h.mu.Unlock()
	writeJSON(w, http.StatusOK, map[string]any{"cleared": true})
}

func (h *Handler) enoughSpace(need int64) bool {
	free, err := h.free(h.root)
	if err != nil {
		return false
	}
	return free >= need
}

func (h *Handler) acquire(uploadID string) bool {
	select {
	case h.global <- struct{}{}:
	default:
		return false
	}
	h.mu.Lock()
	slots := h.slots[uploadID]
	if slots == nil {
		slots = make(chan struct{}, h.sessionLimit)
		h.slots[uploadID] = slots
	}
	h.mu.Unlock()
	select {
	case slots <- struct{}{}:
		return true
	default:
		<-h.global
		return false
	}
}

func (h *Handler) release(uploadID string) {
	h.mu.Lock()
	slots := h.slots[uploadID]
	h.mu.Unlock()
	if slots != nil {
		select {
		case <-slots:
		default:
		}
	}
	select {
	case <-h.global:
	default:
	}
}

func (h *Handler) injectFailure() bool {
	h.mu.Lock()
	rate := h.failureRate
	h.mu.Unlock()
	if rate <= 0 {
		return false
	}
	if rate >= 100 {
		return true
	}
	n, err := rand.Int(rand.Reader, big.NewInt(100))
	if err != nil {
		return false
	}
	return int(n.Int64()) < rate
}

func (h *Handler) slowEnabled() bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.slow
}

func (h *Handler) publishedFile(session store.Session) *store.Published {
	if session.Status != store.StatusCompleted || session.FileID == "" {
		return nil
	}
	published, err := h.st.LoadPublished(session.FileID)
	if err != nil {
		return nil
	}
	return &published
}

func initJSON(result upload.BeginResult) any {
	if result.Outcome == upload.OutcomeInstant {
		return map[string]any{
			"result":   "instant",
			"status":   "completed",
			"fileName": result.Session.FileName,
			"size":     result.Session.Size,
			"sha256":   result.Session.SHA256,
			"file": map[string]any{
				"id":       result.Session.FileID,
				"fileName": result.Session.FileName,
				"size":     result.Session.Size,
				"sha256":   result.Session.SHA256,
			},
		}
	}
	received := result.Session.Received
	if received == nil {
		received = []int{}
	}
	return map[string]any{
		"result":     string(result.Outcome),
		"status":     string(result.Session.Status),
		"uploadId":   result.Session.UploadID,
		"fileName":   result.Session.FileName,
		"size":       result.Session.Size,
		"sha256":     result.Session.SHA256,
		"chunkSize":  store.ChunkSize,
		"chunkCount": chunkCount(result.Session.Size),
		"received":   received,
	}
}

func statusJSON(session store.Session, published *store.Published) map[string]any {
	received := session.Received
	if received == nil {
		received = []int{}
	}
	body := map[string]any{
		"uploadId":   session.UploadID,
		"status":     string(session.Status),
		"fileName":   session.FileName,
		"size":       session.Size,
		"sha256":     session.SHA256,
		"chunkSize":  store.ChunkSize,
		"chunkCount": chunkCount(session.Size),
		"received":   received,
	}
	if published != nil {
		body["file"] = fileJSON(*published)
	}
	return body
}

func fileJSON(published store.Published) map[string]any {
	return map[string]any{
		"id":       published.ID,
		"fileName": published.FileName,
		"size":     published.Size,
		"sha256":   published.SHA256,
	}
}

func writeUploadError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, upload.ErrBusy):
		writeError(w, http.StatusConflict, "busy", "服务正在清空，当前不能开始上传或合并")
	case errors.Is(err, upload.ErrConflict):
		writeError(w, http.StatusConflict, "chunk_conflict", "该分片已确认了不同内容")
	case errors.Is(err, upload.ErrClosed):
		writeError(w, http.StatusConflict, "upload_closed", "会话不再接收分片")
	case errors.Is(err, upload.ErrIncomplete):
		writeError(w, http.StatusConflict, "incomplete", "仍有分片未确认")
	case errors.Is(err, upload.ErrNotFound):
		writeError(w, http.StatusNotFound, "upload_not_found", "上传会话不存在")
	case errors.Is(err, upload.ErrVerify):
		writeError(w, http.StatusUnprocessableEntity, "verification_failed", "组装结果与文件身份不一致，需要重新上传")
	case errors.Is(err, upload.ErrInvalid):
		writeError(w, http.StatusBadRequest, "invalid_chunk", "分片编号或长度不符合布局")
	default:
		writeError(w, http.StatusInternalServerError, "internal_error", "服务暂时不能完成这次请求")
	}
}

func writeError(w http.ResponseWriter, status int, code, message string) {
	writeJSON(w, status, map[string]any{
		"error": map[string]string{"code": code, "message": message},
	})
}

func writeJSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(body)
}

func contentDisposition(name string) string {
	name = strings.ReplaceAll(name, `"`, "")
	name = strings.ReplaceAll(name, "\n", "")
	name = strings.ReplaceAll(name, "\r", "")
	return `attachment; filename="` + name + `"`
}

func chunkCount(size int64) int {
	if size <= 0 {
		return 0
	}
	return int((size + store.ChunkSize - 1) / store.ChunkSize)
}
