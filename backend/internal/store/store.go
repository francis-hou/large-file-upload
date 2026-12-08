// Package store persists upload sessions and published files on the local disk.
// Metadata becomes visible only by atomic rename, so readers observe either
// the previous JSON file or the new one.
package store

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"
)

const (
	// ChunkSize is the fixed layout from the approved design.
	ChunkSize int64 = 5 * 1024 * 1024
	// MaxFileSize is 5 GiB. Empty files are rejected by the caller.
	MaxFileSize int64 = 5 * 1024 * 1024 * 1024
)

// Status is the session lifecycle stored in meta.json.
type Status string

const (
	StatusUploading Status = "uploading"
	StatusMerging   Status = "merging"
	StatusFailed    Status = "failed"
	StatusCompleted Status = "completed"
)

var (
	// ErrNotFound is returned when a session or published file is absent.
	ErrNotFound = errors.New("store: not found")
	// ErrInvalid is returned when an id or metadata record cannot be used.
	ErrInvalid = errors.New("store: invalid")
)

var (
	uploadIDPattern = regexp.MustCompile(`^[a-f0-9]{32}$`)
	shaPattern      = regexp.MustCompile(`^[a-f0-9]{64}$`)
	requestPattern  = regexp.MustCompile(`^[a-f0-9]{8,32}$`)
)

// Session is the durable upload record. Received lists chunk indexes whose
// files were committed before this metadata file was renamed into place.
type Session struct {
	UploadID  string    `json:"uploadId"`
	FileName  string    `json:"fileName"`
	Size      int64     `json:"size"`
	SHA256    string    `json:"sha256"`
	ChunkSize int64     `json:"chunkSize"`
	Received  []int     `json:"received"`
	Status    Status    `json:"status"`
	UpdatedAt time.Time `json:"updatedAt"`
	FileID    string    `json:"fileId,omitempty"`
}

// Published is the metadata paired with a published file of the same size.
type Published struct {
	ID       string `json:"id"`
	FileName string `json:"fileName"`
	Size     int64  `json:"size"`
	SHA256   string `json:"sha256"`
}

// Store is a single data directory. It does not lock across processes.
type Store struct {
	root string
}

// Open creates the data directories and reconciles them before use.
func Open(root string) (*Store, error) {
	s := &Store{root: root}
	for _, sub := range []string{
		"sessions",
		"published",
		filepath.Join("published", "invalid"),
	} {
		if err := os.MkdirAll(filepath.Join(root, sub), 0o700); err != nil {
			return nil, fmt.Errorf("store: mkdir %s: %w", sub, err)
		}
	}
	if err := s.Recover(); err != nil {
		return nil, err
	}
	return s, nil
}

// FileID is "{sha256}_{size}".
func FileID(sha string, size int64) (string, error) {
	if !shaPattern.MatchString(sha) || size < 1 || size > MaxFileSize {
		return "", fmt.Errorf("%w: file identity", ErrInvalid)
	}
	return sha + "_" + strconv.FormatInt(size, 10), nil
}

// ExpectedChunkLength returns the byte length of index within fileSize.
func ExpectedChunkLength(fileSize int64, index int) (int64, error) {
	if fileSize < 1 || fileSize > MaxFileSize || index < 0 {
		return 0, fmt.Errorf("%w: chunk %d", ErrInvalid, index)
	}
	count := int((fileSize + ChunkSize - 1) / ChunkSize)
	if index >= count {
		return 0, fmt.Errorf("%w: chunk %d", ErrInvalid, index)
	}
	if index == count-1 {
		return fileSize - int64(index)*ChunkSize, nil
	}
	return ChunkSize, nil
}

// ChunkPath is the committed chunk file for index.
func (s *Store) ChunkPath(uploadID string, index int) (string, error) {
	dir, err := s.chunksDir(uploadID)
	if err != nil {
		return "", err
	}
	if index < 0 {
		return "", fmt.Errorf("%w: chunk index", ErrInvalid)
	}
	return filepath.Join(dir, strconv.Itoa(index)), nil
}

// PartialPath is a per-request temporary chunk file. Callers must not share it.
func (s *Store) PartialPath(uploadID string, index int, requestID string) (string, error) {
	if !requestPattern.MatchString(requestID) || index < 0 {
		return "", fmt.Errorf("%w: partial name", ErrInvalid)
	}
	dir, err := s.chunksDir(uploadID)
	if err != nil {
		return "", err
	}
	return filepath.Join(dir, strconv.Itoa(index)+"."+requestID+".partial"), nil
}

// AssemblyPath is the in-progress merged file for a session.
func (s *Store) AssemblyPath(uploadID string) (string, error) {
	dir, err := s.sessionDir(uploadID)
	if err != nil {
		return "", err
	}
	return filepath.Join(dir, "assembly"), nil
}

// SaveSession atomically replaces meta.json. Received chunks must already
// have the expected length, except completed and failed sessions, which do
// not keep chunk bytes.
func (s *Store) SaveSession(session Session) error {
	if err := validateSession(session); err != nil {
		return err
	}
	session.Received = normalizeReceived(session.Received)
	if session.UpdatedAt.IsZero() {
		session.UpdatedAt = time.Now().UTC()
	}
	if session.Status == StatusCompleted {
		id, err := FileID(session.SHA256, session.Size)
		if err != nil {
			return err
		}
		session.FileID = id
		session.Received = []int{}
	}
	if session.Status == StatusUploading || session.Status == StatusMerging {
		for _, index := range session.Received {
			if err := s.chunkCommitted(session, index); err != nil {
				return err
			}
		}
	}
	if err := s.writeSession(session); err != nil {
		return err
	}
	if session.Status == StatusCompleted {
		// Why: a completed record must not leave chunk bytes that a later
		// restart could treat as part of an unfinished upload.
		dir, err := s.chunksDir(session.UploadID)
		if err != nil {
			return err
		}
		if err := os.RemoveAll(dir); err != nil {
			return fmt.Errorf("store: remove chunks: %w", err)
		}
	}
	return nil
}

// ListSessions returns every session that has committed metadata.
func (s *Store) ListSessions() ([]Session, error) {
	entries, err := os.ReadDir(filepath.Join(s.root, "sessions"))
	if err != nil {
		return nil, fmt.Errorf("store: sessions: %w", err)
	}
	out := make([]Session, 0, len(entries))
	for _, entry := range entries {
		if !entry.IsDir() || checkUploadID(entry.Name()) != nil {
			continue
		}
		session, err := s.LoadSession(entry.Name())
		if errors.Is(err, ErrNotFound) {
			continue
		}
		if err != nil {
			return nil, err
		}
		out = append(out, session)
	}
	return out, nil
}

// DeleteSession removes one session directory and does not touch published files.
func (s *Store) DeleteSession(uploadID string) error {
	if err := checkUploadID(uploadID); err != nil {
		return err
	}
	if err := os.RemoveAll(filepath.Join(s.root, "sessions", uploadID)); err != nil {
		return fmt.Errorf("store: delete session: %w", err)
	}
	return nil
}

// LoadSession reads the committed session metadata.
func (s *Store) LoadSession(uploadID string) (Session, error) {
	if err := checkUploadID(uploadID); err != nil {
		return Session{}, err
	}
	session, err := readJSON[Session](s.metaPath(uploadID))
	if err != nil {
		return Session{}, err
	}
	if session.Received == nil {
		session.Received = []int{}
	}
	return session, nil
}

// SavePublished writes the file and then its metadata. The metadata rename is
// what makes the file visible. A metadata failure deletes the file so this
// call does not leave a published object without a record.
func (s *Store) SavePublished(meta Published, r io.Reader) error {
	id, err := FileID(meta.SHA256, meta.Size)
	if err != nil {
		return err
	}
	if meta.ID == "" {
		meta.ID = id
	}
	if meta.ID != id {
		return fmt.Errorf("%w: published id", ErrInvalid)
	}
	dir := filepath.Join(s.root, "published")
	tmp, err := os.CreateTemp(dir, ".file-tmp-*")
	if err != nil {
		return fmt.Errorf("store: published temp: %w", err)
	}
	tmpName := tmp.Name()
	committed := false
	defer func() {
		if !committed {
			tmp.Close()
			os.Remove(tmpName)
		}
	}()
	// Why: LimitReader stops a short declared size from consuming a larger stream.
	n, err := io.Copy(tmp, io.LimitReader(r, meta.Size+1))
	if err != nil {
		return fmt.Errorf("store: published write: %w", err)
	}
	if n != meta.Size {
		return fmt.Errorf("%w: published size %d", ErrInvalid, n)
	}
	if err := tmp.Sync(); err != nil {
		return fmt.Errorf("store: published sync: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("store: published close: %w", err)
	}
	finalPath := filepath.Join(dir, id)
	if err := os.Rename(tmpName, finalPath); err != nil {
		return fmt.Errorf("store: published rename: %w", err)
	}
	committed = true
	body, err := marshal(meta)
	if err != nil {
		os.Remove(finalPath)
		return err
	}
	if err := writeAtomic(finalPath+".json", body); err != nil {
		os.Remove(finalPath)
		return err
	}
	return nil
}

// LoadPublished returns metadata only when the file exists and its length matches.
func (s *Store) LoadPublished(fileID string) (Published, error) {
	meta, err := readJSON[Published](filepath.Join(s.root, "published", fileID+".json"))
	if err != nil {
		return Published{}, err
	}
	info, err := os.Lstat(filepath.Join(s.root, "published", fileID))
	if err != nil {
		if os.IsNotExist(err) {
			return Published{}, ErrNotFound
		}
		return Published{}, err
	}
	if !info.Mode().IsRegular() || info.Size() != meta.Size || meta.ID != fileID {
		return Published{}, fmt.Errorf("%w: published %s", ErrInvalid, fileID)
	}
	return meta, nil
}

func (s *Store) sessionDir(uploadID string) (string, error) {
	if err := checkUploadID(uploadID); err != nil {
		return "", err
	}
	dir := filepath.Join(s.root, "sessions", uploadID)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return "", fmt.Errorf("store: session dir: %w", err)
	}
	return dir, nil
}

func (s *Store) chunksDir(uploadID string) (string, error) {
	sessionDir, err := s.sessionDir(uploadID)
	if err != nil {
		return "", err
	}
	dir := filepath.Join(sessionDir, "chunks")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return "", fmt.Errorf("store: chunks dir: %w", err)
	}
	return dir, nil
}

func (s *Store) metaPath(uploadID string) string {
	return filepath.Join(s.root, "sessions", uploadID, "meta.json")
}

func (s *Store) chunkCommitted(session Session, index int) error {
	want, err := ExpectedChunkLength(session.Size, index)
	if err != nil {
		return err
	}
	path, err := s.ChunkPath(session.UploadID, index)
	if err != nil {
		return err
	}
	info, err := os.Lstat(path)
	if err != nil {
		if os.IsNotExist(err) {
			return fmt.Errorf("%w: missing chunk %d", ErrInvalid, index)
		}
		return err
	}
	if !info.Mode().IsRegular() || info.Size() != want {
		return fmt.Errorf("%w: chunk %d length", ErrInvalid, index)
	}
	return nil
}

func (s *Store) writeSession(session Session) error {
	if session.Received == nil {
		session.Received = []int{}
	}
	body, err := marshal(session)
	if err != nil {
		return err
	}
	dir, err := s.sessionDir(session.UploadID)
	if err != nil {
		return err
	}
	return writeAtomic(filepath.Join(dir, "meta.json"), body)
}

func validateSession(session Session) error {
	if err := checkUploadID(session.UploadID); err != nil {
		return err
	}
	if _, err := FileID(session.SHA256, session.Size); err != nil {
		return err
	}
	if session.ChunkSize != ChunkSize {
		return fmt.Errorf("%w: chunk size", ErrInvalid)
	}
	switch session.Status {
	case StatusUploading, StatusMerging, StatusFailed, StatusCompleted:
	default:
		return fmt.Errorf("%w: status", ErrInvalid)
	}
	if strings.ContainsAny(session.FileName, "/\\") || session.FileName == "" || len(session.FileName) > 255 {
		return fmt.Errorf("%w: file name", ErrInvalid)
	}
	return nil
}

func checkUploadID(uploadID string) error {
	if !uploadIDPattern.MatchString(uploadID) {
		return fmt.Errorf("%w: upload id", ErrInvalid)
	}
	return nil
}

func normalizeReceived(indexes []int) []int {
	if len(indexes) == 0 {
		return []int{}
	}
	seen := make(map[int]struct{}, len(indexes))
	out := make([]int, 0, len(indexes))
	for _, index := range indexes {
		if _, ok := seen[index]; ok {
			continue
		}
		seen[index] = struct{}{}
		out = append(out, index)
	}
	sort.Ints(out)
	return out
}

func writeAtomic(path string, data []byte) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return fmt.Errorf("store: mkdir: %w", err)
	}
	// Why: the temp file lives in the destination directory so rename does not
	// cross filesystems and replaces the visible name in one directory update.
	tmp, err := os.CreateTemp(dir, ".meta-tmp-*")
	if err != nil {
		return fmt.Errorf("store: temp: %w", err)
	}
	tmpName := tmp.Name()
	renamed := false
	defer func() {
		if !renamed {
			tmp.Close()
			os.Remove(tmpName)
		}
	}()
	if _, err := tmp.Write(data); err != nil {
		return fmt.Errorf("store: write: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		return fmt.Errorf("store: sync: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("store: close: %w", err)
	}
	if err := os.Rename(tmpName, path); err != nil {
		return fmt.Errorf("store: rename: %w", err)
	}
	renamed = true
	dirFile, err := os.Open(dir)
	if err != nil {
		return fmt.Errorf("store: open dir: %w", err)
	}
	defer dirFile.Close()
	if err := dirFile.Sync(); err != nil {
		return fmt.Errorf("store: sync dir: %w", err)
	}
	return nil
}

func marshal(value any) ([]byte, error) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(value); err != nil {
		return nil, fmt.Errorf("store: encode: %w", err)
	}
	return buf.Bytes(), nil
}

func readJSON[T any](path string) (T, error) {
	var zero T
	body, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return zero, ErrNotFound
		}
		return zero, err
	}
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.DisallowUnknownFields()
	var value T
	if err := dec.Decode(&value); err != nil {
		return zero, fmt.Errorf("%w: %s: %v", ErrInvalid, filepath.Base(path), err)
	}
	return value, nil
}
