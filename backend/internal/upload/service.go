// Package upload reuses one incomplete session per file identity and commits
// chunks only after a per-request temporary file is durably written.
package upload

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/francis-hou/large-file-upload/backend/internal/store"
)

var (
	// ErrBusy means a reset is in progress or this attempt started before the current generation.
	ErrBusy = errors.New("upload: busy")
	// ErrConflict means the chunk index already has different bytes.
	ErrConflict = errors.New("upload: chunk conflict")
	// ErrClosed means the session is not accepting chunks.
	ErrClosed = errors.New("upload: closed")
	// ErrNotFound means the upload id is unknown.
	ErrNotFound = errors.New("upload: not found")
	// ErrInvalid means the identity or chunk bytes cannot be accepted.
	ErrInvalid = errors.New("upload: invalid")
	// ErrIncomplete means some chunk indexes are still missing.
	ErrIncomplete = errors.New("upload: incomplete")
	// ErrVerify means the assembled bytes do not match the session identity.
	ErrVerify = errors.New("upload: verification failed")
)

const defaultMergeTimeout = 5 * time.Minute

// Outcome is the initialization result.
type Outcome string

const (
	OutcomeCreated Outcome = "created"
	OutcomeResumed Outcome = "resumed"
	OutcomeInstant Outcome = "instant"
)

// BeginResult is a new session, an existing incomplete session, or an instant hit.
type BeginResult struct {
	Outcome Outcome
	Session store.Session
}

// Service is the in-process upload coordinator for one store.
type Service struct {
	st           *store.Store
	gate         sync.Mutex
	generation   uint64
	clearing     bool
	active       atomic.Int64
	byIdentity   map[string]string
	locks        map[string]*sync.Mutex
	merges       map[string]*mergeCall
	mergeTimeout time.Duration
	onMerging    func()
	// persist is store.SaveSession unless a test replaces it.
	persist func(store.Session) error
}

type mergeCall struct {
	done chan struct{}
	file store.Published
	err  error
}

// New rebuilds the identity index from committed sessions.
func New(st *store.Store) (*Service, error) {
	s := &Service{
		st:         st,
		byIdentity: make(map[string]string),
		locks:      make(map[string]*sync.Mutex),
		merges:     make(map[string]*mergeCall),
	}
	s.persist = st.SaveSession
	sessions, err := st.ListSessions()
	if err != nil {
		return nil, err
	}
	for _, session := range sessions {
		s.byIdentity[identityKey(session.SHA256, session.Size)] = session.UploadID
		s.locks[session.UploadID] = &sync.Mutex{}
	}
	return s, nil
}

// BeginClear starts a reset generation. Requests that already passed this
// gate must drop their temporary files instead of committing.
func (s *Service) BeginClear() error {
	s.gate.Lock()
	defer s.gate.Unlock()
	if s.clearing || s.active.Load() > 0 {
		return ErrBusy
	}
	s.clearing = true
	s.generation++
	s.byIdentity = make(map[string]string)
	s.locks = make(map[string]*sync.Mutex)
	return nil
}

// EndClear allows new sessions after the caller has removed stored data.
func (s *Service) EndClear() {
	s.gate.Lock()
	s.clearing = false
	s.gate.Unlock()
}

// Begin finds or creates the single incomplete session for this identity.
func (s *Service) Begin(fileName, sha string, size int64) (BeginResult, error) {
	fileName, err := cleanFileName(fileName)
	if err != nil {
		return BeginResult{}, err
	}
	fileID, err := store.FileID(sha, size)
	if err != nil {
		return BeginResult{}, ErrInvalid
	}
	s.gate.Lock()
	defer s.gate.Unlock()
	if s.clearing {
		return BeginResult{}, ErrBusy
	}
	if published, err := s.st.LoadPublished(fileID); err == nil && published.Size == size && published.SHA256 == sha {
		return BeginResult{Outcome: OutcomeInstant, Session: store.Session{
			FileName:  published.FileName,
			Size:      published.Size,
			SHA256:    published.SHA256,
			ChunkSize: store.ChunkSize,
			Status:    store.StatusCompleted,
			FileID:    published.ID,
			Received:  []int{},
		}}, nil
	}
	if uploadID, ok := s.byIdentity[identityKey(sha, size)]; ok {
		session, err := s.st.LoadSession(uploadID)
		if err != nil && !errors.Is(err, store.ErrNotFound) {
			return BeginResult{}, err
		}
		if err == nil {
			switch session.Status {
			case store.StatusMerging, store.StatusUploading:
				if session.FileName != fileName {
					session.FileName = fileName
					session.UpdatedAt = time.Now().UTC()
					if err := s.persist(session); err != nil {
						return BeginResult{}, err
					}
				}
				return BeginResult{Outcome: OutcomeResumed, Session: session}, nil
			case store.StatusFailed:
				if err := s.dropSession(uploadID, sha, size); err != nil {
					return BeginResult{}, err
				}
			case store.StatusCompleted:
				// The published file was not valid above, so this record cannot be reused.
				if err := s.dropSession(uploadID, sha, size); err != nil {
					return BeginResult{}, err
				}
			default:
				return BeginResult{}, fmt.Errorf("%w: status", ErrInvalid)
			}
		}
	}
	uploadID, err := newHex(16)
	if err != nil {
		return BeginResult{}, err
	}
	session := store.Session{
		UploadID:  uploadID,
		FileName:  fileName,
		Size:      size,
		SHA256:    sha,
		ChunkSize: store.ChunkSize,
		Received:  []int{},
		Status:    store.StatusUploading,
		UpdatedAt: time.Now().UTC(),
	}
	if err := s.persist(session); err != nil {
		return BeginResult{}, err
	}
	s.byIdentity[identityKey(sha, size)] = uploadID
	s.locks[uploadID] = &sync.Mutex{}
	return BeginResult{Outcome: OutcomeCreated, Session: session}, nil
}

// PutChunk writes this attempt to its own partial file, then commits under the gate and session lock.
func (s *Service) PutChunk(uploadID string, index int, r io.Reader) (duplicate bool, err error) {
	s.gate.Lock()
	if s.clearing {
		s.gate.Unlock()
		return false, ErrBusy
	}
	snap := s.generation
	if _, ok := s.locks[uploadID]; !ok {
		s.gate.Unlock()
		return false, ErrNotFound
	}
	s.gate.Unlock()

	session, err := s.st.LoadSession(uploadID)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return false, ErrNotFound
		}
		return false, err
	}
	want, err := store.ExpectedChunkLength(session.Size, index)
	if err != nil {
		return false, ErrInvalid
	}
	requestID, err := newHex(8)
	if err != nil {
		return false, err
	}
	partial, err := s.st.PartialPath(uploadID, index, requestID)
	if err != nil {
		return false, err
	}
	if err := writeExclusive(partial, io.LimitReader(r, want+1), want); err != nil {
		os.Remove(partial)
		return false, err
	}

	// Why: the body is already on disk. Count this attempt as active before
	// taking the gate so a clear either waits behind the commit or rejects it.
	s.active.Add(1)
	defer s.active.Add(-1)
	s.gate.Lock()
	defer s.gate.Unlock()
	if s.clearing || s.generation != snap {
		os.Remove(partial)
		return false, ErrBusy
	}
	mu := s.locks[uploadID]
	if mu == nil {
		os.Remove(partial)
		return false, ErrNotFound
	}
	mu.Lock()
	defer mu.Unlock()

	session, err = s.st.LoadSession(uploadID)
	if err != nil {
		os.Remove(partial)
		if errors.Is(err, store.ErrNotFound) {
			return false, ErrNotFound
		}
		return false, err
	}
	if session.Status != store.StatusUploading {
		os.Remove(partial)
		return false, ErrClosed
	}
	final, err := s.st.ChunkPath(uploadID, index)
	if err != nil {
		os.Remove(partial)
		return false, err
	}
	info, statErr := os.Lstat(final)
	if statErr == nil {
		if !info.Mode().IsRegular() {
			os.Remove(partial)
			return false, ErrConflict
		}
		same, err := sameContent(partial, final)
		os.Remove(partial)
		if err != nil {
			return false, err
		}
		if !same {
			return false, ErrConflict
		}
		if contains(session.Received, index) {
			return true, nil
		}
		session.Received = append(session.Received, index)
		session.UpdatedAt = time.Now().UTC()
		if err := s.persist(session); err != nil {
			return false, err
		}
		return true, nil
	}
	if !os.IsNotExist(statErr) {
		os.Remove(partial)
		return false, statErr
	}
	if err := os.Rename(partial, final); err != nil {
		os.Remove(partial)
		return false, err
	}
	session.Received = append(session.Received, index)
	session.UpdatedAt = time.Now().UTC()
	if err := s.persist(session); err != nil {
		// Why: the chunk file is not confirmed until metadata is replaced.
		// Leaving it would let a restart delete it anyway, and a retry must upload again.
		os.Remove(final)
		return false, err
	}
	return false, nil
}

func (s *Service) dropSession(uploadID, sha string, size int64) error {
	if err := s.st.DeleteSession(uploadID); err != nil {
		return err
	}
	delete(s.byIdentity, identityKey(sha, size))
	delete(s.locks, uploadID)
	return nil
}

func writeExclusive(path string, r io.Reader, want int64) error {
	file, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	defer file.Close()
	n, err := io.Copy(file, r)
	if err != nil {
		return err
	}
	if n != want {
		return fmt.Errorf("%w: chunk length %d", ErrInvalid, n)
	}
	return file.Sync()
}

func sameContent(leftPath, rightPath string) (bool, error) {
	left, err := os.Open(leftPath)
	if err != nil {
		return false, err
	}
	defer left.Close()
	right, err := os.Open(rightPath)
	if err != nil {
		return false, err
	}
	defer right.Close()
	bufA := make([]byte, 32*1024)
	bufB := make([]byte, 32*1024)
	for {
		nA, errA := io.ReadFull(left, bufA)
		nB, errB := io.ReadFull(right, bufB)
		if nA != nB || string(bufA[:nA]) != string(bufB[:nB]) {
			return false, nil
		}
		if errA == io.EOF || errA == io.ErrUnexpectedEOF {
			return errB == io.EOF || errB == io.ErrUnexpectedEOF, nil
		}
		if errA != nil {
			return false, errA
		}
		if errB != nil && errB != io.EOF && errB != io.ErrUnexpectedEOF {
			return false, errB
		}
	}
}

func contains(indexes []int, want int) bool {
	for _, index := range indexes {
		if index == want {
			return true
		}
	}
	return false
}

func identityKey(sha string, size int64) string {
	return sha + ":" + strconv.FormatInt(size, 10)
}

func cleanFileName(name string) (string, error) {
	base := path.Base(name)
	if base == "." || base == ".." || base == "" || len(base) > 255 {
		return "", fmt.Errorf("%w: file name", ErrInvalid)
	}
	return base, nil
}

func newHex(n int) (string, error) {
	buf := make([]byte, n)
	if _, err := rand.Read(buf); err != nil {
		return "", err
	}
	return hex.EncodeToString(buf), nil
}
