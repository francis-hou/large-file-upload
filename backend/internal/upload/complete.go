package upload

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"

	"github.com/francis-hou/large-file-upload/backend/internal/store"
)

// Complete merges confirmed chunks, checks the SHA-256, and publishes one file.
// Later callers wait for the merge already in progress and receive its result.
func (s *Service) Complete(uploadID string) (store.Published, error) {
	s.gate.Lock()
	if s.clearing {
		s.gate.Unlock()
		return store.Published{}, ErrBusy
	}
	mu := s.locks[uploadID]
	if mu == nil {
		s.gate.Unlock()
		return store.Published{}, ErrNotFound
	}
	s.active.Add(1)
	mu.Lock()

	if call := s.merges[uploadID]; call != nil {
		mu.Unlock()
		s.gate.Unlock()
		s.active.Add(-1)
		<-call.done
		return call.file, call.err
	}
	session, err := s.st.LoadSession(uploadID)
	if err != nil {
		mu.Unlock()
		s.gate.Unlock()
		s.active.Add(-1)
		if errors.Is(err, store.ErrNotFound) {
			return store.Published{}, ErrNotFound
		}
		return store.Published{}, err
	}
	if published, ok := s.existingPublish(session); ok {
		if err := s.finishCompleted(&session, published.ID); err != nil {
			mu.Unlock()
			s.gate.Unlock()
			s.active.Add(-1)
			return store.Published{}, err
		}
		mu.Unlock()
		s.gate.Unlock()
		s.active.Add(-1)
		return published, nil
	}
	if session.Status == store.StatusFailed {
		mu.Unlock()
		s.gate.Unlock()
		s.active.Add(-1)
		return store.Published{}, ErrVerify
	}
	if err := chunksReady(session); err != nil {
		mu.Unlock()
		s.gate.Unlock()
		s.active.Add(-1)
		return store.Published{}, err
	}
	session.Status = store.StatusMerging
	session.UpdatedAt = time.Now().UTC()
	if err := s.persist(session); err != nil {
		mu.Unlock()
		s.gate.Unlock()
		s.active.Add(-1)
		return store.Published{}, err
	}
	call := &mergeCall{done: make(chan struct{})}
	s.merges[uploadID] = call
	mu.Unlock()
	s.gate.Unlock()

	published, mergeErr := s.merge(session)
	s.gate.Lock()
	mu.Lock()
	call.file = published
	call.err = mergeErr
	close(call.done)
	delete(s.merges, uploadID)
	mu.Unlock()
	s.gate.Unlock()
	s.active.Add(-1)
	return published, mergeErr
}

func (s *Service) merge(session store.Session) (store.Published, error) {
	if s.onMerging != nil {
		s.onMerging()
	}
	assembly, err := s.st.AssemblyPath(session.UploadID)
	if err != nil {
		return store.Published{}, err
	}
	sum, err := s.writeAssembly(session, assembly)
	if err != nil {
		os.Remove(assembly)
		if err == ErrVerify {
			return store.Published{}, s.failVerification(session)
		}
		return store.Published{}, s.resumeUploading(session, err)
	}
	if sum != session.SHA256 {
		os.Remove(assembly)
		return store.Published{}, s.failVerification(session)
	}
	file, err := os.Open(assembly)
	if err != nil {
		os.Remove(assembly)
		return store.Published{}, s.resumeUploading(session, err)
	}
	publishErr := s.st.SavePublished(store.Published{
		FileName: session.FileName,
		Size:     session.Size,
		SHA256:   session.SHA256,
	}, file)
	file.Close()
	os.Remove(assembly)
	if publishErr != nil {
		return store.Published{}, s.resumeUploading(session, publishErr)
	}
	id, err := store.FileID(session.SHA256, session.Size)
	if err != nil {
		return store.Published{}, err
	}
	if err := s.finishCompleted(&session, id); err != nil {
		return store.Published{}, err
	}
	published, err := s.st.LoadPublished(id)
	if err != nil {
		return store.Published{}, err
	}
	return published, nil
}

func (s *Service) writeAssembly(session store.Session, assembly string) (string, error) {
	file, err := os.OpenFile(assembly, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
	if err != nil {
		return "", err
	}
	defer file.Close()
	hash := sha256.New()
	writer := io.MultiWriter(file, hash)
	count := chunkCount(session.Size)
	started := time.Now()
	var written int64
	for index := 0; index < count; index++ {
		// Why: a merge that exceeds its limit must roll back to uploading.
		// Checking between chunks avoids a stuck merging status.
		if time.Since(started) > s.mergeLimit() {
			return "", fmt.Errorf("upload: merge timeout")
		}
		path, err := s.st.ChunkPath(session.UploadID, index)
		if err != nil {
			return "", err
		}
		chunk, err := os.Open(path)
		if err != nil {
			return "", err
		}
		n, copyErr := io.Copy(writer, chunk)
		chunk.Close()
		if copyErr != nil {
			return "", copyErr
		}
		written += n
	}
	if written != session.Size {
		return hashHex(hash), ErrVerify
	}
	if err := file.Sync(); err != nil {
		return "", err
	}
	return hashHex(hash), nil
}

func (s *Service) failVerification(session store.Session) error {
	session.Status = store.StatusFailed
	session.Received = []int{}
	session.UpdatedAt = time.Now().UTC()
	if err := s.persist(session); err != nil {
		return err
	}
	if err := removeChunks(s.st, session.UploadID); err != nil {
		return err
	}
	return ErrVerify
}

func (s *Service) resumeUploading(session store.Session, cause error) error {
	session.Status = store.StatusUploading
	session.UpdatedAt = time.Now().UTC()
	if err := s.persist(session); err != nil {
		return err
	}
	return cause
}

func (s *Service) finishCompleted(session *store.Session, fileID string) error {
	session.Status = store.StatusCompleted
	session.FileID = fileID
	session.Received = []int{}
	session.UpdatedAt = time.Now().UTC()
	return s.persist(*session)
}

func (s *Service) existingPublish(session store.Session) (store.Published, bool) {
	id, err := store.FileID(session.SHA256, session.Size)
	if err != nil {
		return store.Published{}, false
	}
	published, err := s.st.LoadPublished(id)
	if err != nil {
		return store.Published{}, false
	}
	if published.SHA256 != session.SHA256 || published.Size != session.Size {
		return store.Published{}, false
	}
	return published, true
}

func (s *Service) mergeLimit() time.Duration {
	if s.mergeTimeout != 0 {
		return s.mergeTimeout
	}
	return defaultMergeTimeout
}

func chunksReady(session store.Session) error {
	count := chunkCount(session.Size)
	if len(session.Received) != count {
		return ErrIncomplete
	}
	for index := 0; index < count; index++ {
		if !contains(session.Received, index) {
			return ErrIncomplete
		}
	}
	return nil
}

func chunkCount(size int64) int {
	return int((size + store.ChunkSize - 1) / store.ChunkSize)
}

func removeChunks(st *store.Store, uploadID string) error {
	chunk, err := st.ChunkPath(uploadID, 0)
	if err != nil {
		return err
	}
	return os.RemoveAll(filepath.Dir(chunk))
}

func hashHex(hash io.Writer) string {
	summer, ok := hash.(interface{ Sum([]byte) []byte })
	if !ok {
		return ""
	}
	return hex.EncodeToString(summer.Sum(nil))
}
