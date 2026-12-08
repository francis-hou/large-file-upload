package store

import (
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"
)

// Recover applies the startup rules before the process accepts uploads.
// Committed meta.json is the only source of confirmed chunks. Formal chunk
// files that are absent from that metadata are deleted, and metadata entries
// whose files are missing or the wrong length are removed.
func (s *Store) Recover() error {
	if err := s.quarantinePublished(); err != nil {
		return err
	}
	entries, err := os.ReadDir(filepath.Join(s.root, "sessions"))
	if err != nil {
		return fmt.Errorf("store: sessions: %w", err)
	}
	for _, entry := range entries {
		if !entry.IsDir() || checkUploadID(entry.Name()) != nil {
			continue
		}
		if err := s.recoverSession(entry.Name()); err != nil {
			return err
		}
	}
	return nil
}

func (s *Store) recoverSession(uploadID string) error {
	if err := checkUploadID(uploadID); err != nil {
		return err
	}
	dir := filepath.Join(s.root, "sessions", uploadID)
	if err := removePartials(dir); err != nil {
		return err
	}
	metaPath := filepath.Join(dir, "meta.json")
	if _, err := os.Lstat(metaPath); err != nil {
		if os.IsNotExist(err) {
			// Why: a session directory without committed metadata never became
			// visible. Deleting it cannot drop a confirmed chunk record.
			return os.RemoveAll(dir)
		}
		return err
	}
	session, err := readJSON[Session](metaPath)
	if err != nil {
		return fmt.Errorf("store: session %s: %w", uploadID, err)
	}
	if session.UploadID != uploadID {
		return fmt.Errorf("%w: session %s id", ErrInvalid, uploadID)
	}
	changed, err := s.reconcileChunks(&session)
	if err != nil {
		return err
	}
	switch session.Status {
	case StatusMerging:
		if s.publishedMatches(session) {
			session.Status = StatusCompleted
			id, err := FileID(session.SHA256, session.Size)
			if err != nil {
				return err
			}
			session.FileID = id
			session.Received = []int{}
			if err := s.writeSession(session); err != nil {
				return err
			}
			return os.RemoveAll(filepath.Join(dir, "chunks"))
		}
		// Why: a crash or IO failure during merge must not stick on merging.
		// The committed chunks remain so the upload can continue.
		if err := os.Remove(filepath.Join(dir, "assembly")); err != nil && !os.IsNotExist(err) {
			return fmt.Errorf("store: remove assembly: %w", err)
		}
		session.Status = StatusUploading
		changed = true
	case StatusCompleted:
		if len(session.Received) != 0 {
			session.Received = []int{}
			changed = true
		}
		if err := os.RemoveAll(filepath.Join(dir, "chunks")); err != nil {
			return err
		}
	}
	if changed {
		if err := s.writeSession(session); err != nil {
			return err
		}
	}
	return nil
}

func (s *Store) reconcileChunks(session *Session) (bool, error) {
	dir := filepath.Join(s.root, "sessions", session.UploadID, "chunks")
	kept := make(map[int]struct{})
	changed := false
	for _, index := range session.Received {
		want, err := ExpectedChunkLength(session.Size, index)
		if err != nil {
			changed = true
			continue
		}
		info, err := os.Lstat(filepath.Join(dir, strconv.Itoa(index)))
		if err != nil || !info.Mode().IsRegular() || info.Size() != want {
			changed = true
			continue
		}
		kept[index] = struct{}{}
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		if os.IsNotExist(err) {
			if len(session.Received) > 0 {
				session.Received = []int{}
				return true, nil
			}
			return changed, nil
		}
		return false, err
	}
	for _, entry := range entries {
		name := entry.Name()
		if strings.HasSuffix(name, ".partial") {
			continue
		}
		index, ok := parseChunkName(name)
		if _, keep := kept[index]; !ok || !keep {
			// Why: a renamed chunk whose metadata update did not commit is not
			// confirmed. Startup must not adopt it into meta.json.
			if err := os.Remove(filepath.Join(dir, name)); err != nil && !os.IsNotExist(err) {
				return false, err
			}
		}
	}
	next := make([]int, 0, len(kept))
	for index := range kept {
		next = append(next, index)
	}
	sort.Ints(next)
	if len(next) != len(session.Received) {
		changed = true
	}
	session.Received = next
	return changed, nil
}

func (s *Store) publishedMatches(session Session) bool {
	id, err := FileID(session.SHA256, session.Size)
	if err != nil {
		return false
	}
	meta, err := s.LoadPublished(id)
	if err != nil {
		return false
	}
	return meta.SHA256 == session.SHA256 && meta.Size == session.Size
}

func (s *Store) quarantinePublished() error {
	dir := filepath.Join(s.root, "published")
	entries, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	jsonSeen := make(map[string]struct{})
	for _, entry := range entries {
		name := entry.Name()
		if name == "invalid" || entry.IsDir() || !strings.HasSuffix(name, ".json") {
			continue
		}
		fileID := strings.TrimSuffix(name, ".json")
		jsonSeen[fileID] = struct{}{}
		meta, err := readJSON[Published](filepath.Join(dir, name))
		if err != nil {
			if err := s.moveInvalid(fileID); err != nil {
				return err
			}
			continue
		}
		info, statErr := os.Lstat(filepath.Join(dir, fileID))
		wantID, idErr := FileID(meta.SHA256, meta.Size)
		if statErr != nil || idErr != nil || !info.Mode().IsRegular() || info.Size() != meta.Size || meta.ID != fileID || wantID != fileID {
			if err := s.moveInvalid(fileID); err != nil {
				return err
			}
		}
	}
	entries, err = os.ReadDir(dir)
	if err != nil {
		return err
	}
	for _, entry := range entries {
		name := entry.Name()
		if name == "invalid" || entry.IsDir() || strings.HasSuffix(name, ".json") || strings.HasPrefix(name, ".") {
			continue
		}
		if _, ok := jsonSeen[name]; ok {
			continue
		}
		if _, err := os.Lstat(filepath.Join(dir, name+".json")); err == nil {
			continue
		}
		// Why: startup is not inside a publish call, so a data file without
		// metadata is not a visible published object and must not be served.
		if err := s.moveInvalid(name); err != nil {
			return err
		}
	}
	return nil
}

func (s *Store) moveInvalid(fileID string) error {
	dest := filepath.Join(s.root, "published", "invalid", fileID+"-"+strconv.FormatInt(time.Now().UnixNano(), 10))
	if err := os.MkdirAll(dest, 0o700); err != nil {
		return err
	}
	for _, name := range []string{fileID, fileID + ".json"} {
		src := filepath.Join(s.root, "published", name)
		if _, err := os.Lstat(src); err != nil {
			if os.IsNotExist(err) {
				continue
			}
			return err
		}
		if err := os.Rename(src, filepath.Join(dest, name)); err != nil {
			return fmt.Errorf("store: quarantine %s: %w", name, err)
		}
	}
	return nil
}

func removePartials(root string) error {
	return filepath.WalkDir(root, func(path string, entry os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() {
			return nil
		}
		if strings.HasSuffix(entry.Name(), ".partial") {
			return os.Remove(path)
		}
		return nil
	})
}

func parseChunkName(name string) (int, bool) {
	if name == "" || (len(name) > 1 && name[0] == '0') {
		return 0, false
	}
	index, err := strconv.Atoi(name)
	if err != nil || index < 0 || strconv.Itoa(index) != name {
		return 0, false
	}
	return index, true
}
