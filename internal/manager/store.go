package manager

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sync"
)

type GroupOffset struct {
	Committed int `json:"committed"`
	Cursor    int `json:"cursor"`
}

type OffsetStore struct {
	filePath string
	mu       sync.RWMutex
	data     map[string]map[string]*GroupOffset
}

func NewOffsetStore(storageDir string) (*OffsetStore, error) {
	if err := os.MkdirAll(storageDir, 0o755); err != nil {
		return nil, fmt.Errorf("create storage dir: %w", err)
	}

	store := &OffsetStore{
		filePath: filepath.Join(storageDir, "offsets.json"),
		data:     make(map[string]map[string]*GroupOffset),
	}
	if err := store.load(); err != nil {
		return nil, err
	}
	return store, nil
}

func (s *OffsetStore) load() error {
	s.mu.Lock()
	defer s.mu.Unlock()

	raw, err := os.ReadFile(s.filePath)
	if err != nil {
		if os.IsNotExist(err) {
			s.data = make(map[string]map[string]*GroupOffset)
			return s.persistLocked()
		}
		return fmt.Errorf("read offsets file: %w", err)
	}

	if len(raw) == 0 {
		s.data = make(map[string]map[string]*GroupOffset)
		return nil
	}

	if err := json.Unmarshal(raw, &s.data); err != nil {
		return fmt.Errorf("parse offsets file: %w", err)
	}
	return nil
}

func (s *OffsetStore) persistLocked() error {
	raw, err := json.MarshalIndent(s.data, "", "  ")
	if err != nil {
		return fmt.Errorf("marshal offsets: %w", err)
	}

	tmp := s.filePath + ".tmp"
	if err := os.WriteFile(tmp, raw, 0o644); err != nil {
		return fmt.Errorf("write temp offsets: %w", err)
	}
	if err := os.Rename(tmp, s.filePath); err != nil {
		return fmt.Errorf("rename offsets file: %w", err)
	}
	return nil
}

func (s *OffsetStore) ensureGroup(topic, group string) *GroupOffset {
	if _, ok := s.data[topic]; !ok {
		s.data[topic] = make(map[string]*GroupOffset)
	}
	if _, ok := s.data[topic][group]; !ok {
		s.data[topic][group] = &GroupOffset{Committed: 0, Cursor: 0}
	}
	return s.data[topic][group]
}

func (s *OffsetStore) GetOffset(topic, group string) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	g := s.ensureGroup(topic, group)
	offset := g.Cursor
	g.Cursor++

	if err := s.persistLocked(); err != nil {
		return 0, err
	}
	return offset, nil
}

func (s *OffsetStore) CommitOffset(topic, group string, offset int) error {
	if offset < 0 {
		return fmt.Errorf("offset must be non-negative")
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	g := s.ensureGroup(topic, group)
	if offset > g.Committed {
		g.Committed = offset
	}
	return s.persistLocked()
}

func (s *OffsetStore) Snapshot() map[string]map[string]GroupOffset {
	s.mu.RLock()
	defer s.mu.RUnlock()

	out := make(map[string]map[string]GroupOffset, len(s.data))
	for topic, groups := range s.data {
		out[topic] = make(map[string]GroupOffset, len(groups))
		for group, off := range groups {
			out[topic][group] = GroupOffset{
				Committed: off.Committed,
				Cursor:    off.Cursor,
			}
		}
	}
	return out
}

func (s *OffsetStore) GetCommitted(topic, group string) int {
	s.mu.RLock()
	defer s.mu.RUnlock()

	if groups, ok := s.data[topic]; ok {
		if g, ok := groups[group]; ok {
			return g.Committed
		}
	}
	return 0
}
