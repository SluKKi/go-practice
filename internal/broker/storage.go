package broker

import (
	"bufio"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
)

type Storage struct {
	baseDir string
	mu      sync.RWMutex
	files   map[string]*os.File
}

func NewStorage(baseDir string) (*Storage, error) {
	topicsDir := filepath.Join(baseDir, "topics")
	if err := os.MkdirAll(topicsDir, 0o755); err != nil {
		return nil, fmt.Errorf("create topics dir: %w", err)
	}
	return &Storage{
		baseDir: topicsDir,
		files:   make(map[string]*os.File),
	}, nil
}

func (s *Storage) topicPath(topic string) string {
	safe := strings.Map(func(r rune) rune {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_' {
			return r
		}
		return '_'
	}, topic)
	return filepath.Join(s.baseDir, safe+".log")
}

func (s *Storage) getFile(topic string) (*os.File, error) {
	if f, ok := s.files[topic]; ok {
		return f, nil
	}
	path := s.topicPath(topic)
	f, err := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return nil, fmt.Errorf("open topic log: %w", err)
	}
	s.files[topic] = f
	return f, nil
}

func (s *Storage) Append(topic, message string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	f, err := s.getFile(topic)
	if err != nil {
		return err
	}

	line := strings.ReplaceAll(message, "\n", "\\n")
	if _, err := fmt.Fprintf(f, "%s\n", line); err != nil {
		return fmt.Errorf("append message: %w", err)
	}
	if err := f.Sync(); err != nil {
		return fmt.Errorf("sync topic log: %w", err)
	}
	return nil
}

func (s *Storage) Consume(topic string, offset, limit int) ([]string, error) {
	if offset < 0 {
		offset = 0
	}
	if limit <= 0 {
		limit = 1
	}

	s.mu.RLock()
	defer s.mu.RUnlock()

	path := s.topicPath(topic)
	f, err := os.Open(path)
	if err != nil {
		if os.IsNotExist(err) {
			return []string{}, nil
		}
		return nil, fmt.Errorf("open topic log: %w", err)
	}
	defer f.Close()

	scanner := bufio.NewScanner(f)
	scanner.Buffer(make([]byte, 0, 64*1024), 1024*1024)

	var messages []string
	lineNum := 0
	for scanner.Scan() {
		if lineNum >= offset {
			raw := scanner.Text()
			messages = append(messages, strings.ReplaceAll(raw, "\\n", "\n"))
			if len(messages) >= limit {
				break
			}
		}
		lineNum++
	}
	if err := scanner.Err(); err != nil {
		return nil, fmt.Errorf("read topic log: %w", err)
	}
	return messages, nil
}

func (s *Storage) MessageCount(topic string) (int, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	path := s.topicPath(topic)
	f, err := os.Open(path)
	if err != nil {
		if os.IsNotExist(err) {
			return 0, nil
		}
		return 0, fmt.Errorf("open topic log: %w", err)
	}
	defer f.Close()

	count := 0
	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		count++
	}
	if err := scanner.Err(); err != nil {
		return 0, fmt.Errorf("count messages: %w", err)
	}
	return count, nil
}

func (s *Storage) ListTopics() ([]string, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	entries, err := os.ReadDir(s.baseDir)
	if err != nil {
		if os.IsNotExist(err) {
			return []string{}, nil
		}
		return nil, fmt.Errorf("read topics dir: %w", err)
	}

	var topics []string
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".log") {
			continue
		}
		name := strings.TrimSuffix(e.Name(), ".log")
		topics = append(topics, name)
	}
	return topics, nil
}

func (s *Storage) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()

	var firstErr error
	for topic, f := range s.files {
		if err := f.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
		delete(s.files, topic)
	}
	return firstErr
}
