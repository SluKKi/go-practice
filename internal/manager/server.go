package manager

import (
	"bufio"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
)

type Server struct {
	store     *OffsetStore
	topicsDir string
	mux       *http.ServeMux
}

func NewServer(store *OffsetStore, storageDir string) *Server {
	s := &Server{
		store:     store,
		topicsDir: filepath.Join(storageDir, "topics"),
		mux:       http.NewServeMux(),
	}
	s.routes()
	return s
}

func (s *Server) routes() {
	s.mux.HandleFunc("GET /health", s.handleHealth)
	s.mux.HandleFunc("POST /offset/get", s.handleOffsetGet)
	s.mux.HandleFunc("POST /offset/commit", s.handleOffsetCommit)
	s.mux.HandleFunc("GET /status", s.handleStatus)
}

func (s *Server) Handler() http.Handler {
	return s.mux
}

func (s *Server) handleHealth(w http.ResponseWriter, _ *http.Request) {
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("ok"))
}

type offsetGetRequest struct {
	Topic string `json:"topic"`
	Group string `json:"group"`
}

type offsetGetResponse struct {
	Topic     string `json:"topic"`
	Group     string `json:"group"`
	Offset    int    `json:"offset"`
	Committed int    `json:"committed"`
}

func (s *Server) handleOffsetGet(w http.ResponseWriter, r *http.Request) {
	var req offsetGetRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "invalid json body", http.StatusBadRequest)
		return
	}
	if req.Topic == "" || req.Group == "" {
		http.Error(w, "topic and group are required", http.StatusBadRequest)
		return
	}

	offset, err := s.store.GetOffset(req.Topic, req.Group)
	if err != nil {
		http.Error(w, fmt.Sprintf("failed to get offset: %v", err), http.StatusInternalServerError)
		return
	}

	resp := offsetGetResponse{
		Topic:     req.Topic,
		Group:     req.Group,
		Offset:    offset,
		Committed: s.store.GetCommitted(req.Topic, req.Group),
	}

	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(resp); err != nil {
		http.Error(w, "failed to encode response", http.StatusInternalServerError)
	}
}

type offsetCommitRequest struct {
	Topic  string `json:"topic"`
	Group  string `json:"group"`
	Offset int    `json:"offset"`
}

type offsetCommitResponse struct {
	Topic     string `json:"topic"`
	Group     string `json:"group"`
	Offset    int    `json:"offset"`
	Committed int    `json:"committed"`
}

func (s *Server) handleOffsetCommit(w http.ResponseWriter, r *http.Request) {
	var req offsetCommitRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "invalid json body", http.StatusBadRequest)
		return
	}
	if req.Topic == "" || req.Group == "" {
		http.Error(w, "topic and group are required", http.StatusBadRequest)
		return
	}
	if req.Offset < 0 {
		http.Error(w, "offset must be non-negative", http.StatusBadRequest)
		return
	}

	if err := s.store.CommitOffset(req.Topic, req.Group, req.Offset); err != nil {
		http.Error(w, fmt.Sprintf("failed to commit offset: %v", err), http.StatusInternalServerError)
		return
	}

	resp := offsetCommitResponse{
		Topic:     req.Topic,
		Group:     req.Group,
		Offset:    req.Offset,
		Committed: s.store.GetCommitted(req.Topic, req.Group),
	}

	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(resp); err != nil {
		http.Error(w, "failed to encode response", http.StatusInternalServerError)
	}
}

type topicStatus struct {
	Topic        string        `json:"topic"`
	MessageCount int           `json:"message_count"`
	Groups       []groupStatus `json:"groups"`
}

type groupStatus struct {
	Group     string `json:"group"`
	Committed int    `json:"committed"`
	Cursor    int    `json:"cursor"`
	Lag       int    `json:"lag"`
}

type statusResponse struct {
	Topics []topicStatus `json:"topics"`
}

func (s *Server) handleStatus(w http.ResponseWriter, _ *http.Request) {
	offsets := s.store.Snapshot()
	topicCounts, err := s.countTopicMessages()
	if err != nil {
		http.Error(w, fmt.Sprintf("failed to read topics: %v", err), http.StatusInternalServerError)
		return
	}

	topicSet := make(map[string]struct{})
	for topic := range offsets {
		topicSet[topic] = struct{}{}
	}
	for topic := range topicCounts {
		topicSet[topic] = struct{}{}
	}

	var topics []topicStatus
	for topic := range topicSet {
		count := topicCounts[topic]
		var groups []groupStatus
		for group, off := range offsets[topic] {
			lag := count - off.Committed
			if lag < 0 {
				lag = 0
			}
			groups = append(groups, groupStatus{
				Group:     group,
				Committed: off.Committed,
				Cursor:    off.Cursor,
				Lag:       lag,
			})
		}
		topics = append(topics, topicStatus{
			Topic:        topic,
			MessageCount: count,
			Groups:       groups,
		})
	}

	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(statusResponse{Topics: topics}); err != nil {
		http.Error(w, "failed to encode response", http.StatusInternalServerError)
	}
}

func (s *Server) countTopicMessages() (map[string]int, error) {
	result := make(map[string]int)

	entries, err := os.ReadDir(s.topicsDir)
	if err != nil {
		if os.IsNotExist(err) {
			return result, nil
		}
		return nil, err
	}

	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".log") {
			continue
		}
		topic := strings.TrimSuffix(entry.Name(), ".log")
		count, err := countLines(filepath.Join(s.topicsDir, entry.Name()))
		if err != nil {
			return nil, err
		}
		result[topic] = count
	}
	return result, nil
}

func countLines(path string) (int, error) {
	f, err := os.Open(path)
	if err != nil {
		return 0, err
	}
	defer f.Close()

	count := 0
	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		count++
	}
	return count, scanner.Err()
}
