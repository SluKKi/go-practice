package broker

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"
)

type Server struct {
	storage *Storage
	mux     *http.ServeMux
}

func NewServer(storage *Storage) *Server {
	s := &Server{
		storage: storage,
		mux:     http.NewServeMux(),
	}
	s.routes()
	return s
}

func (s *Server) routes() {
	s.mux.HandleFunc("GET /health", s.handleHealth)
	s.mux.HandleFunc("POST /publish", s.handlePublish)
	s.mux.HandleFunc("GET /consume", s.handleConsume)
	s.mux.HandleFunc("POST /ack", s.handleAck)
}

func (s *Server) Handler() http.Handler {
	return s.mux
}

func (s *Server) handleHealth(w http.ResponseWriter, _ *http.Request) {
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("ok"))
}

func (s *Server) handlePublish(w http.ResponseWriter, r *http.Request) {
	topic := r.URL.Query().Get("topic")
	if topic == "" {
		http.Error(w, "topic query parameter is required", http.StatusBadRequest)
		return
	}

	body, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, "failed to read body", http.StatusBadRequest)
		return
	}
	defer r.Body.Close()

	message := string(body)
	if len(body) > 0 {
		var jsonCheck any
		if json.Unmarshal(body, &jsonCheck) == nil {
			message = string(body)
		}
	}

	if err := s.storage.Append(topic, message); err != nil {
		http.Error(w, fmt.Sprintf("failed to publish: %v", err), http.StatusInternalServerError)
		return
	}

	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("ok"))
}

type consumeResponse struct {
	Topic      string   `json:"topic"`
	Offset     int      `json:"offset"`
	Limit      int      `json:"limit"`
	Messages   []string `json:"messages"`
	NextOffset int      `json:"next_offset"`
}

func (s *Server) handleConsume(w http.ResponseWriter, r *http.Request) {
	topic := r.URL.Query().Get("topic")
	if topic == "" {
		http.Error(w, "topic query parameter is required", http.StatusBadRequest)
		return
	}

	offset, err := parseNonNegativeInt(r.URL.Query().Get("offset"), 0)
	if err != nil {
		http.Error(w, "invalid offset", http.StatusBadRequest)
		return
	}

	limit, err := parsePositiveInt(r.URL.Query().Get("limit"), 10)
	if err != nil {
		http.Error(w, "invalid limit", http.StatusBadRequest)
		return
	}

	messages, err := s.storage.Consume(topic, offset, limit)
	if err != nil {
		http.Error(w, fmt.Sprintf("failed to consume: %v", err), http.StatusInternalServerError)
		return
	}

	resp := consumeResponse{
		Topic:      topic,
		Offset:     offset,
		Limit:      limit,
		Messages:   messages,
		NextOffset: offset + len(messages),
	}

	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(resp); err != nil {
		http.Error(w, "failed to encode response", http.StatusInternalServerError)
	}
}

type ackRequest struct {
	Topic  string `json:"topic"`
	Offset int    `json:"offset"`
}

func (s *Server) handleAck(w http.ResponseWriter, r *http.Request) {
	var req ackRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "invalid json body", http.StatusBadRequest)
		return
	}
	if req.Topic == "" {
		http.Error(w, "topic is required", http.StatusBadRequest)
		return
	}
	if req.Offset < 0 {
		http.Error(w, "offset must be non-negative", http.StatusBadRequest)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(map[string]any{
		"acknowledged": true,
		"topic":        req.Topic,
		"offset":       req.Offset,
	})
}

func parseNonNegativeInt(raw string, defaultValue int) (int, error) {
	if raw == "" {
		return defaultValue, nil
	}
	v, err := strconv.Atoi(raw)
	if err != nil || v < 0 {
		return 0, fmt.Errorf("invalid value")
	}
	return v, nil
}

func parsePositiveInt(raw string, defaultValue int) (int, error) {
	if raw == "" {
		return defaultValue, nil
	}
	v, err := strconv.Atoi(raw)
	if err != nil || v <= 0 {
		return 0, fmt.Errorf("invalid value")
	}
	return v, nil
}
