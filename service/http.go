package service

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"
)

type Event struct {
	Sequence uint64          `json:"sequence"`
	At       time.Time       `json:"at"`
	Request  Request         `json:"request"`
	Response Response        `json:"response"`
	Raw      json.RawMessage `json:"raw,omitempty"`
}

type EventLog struct {
	mu     sync.RWMutex
	next   uint64
	max    int
	events []Event
}

func NewEventLog(max int) *EventLog {
	if max <= 0 {
		max = 1024
	}
	return &EventLog{max: max, next: 1}
}
func (l *EventLog) Append(q Request, r Response) Event {
	l.mu.Lock()
	defer l.mu.Unlock()
	e := Event{Sequence: l.next, At: time.Now().UTC(), Request: q, Response: r}
	l.next++
	l.events = append(l.events, e)
	if len(l.events) > l.max {
		copy(l.events, l.events[len(l.events)-l.max:])
		l.events = l.events[:l.max]
	}
	return e
}
func (l *EventLog) Since(sequence uint64, limit int) []Event {
	l.mu.RLock()
	defer l.mu.RUnlock()
	if limit <= 0 || limit > l.max {
		limit = l.max
	}
	out := []Event{}
	for _, e := range l.events {
		if e.Sequence > sequence {
			out = append(out, e)
			if len(out) == limit {
				break
			}
		}
	}
	return out
}
func (l *EventLog) Bounds() (uint64, uint64) {
	l.mu.RLock()
	defer l.mu.RUnlock()
	if len(l.events) == 0 {
		return l.next, l.next - 1
	}
	return l.events[0].Sequence, l.events[len(l.events)-1].Sequence
}

type HTTPServer struct {
	Router  *Router
	Events  *EventLog
	MaxBody int64
}

func NewHTTPServer(router *Router) *HTTPServer {
	if router == nil {
		router = NewRouter()
	}
	return &HTTPServer{Router: router, Events: NewEventLog(2048), MaxBody: 8 << 20}
}
func (s *HTTPServer) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/operations", s.operation)
	mux.HandleFunc("POST /v1/operations:stream", s.stream)
	mux.HandleFunc("GET /v1/events", s.events)
	mux.HandleFunc("GET /healthz", s.health)
	return withJSON(mux)
}

func (s *HTTPServer) operation(w http.ResponseWriter, r *http.Request) {
	r.Body = http.MaxBytesReader(w, r.Body, s.MaxBody)
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	var q Request
	if err := dec.Decode(&q); err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	if err := ensureEOF(dec); err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	resp := s.Router.Handle(q)
	s.Events.Append(q, resp)
	status := http.StatusOK
	if !resp.OK {
		status = http.StatusConflict
	}
	writeJSON(w, status, resp)
}
func (s *HTTPServer) stream(w http.ResponseWriter, r *http.Request) {
	r.Body = http.MaxBytesReader(w, r.Body, s.MaxBody)
	scanner := bufio.NewScanner(r.Body)
	scanner.Buffer(make([]byte, 64*1024), int(s.MaxBody))
	enc := json.NewEncoder(w)
	w.WriteHeader(http.StatusOK)
	flusher, _ := w.(http.Flusher)
	line := 0
	for scanner.Scan() {
		line++
		if len(strings.TrimSpace(scanner.Text())) == 0 {
			continue
		}
		var q Request
		if err := json.Unmarshal(scanner.Bytes(), &q); err != nil {
			_ = enc.Encode(Response{Op: "decode", OK: false, Error: fmt.Sprintf("line %d: %v", line, err)})
			if flusher != nil {
				flusher.Flush()
			}
			continue
		}
		resp := s.Router.Handle(q)
		s.Events.Append(q, resp)
		_ = enc.Encode(resp)
		if flusher != nil {
			flusher.Flush()
		}
	}
	if err := scanner.Err(); err != nil {
		_ = enc.Encode(Response{Op: "stream", OK: false, Error: err.Error()})
	}
}
func (s *HTTPServer) events(w http.ResponseWriter, r *http.Request) {
	after, err := parseUint(r.URL.Query().Get("after"))
	if err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	limit := 100
	if raw := r.URL.Query().Get("limit"); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < 1 || n > 1000 {
			writeError(w, http.StatusBadRequest, fmt.Errorf("limit must be between 1 and 1000"))
			return
		}
		limit = n
	}
	first, last := s.Events.Bounds()
	writeJSON(w, http.StatusOK, map[string]any{"first": first, "last": last, "events": s.Events.Since(after, limit)})
}
func (s *HTTPServer) health(w http.ResponseWriter, r *http.Request) {
	service := s.Router.Service()
	if service == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{"status": "not-ready"})
		return
	}
	report := service.Verify("")
	status := http.StatusOK
	if !report.Healthy {
		status = http.StatusServiceUnavailable
	}
	writeJSON(w, status, map[string]any{"status": map[bool]string{true: "healthy", false: "degraded"}[report.Healthy], "generation": report.LedgerGeneration, "issues": report.Counts})
}

func withJSON(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("X-Content-Type-Options", "nosniff")
		next.ServeHTTP(w, r)
	})
}
func ensureEOF(dec *json.Decoder) error {
	var extra any
	if err := dec.Decode(&extra); err == io.EOF {
		return nil
	} else if err != nil {
		return err
	}
	return fmt.Errorf("request contains more than one JSON value")
}
func parseUint(raw string) (uint64, error) {
	if raw == "" {
		return 0, nil
	}
	v, err := strconv.ParseUint(raw, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("invalid after sequence %q", raw)
	}
	return v, nil
}
func writeError(w http.ResponseWriter, status int, err error) {
	writeJSON(w, status, map[string]any{"ok": false, "error": err.Error()})
}
func writeJSON(w http.ResponseWriter, status int, v any) {
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
