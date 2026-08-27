package middleware

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"strings"
	"time"

	"github.com/seifghazi/claude-code-monitor/internal/model"
	"github.com/seifghazi/claude-code-monitor/internal/redact"
	"github.com/seifghazi/claude-code-monitor/internal/service"
)

// DefaultMaxBodyBytes caps how much of a single request/response body is kept.
const DefaultMaxBodyBytes = 5 << 20 // 5 MiB

// dashboardPaths are served by the proxy itself. Tracing them would fill the
// database with the UI polling its own history.
var dashboardPaths = []string{
	"/",
	"/ui",
	"/health",
	"/favicon.ico",
	"/api/requests",
	"/api/conversations",
}

// Tracer persists a record of every request that flows through the proxy,
// including endpoints the proxy only forwards and never interprets.
type Tracer struct {
	storage      service.StorageService
	logger       *log.Logger
	maxBodyBytes int
	skipPaths    []string
}

func NewTracer(storage service.StorageService, logger *log.Logger, maxBodyBytes int, extraSkipPaths []string) *Tracer {
	if maxBodyBytes <= 0 {
		maxBodyBytes = DefaultMaxBodyBytes
	}

	skipPaths := append([]string{}, dashboardPaths...)
	for _, path := range extraSkipPaths {
		if trimmed := strings.TrimSpace(path); trimmed != "" {
			skipPaths = append(skipPaths, trimmed)
		}
	}

	return &Tracer{
		storage:      storage,
		logger:       logger,
		maxBodyBytes: maxBodyBytes,
		skipPaths:    skipPaths,
	}
}

// Middleware stores the request before it is forwarded (so in-flight calls are
// already visible in the dashboard) and completes the record with the response
// once the handler returns.
func (t *Tracer) Middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if t.shouldSkip(r.URL.Path) {
			next.ServeHTTP(w, r)
			return
		}

		start := time.Now()
		state := &model.TraceState{RequestID: NewRequestID()}
		r = r.WithContext(context.WithValue(r.Context(), model.TraceKey, state))

		bodyBytes := BodyBytes(r)
		requestLog := &model.RequestLog{
			RequestID:   state.RequestID,
			Timestamp:   start.Format(time.RFC3339),
			Method:      r.Method,
			Endpoint:    r.URL.Path,
			Query:       r.URL.RawQuery,
			Headers:     redact.Headers(r.Header),
			Body:        t.decodeBody(bodyBytes),
			Model:       extractModel(bodyBytes),
			UserAgent:   r.Header.Get("User-Agent"),
			ContentType: r.Header.Get("Content-Type"),
		}
		requestLog.OriginalModel = requestLog.Model

		if _, err := t.storage.SaveRequest(requestLog); err != nil {
			t.logger.Printf("❌ Error tracing request %s %s: %v", r.Method, r.URL.Path, err)
		}

		recorder := &recordingWriter{
			ResponseWriter: w,
			state:          state,
			statusCode:     http.StatusOK,
			limit:          t.maxBodyBytes,
		}

		next.ServeHTTP(recorder, r)

		if state.ResponseHandled {
			// The handler stored a richer response record of its own.
			return
		}

		requestLog.Response = t.buildResponseLog(recorder, start)
		if err := t.storage.UpdateRequestWithResponse(requestLog); err != nil {
			t.logger.Printf("❌ Error tracing response for %s %s: %v", r.Method, r.URL.Path, err)
		}
	})
}

func (t *Tracer) shouldSkip(path string) bool {
	for _, skip := range t.skipPaths {
		if path == skip || (skip != "/" && strings.HasPrefix(path, strings.TrimSuffix(skip, "/")+"/")) {
			return true
		}
	}
	return false
}

// decodeBody keeps JSON bodies structured so the UI can render them, and falls
// back to text for anything else.
func (t *Tracer) decodeBody(raw []byte) interface{} {
	if len(raw) == 0 {
		return nil
	}
	if len(raw) > t.maxBodyBytes {
		return truncatedText(raw, t.maxBodyBytes)
	}
	if json.Valid(raw) {
		return json.RawMessage(raw)
	}
	return string(raw)
}

func (t *Tracer) buildResponseLog(recorder *recordingWriter, start time.Time) *model.ResponseLog {
	responseLog := &model.ResponseLog{
		StatusCode:   recorder.statusCode,
		Headers:      redact.Headers(recorder.Header()),
		ResponseTime: time.Since(start).Milliseconds(),
		CompletedAt:  time.Now().Format(time.RFC3339),
	}

	body := recorder.body.Bytes()
	contentType := recorder.Header().Get("Content-Type")

	switch {
	case strings.Contains(contentType, "text/event-stream"):
		responseLog.IsStreaming = true
		responseLog.StreamingChunks = sseChunks(body)
	case recorder.truncated:
		responseLog.BodyText = truncatedText(body, len(body))
	case len(body) == 0:
		// Nothing to store.
	case json.Valid(body):
		responseLog.Body = json.RawMessage(body)
	default:
		responseLog.BodyText = string(body)
	}

	if recorder.truncated && responseLog.IsStreaming {
		responseLog.StreamingChunks = append(responseLog.StreamingChunks, truncationMarker)
	}

	return responseLog
}

const truncationMarker = "…[truncated by proxy tracing]"

func truncatedText(raw []byte, limit int) string {
	if limit > len(raw) {
		limit = len(raw)
	}
	return string(raw[:limit]) + truncationMarker
}

func sseChunks(body []byte) []string {
	var chunks []string
	for _, line := range strings.Split(string(body), "\n") {
		line = strings.TrimRight(line, "\r")
		if strings.HasPrefix(line, "data:") {
			chunks = append(chunks, line)
		}
	}
	return chunks
}

func extractModel(raw []byte) string {
	if len(raw) == 0 || !json.Valid(raw) {
		return ""
	}
	var probe struct {
		Model string `json:"model"`
	}
	if err := json.Unmarshal(raw, &probe); err != nil {
		return ""
	}
	return probe.Model
}

// NewRequestID generates the id used to correlate a trace record.
func NewRequestID() string {
	buf := make([]byte, 8)
	if _, err := rand.Read(buf); err != nil {
		return fmt.Sprintf("%d", time.Now().UnixNano())
	}
	return hex.EncodeToString(buf)
}

// BodyBytes returns the buffered request body stored by the Logging middleware.
func BodyBytes(r *http.Request) []byte {
	if bodyBytes, ok := r.Context().Value(model.BodyBytesKey).([]byte); ok {
		return bodyBytes
	}
	return nil
}

// recordingWriter mirrors the response to the client while keeping a capped
// copy for the trace record.
type recordingWriter struct {
	http.ResponseWriter
	state       *model.TraceState
	statusCode  int
	body        bytes.Buffer
	limit       int
	truncated   bool
	wroteHeader bool
}

func (rw *recordingWriter) WriteHeader(code int) {
	if rw.wroteHeader {
		return
	}
	rw.wroteHeader = true
	rw.statusCode = code
	rw.ResponseWriter.WriteHeader(code)
}

func (rw *recordingWriter) Write(b []byte) (int, error) {
	if !rw.wroteHeader {
		rw.WriteHeader(http.StatusOK)
	}

	// Handlers that persist their own response record opt out of buffering.
	if !rw.state.ResponseHandled && len(b) > 0 {
		if remaining := rw.limit - rw.body.Len(); remaining > 0 {
			if len(b) > remaining {
				rw.body.Write(b[:remaining])
				rw.truncated = true
			} else {
				rw.body.Write(b)
			}
		} else {
			rw.truncated = true
		}
	}

	return rw.ResponseWriter.Write(b)
}

func (rw *recordingWriter) Flush() {
	if flusher, ok := rw.ResponseWriter.(http.Flusher); ok {
		flusher.Flush()
	}
}

// Unwrap exposes the underlying writer to http.ResponseController.
func (rw *recordingWriter) Unwrap() http.ResponseWriter {
	return rw.ResponseWriter
}
