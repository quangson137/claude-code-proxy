package middleware

import (
	"encoding/json"
	"io/ioutil"
	"log"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/seifghazi/claude-code-monitor/internal/config"
	"github.com/seifghazi/claude-code-monitor/internal/model"
)

// stubStorage records what the tracer persisted.
type stubStorage struct {
	saved    []*model.RequestLog
	response []*model.RequestLog
}

func (s *stubStorage) SaveRequest(request *model.RequestLog) (string, error) {
	copied := *request
	s.saved = append(s.saved, &copied)
	return request.RequestID, nil
}
func (s *stubStorage) UpdateRequestWithResponse(request *model.RequestLog) error {
	copied := *request
	s.response = append(s.response, &copied)
	return nil
}
func (s *stubStorage) GetRequests(page, limit int) ([]model.RequestLog, int, error) {
	return nil, 0, nil
}
func (s *stubStorage) ClearRequests() (int, error)                               { return 0, nil }
func (s *stubStorage) UpdateRequestWithGrading(string, *model.PromptGrade) error { return nil }
func (s *stubStorage) UpdateRequestRouting(string, string, string) error         { return nil }
func (s *stubStorage) UpdateRequestProvider(string, string) error                { return nil }
func (s *stubStorage) EnsureDirectoryExists() error                              { return nil }
func (s *stubStorage) GetRequestByShortID(string) (*model.RequestLog, string, error) {
	return nil, "", nil
}
func (s *stubStorage) GetConfig() *config.StorageConfig                   { return nil }
func (s *stubStorage) GetAllRequests(string) ([]*model.RequestLog, error) { return nil, nil }

func newTestTracer(storage *stubStorage, maxBody int) *Tracer {
	return NewTracer(storage, log.New(ioutil.Discard, "", 0), maxBody, nil)
}

// serve runs a request through Logging + tracing, like the real router does.
func serve(t *testing.T, tracer *Tracer, req *http.Request, handler http.HandlerFunc) *httptest.ResponseRecorder {
	t.Helper()
	rec := httptest.NewRecorder()
	Logging(tracer.Middleware(handler)).ServeHTTP(rec, req)
	return rec
}

func TestTracerStoresRequestAndResponse(t *testing.T) {
	storage := &stubStorage{}
	tracer := newTestTracer(storage, DefaultMaxBodyBytes)

	body := `{"model":"claude-opus-5","input_tokens":3}`
	req := httptest.NewRequest(http.MethodPost, "/v1/messages/count_tokens?beta=true", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("x-api-key", "super-secret")

	serve(t, tracer, req, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		w.Write([]byte(`{"input_tokens":3}`))
	})

	if len(storage.saved) != 1 {
		t.Fatalf("expected 1 stored request, got %d", len(storage.saved))
	}
	saved := storage.saved[0]
	if saved.Endpoint != "/v1/messages/count_tokens" || saved.Query != "beta=true" {
		t.Errorf("unexpected endpoint/query: %q %q", saved.Endpoint, saved.Query)
	}
	if saved.Model != "claude-opus-5" {
		t.Errorf("expected model from body, got %q", saved.Model)
	}
	if got := string(saved.Body.(json.RawMessage)); got != body {
		t.Errorf("request body not stored verbatim: %s", got)
	}
	if key := saved.Headers["X-Api-Key"][0]; !strings.HasPrefix(key, "sha256:") {
		t.Errorf("api key was not redacted: %s", key)
	}

	if len(storage.response) != 1 {
		t.Fatalf("expected 1 response update, got %d", len(storage.response))
	}
	resp := storage.response[0].Response
	if resp.StatusCode != http.StatusOK {
		t.Errorf("expected status 200, got %d", resp.StatusCode)
	}
	if string(resp.Body) != `{"input_tokens":3}` {
		t.Errorf("response body not stored: %s %s", resp.Body, resp.BodyText)
	}
}

func TestTracerStoresErrorResponses(t *testing.T) {
	storage := &stubStorage{}
	tracer := newTestTracer(storage, DefaultMaxBodyBytes)

	req := httptest.NewRequest(http.MethodGet, "/v1/organizations/me", nil)
	rec := serve(t, tracer, req, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusUnauthorized)
		w.Write([]byte("nope"))
	})

	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("status not passed through: %d", rec.Code)
	}
	if len(storage.response) != 1 {
		t.Fatalf("expected error response to be traced, got %d updates", len(storage.response))
	}
	resp := storage.response[0].Response
	if resp.StatusCode != http.StatusUnauthorized || resp.BodyText != "nope" {
		t.Errorf("unexpected traced response: %d %q", resp.StatusCode, resp.BodyText)
	}
}

func TestTracerCapturesStreamingChunks(t *testing.T) {
	storage := &stubStorage{}
	tracer := newTestTracer(storage, DefaultMaxBodyBytes)

	req := httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(`{"model":"claude-opus-5","stream":true}`))
	serve(t, tracer, req, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.Write([]byte("event: message_start\ndata: {\"type\":\"message_start\"}\n\ndata: {\"type\":\"message_stop\"}\n\n"))
	})

	resp := storage.response[0].Response
	if !resp.IsStreaming {
		t.Fatal("expected streaming response to be flagged")
	}
	if len(resp.StreamingChunks) != 2 {
		t.Fatalf("expected 2 data chunks, got %d: %v", len(resp.StreamingChunks), resp.StreamingChunks)
	}
}

func TestTracerSkipsHandlerOwnedResponses(t *testing.T) {
	storage := &stubStorage{}
	tracer := newTestTracer(storage, DefaultMaxBodyBytes)

	req := httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(`{"model":"claude-opus-5"}`))
	serve(t, tracer, req, func(w http.ResponseWriter, r *http.Request) {
		state, _ := r.Context().Value(model.TraceKey).(*model.TraceState)
		if state == nil {
			t.Fatal("expected trace state on context")
		}
		state.ResponseHandled = true
		w.Write([]byte("handled by the endpoint"))
	})

	if len(storage.saved) != 1 {
		t.Fatalf("request should still be traced, got %d", len(storage.saved))
	}
	if len(storage.response) != 0 {
		t.Fatalf("response should be left to the handler, got %d updates", len(storage.response))
	}
}

func TestTracerSkipsDashboardPaths(t *testing.T) {
	storage := &stubStorage{}
	tracer := newTestTracer(storage, DefaultMaxBodyBytes)

	for _, path := range []string{"/", "/ui", "/health", "/api/requests", "/api/conversations/abc"} {
		req := httptest.NewRequest(http.MethodGet, path, nil)
		serve(t, tracer, req, func(w http.ResponseWriter, r *http.Request) {
			w.Write([]byte("{}"))
		})
	}

	if len(storage.saved) != 0 {
		t.Fatalf("dashboard traffic should not be traced, got %d records", len(storage.saved))
	}
}

func TestTracerTruncatesLargeBodies(t *testing.T) {
	storage := &stubStorage{}
	tracer := newTestTracer(storage, 10)

	req := httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(strings.Repeat("a", 100)))
	rec := serve(t, tracer, req, func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte(strings.Repeat("b", 100)))
	})

	if len(rec.Body.String()) != 100 {
		t.Fatalf("client must still receive the full response, got %d bytes", len(rec.Body.String()))
	}
	if body, ok := storage.saved[0].Body.(string); !ok || !strings.HasSuffix(body, truncationMarker) {
		t.Errorf("expected truncated request body, got %v", storage.saved[0].Body)
	}
	if text := storage.response[0].Response.BodyText; !strings.HasSuffix(text, truncationMarker) {
		t.Errorf("expected truncated response body, got %q", text)
	}
}
