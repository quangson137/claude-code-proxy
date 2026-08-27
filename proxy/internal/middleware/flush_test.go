package middleware

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// Every writer in the chain must stay transparent to http.Flusher. When one of
// them swallows the flush, SSE events sit in net/http's output buffer until the
// handler returns and Claude Code reports the stream as empty.
func TestFlushReachesUnderlyingWriter(t *testing.T) {
	tracer := newTestTracer(&stubStorage{}, DefaultMaxBodyBytes)
	req := httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(`{"stream":true}`))

	var handlerSawFlusher bool
	rec := serve(t, tracer, req, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.Write([]byte("event: message_start\ndata: {\"type\":\"message_start\"}\n\n"))

		flusher, ok := w.(http.Flusher)
		handlerSawFlusher = ok
		if ok {
			flusher.Flush()
		}
	})

	if !handlerSawFlusher {
		t.Fatal("handler's ResponseWriter does not implement http.Flusher")
	}
	if !rec.Flushed {
		t.Fatal("Flush() never reached the base ResponseWriter - streamed events would be buffered")
	}
}
