package handler

import (
	"io"
	"log"
	"net/http"
	"strings"

	"github.com/seifghazi/claude-code-monitor/internal/model"
)

// hopByHopHeaders must not be copied from the upstream response.
var hopByHopHeaders = map[string]bool{
	"connection":          true,
	"keep-alive":          true,
	"proxy-authenticate":  true,
	"proxy-authorization": true,
	"te":                  true,
	"trailer":             true,
	"trailers":            true,
	"transfer-encoding":   true,
	"upgrade":             true,
}

// Passthrough forwards any endpoint the proxy does not interpret itself
// (token counting, batches, files, OAuth, ...) to the upstream provider. The
// tracing middleware records the request and response around it, so no Claude
// Code traffic is dropped or left untraced.
func (h *Handler) Passthrough(w http.ResponseWriter, r *http.Request) {
	upstream := h.modelRouter.Provider("anthropic")
	if upstream == nil {
		writeErrorResponse(w, "No upstream provider configured", http.StatusServiceUnavailable)
		return
	}

	if state, ok := r.Context().Value(model.TraceKey).(*model.TraceState); ok && state != nil {
		if err := h.storageService.UpdateRequestProvider(state.RequestID, upstream.Name()); err != nil {
			log.Printf("❌ Error recording provider for passthrough request: %v", err)
		}
	}

	resp, err := upstream.ForwardRequest(r.Context(), r)
	if err != nil {
		log.Printf("❌ Error forwarding %s %s to %s: %v", r.Method, r.URL.Path, upstream.Name(), err)
		writeErrorResponse(w, "Failed to forward request", http.StatusBadGateway)
		return
	}
	defer resp.Body.Close()

	copyResponseHeaders(w.Header(), resp.Header)

	w.WriteHeader(resp.StatusCode)
	streamCopy(w, resp.Body)
}

// copyResponseHeaders mirrors the upstream response headers onto the client
// response, dropping the ones that only describe the upstream hop. Keeping them
// matters for streaming (content-type) and for errors, where request-id,
// retry-after and the anthropic-ratelimit-* headers tell the client how to react.
func copyResponseHeaders(dst, src http.Header) {
	for key, values := range src {
		if hopByHopHeaders[strings.ToLower(key)] {
			continue
		}
		for _, value := range values {
			dst.Add(key, value)
		}
	}
}

// streamCopy relays the upstream body, flushing as it goes so streamed
// responses reach the client incrementally.
func streamCopy(w http.ResponseWriter, src io.Reader) {
	flusher, _ := w.(http.Flusher)
	if err := relayStream(w, src, flusher, io.Discard); err != nil {
		log.Printf("⚠️ Error relaying upstream response: %v", err)
	}
}
