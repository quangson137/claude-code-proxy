package handler

import (
	"bytes"
	"io"
	"strings"
	"testing"
)

// The Anthropic SDK dispatches on the SSE `event:` field, so the proxy must
// hand the client the exact bytes it received. Rewriting the stream into
// `data:` lines alone makes the client see zero events.
func TestRelayStreamForwardsBytesVerbatim(t *testing.T) {
	upstream := "event: message_start\ndata: {\"type\":\"message_start\"}\n\n" +
		"event: content_block_delta\ndata: {\"type\":\"content_block_delta\"}\n\n" +
		"event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n"

	var client bytes.Buffer
	var mirror bytes.Buffer

	if err := relayStream(&client, strings.NewReader(upstream), nil, &mirror); err != nil {
		t.Fatalf("relayStream: %v", err)
	}

	if client.String() != upstream {
		t.Errorf("client stream was rewritten\n got: %q\nwant: %q", client.String(), upstream)
	}
	if mirror.String() != upstream {
		t.Errorf("mirrored stream differs from the relayed bytes")
	}
}

type flushRecorder struct {
	io.Writer
	flushes int
}

func (f *flushRecorder) Flush() { f.flushes++ }

func TestRelayStreamFlushesEveryRead(t *testing.T) {
	var client bytes.Buffer
	flusher := &flushRecorder{Writer: &client}

	// A reader that hands over one event per Read, like a live upstream does.
	src := io.MultiReader(
		strings.NewReader("event: ping\ndata: {}\n\n"),
		strings.NewReader("event: message_stop\ndata: {}\n\n"),
	)

	if err := relayStream(&client, src, flusher, io.Discard); err != nil {
		t.Fatalf("relayStream: %v", err)
	}
	if flusher.flushes < 2 {
		t.Errorf("got %d flushes, want one per read - events would be buffered until the response ends", flusher.flushes)
	}
}

func TestSSECollectorParsesAcrossChunkBoundaries(t *testing.T) {
	stream := "event: message_start\n" +
		"data: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_1\",\"model\":\"claude-opus-4-5\",\"usage\":{\"input_tokens\":7},\"stop_reason\":null}}\n\n" +
		"event: content_block_delta\n" +
		"data: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"Hello \"}}\n\n" +
		"event: content_block_delta\n" +
		"data: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"world\"}}\n\n" +
		"event: message_delta\n" +
		"data: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"},\"usage\":{\"output_tokens\":3}}\n\n" +
		"event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n"

	// Feed the collector in small slices so lines straddle Write calls, the way
	// they do when they arrive off the network.
	for _, size := range []int{1, 7, 64, len(stream)} {
		c := &sseCollector{}
		for i := 0; i < len(stream); i += size {
			end := i + size
			if end > len(stream) {
				end = len(stream)
			}
			if n, err := c.Write([]byte(stream[i:end])); err != nil || n != end-i {
				t.Fatalf("Write returned (%d, %v), want (%d, nil)", n, err, end-i)
			}
		}
		c.close()

		if c.text.String() != "Hello world" {
			t.Errorf("chunk size %d: text = %q, want %q", size, c.text.String(), "Hello world")
		}
		if c.messageID != "msg_1" || c.modelName != "claude-opus-4-5" {
			t.Errorf("chunk size %d: metadata = %q/%q", size, c.messageID, c.modelName)
		}
		if c.usage == nil || c.usage.InputTokens != 7 || c.usage.OutputTokens != 3 {
			t.Errorf("chunk size %d: usage = %+v", size, c.usage)
		}
		if c.stopReason != "end_turn" {
			t.Errorf("chunk size %d: stopReason = %q, want %q", size, c.stopReason, "end_turn")
		}
		// Only the data lines are stored; the event lines are relay-only.
		if len(c.chunks) != 5 {
			t.Errorf("chunk size %d: stored %d data lines, want 5", size, len(c.chunks))
		}
	}
}

// bufio.Scanner used to cap a line at 64KB and stop silently past it, which
// truncated the stored record for large events.
func TestSSECollectorHandlesOversizedEvent(t *testing.T) {
	big := strings.Repeat("x", 256*1024)
	stream := "event: content_block_delta\n" +
		"data: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"" + big + "\"}}\n\n" +
		"event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n"

	c := &sseCollector{}
	if _, err := c.Write([]byte(stream)); err != nil {
		t.Fatalf("Write: %v", err)
	}
	c.close()

	if c.text.Len() != len(big) {
		t.Errorf("captured %d bytes of text, want %d", c.text.Len(), len(big))
	}
	if len(c.chunks) != 2 {
		t.Errorf("stored %d data lines, want 2", len(c.chunks))
	}
}
