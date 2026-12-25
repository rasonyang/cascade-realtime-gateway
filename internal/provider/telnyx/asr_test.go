package telnyx

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"

	"github.com/rasonyang/cascade-realtime-gateway/internal/config"
	"github.com/rasonyang/cascade-realtime-gateway/internal/provider"
)

// request records what a fake Telnyx endpoint received.
type request struct {
	mu    sync.Mutex
	query map[string]string
	auth  string
	text  []string // text frames, in order
}

func (r *request) record(req *http.Request) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.auth = req.Header.Get("Authorization")
	r.query = map[string]string{}
	for k, v := range req.URL.Query() {
		r.query[k] = v[0]
	}
}

func (r *request) add(text string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.text = append(r.text, text)
}

func (r *request) frames() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.text...)
}

// fakeWS serves one WebSocket. onMessage returns the frames to send back for
// each client message; "close:" closes the socket with an internal error and
// "bye:" closes it normally.
func fakeWS(t *testing.T, onMessage func(typ websocket.MessageType, data []byte) []string) (*request, string) {
	t.Helper()
	rec := &request{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rec.record(r)
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		ctx := context.Background()
		for {
			typ, data, err := conn.Read(ctx)
			if err != nil {
				return
			}
			if typ == websocket.MessageText {
				rec.add(string(data))
			}
			for _, reply := range onMessage(typ, data) {
				if reply == "bye:" {
					conn.Close(websocket.StatusNormalClosure, "")
					return
				}
				if reply == "close:" {
					conn.Close(websocket.StatusInternalError, "server down")
					return
				}
				if err := conn.Write(ctx, websocket.MessageText, []byte(reply)); err != nil {
					return
				}
			}
		}
	}))
	t.Cleanup(srv.Close)
	return rec, "ws" + strings.TrimPrefix(srv.URL, "http")
}

func nextEvent(t *testing.T, s provider.ASRStream) provider.ASREvent {
	t.Helper()
	select {
	case ev, ok := <-s.Events():
		if !ok {
			t.Fatal("events closed")
		}
		return ev
	case <-time.After(2 * time.Second):
		t.Fatal("timeout waiting for an ASR event")
	}
	return provider.ASREvent{}
}

func openASR(t *testing.T, o ASROptions, cfg provider.ASRConfig) provider.ASRStream {
	t.Helper()
	s, err := NewASR("key", o).OpenStream(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

func TestASRMapsTranscripts(t *testing.T) {
	rec, url := fakeWS(t, func(typ websocket.MessageType, _ []byte) []string {
		if typ != websocket.MessageBinary {
			return nil
		}
		return []string{
			`{"transcript":"book a","is_final":false,"speech_final":false,"confidence":0.9,"words":[{"start":0.1,"end":0.5}]}`,
			`{"transcript":"","is_final":false,"speech_final":false,"confidence":0.0}`,
			`{"transcript":"book a table","is_final":true,"speech_final":false,"words":[{"start":0.1,"end":0.5},{"start":0.5,"end":1.25}]}`,
			`{"transcript":"for four","is_final":true,"speech_final":true,"words":[{"start":1.5,"end":2.0}]}`,
			`{"transcript":"","is_final":true,"utterance_end":true}`,
		}
	})
	s := openASR(t, ASROptions{URL: url}, provider.ASRConfig{SampleRate: 24000, Language: "en"})
	if err := s.PushAudio(make([]byte, 960)); err != nil {
		t.Fatal(err)
	}
	want := []provider.ASREvent{
		{Kind: provider.ASRPartial, Text: "book a"},
		{Kind: provider.ASRFinal, Text: "book a table", StartMs: 100, EndMs: 1250},
		{Kind: provider.ASRFinal, Text: "for four", StartMs: 1500, EndMs: 2000},
		{Kind: provider.ASREndOfTurn},
		{Kind: provider.ASREndOfTurn},
	}
	for i, w := range want {
		if got := nextEvent(t, s); got != w {
			t.Fatalf("event %d = %+v, want %+v", i, got, w)
		}
	}
	rec.mu.Lock()
	defer rec.mu.Unlock()
	if rec.auth != "Bearer key" {
		t.Fatalf("auth = %q", rec.auth)
	}
	for k, v := range map[string]string{
		"transcription_engine": "Deepgram", "model": "nova-3", "input_format": "linear16",
		"sample_rate": "24000", "interim_results": "true", "endpointing": "300", "language": "en",
	} {
		if rec.query[k] != v {
			t.Errorf("query %s = %q, want %q", k, rec.query[k], v)
		}
	}
}

func TestASRProfileModelOverridesOptions(t *testing.T) {
	rec, url := fakeWS(t, func(websocket.MessageType, []byte) []string { return nil })
	openASR(t, ASROptions{URL: url, Model: "nova-2"}, provider.ASRConfig{SampleRate: 24000, Model: "nova-3-medical"})
	rec.mu.Lock()
	defer rec.mu.Unlock()
	if rec.query["model"] != "nova-3-medical" {
		t.Fatalf("model = %q", rec.query["model"])
	}
	if _, ok := rec.query["language"]; ok {
		t.Fatal("language must be omitted when unset")
	}
}

// A Finalize with nothing pending is answered by an empty speech_final
// frame, which must end the turn exactly once.
func TestASRFinalizeEmptyReply(t *testing.T) {
	rec, url := fakeWS(t, func(typ websocket.MessageType, data []byte) []string {
		if typ == websocket.MessageText && string(data) == finalizeMsg {
			empty := `{"transcript":"","is_final":true,"speech_final":true,"confidence":0.0}`
			return []string{empty, empty, `{"transcript":"next","is_final":false}`}
		}
		return nil
	})
	s := openASR(t, ASROptions{URL: url}, provider.ASRConfig{SampleRate: 24000})
	if err := s.Finalize(); err != nil {
		t.Fatal(err)
	}
	if ev := nextEvent(t, s); ev.Kind != provider.ASREndOfTurn {
		t.Fatalf("event = %+v", ev)
	}
	if ev := nextEvent(t, s); ev.Kind != provider.ASRPartial {
		t.Fatalf("the second empty frame must be ignored, got %+v", ev)
	}
	if got := rec.frames(); len(got) != 1 || got[0] != finalizeMsg {
		t.Fatalf("frames = %v", got)
	}
}

// Telnyx can answer a Finalize with a transcript that is not speech_final.
// That answer satisfies the Finalize, so no EndOfTurn is synthesized later,
// and a periodic empty final does not count as an answer.
func TestASRFinalizeSatisfiedByTranscriptFinal(t *testing.T) {
	_, url := fakeWS(t, func(typ websocket.MessageType, data []byte) []string {
		if typ == websocket.MessageText && string(data) == finalizeMsg {
			return []string{
				`{"transcript":"","is_final":true,"speech_final":false}`,
				`{"transcript":"hi","is_final":true,"speech_final":false}`,
			}
		}
		return nil
	})
	s := openASR(t, ASROptions{URL: url, FinalizeTimeout: config.Duration(50 * time.Millisecond)},
		provider.ASRConfig{SampleRate: 24000})
	if err := s.Finalize(); err != nil {
		t.Fatal(err)
	}
	if ev := nextEvent(t, s); ev.Kind != provider.ASRFinal || ev.Text != "hi" {
		t.Fatalf("event = %+v", ev)
	}
	select {
	case ev := <-s.Events():
		t.Fatalf("unexpected event after the answer: %+v", ev)
	case <-time.After(200 * time.Millisecond):
	}
}

func TestASRFinalizeTimeout(t *testing.T) {
	_, url := fakeWS(t, func(websocket.MessageType, []byte) []string { return nil })
	s := openASR(t, ASROptions{URL: url, FinalizeTimeout: config.Duration(30 * time.Millisecond)},
		provider.ASRConfig{SampleRate: 24000})
	if err := s.Finalize(); err != nil {
		t.Fatal(err)
	}
	if ev := nextEvent(t, s); ev.Kind != provider.ASREndOfTurn {
		t.Fatalf("event = %+v", ev)
	}
}

func TestASRKeepAliveAndCloseStream(t *testing.T) {
	gotKeepAlive := make(chan struct{}, 1)
	gotClose := make(chan struct{})
	_, url := fakeWS(t, func(_ websocket.MessageType, data []byte) []string {
		switch string(data) {
		case keepAliveMsg:
			select {
			case gotKeepAlive <- struct{}{}:
			default:
			}
		case closeStreamMsg:
			close(gotClose)
		}
		return nil
	})
	s := openASR(t, ASROptions{URL: url, KeepAliveInterval: config.Duration(20 * time.Millisecond)},
		provider.ASRConfig{SampleRate: 24000})
	select {
	case <-gotKeepAlive:
	case <-time.After(2 * time.Second):
		t.Fatal("no KeepAlive while idle")
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-gotClose:
	case <-time.After(2 * time.Second):
		t.Fatal("no CloseStream")
	}
	if _, open := <-s.Events(); open {
		t.Fatal("events must be closed after Close")
	}
}

func TestASRErrors(t *testing.T) {
	for name, tc := range map[string]struct {
		reply string
		kind  provider.ErrorKind
		want  string
	}{
		"error frame": {`{"errors":[{"code":"40002","title":"Unsupported format","detail":"nope"}]}`, provider.ErrFatal, "40002"},
		"dropped":     {"close:", provider.ErrTransient, "server down"},
	} {
		t.Run(name, func(t *testing.T) {
			_, url := fakeWS(t, func(websocket.MessageType, []byte) []string { return []string{tc.reply} })
			s := openASR(t, ASROptions{URL: url}, provider.ASRConfig{SampleRate: 24000})
			if err := s.PushAudio(make([]byte, 960)); err != nil {
				t.Fatal(err)
			}
			ev := nextEvent(t, s)
			var pe *provider.Error
			if ev.Kind != provider.ASRError || !errors.As(ev.Err, &pe) || pe.Kind != tc.kind || !strings.Contains(pe.Error(), tc.want) {
				t.Fatalf("event = %+v", ev)
			}
		})
	}
}

func TestASRHandshakeAuthError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusUnauthorized)
	}))
	defer srv.Close()
	_, err := NewASR("bad", ASROptions{URL: "ws" + strings.TrimPrefix(srv.URL, "http")}).
		OpenStream(context.Background(), provider.ASRConfig{SampleRate: 24000})
	var pe *provider.Error
	if !errors.As(err, &pe) || pe.Kind != provider.ErrAuth {
		t.Fatalf("err = %v", err)
	}
}

func TestRegistration(t *testing.T) {
	for _, kind := range []provider.Kind{provider.KindASR, provider.KindTTS} {
		p, err := provider.New(kind, Name, "key", json.RawMessage(`{"url":"ws://127.0.0.1:1","connect_timeout":"1s"}`))
		if err != nil || p.Kind() != kind {
			t.Fatalf("%s: %v %v", kind, p, err)
		}
		if _, err := provider.New(kind, Name, "key", json.RawMessage(`{"url":1}`)); err == nil {
			t.Fatalf("%s: bad options must fail", kind)
		}
	}
}
