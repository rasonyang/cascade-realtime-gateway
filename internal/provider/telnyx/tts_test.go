package telnyx

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"

	"github.com/rasonyang/cascade-realtime-gateway/internal/config"
	"github.com/rasonyang/cascade-realtime-gateway/internal/provider"
)

func audioFrame(pcm []byte) string {
	b, _ := json.Marshal(map[string]any{"audio": base64.StdEncoding.EncodeToString(pcm), "text": nil, "isFinal": false, "cached": false})
	return string(b)
}

const (
	finalFrame = `{"audio":null,"text":"","isFinal":true}`
	echoFrame  = `{"audio":null,"text":"Hello. ","isFinal":false,"cached":false}`
)

func synthesize(t *testing.T, ctx context.Context, o TTSOptions, cfg provider.TTSConfig) provider.TTSStream {
	t.Helper()
	s, err := NewTTS("key", o).Synthesize(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

// readAll drains the stream and returns the audio and the terminal error.
func readAll(t *testing.T, s provider.TTSStream) ([]byte, error) {
	t.Helper()
	type result struct {
		pcm []byte
		err error
	}
	done := make(chan result, 1)
	go func() {
		var pcm []byte
		for {
			c, err := s.ReadAudio()
			if err != nil {
				done <- result{pcm, err}
				return
			}
			pcm = append(pcm, c.PCM...)
		}
	}()
	select {
	case r := <-done:
		return r.pcm, r.err
	case <-time.After(3 * time.Second):
		t.Fatal("timeout draining the TTS stream")
	}
	return nil, nil
}

func TestTTSFlushesSegmentsAndEndsOnTheFinalFrame(t *testing.T) {
	big := bytes.Repeat([]byte{1, 2}, 40<<10) // larger than the 32 KiB read default
	segments := 0
	rec, url := fakeWS(t, func(_ websocket.MessageType, data []byte) []string {
		var in ttsInput
		json.Unmarshal(data, &in)
		switch {
		case in.Text == " ":
			return nil
		case in.Text == "":
			return []string{finalFrame, "bye:"}
		}
		segments++
		if segments == 1 {
			// A per-segment final frame must not end the stream; the
			// odd-length frames check sample alignment across frames.
			return []string{audioFrame([]byte{1, 2, 3}), audioFrame([]byte{4, 5, 6}), echoFrame, finalFrame}
		}
		return []string{audioFrame(big)}
	})
	s := synthesize(t, context.Background(), TTSOptions{URL: url}, provider.TTSConfig{SampleRate: 24000})
	for _, text := range []string{"Hello.", "  ", "", "☀️", "...", "World."} {
		if err := s.WriteText(text); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.EndInput(); err != nil {
		t.Fatal(err)
	}
	pcm, err := readAll(t, s)
	if err != io.EOF {
		t.Fatalf("err = %v", err)
	}
	if want := append([]byte{1, 2, 3, 4, 5, 6}, big...); !bytes.Equal(pcm, want) {
		t.Fatalf("got %d bytes, want %d", len(pcm), len(want))
	}
	if _, err := s.ReadAudio(); err != io.EOF {
		t.Fatalf("second read after EOF = %v", err)
	}
	want := []string{`{"text":" "}`, `{"text":"Hello. ","flush":true}`, `{"text":"World. ","flush":true}`, `{"text":""}`}
	if got := rec.frames(); strings.Join(got, "|") != strings.Join(want, "|") {
		t.Fatalf("frames = %v", got)
	}
	if err := s.WriteText("late"); err != io.ErrClosedPipe {
		t.Fatalf("write after EndInput = %v", err)
	}
	rec.mu.Lock()
	defer rec.mu.Unlock()
	if rec.auth != "Bearer key" {
		t.Fatalf("auth = %q", rec.auth)
	}
	for k, v := range map[string]string{
		"voice": defaultVoice, "audio_format": "linear16", "sample_rate": "24000", "disable_cache": "true",
	} {
		if rec.query[k] != v {
			t.Errorf("query %s = %q, want %q", k, rec.query[k], v)
		}
	}
}

func TestTTSSessionVoiceWins(t *testing.T) {
	rec, url := fakeWS(t, func(websocket.MessageType, []byte) []string { return nil })
	synthesize(t, context.Background(), TTSOptions{URL: url, Voice: "Telnyx.Qwen3TTS.Delta"},
		provider.TTSConfig{Voice: "Telnyx.Qwen3TTS.Whiskey"})
	rec.mu.Lock()
	defer rec.mu.Unlock()
	if rec.query["voice"] != "Telnyx.Qwen3TTS.Whiskey" || rec.query["sample_rate"] != "24000" {
		t.Fatalf("query = %v", rec.query)
	}
}

func TestTTSErrors(t *testing.T) {
	for name, tc := range map[string]struct {
		reply string
		kind  provider.ErrorKind
		want  string
	}{
		"error frame":    {`{"error":"Error in audio response"}`, provider.ErrTransient, "Error in audio response"},
		"encoded audio":  {`{"audio":"//PAxA==","text":"Hi. ","isFinal":false}`, provider.ErrFatal, "raw PCM"},
		"early close":    {"close:", provider.ErrTransient, "before the final frame"},
		"bad base64":     {`{"audio":"!!","text":null,"isFinal":false}`, provider.ErrFatal, "malformed audio"},
		"not even JSON":  {`nope`, provider.ErrFatal, "malformed frame"},
		"silent service": {"", provider.ErrTransient, "idle timeout"},
	} {
		t.Run(name, func(t *testing.T) {
			_, url := fakeWS(t, func(_ websocket.MessageType, data []byte) []string {
				if tc.reply == "" || !strings.Contains(string(data), "Hi.") {
					return nil
				}
				return []string{tc.reply}
			})
			s := synthesize(t, context.Background(),
				TTSOptions{URL: url, IdleTimeout: config.Duration(200 * time.Millisecond)}, provider.TTSConfig{})
			if err := s.WriteText("Hi."); err != nil {
				t.Fatal(err)
			}
			_, err := readAll(t, s)
			var pe *provider.Error
			if !errors.As(err, &pe) || pe.Kind != tc.kind || !strings.Contains(pe.Error(), tc.want) {
				t.Fatalf("err = %v", err)
			}
		})
	}
}

// A close without a final frame after end-of-sequence is a truncation.
func TestTTSNormalCloseWithoutFinalFrame(t *testing.T) {
	_, url := fakeWS(t, func(_ websocket.MessageType, data []byte) []string {
		if string(data) == `{"text":""}` {
			return []string{"bye:"}
		}
		return nil
	})
	s := synthesize(t, context.Background(), TTSOptions{URL: url}, provider.TTSConfig{})
	if err := s.EndInput(); err != nil {
		t.Fatal(err)
	}
	var pe *provider.Error
	if _, err := readAll(t, s); !errors.As(err, &pe) || pe.Kind != provider.ErrTransient {
		t.Fatalf("err = %v", err)
	}
}

func TestTTSCancel(t *testing.T) {
	_, url := fakeWS(t, func(websocket.MessageType, []byte) []string { return nil })
	ctx, cancel := context.WithCancel(context.Background())
	s := synthesize(t, ctx, TTSOptions{URL: url}, provider.TTSConfig{})
	time.AfterFunc(20*time.Millisecond, cancel)
	if _, err := readAll(t, s); !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v", err)
	}
}

func TestTTSHandshakeRejected(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusForbidden)
	}))
	defer srv.Close()
	_, err := NewTTS("key", TTSOptions{URL: "ws" + strings.TrimPrefix(srv.URL, "http")}).
		Synthesize(context.Background(), provider.TTSConfig{Voice: "alloy"})
	var pe *provider.Error
	if !errors.As(err, &pe) || pe.Kind != provider.ErrAuth {
		t.Fatalf("err = %v", err)
	}
}
