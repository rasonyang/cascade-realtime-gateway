package telnyx

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode"

	"github.com/coder/websocket"

	"github.com/rasonyang/cascade-realtime-gateway/internal/audio"
	"github.com/rasonyang/cascade-realtime-gateway/internal/config"
	"github.com/rasonyang/cascade-realtime-gateway/internal/provider"
)

// TTSOptions is the "options" block of providers.tts for type "telnyx".
// Voice is the fallback used when the session carries no voice of its own.
type TTSOptions struct {
	URL            string          `json:"url"`
	Voice          string          `json:"voice"`
	ConnectTimeout config.Duration `json:"connect_timeout"`
	// IdleTimeout bounds the gap between inbound frames; exceeding it tears
	// the stream down.
	IdleTimeout config.Duration `json:"idle_timeout"`
}

const (
	defaultTTSURL = "wss://api.telnyx.com/v2/text-to-speech/speech"
	// defaultVoice streams raw PCM16 at the requested sample rate.
	defaultVoice       = "Telnyx.Qwen3TTS.Delta"
	defaultIdleTimeout = 30 * time.Second
	ttsAudioQueue      = 64
	ttsTextQueue       = 32
	// ttsReadLimit bounds a single inbound frame. Audio frames are base64 in
	// JSON and exceed the library's 32 KiB default.
	ttsReadLimit = 8 << 20
)

func (o *TTSOptions) applyDefaults() {
	if o.URL == "" {
		o.URL = defaultTTSURL
	}
	if o.Voice == "" {
		o.Voice = defaultVoice
	}
	if o.ConnectTimeout == 0 {
		o.ConnectTimeout = config.Duration(defaultConnectTimeout)
	}
	if o.IdleTimeout == 0 {
		o.IdleTimeout = config.Duration(defaultIdleTimeout)
	}
}

func init() {
	provider.Register(provider.KindTTS, Name, func(apiKey string, raw json.RawMessage) (provider.Provider, error) {
		var o TTSOptions
		if len(raw) > 0 {
			if err := json.Unmarshal(raw, &o); err != nil {
				return nil, fmt.Errorf("telnyx tts options: %w", err)
			}
		}
		return NewTTS(apiKey, o), nil
	})
}

// TTS is the streaming synthesis provider. It accepts incremental text, so
// the pipeline runs one stream per response.
type TTS struct {
	apiKey string
	opts   TTSOptions
}

// NewTTS builds the provider with defaults applied.
func NewTTS(apiKey string, o TTSOptions) *TTS {
	o.applyDefaults()
	return &TTS{apiKey: apiKey, opts: o}
}

// Kind implements provider.Provider.
func (t *TTS) Kind() provider.Kind { return provider.KindTTS }

// Capabilities implements provider.TTS. There is no character alignment.
func (t *TTS) Capabilities() provider.TTSCaps {
	return provider.TTSCaps{IncrementalText: true}
}

// wire shapes (never exported)
type ttsInput struct {
	Text  string `json:"text"`
	Flush bool   `json:"flush,omitempty"`
}

type ttsFrame struct {
	Audio   string  `json:"audio"`
	Text    *string `json:"text"` // null on streamed audio frames
	IsFinal bool    `json:"isFinal"`
	Error   string  `json:"error"`
}

// Synthesize implements provider.TTS. The socket is dialed here, which the
// pipeline does while the LLM is still generating. The voice setting has no
// speed control on the default voice family, so cfg.Speed is not applied.
func (t *TTS) Synthesize(ctx context.Context, cfg provider.TTSConfig) (provider.TTSStream, error) {
	rate := cfg.SampleRate
	if rate == 0 {
		rate = audio.SampleRate
	}
	voice := firstNonEmpty(cfg.Voice, t.opts.Voice)
	conn, err := dial(ctx, t.opts.URL, t.apiKey, map[string]string{
		"voice":         voice,
		"audio_format":  "linear16",
		"sample_rate":   strconv.Itoa(rate),
		"disable_cache": "true",
	}, t.opts.ConnectTimeout.Std())
	if err != nil {
		return nil, err
	}
	conn.SetReadLimit(ttsReadLimit)
	sctx, cancel := context.WithCancel(ctx)
	s := &ttsStream{
		voice:  voice,
		idle:   t.opts.IdleTimeout.Std(),
		conn:   conn,
		ctx:    sctx,
		cancel: cancel,
		text:   make(chan string, ttsTextQueue),
		chunks: make(chan provider.AudioChunk, ttsAudioQueue),
		errc:   make(chan error, 1),
	}
	slog.Debug("telnyx tts stream opened", "provider", Name, "voice", voice, "sample_rate", rate)
	go s.reader()
	go s.writer()
	return s, nil
}

// ---- stream ----------------------------------------------------------------

type ttsStream struct {
	voice  string
	idle   time.Duration
	conn   *websocket.Conn
	ctx    context.Context
	cancel context.CancelFunc

	text   chan string // segments waiting for the socket writer
	chunks chan provider.AudioChunk
	errc   chan error // terminal outcome, nil on a clean finish

	// eosSent is set before the end-of-sequence message goes on the wire.
	eosSent atomic.Bool

	// endMu makes WriteText and EndInput safe against each other: EndInput
	// closes the text channel, which WriteText must never send on.
	endMu sync.RWMutex
	ended bool

	mu    sync.Mutex
	done  bool
	final error
}

// WriteText implements provider.TTSStream. A segment with no letter or digit
// is dropped: an empty string is the service's end-of-sequence message, and an
// emoji-only segment comes back as a short burst of unrelated speech.
func (s *ttsStream) WriteText(text string) error {
	s.endMu.RLock()
	defer s.endMu.RUnlock()
	if s.ended {
		return io.ErrClosedPipe
	}
	if err := s.ctx.Err(); err != nil {
		return err
	}
	if strings.IndexFunc(text, speakable) < 0 {
		return nil
	}
	select {
	case s.text <- text:
		return nil
	case <-s.ctx.Done():
		return s.ctx.Err()
	}
}

func speakable(r rune) bool { return unicode.IsLetter(r) || unicode.IsNumber(r) }

// EndInput implements provider.TTSStream.
func (s *ttsStream) EndInput() error {
	s.endMu.Lock()
	defer s.endMu.Unlock()
	if s.ended {
		return nil
	}
	s.ended = true
	close(s.text)
	return nil
}

// ReadAudio implements provider.TTSStream. The reader is bounded by ctx and
// closes chunks on exit, so this returns promptly after a cancel.
func (s *ttsStream) ReadAudio() (provider.AudioChunk, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.done {
		if c, ok := <-s.chunks; ok {
			return c, nil
		}
		s.done, s.final = true, <-s.errc
	}
	if s.final != nil {
		return provider.AudioChunk{}, s.final
	}
	return provider.AudioChunk{}, io.EOF
}

// Close aborts the stream and closes the socket.
func (s *ttsStream) Close() error {
	s.cancel()
	return nil
}

// writer owns conn.Write: the handshake frame, one flushed frame per
// segment, then the end-of-sequence frame. A failed write closes the socket,
// so the reader reports it.
func (s *ttsStream) writer() {
	write := func(in ttsInput) bool {
		b, err := json.Marshal(in)
		if err == nil {
			err = s.conn.Write(s.ctx, websocket.MessageText, b)
		}
		if err != nil {
			s.conn.CloseNow() //nolint:errcheck
			return false
		}
		return true
	}
	if !write(ttsInput{Text: " "}) {
		return
	}
	for {
		select {
		case <-s.ctx.Done():
			return
		case text, ok := <-s.text:
			if !ok {
				s.eosSent.Store(true)
				write(ttsInput{Text: ""})
				return
			}
			// The service otherwise holds text until it sees more; the
			// trailing space keeps consecutive segments apart.
			if !write(ttsInput{Text: text + " ", Flush: true}) {
				return
			}
		}
	}
}

// reader owns conn.Read. It closes chunks and reports the terminal outcome.
func (s *ttsStream) reader() {
	started := time.Now()
	reason := "completed"
	var audioBytes int
	var carry []byte // odd trailing byte between frames
	var sawFinal bool
	var err error
	var timedOut atomic.Bool
	idle := time.AfterFunc(s.idle, func() {
		timedOut.Store(true)
		s.cancel()
	})
	defer func() {
		idle.Stop()
		if err != nil {
			reason = "error"
			switch {
			case timedOut.Load():
				reason = "idle_timeout"
				err = &provider.Error{Provider: Name, Kind: provider.ErrTransient, Err: errors.New("stream idle timeout")}
			case s.ctx.Err() != nil:
				reason, err = "cancelled", s.ctx.Err()
			}
		}
		s.errc <- err
		close(s.chunks)
		s.cancel()
		s.conn.CloseNow() //nolint:errcheck
		slog.Debug("telnyx tts stream closed", "provider", Name, "reason", reason,
			"audio_ms", audio.BytesToMs(audioBytes), "lifetime_ms", time.Since(started).Milliseconds())
	}()
	for {
		typ, data, rerr := s.conn.Read(s.ctx)
		if rerr != nil {
			// The service closes the socket once everything is spoken.
			if sawFinal && s.eosSent.Load() && websocket.CloseStatus(rerr) == websocket.StatusNormalClosure {
				return
			}
			err = &provider.Error{Provider: Name, Kind: provider.ErrTransient, Err: fmt.Errorf("connection closed before the final frame: %w", rerr)}
			return
		}
		idle.Reset(s.idle)
		if typ != websocket.MessageText {
			continue
		}
		var f ttsFrame
		if uerr := json.Unmarshal(data, &f); uerr != nil {
			err = &provider.Error{Provider: Name, Kind: provider.ErrFatal, Err: fmt.Errorf("malformed frame: %w", uerr)}
			return
		}
		if f.Error != "" {
			err = &provider.Error{Provider: Name, Kind: provider.ErrTransient, Err: errors.New(f.Error)}
			return
		}
		if f.Audio != "" {
			if f.Text != nil {
				err = &provider.Error{Provider: Name, Kind: provider.ErrFatal,
					Err: fmt.Errorf("voice %q does not stream raw PCM; use a Telnyx.Qwen3TTS voice", s.voice)}
				return
			}
			raw, derr := base64.StdEncoding.DecodeString(f.Audio)
			if derr != nil {
				err = &provider.Error{Provider: Name, Kind: provider.ErrFatal, Err: fmt.Errorf("malformed audio frame: %w", derr)}
				return
			}
			pcm := append(carry, raw...)
			cut := audio.AlignDown(len(pcm))
			carry = append([]byte(nil), pcm[cut:]...)
			if cut > 0 {
				select {
				case s.chunks <- provider.AudioChunk{PCM: pcm[:cut]}:
					audioBytes += cut
				case <-s.ctx.Done():
					err = s.ctx.Err()
					return
				}
			}
		}
		sawFinal = sawFinal || f.IsFinal
	}
}

var _ provider.TTSStream = (*ttsStream)(nil)
