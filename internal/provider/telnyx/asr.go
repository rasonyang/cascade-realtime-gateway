package telnyx

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"sync"
	"time"

	"github.com/coder/websocket"

	"github.com/rasonyang/cascade-realtime-gateway/internal/audio"
	"github.com/rasonyang/cascade-realtime-gateway/internal/config"
	"github.com/rasonyang/cascade-realtime-gateway/internal/provider"
)

// ASROptions is the "options" block of providers.asr for type "telnyx".
type ASROptions struct {
	URL            string          `json:"url"`
	Model          string          `json:"model"`
	Language       string          `json:"language"`
	EndpointingMs  int             `json:"endpointing_ms"`
	ConnectTimeout config.Duration `json:"connect_timeout"`
	// FinalizeTimeout bounds the wait for the reply to a Finalize. On expiry
	// the stream synthesizes EndOfTurn so the ASRStream contract holds.
	FinalizeTimeout   config.Duration `json:"finalize_timeout"`
	KeepAliveInterval config.Duration `json:"keepalive_interval"`
	// AudioQueueFrames bounds audio buffered ahead of the socket writer; a
	// full queue makes PushAudio fail, which the session treats as fatal.
	AudioQueueFrames int `json:"audio_queue_frames"`
}

const (
	defaultASRURL            = "wss://api.telnyx.com/v2/speech-to-text/transcription"
	asrEngine                = "Deepgram"
	defaultASRModel          = "nova-3"
	defaultEndpointingMs     = 300
	defaultFinalizeTimeout   = 1500 * time.Millisecond
	defaultKeepAliveInterval = 3 * time.Second
	defaultAudioQueueFrames  = 500 // 10 s of 20 ms frames
	asrEventQueue            = 32
	// asrReadLimit bounds a single inbound frame. A long segment's word list
	// can exceed the library's 32 KiB default.
	asrReadLimit = 1 << 20
)

const (
	finalizeMsg    = `{"type":"Finalize"}`
	keepAliveMsg   = `{"type":"KeepAlive"}`
	closeStreamMsg = `{"type":"CloseStream"}`
)

func (o *ASROptions) applyDefaults() {
	if o.URL == "" {
		o.URL = defaultASRURL
	}
	if o.Model == "" {
		o.Model = defaultASRModel
	}
	if o.EndpointingMs == 0 {
		o.EndpointingMs = defaultEndpointingMs
	}
	if o.ConnectTimeout == 0 {
		o.ConnectTimeout = config.Duration(defaultConnectTimeout)
	}
	if o.FinalizeTimeout == 0 {
		o.FinalizeTimeout = config.Duration(defaultFinalizeTimeout)
	}
	if o.KeepAliveInterval == 0 {
		o.KeepAliveInterval = config.Duration(defaultKeepAliveInterval)
	}
	if o.AudioQueueFrames == 0 {
		o.AudioQueueFrames = defaultAudioQueueFrames
	}
}

func init() {
	provider.Register(provider.KindASR, Name, func(apiKey string, raw json.RawMessage) (provider.Provider, error) {
		var o ASROptions
		if len(raw) > 0 {
			if err := json.Unmarshal(raw, &o); err != nil {
				return nil, fmt.Errorf("telnyx asr options: %w", err)
			}
		}
		return NewASR(apiKey, o), nil
	})
}

// ASR is the streaming recognition provider.
type ASR struct {
	apiKey string
	opts   ASROptions
}

// NewASR builds the provider with defaults applied.
func NewASR(apiKey string, o ASROptions) *ASR {
	o.applyDefaults()
	return &ASR{apiKey: apiKey, opts: o}
}

// Kind implements provider.Provider.
func (a *ASR) Kind() provider.Kind { return provider.KindASR }

// OpenStream implements provider.ASR: it dials Telnyx (bounded by
// connect_timeout) and starts the reader and writer goroutines.
func (a *ASR) OpenStream(ctx context.Context, cfg provider.ASRConfig) (provider.ASRStream, error) {
	model := firstNonEmpty(cfg.Model, a.opts.Model)
	rate := cfg.SampleRate
	if rate == 0 {
		rate = audio.SampleRate
	}
	query := map[string]string{
		"transcription_engine": asrEngine,
		"model":                model,
		"input_format":         "linear16",
		"sample_rate":          strconv.Itoa(rate),
		"interim_results":      "true",
		"endpointing":          strconv.Itoa(a.opts.EndpointingMs),
	}
	if lang := firstNonEmpty(cfg.Language, a.opts.Language); lang != "" {
		query["language"] = lang
	}
	conn, err := dial(ctx, a.opts.URL, a.apiKey, query, a.opts.ConnectTimeout.Std())
	if err != nil {
		return nil, err
	}
	conn.SetReadLimit(asrReadLimit)
	sctx, scancel := context.WithCancel(ctx)
	s := &asrStream{
		opts:      a.opts,
		conn:      conn,
		ctx:       sctx,
		cancel:    scancel,
		in:        make(chan []byte, a.opts.AudioQueueFrames),
		ctl:       make(chan string, 4),
		events:    make(chan provider.ASREvent, asrEventQueue),
		done:      make(chan struct{}),
		closeSent: make(chan struct{}),
		openedAt:  time.Now(),
	}
	slog.Debug("telnyx asr stream opened", "provider", Name, "model", model, "sample_rate", rate)
	go s.reader()
	go s.writer()
	return s, nil
}

// ---- stream ----------------------------------------------------------------

type asrStream struct {
	opts   ASROptions
	conn   *websocket.Conn
	ctx    context.Context
	cancel context.CancelFunc
	in     chan []byte
	ctl    chan string // control JSON messages
	events chan provider.ASREvent
	done   chan struct{}

	closeSent chan struct{} // closed by the writer once CloseStream is on the wire
	openedAt  time.Time

	mu            sync.Mutex
	finalizeTimer *time.Timer // non-nil while a Finalize is unanswered
	closed        bool
}

// asrMessage is one server frame (never exported).
type asrMessage struct {
	Transcript   string `json:"transcript"`
	IsFinal      bool   `json:"is_final"`
	SpeechFinal  bool   `json:"speech_final"`
	UtteranceEnd bool   `json:"utterance_end"`
	Words        []struct {
		Start float64 `json:"start"` // seconds on the stream's audio timeline
		End   float64 `json:"end"`
	} `json:"words"`
	Errors []struct {
		Code   string `json:"code"`
		Title  string `json:"title"`
		Detail string `json:"detail"`
	} `json:"errors"`
}

// PushAudio implements provider.ASRStream; it never blocks on the network.
func (s *asrStream) PushAudio(pcm []byte) error {
	if s.ctx.Err() != nil {
		return s.ctx.Err()
	}
	select {
	case s.in <- pcm:
		return nil
	default:
		return &provider.Error{Provider: Name, Kind: provider.ErrTransient, Err: errors.New("audio queue full: socket writer stalled")}
	}
}

// Finalize implements provider.ASRStream.
func (s *asrStream) Finalize() error {
	if s.ctx.Err() != nil {
		return s.ctx.Err()
	}
	s.mu.Lock()
	if s.finalizeTimer != nil {
		s.finalizeTimer.Stop()
	}
	s.finalizeTimer = time.AfterFunc(s.opts.FinalizeTimeout.Std(), s.finalizeTimedOut)
	s.mu.Unlock()
	select {
	case s.ctl <- finalizeMsg:
	case <-s.ctx.Done():
		return s.ctx.Err()
	}
	return nil
}

func (s *asrStream) finalizeTimedOut() {
	if !s.takeFinalize() {
		return
	}
	slog.Debug("telnyx finalize timed out", "provider", Name)
	s.emit(provider.ASREvent{Kind: provider.ASREndOfTurn})
}

// takeFinalize clears a pending Finalize and reports whether there was one.
func (s *asrStream) takeFinalize() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.finalizeTimer == nil {
		return false
	}
	s.finalizeTimer.Stop()
	s.finalizeTimer = nil
	return true
}

// Events implements provider.ASRStream.
func (s *asrStream) Events() <-chan provider.ASREvent { return s.events }

// Close implements provider.ASRStream: CloseStream is sent best-effort,
// then the socket is torn down and every goroutine reclaimed.
func (s *asrStream) Close() error {
	s.mu.Lock()
	already := s.closed
	s.closed = true
	if s.finalizeTimer != nil {
		s.finalizeTimer.Stop()
		s.finalizeTimer = nil
	}
	s.mu.Unlock()
	if !already {
		// Let the writer put CloseStream on the wire (bounded by
		// connect_timeout) before tearing the socket down.
		select {
		case s.ctl <- closeStreamMsg:
			select {
			case <-s.closeSent:
			case <-s.done:
			case <-time.After(s.opts.ConnectTimeout.Std()):
			}
		case <-s.done:
		}
		s.cancel()
	}
	<-s.done
	return nil
}

func (s *asrStream) emit(ev provider.ASREvent) bool {
	select {
	case s.events <- ev:
		return true
	case <-s.ctx.Done():
		return false
	}
}

// writer owns conn.Write: audio, control messages and keep-alives. A failed
// write closes the socket, so the reader reports it.
func (s *asrStream) writer() {
	keepalive := time.NewTicker(s.opts.KeepAliveInterval.Std())
	defer keepalive.Stop()
	idle := true
	write := func(typ websocket.MessageType, data []byte) bool {
		if err := s.conn.Write(s.ctx, typ, data); err != nil {
			s.conn.CloseNow() //nolint:errcheck
			return false
		}
		return true
	}
	for {
		select {
		case <-s.ctx.Done():
			return
		case pcm := <-s.in:
			idle = false
			if !write(websocket.MessageBinary, pcm) {
				return
			}
		case msg := <-s.ctl:
			// Audio pushed before the control message goes out first.
			for len(s.in) > 0 {
				if !write(websocket.MessageBinary, <-s.in) {
					return
				}
			}
			if !write(websocket.MessageText, []byte(msg)) {
				return
			}
			if msg == closeStreamMsg {
				close(s.closeSent)
				return
			}
		case <-keepalive.C:
			if idle {
				if !write(websocket.MessageText, []byte(keepAliveMsg)) {
					return
				}
			}
			idle = true
		}
	}
}

// reader owns conn.Read and maps messages to ASR events. It closes the
// socket and the events channel on exit.
func (s *asrStream) reader() {
	defer close(s.done)
	defer close(s.events)
	defer s.conn.CloseNow() //nolint:errcheck
	defer s.cancel()
	reason := "cancelled"
	defer func() {
		slog.Debug("telnyx asr stream closed", "provider", Name, "reason", reason, "lifetime_ms", time.Since(s.openedAt).Milliseconds())
	}()
	for {
		typ, data, err := s.conn.Read(s.ctx)
		if err != nil {
			if s.ctx.Err() != nil {
				return // cancelled or closed by us
			}
			s.mu.Lock()
			closed := s.closed
			s.mu.Unlock()
			if closed || websocket.CloseStatus(err) == websocket.StatusNormalClosure {
				reason = "closed"
				return
			}
			reason = "error"
			s.emit(provider.ASREvent{Kind: provider.ASRError, Err: &provider.Error{Provider: Name, Kind: provider.ErrTransient, Err: err}})
			return
		}
		if typ != websocket.MessageText {
			continue
		}
		var m asrMessage
		if err := json.Unmarshal(data, &m); err != nil {
			continue
		}
		if !s.handle(m) {
			return
		}
	}
}

// handle maps one message and reports whether the reader should continue.
func (s *asrStream) handle(m asrMessage) bool {
	if len(m.Errors) > 0 {
		e := m.Errors[0]
		s.emit(provider.ASREvent{Kind: provider.ASRError, Err: &provider.Error{Provider: Name, Kind: provider.ErrFatal,
			Err: fmt.Errorf("%s %s: %s", e.Code, e.Title, e.Detail)}})
		return false
	}
	switch {
	case m.UtteranceEnd:
		return s.emit(provider.ASREvent{Kind: provider.ASREndOfTurn})
	case !m.IsFinal:
		if m.Transcript != "" {
			return s.emit(provider.ASREvent{Kind: provider.ASRPartial, Text: m.Transcript})
		}
		return true
	}
	if m.Transcript == "" {
		// Empty finals also arrive during silence; only one marked
		// speech_final answers a Finalize that had nothing pending.
		if m.SpeechFinal && s.takeFinalize() {
			return s.emit(provider.ASREvent{Kind: provider.ASREndOfTurn})
		}
		return true
	}
	// The reply to a Finalize is not always marked speech_final, so any
	// transcript final satisfies it.
	s.takeFinalize()
	ev := provider.ASREvent{Kind: provider.ASRFinal, Text: m.Transcript}
	if n := len(m.Words); n > 0 {
		ev.StartMs, ev.EndMs = int(m.Words[0].Start*1000), int(m.Words[n-1].End*1000)
	}
	if !s.emit(ev) {
		return false
	}
	if m.SpeechFinal {
		return s.emit(provider.ASREvent{Kind: provider.ASREndOfTurn})
	}
	return true
}

var _ provider.ASRStream = (*asrStream)(nil)
