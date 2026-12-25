// Package telnyx implements the ASR and TTS providers on Telnyx's streaming
// speech WebSockets, both registered as "telnyx". There is no telnyx LLM
// provider: Telnyx inference is OpenAI-compatible, so the openai provider
// with base_url set covers it (config.telnyx.example.json).
//
// ASR (/v2/speech-to-text/transcription) runs the gateway's Deepgram engine,
// because the session needs interim results and a Finalize message, and
// Telnyx documents both for that engine. Mapping: non-final transcripts →
// Partial; is_final → Final; speech_final / utterance_end → EndOfTurn.
// Telnyx does not mark the reply to a Finalize, and does not always set
// speech_final on it: the first non-empty final (or empty speech_final) after
// a Finalize satisfies it, and EndOfTurn is synthesized after
// finalize_timeout when neither arrives.
//
// TTS (/v2/text-to-speech/speech) holds one socket per synthesis stream.
// Every segment is sent with flush. The stream ends when the service closes
// the socket after the end-of-sequence message and a final frame.
// disable_cache=true is always
// sent, so audio arrives only in streamed frames. The adapter needs raw PCM:
// Telnyx.Qwen3TTS voices stream it, and a voice that answers with encoded
// audio in its text frame (Telnyx.KokoroTTS returns MP3) fails the stream.
//
// Reference: https://developers.telnyx.com/docs/voice/stt/websocket-streaming
// and https://developers.telnyx.com/docs/voice/tts/websocket-streaming
//
// Layering: telnyx imports provider, config and audio only. Telnyx wire
// shapes never leave the package; ctx cancellation closes the socket.
package telnyx
