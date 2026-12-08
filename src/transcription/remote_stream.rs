//! Real-time remote streaming speech-to-text over WebSocket (`ws://...`).
//!
//! Plugs behind Hex's existing `StreamFeed` seam so live text, vocabulary,
//! cleanup, and automatic fallback to local models all keep working while
//! moving continuous streaming ASR work off the laptop.
//!
//! Wire format (stream-asr `PROTOCOL.md`):
//! - Opening JSON text frame:
//!   `{"type":"start","sample_rate":16000,"channels":1,"encoding":"pcm_s16le","vocabulary":[...]}`
//! - Client streams 16 kHz mono signed 16-bit little-endian PCM in Binary frames.
//! - Server emits JSON text frames:
//!   `{"type":"ready",...}`
//!   `{"type":"partial","text":"...","committed":"...","tentative":"..."}`
//!   `{"type":"final","text":"..."}`
//!   `{"type":"error","message":"..."}`
//! - Client sends `{"type":"end"}` at key release and waits for `"final"`
//!   (or `{"type":"cancel"}` when dropped before finishing).

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use serde::Deserialize;

use crate::app_settings::RemoteTranscriptionSettings;
use crate::transcription::engine::streaming::StreamFeed;
use crate::transcription::engine::{Partial, Partials};
use crate::transcription::ws_client::{self, Message, WsReader, WsWriter};

/// Short connect timeout so an unreachable server falls back to local immediately.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(1);
/// Socket poll slice on the reader thread so drops/cancellations finish quickly.
const READER_POLL: Duration = Duration::from_millis(50);
/// Write timeout for one PCM16 chunk or control frame.
const WRITE_TIMEOUT: Duration = Duration::from_secs(2);
/// Maximum wait after sending `{"type":"end"}` before falling back to local.
const FINALIZE_TIMEOUT: Duration = Duration::from_millis(2_500);
/// Extra finalize budget when `ready.queued` reports another session holds the GPU.
const QUEUED_FINALIZE_EXTRA: Duration = Duration::from_secs(5);
/// Chunk size when streaming a pre-recorded clip (100 ms at 16 kHz).
const CLIP_CHUNK_SAMPLES: usize = 1_600;

#[derive(Default)]
struct SharedState {
    partial: Partial,
    last_revision: Option<u64>,
    queued: bool,
    final_text: Option<String>,
    error: Option<String>,
    closed: bool,
}

#[derive(Deserialize)]
struct ServerEvent {
    #[serde(rename = "type")]
    kind: String,
    #[serde(default)]
    text: Option<String>,
    #[serde(default)]
    committed: Option<String>,
    #[serde(default)]
    stable: Option<String>,
    #[serde(default)]
    tentative: Option<String>,
    #[serde(default)]
    revision: Option<u64>,
    #[serde(default)]
    queued: Option<bool>,
    #[serde(default)]
    code: Option<String>,
    #[serde(default)]
    message: Option<String>,
    #[serde(default)]
    error: Option<String>,
}

/// Active remote WebSocket ASR stream implementing Hex's `StreamFeed` seam.
pub(crate) struct RemoteStream {
    writer: Arc<Mutex<WsWriter>>,
    shutdown: ws_client::WsShutdown,
    shared: Arc<(Mutex<SharedState>, Condvar)>,
    stop: Arc<AtomicBool>,
    finalized: bool,
    reader: Option<JoinHandle<()>>,
    finalize_timeout: Duration,
}

/// Whether remote streaming STT is currently enabled and configured.
pub(crate) fn active() -> bool {
    crate::app_settings::remote_transcription().stream_active()
}

/// Stream finalize deadline: gives remote streaming (including a queued session)
/// room to finish or emit its own timeout before the engine aborts it.
pub(in crate::transcription) fn finish_deadline(base: Duration) -> Duration {
    if active() {
        base.max(Duration::from_secs(8))
    } else {
        base
    }
}

/// Converts normalized 16 kHz mono f32 samples into signed 16-bit little-endian PCM.
pub(crate) fn f32_to_pcm16le(samples: &[f32]) -> Vec<u8> {
    let mut out = Vec::with_capacity(samples.len() * 2);
    for &sample in samples {
        let clamped = if sample.is_finite() {
            sample.clamp(-1.0, 1.0)
        } else {
            0.0
        };
        let int = (clamped * 32_767.0).round() as i16;
        out.extend_from_slice(&int.to_le_bytes());
    }
    out
}

impl RemoteStream {
    /// Connects to the configured remote streaming ASR server.
    pub(crate) fn connect(
        settings: &RemoteTranscriptionSettings,
        language: &str,
        vocabulary: &[String],
        partials: Option<Partials>,
    ) -> Result<Self, String> {
        let url = settings
            .stream_url
            .as_deref()
            .map(str::trim)
            .filter(|url| !url.is_empty())
            .ok_or_else(|| "remote streaming URL is not configured".to_owned())?;
        let token = settings.resolve_bearer_token()?;
        Self::connect_with_timeouts(
            url,
            settings.allow_plaintext,
            token.as_deref(),
            language,
            if settings.send_vocabulary {
                vocabulary
            } else {
                &[]
            },
            partials,
            CONNECT_TIMEOUT,
            FINALIZE_TIMEOUT,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn connect_with_timeouts(
        url: &str,
        allow_plaintext: bool,
        bearer_token: Option<&str>,
        language: &str,
        vocabulary: &[String],
        partials: Option<Partials>,
        connect_timeout: Duration,
        finalize_timeout: Duration,
    ) -> Result<Self, String> {
        let (mut writer, reader, shutdown) = ws_client::connect(
            url,
            allow_plaintext,
            bearer_token,
            connect_timeout,
            WRITE_TIMEOUT,
            || false,
        )?;

        let start = build_start_message(language, vocabulary);
        writer.send_text(&start)?;

        let writer = Arc::new(Mutex::new(writer));
        let shared = Arc::new((Mutex::new(SharedState::default()), Condvar::new()));
        let stop = Arc::new(AtomicBool::new(false));
        let reader_handle = spawn_reader(
            reader,
            writer.clone(),
            shared.clone(),
            stop.clone(),
            partials,
        )?;

        Ok(Self {
            writer,
            shutdown,
            shared,
            stop,
            finalized: false,
            reader: Some(reader_handle),
            finalize_timeout,
        })
    }

    fn check_alive(&self) -> Result<(), String> {
        let state = self
            .shared
            .0
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        if let Some(error) = &state.error {
            return Err(error.clone());
        }
        if state.closed && state.final_text.is_none() {
            return Err("remote streaming server closed the connection".into());
        }
        Ok(())
    }
}

impl StreamFeed for RemoteStream {
    fn feed(&mut self, samples: &[f32]) -> Result<(), String> {
        self.check_alive()?;
        if samples.is_empty() {
            return Ok(());
        }
        let pcm = f32_to_pcm16le(samples);
        self.writer
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .send_binary(&pcm)
    }

    fn finalize(&mut self) -> Result<String, String> {
        self.finalized = true;
        self.check_alive()?;
        let write_result = {
            let mut writer = self
                .writer
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            writer.send_text(r#"{"type":"end"}"#)
        };
        let (lock, condvar) = &*self.shared;
        if let Err(write_error) = write_result {
            let state = lock.lock().unwrap_or_else(|error| error.into_inner());
            if let Some(error) = state.error.clone() {
                return Err(error);
            }
            return Err(write_error);
        }
        let started = Instant::now();
        let mut state = lock.lock().unwrap_or_else(|error| error.into_inner());
        loop {
            if let Some(text) = state.final_text.take() {
                return Ok(tidy_final_text(&text));
            }
            if let Some(error) = state.error.clone() {
                return Err(error);
            }
            if state.closed {
                return Err("remote streaming server closed before sending final text".into());
            }
            let timeout = if state.queued {
                self.finalize_timeout.saturating_add(QUEUED_FINALIZE_EXTRA)
            } else {
                self.finalize_timeout
            };
            let remaining = timeout.saturating_sub(started.elapsed());
            if remaining.is_zero() {
                return Err(format!(
                    "remote streaming server timed out waiting for final text after {} ms",
                    timeout.as_millis()
                ));
            }
            let (next, _) = condvar
                .wait_timeout(state, remaining)
                .unwrap_or_else(|error| error.into_inner());
            state = next;
        }
    }

    fn partial(&self) -> Partial {
        self.shared
            .0
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .partial
            .clone()
    }
}

impl Drop for RemoteStream {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        self.shutdown.shutdown();
        {
            let mut writer = self
                .writer
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            if !self.finalized {
                let _ = writer.send_text(r#"{"type":"cancel"}"#);
            }
            let _ = writer.send_close();
            writer.shutdown();
        }
        if let Some(handle) = self.reader.take() {
            let _ = handle.join();
        }
    }
}

/// Streams a complete 16 kHz mono clip through the remote WebSocket server and
/// returns its final text (`hex transcribe` in `stream` mode).
pub(crate) fn transcribe_clip(
    settings: &RemoteTranscriptionSettings,
    samples: &[f32],
    language: &str,
    vocabulary: &[String],
) -> Result<String, String> {
    let url = settings
        .stream_url
        .as_deref()
        .map(str::trim)
        .filter(|url| !url.is_empty())
        .ok_or_else(|| "remote streaming URL is not configured".to_owned())?;
    let token = settings.resolve_bearer_token()?;
    let audio_ms = (samples.len() as u64 * 1_000) / 16_000;
    let clip_timeout = Duration::from_secs(5) + Duration::from_millis(audio_ms / 2);
    let mut stream = RemoteStream::connect_with_timeouts(
        url,
        settings.allow_plaintext,
        token.as_deref(),
        language,
        if settings.send_vocabulary {
            vocabulary
        } else {
            &[]
        },
        None,
        CONNECT_TIMEOUT,
        clip_timeout,
    )?;
    for chunk in samples.chunks(CLIP_CHUNK_SAMPLES) {
        stream.feed(chunk)?;
    }
    stream.finalize()
}

fn build_start_message(_language: &str, vocabulary: &[String]) -> String {
    if vocabulary.is_empty() {
        serde_json::json!({
            "type": "start",
            "sample_rate": 16_000,
            "channels": 1,
            "encoding": "pcm_s16le",
        })
        .to_string()
    } else {
        serde_json::json!({
            "type": "start",
            "sample_rate": 16_000,
            "channels": 1,
            "encoding": "pcm_s16le",
            "vocabulary": vocabulary,
        })
        .to_string()
    }
}

fn tidy_final_text(raw: &str) -> String {
    let text = crate::transcription::cjk_spacing::tidy(raw.trim());
    let text = crate::transcription::subtitle_credits::strip(&text).map_or(text, |(kept, _)| kept);
    crate::dictation::vocabulary::correct_sounds_like_text(&text)
}

fn spawn_reader(
    mut reader: WsReader,
    writer: Arc<Mutex<WsWriter>>,
    shared: Arc<(Mutex<SharedState>, Condvar)>,
    stop: Arc<AtomicBool>,
    partials: Option<Partials>,
) -> Result<JoinHandle<()>, String> {
    reader.set_read_timeout(READER_POLL);
    thread::Builder::new()
        .name("remote-asr-reader".into())
        .spawn(move || {
            let (lock, condvar) = &*shared;
            while !stop.load(Ordering::Acquire) {
                match reader.read_message(&stop) {
                    Ok(None) => continue,
                    Ok(Some(Message::Ping(payload))) => {
                        let _ = writer
                            .lock()
                            .unwrap_or_else(|error| error.into_inner())
                            .send_pong(&payload);
                    }
                    Ok(Some(Message::Pong(_))) | Ok(Some(Message::Binary(_))) => {}
                    Ok(Some(Message::Close(_))) => {
                        let mut state = lock.lock().unwrap_or_else(|error| error.into_inner());
                        state.closed = true;
                        condvar.notify_all();
                        break;
                    }
                    Ok(Some(Message::Text(text))) => {
                        if handle_server_event(&text, lock, condvar, partials.as_ref()) {
                            break;
                        }
                    }
                    Err(error) => {
                        let mut state = lock.lock().unwrap_or_else(|error| error.into_inner());
                        if !stop.load(Ordering::Acquire) && state.final_text.is_none() {
                            state.error.get_or_insert(error);
                        }
                        state.closed = true;
                        condvar.notify_all();
                        break;
                    }
                }
            }
        })
        .map_err(|error| format!("could not spawn remote ASR reader thread: {error}"))
}

/// Runs stream `id` through the remote WebSocket ASR server when enabled and
/// reachable, returning `Some(outcome)`; returns `None` to fall through to local.
pub(in crate::transcription) fn run_worker_stream(
    id: u64,
    partials: Option<&Partials>,
    commands: &std::sync::mpsc::Receiver<crate::transcription::engine::Command>,
    stalled: &AtomicBool,
    next: &mut std::collections::VecDeque<crate::transcription::engine::Command>,
) -> Option<RemoteWorkerOutcome> {
    let (ended, _) = try_run_worker_stream(id, partials, commands, stalled, next)?;
    Some(finish_worker_stream(ended, partials, next))
}

fn try_run_worker_stream(
    id: u64,
    partials: Option<&Partials>,
    commands: &std::sync::mpsc::Receiver<crate::transcription::engine::Command>,
    stalled: &AtomicBool,
    next: &mut std::collections::VecDeque<crate::transcription::engine::Command>,
) -> Option<(crate::transcription::engine::StreamEnd, Instant)> {
    let settings = crate::app_settings::remote_transcription();
    if !settings.stream_active() {
        return None;
    }
    let (_, selection) = crate::app_settings::transcription_selection();
    let vocab = crate::dictation::vocabulary::remote_stream_terms();
    let begun = Instant::now();
    let mut remote =
        match RemoteStream::connect(&settings, &selection.language, &vocab, partials.cloned()) {
            Ok(stream) => stream,
            Err(reason) => {
                tracing::warn!(%reason, "remote streaming ASR unreachable; falling back to local");
                return None;
            }
        };
    let mut stats = crate::transcription::engine::streaming::FeedStats::default();
    let ended = crate::transcription::engine::streaming::drive_stream(
        id,
        &mut remote,
        commands,
        stalled,
        partials,
        next,
        &mut stats,
    );
    tracing::info!(
        stream_ms = begun.elapsed().as_millis(),
        feeds = stats.feeds,
        feed_ms = stats.feed_ms,
        partials = stats.partials,
        "remote streaming ASR session ended"
    );
    Some((ended, begun))
}

/// Payload handed back to the engine worker for local offline fallback.
pub(in crate::transcription) struct RemoteFallback {
    pub(in crate::transcription) clip: Vec<f32>,
    pub(in crate::transcription) offline: crate::transcription::engine::Offline,
    pub(in crate::transcription) reason: String,
    pub(in crate::transcription) started: Instant,
    pub(in crate::transcription) job: crate::transcription::engine::Job,
}

/// Outcome of handling a remote streaming session in the engine worker.
pub(in crate::transcription) enum RemoteWorkerOutcome {
    Done,
    Fallback(RemoteFallback),
}

/// Completes a finished/interrupted remote stream session, returning `Fallback`
/// when the worker should fall back to local offline transcription on `clip`.
fn finish_worker_stream(
    ended: crate::transcription::engine::StreamEnd,
    partials: Option<&Partials>,
    next: &mut std::collections::VecDeque<crate::transcription::engine::Command>,
) -> RemoteWorkerOutcome {
    use crate::transcription::engine::{Source, StreamEnd, Transcribed};
    match ended {
        StreamEnd::Finished {
            result: Ok(text),
            job,
            started,
            ..
        } => {
            job.finish(Ok(Transcribed {
                model: None,
                text,
                source: Source::RemoteStream,
                finish_ms: started.elapsed().as_millis() as u64,
            }));
            RemoteWorkerOutcome::Done
        }
        StreamEnd::Finished {
            result: Err(_),
            job,
            ..
        } if job.is_cancelled() => {
            job.finish(Err("transcription was abandoned".into()));
            RemoteWorkerOutcome::Done
        }
        StreamEnd::Finished {
            result: Err(reason),
            clip,
            offline,
            job,
            started,
        } => {
            tracing::warn!(%reason, "remote stream failed; falling back to local");
            RemoteWorkerOutcome::Fallback(RemoteFallback {
                clip,
                offline,
                reason,
                started,
                job,
            })
        }
        StreamEnd::Interrupted(cmd) => {
            if let Some(partials) = partials {
                partials.publish(Partial::default());
            }
            next.push_back(cmd);
            RemoteWorkerOutcome::Done
        }
        StreamEnd::Cancelled | StreamEnd::Disconnected => RemoteWorkerOutcome::Done,
    }
}

/// Processes one server JSON text frame; returns `true` once a terminal event
/// (`final` or `error`) has been recorded.
fn handle_server_event(
    payload: &str,
    lock: &Mutex<SharedState>,
    condvar: &Condvar,
    partials: Option<&Partials>,
) -> bool {
    let Ok(event) = serde_json::from_str::<ServerEvent>(payload) else {
        tracing::debug!("ignored unreadable JSON event from remote ASR server");
        return false;
    };
    match event.kind.as_str() {
        "ready" => {
            if let Some(queued) = event.queued {
                let mut state = lock.lock().unwrap_or_else(|error| error.into_inner());
                state.queued = queued;
                condvar.notify_all();
            }
            false
        }
        "partial" => {
            let stable = event.committed.or(event.stable);
            let next = if stable.is_some() || event.tentative.is_some() {
                Partial {
                    stable: stable.unwrap_or_default().trim_start().to_owned(),
                    tentative: event.tentative.unwrap_or_default(),
                }
            } else {
                Partial {
                    stable: event.text.unwrap_or_default().trim().to_owned(),
                    tentative: String::new(),
                }
            };
            let next = crate::transcription::cjk_spacing::tidy_partial(next);
            let accepted = {
                let mut state = lock.lock().unwrap_or_else(|error| error.into_inner());
                // Revisions may skip values; reject only strictly older revisions.
                if let (Some(rev), Some(last)) = (event.revision, state.last_revision)
                    && rev < last
                {
                    false
                } else {
                    if let Some(rev) = event.revision {
                        state.last_revision = Some(rev);
                    }
                    state.partial = next.clone();
                    true
                }
            };
            if accepted && let Some(partials) = partials {
                partials.publish(next);
            }
            false
        }
        "final" => {
            let text = event.text.unwrap_or_default();
            let mut state = lock.lock().unwrap_or_else(|error| error.into_inner());
            state.final_text = Some(text);
            condvar.notify_all();
            true
        }
        "cancelled" => {
            let mut state = lock.lock().unwrap_or_else(|error| error.into_inner());
            state
                .error
                .get_or_insert_with(|| "remote ASR utterance was cancelled".into());
            condvar.notify_all();
            true
        }
        "error" => {
            let body = event
                .message
                .or(event.error)
                .unwrap_or_else(|| "remote ASR server reported an error".into());
            let message = match event.code.as_deref().filter(|code| !code.is_empty()) {
                Some(code) => format!("{code}: {body}"),
                None => body,
            };
            let mut state = lock.lock().unwrap_or_else(|error| error.into_inner());
            state.error.get_or_insert(message);
            condvar.notify_all();
            true
        }
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use std::io::{Read, Write};
    use std::net::{TcpListener, TcpStream};

    use super::*;

    fn read_client_frame(stream: &mut TcpStream) -> Option<(u8, Vec<u8>)> {
        let mut head = [0u8; 2];
        stream.read_exact(&mut head).ok()?;
        let opcode = head[0] & 0x0F;
        let masked = (head[1] & 0x80) != 0;
        let len_code = head[1] & 0x7F;
        let len = match len_code {
            0..=125 => usize::from(len_code),
            126 => {
                let mut ext = [0u8; 2];
                stream.read_exact(&mut ext).ok()?;
                usize::from(u16::from_be_bytes(ext))
            }
            127 => {
                let mut ext = [0u8; 8];
                stream.read_exact(&mut ext).ok()?;
                u64::from_be_bytes(ext) as usize
            }
            _ => unreachable!(),
        };
        let mask = if masked {
            let mut m = [0u8; 4];
            stream.read_exact(&mut m).ok()?;
            Some(m)
        } else {
            None
        };
        let mut payload = vec![0u8; len];
        if len > 0 {
            stream.read_exact(&mut payload).ok()?;
        }
        if let Some(mask) = mask {
            for (i, b) in payload.iter_mut().enumerate() {
                *b ^= mask[i & 3];
            }
        }
        Some((opcode, payload))
    }

    fn send_server_text(stream: &mut TcpStream, text: &str) {
        let bytes = text.as_bytes();
        let mut frame = Vec::with_capacity(bytes.len() + 10);
        frame.push(0x81);
        if bytes.len() < 126 {
            frame.push(bytes.len() as u8);
        } else {
            frame.push(126);
            frame.extend_from_slice(&(bytes.len() as u16).to_be_bytes());
        }
        frame.extend_from_slice(bytes);
        let _ = stream.write_all(&frame);
        let _ = stream.flush();
    }

    fn handshake_server(stream: &mut TcpStream) -> String {
        let mut buf = Vec::new();
        let mut byte = [0u8; 1];
        while !buf.ends_with(b"\r\n\r\n") {
            stream.read_exact(&mut byte).unwrap();
            buf.push(byte[0]);
        }
        let req = String::from_utf8(buf).unwrap();
        let key = req
            .lines()
            .find_map(|line| {
                let (k, v) = line.split_once(':')?;
                k.trim()
                    .eq_ignore_ascii_case("sec-websocket-key")
                    .then(|| v.trim().to_owned())
            })
            .unwrap();
        let accept = ws_client::accept_key(&key);
        let resp = format!(
            "HTTP/1.1 101 Switching Protocols\r\n\
             Upgrade: websocket\r\n\
             Connection: Upgrade\r\n\
             Sec-WebSocket-Accept: {accept}\r\n\r\n"
        );
        stream.write_all(resp.as_bytes()).unwrap();
        stream.flush().unwrap();
        req
    }

    #[test]
    fn streams_pcm16_receives_partials_and_final_text() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = thread::spawn(move || {
            let (mut sock, _) = listener.accept().unwrap();
            let headers = handshake_server(&mut sock);
            assert!(headers.contains("Authorization: Bearer secret-tok"));

            // Expect opening start frame with vocabulary
            let (op, cfg) = read_client_frame(&mut sock).unwrap();
            assert_eq!(op, 0x1);
            let cfg_json: serde_json::Value = serde_json::from_slice(&cfg).unwrap();
            assert_eq!(cfg_json["type"], "start");
            assert_eq!(cfg_json["sample_rate"], 16_000);
            assert_eq!(
                cfg_json["vocabulary"],
                serde_json::json!(["Parakeet", "Hex"])
            );
            send_server_text(&mut sock, r#"{"type":"ready","session_id":"test-1"}"#);

            // Receive first binary PCM16 chunk and emit a partial with committed+tentative
            let (op, audio1) = read_client_frame(&mut sock).unwrap();
            assert_eq!(op, 0x2);
            assert_eq!(audio1.len(), 320); // 160 samples * 2 bytes
            send_server_text(
                &mut sock,
                r#"{"type":"partial","text":"hello world","committed":"hello","tentative":" world"}"#,
            );

            // Wait for end frame and emit final
            let (op, end) = read_client_frame(&mut sock).unwrap();
            assert_eq!(op, 0x1);
            let end_json: serde_json::Value = serde_json::from_slice(&end).unwrap();
            assert_eq!(end_json["type"], "end");
            send_server_text(&mut sock, r#"{"type":"final","text":"Hello world."}"#);
        });

        let partials = Partials::default();
        let mut stream = RemoteStream::connect_with_timeouts(
            &format!("ws://127.0.0.1:{port}/ws"),
            true,
            Some("secret-tok"),
            "en",
            &["Parakeet".into(), "Hex".into()],
            Some(partials.clone()),
            Duration::from_secs(1),
            Duration::from_secs(2),
        )
        .unwrap();

        stream.feed(&vec![0.25; 160]).unwrap();
        // Wait briefly for reader thread to receive partial
        let deadline = Instant::now() + Duration::from_secs(1);
        while stream.partial().stable.is_empty() && Instant::now() < deadline {
            thread::sleep(Duration::from_millis(5));
        }
        assert_eq!(stream.partial().stable, "hello");
        assert_eq!(stream.partial().tentative, " world");

        let final_text = stream.finalize().unwrap();
        assert_eq!(final_text, "Hello world.");
        drop(stream);
        server.join().unwrap();
    }

    #[test]
    fn unreachable_server_returns_error_quickly_for_local_fallback() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        drop(listener);

        let err = RemoteStream::connect_with_timeouts(
            &format!("ws://127.0.0.1:{port}"),
            true,
            None,
            "en",
            &[],
            None,
            Duration::from_millis(300),
            Duration::from_millis(500),
        )
        .err()
        .unwrap();
        assert!(err.contains("could not connect"));
    }

    #[test]
    fn server_error_event_aborts_finalize_for_local_fallback() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = thread::spawn(move || {
            let (mut sock, _) = listener.accept().unwrap();
            let _ = handshake_server(&mut sock);
            let _ = read_client_frame(&mut sock); // start
            let _ = read_client_frame(&mut sock); // end
            send_server_text(
                &mut sock,
                r#"{"type":"error","message":"model overloaded"}"#,
            );
        });

        let mut stream = RemoteStream::connect_with_timeouts(
            &format!("ws://127.0.0.1:{port}"),
            true,
            None,
            "en",
            &[],
            None,
            Duration::from_secs(1),
            Duration::from_secs(1),
        )
        .unwrap();
        let err = stream.finalize().unwrap_err();
        assert!(err.contains("model overloaded"));
        drop(stream);
        server.join().unwrap();
    }

    #[test]
    fn tolerates_skipped_revisions_and_retraction_to_empty() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = thread::spawn(move || {
            let (mut sock, _) = listener.accept().unwrap();
            let _ = handshake_server(&mut sock);
            let _ = read_client_frame(&mut sock); // start
            send_server_text(&mut sock, r#"{"type":"ready","queued":false}"#);
            let _ = read_client_frame(&mut sock); // audio 1
            send_server_text(
                &mut sock,
                r#"{"type":"partial","text":"one","committed":"","tentative":"one","revision":1}"#,
            );
            // Skip revisions 2, 3, 4 and retract to empty, then jump to revision 9
            send_server_text(
                &mut sock,
                r#"{"type":"partial","text":"","committed":"","tentative":"","revision":5}"#,
            );
            send_server_text(
                &mut sock,
                r#"{"type":"partial","text":"hello there","committed":"hello","tentative":" there","revision":9}"#,
            );
            let _ = read_client_frame(&mut sock); // end
            send_server_text(&mut sock, r#"{"type":"final","text":"Hello there."}"#);
        });

        let mut stream = RemoteStream::connect_with_timeouts(
            &format!("ws://127.0.0.1:{port}/v1/stream"),
            true,
            None,
            "en",
            &[],
            None,
            Duration::from_secs(1),
            Duration::from_secs(2),
        )
        .unwrap();
        stream.feed(&vec![0.1; 160]).unwrap();
        let deadline = Instant::now() + Duration::from_secs(1);
        while stream.partial().stable != "hello" && Instant::now() < deadline {
            thread::sleep(Duration::from_millis(5));
        }
        assert_eq!(stream.partial().stable, "hello");
        assert_eq!(stream.partial().tentative, " there");
        assert_eq!(stream.finalize().unwrap(), "Hello there.");
        drop(stream);
        server.join().unwrap();
    }

    #[test]
    fn preserves_server_error_event_followed_immediately_by_close() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = thread::spawn(move || {
            let (mut sock, _) = listener.accept().unwrap();
            let _ = handshake_server(&mut sock);
            let _ = read_client_frame(&mut sock); // start
            send_server_text(
                &mut sock,
                r#"{"type":"error","code":"server_busy","message":"queue full"}"#,
            );
            // Send WebSocket Close frame immediately after error and drop socket
            let _ = sock.write_all(&[0x88, 0x00]);
            let _ = sock.flush();
        });

        let mut stream = RemoteStream::connect_with_timeouts(
            &format!("ws://127.0.0.1:{port}/v1/stream"),
            true,
            None,
            "en",
            &[],
            None,
            Duration::from_secs(1),
            Duration::from_secs(1),
        )
        .unwrap();
        // Wait briefly for error+close to be read before finalize
        thread::sleep(Duration::from_millis(50));
        let err = stream.finalize().unwrap_err();
        assert!(err.contains("server_busy"), "got: {err}");
        assert!(err.contains("queue full"), "got: {err}");
        drop(stream);
        server.join().unwrap();
    }

    #[test]
    fn handles_queued_ready_session_and_waits_for_final() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = thread::spawn(move || {
            let (mut sock, _) = listener.accept().unwrap();
            let _ = handshake_server(&mut sock);
            let _ = read_client_frame(&mut sock); // start
            send_server_text(&mut sock, r#"{"type":"ready","queued":true}"#);
            let (op, audio) = read_client_frame(&mut sock).unwrap();
            assert_eq!(op, 0x2);
            assert_eq!(audio.len(), 320);
            let _ = read_client_frame(&mut sock); // end
            // Simulate waiting behind another session longer than base timeout (100 ms)
            thread::sleep(Duration::from_millis(250));
            send_server_text(&mut sock, r#"{"type":"final","text":"Queued dictation."}"#);
        });

        let mut stream = RemoteStream::connect_with_timeouts(
            &format!("ws://127.0.0.1:{port}/v1/stream"),
            true,
            None,
            "en",
            &[],
            None,
            Duration::from_secs(1),
            Duration::from_millis(100),
        )
        .unwrap();
        // Let ready(queued=true) arrive while audio streams
        thread::sleep(Duration::from_millis(30));
        stream.feed(&vec![0.2; 160]).unwrap();
        assert_eq!(stream.finalize().unwrap(), "Queued dictation.");
        drop(stream);
        server.join().unwrap();
    }

    #[test]
    fn cancelled_terminal_event_unblocks_finalize_cleanly() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = thread::spawn(move || {
            let (mut sock, _) = listener.accept().unwrap();
            let _ = handshake_server(&mut sock);
            let _ = read_client_frame(&mut sock); // start
            send_server_text(&mut sock, r#"{"type":"ready","queued":false}"#);
            let _ = read_client_frame(&mut sock); // end
            send_server_text(&mut sock, r#"{"type":"cancelled"}"#);
        });

        let mut stream = RemoteStream::connect_with_timeouts(
            &format!("ws://127.0.0.1:{port}/v1/stream"),
            true,
            None,
            "en",
            &[],
            None,
            Duration::from_secs(1),
            Duration::from_secs(2),
        )
        .unwrap();
        let err = stream.finalize().unwrap_err();
        assert!(err.contains("cancelled"), "got: {err}");
        drop(stream);
        server.join().unwrap();
    }
}
