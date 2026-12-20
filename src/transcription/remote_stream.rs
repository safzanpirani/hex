//! Real-time remote streaming speech-to-text over WebSocket (`ws://...`,
//! stream-asr Protocol v2).
//!
//! Plugs behind Hex's existing `StreamFeed` seam so live text, vocabulary,
//! cleanup, and automatic fallback to local models all keep working while
//! moving continuous streaming ASR work off the laptop.
//!
//! Protocol v2 contract (stream-asr `PROTOCOL.md`):
//! - Opening JSON text frame:
//!   `{"type":"start","sample_rate":16000,"channels":1,"encoding":"pcm_s16le","vocabulary":[...]}`
//! - Client waits for `{"type":"ready","protocol_version":2,"utterance_id":"...","queued":...}`
//!   before sending any binary PCM16LE audio frames.
//! - Every utterance event (`partial`, `final`, `cancelled`, terminal `error`) is
//!   validated against the bound `utterance_id`.
//! - `{"type":"error","terminal":false,...}` is a non-terminal validation error;
//!   `{"type":"error","terminal":true,"utterance_id":"...",...}` terminates the utterance.
//! - Client sends `{"type":"end","utterance_id":"..."}` at key release and accepts
//!   only a matching `final` received after `end` within one release budget.
//! - One WebSocket per capture; any terminal failure, backpressure, or cancel
//!   shuts down the socket immediately so the engine falls back to local on the
//!   retained full clip.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::mpsc::{self, SyncSender, TrySendError};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use serde::Deserialize;
use transcribe_cpp::CancelToken;

use crate::app_settings::RemoteTranscriptionSettings;
use crate::transcription::engine::streaming::StreamFeed;
use crate::transcription::engine::{Partial, Partials};
use crate::transcription::ws_client::{self, Message, WsReader, WsShutdown, WsWriter};

/// Pinned stream-asr WebSocket wire protocol version.
pub(crate) const PROTOCOL_VERSION: u32 = 2;

/// Short connect + `ready` timeout so an unreachable server falls back locally immediately.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(1);
/// Socket poll slice on the reader thread so drops/cancellations finish quickly.
const READER_POLL: Duration = Duration::from_millis(25);
/// Per-write timeout during normal streaming before declaring backpressure/stall.
const WRITE_TIMEOUT: Duration = Duration::from_secs(1);
/// Maximum wait after release (`finalize`) covering tail + `end` + `final` wait + teardown.
const FINALIZE_TIMEOUT: Duration = Duration::from_millis(2_500);
/// Extra finalize budget when `ready.queued` reports another session holds the GPU.
const QUEUED_FINALIZE_EXTRA: Duration = Duration::from_secs(5);
/// Bounded teardown grace when gracefully cancelling a healthy stream.
const TEARDOWN_TIMEOUT: Duration = Duration::from_millis(120);
/// Bounded outbound queue depth (chunks) for live dictation before abandoning on backpressure.
const MAX_QUEUED_CHUNKS: usize = 16;
/// Bounded queued PCM bytes (~4 s of 16 kHz mono PCM16) for live dictation.
const MAX_QUEUED_AUDIO_BYTES: usize = 128 * 1024;
/// Chunk size when streaming a pre-recorded clip (100 ms at 16 kHz).
const CLIP_CHUNK_SAMPLES: usize = 1_600;

/// Returns whether `language` is supported by the English-only remote streaming server.
pub(crate) fn supports_language(language: &str) -> bool {
    let normalized = language.trim().to_ascii_lowercase();
    normalized == "en" || normalized.starts_with("en-") || normalized.starts_with("en_")
}

/// Whether remote streaming STT is currently enabled, configured, and supports
/// the active transcription language.
pub(crate) fn active() -> bool {
    let settings = crate::app_settings::remote_transcription();
    if !settings.stream_active() {
        return false;
    }
    let (_, selection) = crate::app_settings::transcription_selection();
    supports_language(&selection.language)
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

#[derive(Clone, Copy, Default, Eq, PartialEq)]
enum EndState {
    #[default]
    NotSent,
    Writing,
    Sent,
}

#[derive(Default)]
struct SharedState {
    ready: bool,
    utterance_id: Option<String>,
    queued: bool,
    end_state: EndState,
    release_deadline: Option<Instant>,
    partial: Partial,
    last_revision: Option<u64>,
    final_text: Option<String>,
    error: Option<String>,
    closed: bool,
}

#[derive(Deserialize)]
struct ServerEvent {
    #[serde(rename = "type")]
    kind: String,
    #[serde(default)]
    protocol_version: Option<u32>,
    #[serde(default)]
    utterance_id: Option<String>,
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
    terminal: Option<bool>,
    #[serde(default)]
    code: Option<String>,
}

enum Outbound {
    Audio(Vec<u8>),
    Pong(Vec<u8>),
    End {
        utterance_id: String,
        deadline: Instant,
    },
    CloseAck {
        code: Option<u16>,
        deadline: Instant,
    },
}

/// Active remote WebSocket ASR stream implementing Hex's `StreamFeed` seam.
pub(crate) struct RemoteStream {
    outbound: Option<SyncSender<Outbound>>,
    queued_audio_bytes: Arc<AtomicUsize>,
    shutdown: WsShutdown,
    shared: Arc<(Mutex<SharedState>, Condvar)>,
    stop: Arc<AtomicBool>,
    cancel: CancelToken,
    utterance_id: String,
    reader: Option<JoinHandle<()>>,
    writer: Option<JoinHandle<()>>,
    finalize_timeout: Duration,
}

impl RemoteStream {
    /// Connects to the configured remote streaming ASR server, validates
    /// Protocol v2 `ready`, and binds to the server-assigned `utterance_id`.
    pub(crate) fn connect(
        settings: &RemoteTranscriptionSettings,
        language: &str,
        vocabulary: &[String],
        partials: Option<Partials>,
        cancel: CancelToken,
    ) -> Result<Self, String> {
        if !supports_language(language) {
            return Err("remote streaming ASR only supports English; routing locally".into());
        }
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
            cancel,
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
        cancel: CancelToken,
        connect_timeout: Duration,
        finalize_timeout: Duration,
    ) -> Result<Self, String> {
        if !supports_language(language) {
            return Err("remote streaming ASR only supports English; routing locally".into());
        }
        let connect_deadline = Instant::now() + connect_timeout;
        let (mut ws_writer, reader, shutdown) = ws_client::connect(
            url,
            allow_plaintext,
            bearer_token,
            connect_timeout,
            WRITE_TIMEOUT,
            || cancel.is_cancelled(),
        )?;

        let stop = Arc::new(AtomicBool::new(false));
        let start = build_start_message(vocabulary);
        if let Err(err) = ws_writer.send_text_until(&start, connect_deadline, &stop) {
            shutdown.shutdown();
            return Err(err);
        }

        let shared = Arc::new((Mutex::new(SharedState::default()), Condvar::new()));
        let queued_audio_bytes = Arc::new(AtomicUsize::new(0));
        let (outbound_tx, outbound_rx) = mpsc::sync_channel::<Outbound>(MAX_QUEUED_CHUNKS);

        let writer_handle = spawn_writer(
            ws_writer,
            outbound_rx,
            queued_audio_bytes.clone(),
            shutdown.clone(),
            shared.clone(),
            stop.clone(),
            cancel.clone(),
        )?;

        let reader_handle = spawn_reader(
            reader,
            outbound_tx.clone(),
            shutdown.clone(),
            shared.clone(),
            stop.clone(),
            cancel.clone(),
            partials,
        )?;

        let mut stream = Self {
            outbound: Some(outbound_tx),
            queued_audio_bytes,
            shutdown,
            shared,
            stop,
            cancel,
            utterance_id: String::new(),
            reader: Some(reader_handle),
            writer: Some(writer_handle),
            finalize_timeout,
        };

        // Protocol v2: wait for validated `ready` with protocol_version=2 and
        // `utterance_id` BEFORE allowing any binary PCM to be sent.
        match stream.wait_for_ready(connect_deadline) {
            Ok(utterance_id) => {
                stream.utterance_id = utterance_id;
                Ok(stream)
            }
            Err(reason) => {
                stream.abort_socket(&reason);
                Err(reason)
            }
        }
    }

    fn wait_for_ready(&self, deadline: Instant) -> Result<String, String> {
        let (lock, condvar) = &*self.shared;
        let mut state = lock.lock().unwrap_or_else(|error| error.into_inner());
        loop {
            if self.cancel.is_cancelled() {
                return Err("remote streaming ASR cancelled before ready".into());
            }
            if state.ready {
                return state
                    .utterance_id
                    .clone()
                    .filter(|id| !id.is_empty())
                    .ok_or_else(|| "remote streaming server omitted utterance_id".to_owned());
            }
            if let Some(error) = state.error.clone() {
                return Err(error);
            }
            if state.closed {
                return Err("remote streaming server closed before sending ready".into());
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Err("remote streaming server timed out waiting for ready".into());
            }
            let (next, _) = condvar
                .wait_timeout(state, remaining.min(READER_POLL))
                .unwrap_or_else(|error| error.into_inner());
            state = next;
        }
    }

    fn abort_socket(&mut self, reason: &str) {
        self.stop.store(true, Ordering::Release);
        {
            let (lock, condvar) = &*self.shared;
            let mut state = lock.lock().unwrap_or_else(|error| error.into_inner());
            state.error.get_or_insert_with(|| reason.to_owned());
            state.closed = true;
            condvar.notify_all();
        }
        self.shutdown.shutdown();
    }

    fn check_alive(&self) -> Result<(), String> {
        if self.cancel.is_cancelled() {
            return Err("remote streaming ASR cancelled".into());
        }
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

    /// Streams one clip chunk for `hex transcribe` within an overall clip
    /// deadline, waiting for bounded queue capacity instead of tripping the
    /// live-dictation non-blocking backpressure cap on burst file reads.
    fn feed_clip_until(&mut self, samples: &[f32], deadline: Instant) -> Result<(), String> {
        if samples.is_empty() {
            return Ok(());
        }
        let pcm = f32_to_pcm16le(samples);
        let len = pcm.len();
        loop {
            self.check_alive()?;
            if Instant::now() >= deadline {
                self.abort_socket("remote streaming clip upload timed out");
                return Err("remote streaming clip upload timed out".into());
            }
            let queued = self.queued_audio_bytes.load(Ordering::Acquire);
            if queued.saturating_add(len) <= MAX_QUEUED_AUDIO_BYTES
                && let Some(tx) = &self.outbound
            {
                match tx.try_send(Outbound::Audio(pcm.clone())) {
                    Ok(()) => {
                        self.queued_audio_bytes.fetch_add(len, Ordering::AcqRel);
                        return Ok(());
                    }
                    Err(TrySendError::Full(_)) => {}
                    Err(TrySendError::Disconnected(_)) => {
                        return self
                            .check_alive()
                            .and(Err("remote streaming writer stopped".into()));
                    }
                }
            }
            thread::sleep(Duration::from_millis(5));
        }
    }
}

impl StreamFeed for RemoteStream {
    fn publishes_partials(&self) -> bool {
        true
    }

    fn feed(&mut self, samples: &[f32]) -> Result<(), String> {
        self.check_alive()?;
        if samples.is_empty() {
            return Ok(());
        }
        let pcm = f32_to_pcm16le(samples);
        let len = pcm.len();
        let queued = self.queued_audio_bytes.load(Ordering::Acquire);
        if queued.saturating_add(len) > MAX_QUEUED_AUDIO_BYTES {
            let reason = "remote stream abandoned due to backpressure";
            self.abort_socket(reason);
            return Err(reason.into());
        }
        let Some(tx) = &self.outbound else {
            return Err("remote stream outbound channel closed".into());
        };
        match tx.try_send(Outbound::Audio(pcm)) {
            Ok(()) => {
                self.queued_audio_bytes.fetch_add(len, Ordering::AcqRel);
                Ok(())
            }
            Err(TrySendError::Full(_)) => {
                let reason = "remote stream abandoned due to backpressure";
                self.abort_socket(reason);
                Err(reason.into())
            }
            Err(TrySendError::Disconnected(_)) => self
                .check_alive()
                .and(Err("remote stream writer stopped".into())),
        }
    }

    fn finalize(&mut self) -> Result<String, String> {
        self.check_alive()?;

        // ONE release budget covering remaining queued PCM drain, `end` write,
        // waiting for `final`, and teardown.
        let (lock, condvar) = &*self.shared;
        let release_deadline = {
            let mut state = lock.lock().unwrap_or_else(|error| error.into_inner());
            let timeout = if state.queued {
                self.finalize_timeout.saturating_add(QUEUED_FINALIZE_EXTRA)
            } else {
                self.finalize_timeout
            };
            let deadline = Instant::now() + timeout;
            state.release_deadline = Some(deadline);
            deadline
        };

        let enqueue_result = self.outbound.as_ref().map_or(
            Err(TrySendError::Disconnected(Outbound::End {
                utterance_id: self.utterance_id.clone(),
                deadline: release_deadline,
            })),
            |tx| {
                tx.try_send(Outbound::End {
                    utterance_id: self.utterance_id.clone(),
                    deadline: release_deadline,
                })
            },
        );
        if let Err(err) = enqueue_result {
            let reason = match err {
                TrySendError::Full(_) => "remote stream abandoned due to backpressure at release",
                TrySendError::Disconnected(_) => "remote stream writer closed before end",
            };
            let existing_error = lock
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .error
                .clone();
            let final_err = existing_error.unwrap_or_else(|| reason.to_owned());
            self.abort_socket(&final_err);
            return Err(final_err);
        }

        let outcome = {
            let mut state = lock.lock().unwrap_or_else(|error| error.into_inner());
            loop {
                if let Some(text) = state.final_text.take() {
                    break Ok(tidy_final_text(&text));
                }
                if let Some(error) = state.error.clone() {
                    break Err(error);
                }
                if state.closed {
                    break Err("remote streaming server closed before sending final text".into());
                }
                if self.cancel.is_cancelled() {
                    break Err("remote streaming ASR cancelled during finalize".into());
                }
                let remaining = release_deadline.saturating_duration_since(Instant::now());
                if remaining.is_zero() {
                    break Err("remote streaming server timed out waiting for final text".into());
                }
                let (next, _) = condvar
                    .wait_timeout(state, remaining.min(READER_POLL))
                    .unwrap_or_else(|error| error.into_inner());
                state = next;
            }
        };
        if let Err(ref reason) = outcome {
            self.abort_socket(reason);
        }
        outcome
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
        // Signal stop and shut the socket down BEFORE joining so a full
        // outbound queue or idle reader can never wedge the engine thread.
        self.stop.store(true, Ordering::Release);
        self.outbound.take();
        self.shutdown.shutdown();
        self.shared.1.notify_all();
        let deadline = Instant::now() + TEARDOWN_TIMEOUT;
        if let Some(handle) = self.reader.take() {
            join_bounded(handle, deadline);
        }
        if let Some(handle) = self.writer.take() {
            join_bounded(handle, deadline);
        }
    }
}

fn join_bounded(handle: JoinHandle<()>, deadline: Instant) {
    while !handle.is_finished() && Instant::now() < deadline {
        thread::sleep(Duration::from_millis(2));
    }
    if handle.is_finished() {
        let _ = handle.join();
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
    if !supports_language(language) {
        return Err("remote streaming ASR only supports English; routing locally".into());
    }
    let url = settings
        .stream_url
        .as_deref()
        .map(str::trim)
        .filter(|url| !url.is_empty())
        .ok_or_else(|| "remote streaming URL is not configured".to_owned())?;
    let token = settings.resolve_bearer_token()?;
    let audio_ms = (samples.len() as u64 * 1_000) / 16_000;
    let clip_timeout = Duration::from_secs(5) + Duration::from_millis(audio_ms / 2);
    let upload_deadline = Instant::now() + clip_timeout;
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
        CancelToken::new(),
        CONNECT_TIMEOUT,
        clip_timeout,
    )?;
    for chunk in samples.chunks(CLIP_CHUNK_SAMPLES) {
        stream.feed_clip_until(chunk, upload_deadline)?;
    }
    stream.finalize()
}

fn build_start_message(vocabulary: &[String]) -> String {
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

fn classify_server_error_code(code: Option<&str>) -> &'static str {
    match code.map(str::trim) {
        Some("server_busy") => "server_busy",
        Some("engine_unhealthy") => "engine_unhealthy",
        Some("session_too_long") => "session_too_long",
        Some("idle_timeout") => "idle_timeout",
        Some("queue_timeout") => "queue_timeout",
        Some("lease_timeout") => "lease_timeout",
        Some("finalize_timeout") => "finalize_timeout",
        Some("inference_timeout") => "inference_timeout",
        Some("inference_error") => "inference_error",
        Some("invalid_json") => "invalid_json",
        Some("invalid_message") => "invalid_message",
        Some("unknown_type") => "unknown_type",
        Some("invalid_geometry") => "invalid_geometry",
        Some("invalid_final_mode") => "invalid_final_mode",
        Some("invalid_audio_format") => "invalid_audio_format",
        Some("invalid_vocabulary") => "invalid_vocabulary",
        Some("start_error") => "start_error",
        _ => "server_error",
    }
}

fn spawn_writer(
    mut writer: WsWriter,
    rx: mpsc::Receiver<Outbound>,
    queued_audio_bytes: Arc<AtomicUsize>,
    shutdown: WsShutdown,
    shared: Arc<(Mutex<SharedState>, Condvar)>,
    stop: Arc<AtomicBool>,
    cancel: CancelToken,
) -> Result<JoinHandle<()>, String> {
    thread::Builder::new()
        .name("remote-asr-writer".into())
        .spawn(move || {
            let (lock, condvar) = &*shared;
            loop {
                if stop.load(Ordering::Acquire) || cancel.is_cancelled() {
                    break;
                }
                let msg = match rx.recv_timeout(READER_POLL) {
                    Ok(msg) => msg,
                    Err(mpsc::RecvTimeoutError::Timeout) => continue,
                    Err(mpsc::RecvTimeoutError::Disconnected) => break,
                };
                if stop.load(Ordering::Acquire) || cancel.is_cancelled() {
                    break;
                }
                let release_cap = lock
                    .lock()
                    .unwrap_or_else(|error| error.into_inner())
                    .release_deadline;
                let result = match msg {
                    Outbound::Audio(pcm) => {
                        let len = pcm.len();
                        let deadline = release_cap.map_or(Instant::now() + WRITE_TIMEOUT, |cap| {
                            cap.min(Instant::now() + WRITE_TIMEOUT)
                        });
                        let res = writer.send_binary_until(&pcm, deadline, &stop);
                        queued_audio_bytes.fetch_sub(len, Ordering::AcqRel);
                        res
                    }
                    Outbound::Pong(payload) => {
                        let deadline = release_cap.map_or(Instant::now() + WRITE_TIMEOUT, |cap| {
                            cap.min(Instant::now() + WRITE_TIMEOUT)
                        });
                        writer.send_pong_until(&payload, deadline, &stop)
                    }
                    Outbound::End {
                        utterance_id,
                        deadline,
                    } => {
                        {
                            let mut state = lock.lock().unwrap_or_else(|e| e.into_inner());
                            if state.closed || state.error.is_some() {
                                break;
                            }
                            state.end_state = EndState::Writing;
                        }
                        let frame = serde_json::json!({
                            "type": "end",
                            "utterance_id": utterance_id,
                        })
                        .to_string();
                        let res = writer.send_text_until(&frame, deadline, &stop);
                        if res.is_ok() {
                            let mut state = lock.lock().unwrap_or_else(|e| e.into_inner());
                            state.end_state = EndState::Sent;
                            condvar.notify_all();
                        }
                        res
                    }
                    Outbound::CloseAck { code, deadline } => {
                        let _ = writer.send_close_code_until(code, deadline, &stop);
                        break;
                    }
                };
                if let Err(error) = result {
                    if !stop.load(Ordering::Acquire) {
                        let mut state = lock.lock().unwrap_or_else(|e| e.into_inner());
                        if state.final_text.is_none() {
                            state.error.get_or_insert(error);
                        }
                        state.closed = true;
                        condvar.notify_all();
                        shutdown.shutdown();
                    }
                    break;
                }
            }
            if cancel.is_cancelled() {
                let mut state = lock.lock().unwrap_or_else(|e| e.into_inner());
                state
                    .error
                    .get_or_insert_with(|| "remote streaming ASR cancelled".into());
                state.closed = true;
                condvar.notify_all();
                stop.store(true, Ordering::Release);
            }
            writer.shutdown();
        })
        .map_err(|_| "could not spawn remote ASR writer thread".to_owned())
}

fn spawn_reader(
    mut reader: WsReader,
    outbound: SyncSender<Outbound>,
    shutdown: WsShutdown,
    shared: Arc<(Mutex<SharedState>, Condvar)>,
    stop: Arc<AtomicBool>,
    cancel: CancelToken,
    partials: Option<Partials>,
) -> Result<JoinHandle<()>, String> {
    reader.set_read_timeout(READER_POLL);
    thread::Builder::new()
        .name("remote-asr-reader".into())
        .spawn(move || {
            let (lock, condvar) = &*shared;
            while !stop.load(Ordering::Acquire) {
                if cancel.is_cancelled() {
                    let mut state = lock.lock().unwrap_or_else(|e| e.into_inner());
                    state
                        .error
                        .get_or_insert_with(|| "remote streaming ASR cancelled".into());
                    state.closed = true;
                    condvar.notify_all();
                    stop.store(true, Ordering::Release);
                    shutdown.shutdown();
                    break;
                }
                match reader.read_message(&stop) {
                    Ok(None) => continue,
                    Ok(Some(Message::Ping(payload))) => {
                        let _ = outbound.try_send(Outbound::Pong(payload));
                    }
                    Ok(Some(Message::Pong(_))) | Ok(Some(Message::Binary(_))) => {}
                    Ok(Some(Message::Close(code))) => {
                        let _ = outbound.try_send(Outbound::CloseAck {
                            code: code.or(Some(1000)),
                            deadline: Instant::now() + TEARDOWN_TIMEOUT,
                        });
                        let mut state = lock.lock().unwrap_or_else(|e| e.into_inner());
                        state.closed = true;
                        condvar.notify_all();
                        break;
                    }
                    Ok(Some(Message::Text(text))) => {
                        if handle_server_event(&text, lock, condvar, &stop, partials.as_ref()) {
                            shutdown.shutdown();
                            break;
                        }
                    }
                    Err(error) => {
                        let mut state = lock.lock().unwrap_or_else(|e| e.into_inner());
                        if cancel.is_cancelled() {
                            state
                                .error
                                .get_or_insert_with(|| "remote streaming ASR cancelled".into());
                        } else if !stop.load(Ordering::Acquire) && state.final_text.is_none() {
                            state.error.get_or_insert(error);
                        }
                        state.closed = true;
                        condvar.notify_all();
                        shutdown.shutdown();
                        break;
                    }
                }
            }
        })
        .map_err(|_| "could not spawn remote ASR reader thread".to_owned())
}

/// Runs stream `id` through the remote WebSocket ASR server when enabled,
/// English, and reachable; returns `Some(StreamEnd)` for the engine's existing
/// settlement/fallback path, or `None` to fall through to local streaming.
pub(in crate::transcription) fn try_run_worker_stream(
    id: u64,
    cancel: &CancelToken,
    partials: Option<&Partials>,
    commands: &std::sync::mpsc::Receiver<crate::transcription::engine::Command>,
    stalled: &AtomicBool,
    next: &mut std::collections::VecDeque<crate::transcription::engine::Command>,
) -> Option<crate::transcription::engine::StreamEnd> {
    let settings = crate::app_settings::remote_transcription();
    if !settings.stream_active() {
        return None;
    }
    let (_, selection) = crate::app_settings::transcription_selection();
    if !supports_language(&selection.language) {
        return None;
    }
    let vocab = crate::dictation::vocabulary::remote_stream_terms();
    let begun = Instant::now();
    let mut remote = match RemoteStream::connect(
        &settings,
        &selection.language,
        &vocab,
        partials.cloned(),
        cancel.clone(),
    ) {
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
    Some(ended)
}

/// Processes one Protocol v2 server JSON text frame; returns `true` once a
/// terminal event (`final`, `cancelled`, or terminal `error`) has been recorded.
fn handle_server_event(
    payload: &str,
    lock: &Mutex<SharedState>,
    condvar: &Condvar,
    stop: &AtomicBool,
    partials: Option<&Partials>,
) -> bool {
    let Ok(event) = serde_json::from_str::<ServerEvent>(payload) else {
        tracing::debug!("ignored unreadable JSON event from remote ASR server");
        return false;
    };
    match event.kind.as_str() {
        "ready" => {
            let mut state = lock.lock().unwrap_or_else(|e| e.into_inner());
            if state.ready {
                return false;
            }
            if event.protocol_version != Some(PROTOCOL_VERSION) {
                state.error.get_or_insert_with(|| {
                    "remote ASR server reported unsupported protocol version".into()
                });
                state.closed = true;
                condvar.notify_all();
                return true;
            }
            let Some(utterance_id) = event
                .utterance_id
                .map(|id| id.trim().to_owned())
                .filter(|id| !id.is_empty())
            else {
                state
                    .error
                    .get_or_insert_with(|| "remote ASR ready frame omitted utterance_id".into());
                state.closed = true;
                condvar.notify_all();
                return true;
            };
            state.ready = true;
            state.utterance_id = Some(utterance_id);
            state.queued = event.queued.unwrap_or(false);
            condvar.notify_all();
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
            let mut state = lock.lock().unwrap_or_else(|e| e.into_inner());
            if stop.load(Ordering::Acquire) || !state.ready {
                return false;
            }
            if state.utterance_id.as_deref() != event.utterance_id.as_deref() {
                return false;
            }
            match (event.revision, state.last_revision) {
                (Some(rev), Some(last)) if rev <= last => return false,
                (None, Some(_)) => return false,
                (Some(rev), _) => state.last_revision = Some(rev),
                (None, None) => {}
            }
            state.partial = next.clone();
            // Reader exclusively owns remote partial publication, serialized
            // under the state lock so out-of-order HUD rollbacks cannot occur.
            if let Some(partials) = partials {
                partials.publish(next);
            }
            false
        }
        "final" => {
            let mut state = lock.lock().unwrap_or_else(|e| e.into_inner());
            if !state.ready || state.utterance_id.as_deref() != event.utterance_id.as_deref() {
                return false;
            }
            while state.end_state == EndState::Writing
                && !state.closed
                && state.error.is_none()
                && !stop.load(Ordering::Acquire)
            {
                let (next, _) = condvar
                    .wait_timeout(state, READER_POLL)
                    .unwrap_or_else(|e| e.into_inner());
                state = next;
            }
            if state.end_state != EndState::Sent {
                state
                    .error
                    .get_or_insert_with(|| "remote ASR sent premature final before end".into());
                state.closed = true;
                condvar.notify_all();
                return true;
            }
            state.final_text = Some(event.text.unwrap_or_default());
            condvar.notify_all();
            true
        }
        "cancelled" => {
            let mut state = lock.lock().unwrap_or_else(|e| e.into_inner());
            if !state.ready || state.utterance_id.as_deref() != event.utterance_id.as_deref() {
                return false;
            }
            state
                .error
                .get_or_insert_with(|| "remote ASR utterance was cancelled".into());
            state.closed = true;
            condvar.notify_all();
            true
        }
        "error" => {
            let code = classify_server_error_code(event.code.as_deref());
            let mut state = lock.lock().unwrap_or_else(|e| e.into_inner());
            // Before `ready`, any error (even terminal=false like server_busy) aborts start.
            if !state.ready {
                state
                    .error
                    .get_or_insert_with(|| format!("remote ASR start rejected ({code})"));
                state.closed = true;
                condvar.notify_all();
                return true;
            }
            // Protocol v2: terminal=false after ready is a non-terminal validation error.
            if event.terminal == Some(false) {
                tracing::debug!(code, "remote ASR reported non-terminal validation error");
                return false;
            }
            // Terminal utterance error: must match our utterance_id when one is present.
            if let Some(id) = event.utterance_id.as_deref()
                && state.utterance_id.as_deref() != Some(id)
            {
                return false;
            }
            state
                .error
                .get_or_insert_with(|| format!("remote ASR terminal error ({code})"));
            state.closed = true;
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

    fn handshake_server(stream: &mut TcpStream) -> String {
        let mut req = Vec::new();
        let mut buf = [0u8; 1024];
        while !req.windows(4).any(|w| w == b"\r\n\r\n") {
            let n = stream.read(&mut buf).unwrap();
            assert!(n > 0);
            req.extend_from_slice(&buf[..n]);
        }
        let text = String::from_utf8_lossy(&req).into_owned();
        let key = text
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
        text
    }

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
                usize::try_from(u64::from_be_bytes(ext)).ok()?
            }
            _ => return None,
        };
        let mut mask = [0u8; 4];
        if masked {
            stream.read_exact(&mut mask).ok()?;
        }
        let mut payload = vec![0u8; len];
        if len > 0 {
            stream.read_exact(&mut payload).ok()?;
        }
        if masked {
            for (i, b) in payload.iter_mut().enumerate() {
                *b ^= mask[i & 3];
            }
        }
        Some((opcode, payload))
    }

    fn send_server_text(stream: &mut TcpStream, text: &str) {
        let bytes = text.as_bytes();
        let mut frame = Vec::with_capacity(bytes.len() + 4);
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

    fn ready_v2(utterance_id: &str, queued: bool) -> String {
        serde_json::json!({
            "type": "ready",
            "protocol_version": 2,
            "utterance_id": utterance_id,
            "queued": queued,
        })
        .to_string()
    }

    #[test]
    fn non_english_languages_route_locally() {
        assert!(supports_language("en"));
        assert!(supports_language("en-US"));
        assert!(supports_language("EN_GB"));
        assert!(!supports_language("fr"));
        assert!(!supports_language("es"));
        assert!(!supports_language("ja"));
        assert!(!supports_language("auto"));

        let err = RemoteStream::connect_with_timeouts(
            "ws://127.0.0.1:9/v1/stream",
            true,
            None,
            "fr",
            &[],
            None,
            CancelToken::new(),
            Duration::from_millis(100),
            Duration::from_millis(100),
        )
        .err()
        .unwrap();
        assert!(err.contains("English"), "got: {err}");
    }

    #[test]
    fn waits_for_v2_ready_scopes_by_utterance_id_and_sends_id_on_end() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = thread::spawn(move || {
            let (mut sock, _) = listener.accept().unwrap();
            let req = handshake_server(&mut sock);
            assert!(
                req.to_ascii_lowercase()
                    .contains("authorization: bearer secret-tok")
            );
            let (op, start_bytes) = read_client_frame(&mut sock).unwrap();
            assert_eq!(op, 0x1);
            let start_json: serde_json::Value = serde_json::from_slice(&start_bytes).unwrap();
            assert_eq!(start_json["type"], "start");
            assert_eq!(start_json["sample_rate"], 16000);
            assert_eq!(
                start_json["vocabulary"],
                serde_json::json!(["Parakeet", "Hex"])
            );

            // Delay ready slightly; client must NOT send PCM before ready arrives!
            thread::sleep(Duration::from_millis(20));
            send_server_text(&mut sock, &ready_v2("utt-42", false));

            let (op, audio_bytes) = read_client_frame(&mut sock).unwrap();
            assert_eq!(op, 0x2);
            assert_eq!(audio_bytes.len(), 320);

            // Event from another utterance_id must be ignored.
            send_server_text(
                &mut sock,
                r#"{"type":"partial","utterance_id":"utt-OTHER","text":"wrong","committed":"wrong","tentative":"","revision":99}"#,
            );
            // Non-terminal validation error leaves utterance alive.
            send_server_text(
                &mut sock,
                r#"{"type":"error","terminal":false,"code":"invalid_json","message":"secret peer text"}"#,
            );
            send_server_text(
                &mut sock,
                r#"{"type":"partial","utterance_id":"utt-42","text":"hello world","committed":"hello","tentative":" world","revision":2}"#,
            );

            let (op, end_bytes) = read_client_frame(&mut sock).unwrap();
            assert_eq!(op, 0x1);
            let end_json: serde_json::Value = serde_json::from_slice(&end_bytes).unwrap();
            assert_eq!(end_json["type"], "end");
            assert_eq!(end_json["utterance_id"], "utt-42");

            // Mismatched final ignored; matching final accepted.
            send_server_text(
                &mut sock,
                r#"{"type":"final","utterance_id":"utt-OTHER","text":"wrong"}"#,
            );
            send_server_text(
                &mut sock,
                r#"{"type":"final","utterance_id":"utt-42","text":"Hello world."}"#,
            );
        });

        let partials = Partials::default();
        let mut stream = RemoteStream::connect_with_timeouts(
            &format!("ws://127.0.0.1:{port}/v1/stream"),
            true,
            Some("secret-tok"),
            "en",
            &["Parakeet".into(), "Hex".into()],
            Some(partials.clone()),
            CancelToken::new(),
            Duration::from_secs(2),
            Duration::from_secs(2),
        )
        .unwrap();
        assert!(stream.publishes_partials());
        stream.feed(&vec![0.25_f32; 160]).unwrap();
        let deadline = Instant::now() + Duration::from_secs(1);
        while partials.latest().as_ref().map(|p| p.stable.as_str()) != Some("hello")
            && Instant::now() < deadline
        {
            thread::sleep(Duration::from_millis(5));
        }
        let shown = partials.latest().unwrap();
        assert_eq!(shown.stable, "hello");
        assert_eq!(shown.tentative, " world");
        assert_eq!(stream.finalize().unwrap(), "Hello world.");
        drop(stream);
        server.join().unwrap();
    }

    #[test]
    fn rejects_unsupported_protocol_version_and_premature_final_before_end() {
        // 1. Unsupported protocol_version in ready
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = thread::spawn(move || {
            let (mut sock, _) = listener.accept().unwrap();
            let _ = handshake_server(&mut sock);
            let _ = read_client_frame(&mut sock);
            send_server_text(
                &mut sock,
                r#"{"type":"ready","protocol_version":1,"utterance_id":"u1","queued":false}"#,
            );
        });
        let err = RemoteStream::connect_with_timeouts(
            &format!("ws://127.0.0.1:{port}/v1/stream"),
            true,
            None,
            "en",
            &[],
            None,
            CancelToken::new(),
            Duration::from_secs(1),
            Duration::from_secs(1),
        )
        .err()
        .unwrap();
        assert!(err.contains("protocol version"), "got: {err}");
        server.join().unwrap();

        // 2. Premature final before `end` -> error for local fallback
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = thread::spawn(move || {
            let (mut sock, _) = listener.accept().unwrap();
            let _ = handshake_server(&mut sock);
            let _ = read_client_frame(&mut sock);
            send_server_text(&mut sock, &ready_v2("utt-premature", false));
            send_server_text(
                &mut sock,
                r#"{"type":"final","utterance_id":"utt-premature","text":"too early"}"#,
            );
        });
        let mut stream = RemoteStream::connect_with_timeouts(
            &format!("ws://127.0.0.1:{port}/v1/stream"),
            true,
            None,
            "en",
            &[],
            None,
            CancelToken::new(),
            Duration::from_secs(1),
            Duration::from_secs(1),
        )
        .unwrap();
        thread::sleep(Duration::from_millis(50));
        let err = stream.finalize().unwrap_err();
        assert!(err.contains("premature final"), "got: {err}");
        drop(stream);
        server.join().unwrap();
    }

    #[test]
    fn tolerates_skipped_revisions_retraction_and_rejects_stale_or_duplicate_revisions() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = thread::spawn(move || {
            let (mut sock, _) = listener.accept().unwrap();
            let _ = handshake_server(&mut sock);
            let _ = read_client_frame(&mut sock);
            send_server_text(&mut sock, &ready_v2("utt-rev", false));
            let _ = read_client_frame(&mut sock); // audio
            send_server_text(
                &mut sock,
                r#"{"type":"partial","utterance_id":"utt-rev","text":"one","committed":"","tentative":"one","revision":1}"#,
            );
            send_server_text(
                &mut sock,
                r#"{"type":"partial","utterance_id":"utt-rev","text":"","committed":"","tentative":"","revision":5}"#,
            );
            send_server_text(
                &mut sock,
                r#"{"type":"partial","utterance_id":"utt-rev","text":"hello there","committed":"hello","tentative":" there","revision":9}"#,
            );
            // Stale revision 3 and duplicate revision 9 must NOT roll back HUD
            send_server_text(
                &mut sock,
                r#"{"type":"partial","utterance_id":"utt-rev","text":"old","committed":"old","tentative":"","revision":3}"#,
            );
            send_server_text(
                &mut sock,
                r#"{"type":"partial","utterance_id":"utt-rev","text":"dup","committed":"dup","tentative":"","revision":9}"#,
            );
            let _ = read_client_frame(&mut sock); // end
            send_server_text(
                &mut sock,
                r#"{"type":"final","utterance_id":"utt-rev","text":"Hello there."}"#,
            );
        });

        let partials = Partials::default();
        let mut stream = RemoteStream::connect_with_timeouts(
            &format!("ws://127.0.0.1:{port}/v1/stream"),
            true,
            None,
            "en",
            &[],
            Some(partials.clone()),
            CancelToken::new(),
            Duration::from_secs(1),
            Duration::from_secs(2),
        )
        .unwrap();
        stream.feed(&vec![0.1; 160]).unwrap();
        let deadline = Instant::now() + Duration::from_secs(1);
        while partials.latest().as_ref().map(|p| p.stable.as_str()) != Some("hello")
            && Instant::now() < deadline
        {
            thread::sleep(Duration::from_millis(5));
        }
        thread::sleep(Duration::from_millis(40));
        let shown = partials.latest().unwrap();
        assert_eq!(shown.stable, "hello");
        assert_eq!(shown.tentative, " there");
        assert_eq!(stream.finalize().unwrap(), "Hello there.");
        drop(stream);
        server.join().unwrap();
    }

    #[test]
    fn preserves_classified_error_code_on_error_plus_close_without_leaking_peer_message() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = thread::spawn(move || {
            let (mut sock, _) = listener.accept().unwrap();
            let _ = handshake_server(&mut sock);
            let _ = read_client_frame(&mut sock);
            send_server_text(&mut sock, &ready_v2("utt-err", false));
            send_server_text(
                &mut sock,
                r#"{"type":"error","utterance_id":"utt-err","terminal":true,"code":"server_busy","message":"INTERNAL_PEER_TEXT_DO_NOT_LOG"}"#,
            );
            let _ = sock.write_all(&[0x88, 0x02, 0x03, 0xE8]);
            let _ = sock.flush();
        });

        let mut stream = RemoteStream::connect_with_timeouts(
            &format!("ws://127.0.0.1:{port}/v1/stream"),
            true,
            None,
            "en",
            &[],
            None,
            CancelToken::new(),
            Duration::from_secs(1),
            Duration::from_secs(1),
        )
        .unwrap();
        thread::sleep(Duration::from_millis(50));
        let err = stream.finalize().unwrap_err();
        assert!(err.contains("server_busy"), "got: {err}");
        assert!(
            !err.contains("INTERNAL_PEER_TEXT_DO_NOT_LOG"),
            "peer message leaked: {err}"
        );
        drop(stream);
        server.join().unwrap();
    }

    #[test]
    fn handles_queued_ready_and_cancelled_terminal_event() {
        // 1. Queued session waits past base timeout
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = thread::spawn(move || {
            let (mut sock, _) = listener.accept().unwrap();
            let _ = handshake_server(&mut sock);
            let _ = read_client_frame(&mut sock);
            send_server_text(&mut sock, &ready_v2("utt-q", true));
            let (op, audio) = read_client_frame(&mut sock).unwrap();
            assert_eq!(op, 0x2);
            assert_eq!(audio.len(), 320);
            let _ = read_client_frame(&mut sock); // end
            thread::sleep(Duration::from_millis(200));
            send_server_text(
                &mut sock,
                r#"{"type":"final","utterance_id":"utt-q","text":"Queued dictation."}"#,
            );
        });
        let mut stream = RemoteStream::connect_with_timeouts(
            &format!("ws://127.0.0.1:{port}/v1/stream"),
            true,
            None,
            "en",
            &[],
            None,
            CancelToken::new(),
            Duration::from_secs(1),
            Duration::from_millis(80),
        )
        .unwrap();
        stream.feed(&vec![0.2; 160]).unwrap();
        assert_eq!(stream.finalize().unwrap(), "Queued dictation.");
        drop(stream);
        server.join().unwrap();

        // 2. Cancelled terminal event unblocks finalize immediately
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = thread::spawn(move || {
            let (mut sock, _) = listener.accept().unwrap();
            let _ = handshake_server(&mut sock);
            let _ = read_client_frame(&mut sock);
            send_server_text(&mut sock, &ready_v2("utt-c", false));
            let _ = read_client_frame(&mut sock); // end
            send_server_text(&mut sock, r#"{"type":"cancelled","utterance_id":"utt-c"}"#);
        });
        let mut stream = RemoteStream::connect_with_timeouts(
            &format!("ws://127.0.0.1:{port}/v1/stream"),
            true,
            None,
            "en",
            &[],
            None,
            CancelToken::new(),
            Duration::from_secs(1),
            Duration::from_secs(2),
        )
        .unwrap();
        let err = stream.finalize().unwrap_err();
        assert!(err.contains("cancelled"), "got: {err}");
        drop(stream);
        server.join().unwrap();
    }

    #[test]
    fn abandons_on_backpressure_and_bounds_release_when_peer_stops_reading() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let hold_open = Arc::new(AtomicBool::new(true));
        let hold_server = hold_open.clone();
        let server = thread::spawn(move || {
            let (mut sock, _) = listener.accept().unwrap();
            let _ = handshake_server(&mut sock);
            let _ = read_client_frame(&mut sock); // start
            send_server_text(&mut sock, &ready_v2("utt-stall", false));
            // Stop reading completely while keeping socket open!
            while hold_server.load(Ordering::Acquire) {
                thread::sleep(Duration::from_millis(20));
            }
        });

        let mut stream = RemoteStream::connect_with_timeouts(
            &format!("ws://127.0.0.1:{port}/v1/stream"),
            true,
            None,
            "en",
            &[],
            None,
            CancelToken::new(),
            Duration::from_secs(1),
            Duration::from_millis(250),
        )
        .unwrap();

        // Feed enough chunks to either saturate TCP send buffer + bounded queue,
        // or verify finalize stays within ONE 250ms release budget + instant drop.
        let chunk = vec![0.1_f32; 8_000]; // 16 KiB PCM per chunk
        let mut backpressured = false;
        for _ in 0..256 {
            if stream.feed(&chunk).is_err() {
                backpressured = true;
                break;
            }
        }
        let release_started = Instant::now();
        let err = stream.finalize().unwrap_err();
        drop(stream);
        let release_elapsed = release_started.elapsed();
        assert!(!err.is_empty());
        assert!(
            release_elapsed < Duration::from_millis(600),
            "release+teardown exceeded single budget ({release_elapsed:?}, backpressured={backpressured})"
        );

        hold_open.store(false, Ordering::Release);
        server.join().unwrap();
    }

    #[test]
    fn cancel_token_aborts_finalize_immediately_and_shuts_socket() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let hold_open = Arc::new(AtomicBool::new(true));
        let hold_server = hold_open.clone();
        let server = thread::spawn(move || {
            let (mut sock, _) = listener.accept().unwrap();
            let _ = handshake_server(&mut sock);
            let _ = read_client_frame(&mut sock);
            send_server_text(&mut sock, &ready_v2("utt-watchdog", false));
            let _ = read_client_frame(&mut sock); // end
            // Never send `final`
            while hold_server.load(Ordering::Acquire) {
                thread::sleep(Duration::from_millis(20));
            }
        });

        let cancel = CancelToken::new();
        let mut stream = RemoteStream::connect_with_timeouts(
            &format!("ws://127.0.0.1:{port}/v1/stream"),
            true,
            None,
            "en",
            &[],
            None,
            cancel.clone(),
            Duration::from_secs(1),
            Duration::from_secs(10),
        )
        .unwrap();

        let cancel_trigger = cancel.clone();
        thread::spawn(move || {
            thread::sleep(Duration::from_millis(80));
            cancel_trigger.cancel();
        });

        let started = Instant::now();
        let err = stream.finalize().unwrap_err();
        drop(stream);
        let elapsed = started.elapsed();
        assert!(err.contains("cancelled"), "got: {err}");
        assert!(
            elapsed < Duration::from_millis(500),
            "CancelToken did not interrupt finalize promptly: {elapsed:?}"
        );

        hold_open.store(false, Ordering::Release);
        server.join().unwrap();
    }

    #[test]
    fn cancel_with_full_outbound_queue_does_not_wedge_following_capture() {
        use std::collections::VecDeque;

        use crate::transcription::engine::streaming::{FeedStats, drive_stream};
        use crate::transcription::engine::{Command, StreamEnd};

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let hold_conn1 = Arc::new(AtomicBool::new(true));
        let drain_conn1 = Arc::new(AtomicBool::new(false));
        let hold_for_server = hold_conn1.clone();
        let drain_for_server = drain_conn1.clone();

        let server = thread::spawn(move || {
            // Connection 1: accepts `start`, sends `ready`, pauses reading so the
            // client's TCP send buffer and bounded outbound queue fill up, then
            // drains any buffered bytes while staying open and idle (no Close).
            let (mut sock1, _) = listener.accept().unwrap();
            let conn1_thread = thread::spawn(move || {
                let _ = handshake_server(&mut sock1);
                let _ = read_client_frame(&mut sock1); // start
                send_server_text(&mut sock1, &ready_v2("utt-cancel-full", false));
                let _ = sock1.set_read_timeout(Some(Duration::from_millis(20)));
                let mut buf = [0u8; 4096];
                while hold_for_server.load(Ordering::Acquire) {
                    if drain_for_server.load(Ordering::Acquire) {
                        let _ = sock1.read(&mut buf);
                    } else {
                        thread::sleep(Duration::from_millis(10));
                    }
                }
            });

            // Connection 2: normal capture that must still succeed after capture 1 cancels.
            let (mut sock2, _) = listener.accept().unwrap();
            let _ = handshake_server(&mut sock2);
            let _ = read_client_frame(&mut sock2); // start
            send_server_text(&mut sock2, &ready_v2("utt-after-cancel", false));
            let (op, audio) = read_client_frame(&mut sock2).unwrap();
            assert_eq!(op, 0x2);
            assert_eq!(audio.len(), 320);
            let (op, end_bytes) = read_client_frame(&mut sock2).unwrap();
            assert_eq!(op, 0x1);
            let end_json: serde_json::Value = serde_json::from_slice(&end_bytes).unwrap();
            assert_eq!(end_json["type"], "end");
            assert_eq!(end_json["utterance_id"], "utt-after-cancel");
            send_server_text(
                &mut sock2,
                r#"{"type":"final","utterance_id":"utt-after-cancel","text":"Second capture works."}"#,
            );

            conn1_thread.join().unwrap();
        });

        let url = format!("ws://127.0.0.1:{port}/v1/stream");
        let (cmd_tx, cmd_rx) = mpsc::channel::<Command>();
        let (done_tx, done_rx) = mpsc::channel::<(Duration, Result<String, String>)>();
        let drain_for_worker = drain_conn1.clone();

        // Simulate the single engine worker thread handling capture 1 (cancelled
        // with a full outbound queue) followed by capture 2.
        let worker = thread::spawn(move || {
            let mut first = RemoteStream::connect_with_timeouts(
                &url,
                true,
                None,
                "en",
                &[],
                None,
                CancelToken::new(),
                Duration::from_secs(1),
                Duration::from_secs(2),
            )
            .unwrap();

            // Saturate the kernel TCP send buffer with 7 KiB PCM chunks
            // (17 * 7 KiB = 119 KiB < MAX_QUEUED_AUDIO_BYTES) so the writer
            // blocks in write() and the 16-slot outbound queue fills completely
            // without tripping feed()'s backpressure abort.
            let chunk = vec![0.1_f32; 3_500];
            let chunk_bytes = chunk.len() * 2;
            let deadline = Instant::now() + Duration::from_secs(4);
            let mut stuck_checks = 0_u8;
            loop {
                assert!(
                    Instant::now() < deadline,
                    "timed out filling TCP send buffer for test"
                );
                let queued = first.queued_audio_bytes.load(Ordering::Acquire);
                if queued < (MAX_QUEUED_CHUNKS / 2) * chunk_bytes {
                    first.feed(&chunk).unwrap();
                    stuck_checks = 0;
                    continue;
                }
                let before = queued;
                thread::sleep(Duration::from_millis(2));
                let after = first.queued_audio_bytes.load(Ordering::Acquire);
                if after >= before {
                    stuck_checks += 1;
                    if stuck_checks >= 10 {
                        break;
                    }
                } else {
                    stuck_checks = 0;
                }
            }
            // Top off every remaining slot so the outbound sync_channel is full.
            while first
                .outbound
                .as_ref()
                .unwrap()
                .try_send(Outbound::Audio(vec![0u8; chunk_bytes]))
                .is_ok()
            {
                first
                    .queued_audio_bytes
                    .fetch_add(chunk_bytes, Ordering::AcqRel);
            }
            assert!(
                matches!(
                    first
                        .outbound
                        .as_ref()
                        .unwrap()
                        .try_send(Outbound::Pong(Vec::new())),
                    Err(TrySendError::Full(_))
                ),
                "outbound queue must be full right before cancel"
            );

            let stalled = AtomicBool::new(false);
            let mut deferred = VecDeque::new();
            let mut stats = FeedStats::default();
            let cancel_started = Instant::now();
            let ended = drive_stream(
                1,
                &mut first,
                &cmd_rx,
                &stalled,
                None,
                &mut deferred,
                &mut stats,
            );
            assert!(matches!(ended, StreamEnd::Cancelled));
            // Let server drain conn1 once Drop starts (exercises both stalled
            // write and idle-reader rx.recv() teardown paths).
            drain_for_worker.store(true, Ordering::Release);
            drop(first);
            let cancel_elapsed = cancel_started.elapsed();

            let mut second = RemoteStream::connect_with_timeouts(
                &url,
                true,
                None,
                "en",
                &[],
                None,
                CancelToken::new(),
                Duration::from_secs(1),
                Duration::from_secs(2),
            )
            .unwrap();
            second.feed(&vec![0.2_f32; 160]).unwrap();
            let second_result = second.finalize();
            drop(second);
            let _ = done_tx.send((cancel_elapsed, second_result));
        });

        cmd_tx.send(Command::Cancel { stream: 1 }).unwrap();
        let (cancel_elapsed, second_result) = done_rx
            .recv_timeout(Duration::from_secs(4))
            .expect("engine worker wedged after cancel with full outbound queue");
        assert!(
            cancel_elapsed < Duration::from_millis(500),
            "cancel teardown blocked too long: {cancel_elapsed:?}"
        );
        assert_eq!(second_result.unwrap(), "Second capture works.");

        hold_conn1.store(false, Ordering::Release);
        worker.join().unwrap();
        server.join().unwrap();
    }

    #[test]
    fn rejects_premature_final_while_pcm_still_queued_after_finalize() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let send_early_final = Arc::new(AtomicBool::new(false));
        let hold_open = Arc::new(AtomicBool::new(true));
        let send_for_server = send_early_final.clone();
        let hold_for_server = hold_open.clone();

        let server = thread::spawn(move || {
            let (mut sock, _) = listener.accept().unwrap();
            let _ = handshake_server(&mut sock);
            let _ = read_client_frame(&mut sock); // start
            send_server_text(&mut sock, &ready_v2("utt-premature-queued", false));
            // Never read the queued PCM or `end`; wait until finalize() has
            // enqueued `End`, then send an early matching `final`.
            while !send_for_server.load(Ordering::Acquire)
                && hold_for_server.load(Ordering::Acquire)
            {
                thread::sleep(Duration::from_millis(5));
            }
            if send_for_server.load(Ordering::Acquire) {
                send_server_text(
                    &mut sock,
                    r#"{"type":"final","utterance_id":"utt-premature-queued","text":"truncated early"}"#,
                );
            }
            while hold_for_server.load(Ordering::Acquire) {
                thread::sleep(Duration::from_millis(10));
            }
        });

        let mut stream = RemoteStream::connect_with_timeouts(
            &format!("ws://127.0.0.1:{port}/v1/stream"),
            true,
            None,
            "en",
            &[],
            None,
            CancelToken::new(),
            Duration::from_secs(1),
            Duration::from_secs(2),
        )
        .unwrap();

        // Saturate the TCP send buffer while leaving free slots in the outbound
        // channel so Outbound::End enqueues behind queued PCM frames.
        let chunk = vec![0.1_f32; 3_500];
        let chunk_bytes = chunk.len() * 2;
        let deadline = Instant::now() + Duration::from_secs(4);
        let mut stuck_checks = 0_u8;
        loop {
            assert!(
                Instant::now() < deadline,
                "timed out filling TCP send buffer for test"
            );
            let queued = stream.queued_audio_bytes.load(Ordering::Acquire);
            if queued < (MAX_QUEUED_CHUNKS / 2) * chunk_bytes {
                stream.feed(&chunk).unwrap();
                stuck_checks = 0;
                continue;
            }
            let before = queued;
            thread::sleep(Duration::from_millis(2));
            let after = stream.queued_audio_bytes.load(Ordering::Acquire);
            if after >= before {
                stuck_checks += 1;
                if stuck_checks >= 10 {
                    break;
                }
            } else {
                stuck_checks = 0;
            }
        }

        let shared = stream.shared.clone();
        let trigger = send_early_final.clone();
        let watcher = thread::spawn(move || {
            let wait_deadline = Instant::now() + Duration::from_secs(2);
            while Instant::now() < wait_deadline {
                if shared
                    .0
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .release_deadline
                    .is_some()
                {
                    trigger.store(true, Ordering::Release);
                    return;
                }
                thread::sleep(Duration::from_millis(2));
            }
        });

        let err = stream.finalize().unwrap_err();
        assert!(err.contains("premature final"), "got: {err}");
        drop(stream);
        hold_open.store(false, Ordering::Release);
        watcher.join().unwrap();
        server.join().unwrap();
    }

    #[test]
    fn unnumbered_partial_does_not_overwrite_newer_numbered_revision() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = thread::spawn(move || {
            let (mut sock, _) = listener.accept().unwrap();
            let _ = handshake_server(&mut sock);
            let _ = read_client_frame(&mut sock); // start
            send_server_text(&mut sock, &ready_v2("utt-norev", false));
            let _ = read_client_frame(&mut sock); // audio

            // Unnumbered partial before any numbered revision is allowed.
            send_server_text(
                &mut sock,
                r#"{"type":"partial","utterance_id":"utt-norev","text":"initial","committed":"initial","tentative":""}"#,
            );
            // Numbered partial advances last_revision to 4.
            send_server_text(
                &mut sock,
                r#"{"type":"partial","utterance_id":"utt-norev","text":"hello there","committed":"hello","tentative":" there","revision":4}"#,
            );
            // Subsequent unnumbered partial must NOT overwrite revision 4.
            send_server_text(
                &mut sock,
                r#"{"type":"partial","utterance_id":"utt-norev","text":"stale no rev","committed":"stale","tentative":" no rev"}"#,
            );
            // Another numbered partial (revision 5) still advances cleanly.
            let _ = read_client_frame(&mut sock); // second audio acts as barrier
            send_server_text(
                &mut sock,
                r#"{"type":"partial","utterance_id":"utt-norev","text":"hello there friend","committed":"hello there","tentative":" friend","revision":5}"#,
            );
            let _ = read_client_frame(&mut sock); // end
            send_server_text(
                &mut sock,
                r#"{"type":"final","utterance_id":"utt-norev","text":"Hello there friend."}"#,
            );
        });

        let partials = Partials::default();
        let mut stream = RemoteStream::connect_with_timeouts(
            &format!("ws://127.0.0.1:{port}/v1/stream"),
            true,
            None,
            "en",
            &[],
            Some(partials.clone()),
            CancelToken::new(),
            Duration::from_secs(1),
            Duration::from_secs(2),
        )
        .unwrap();

        stream.feed(&vec![0.1_f32; 160]).unwrap();
        let deadline = Instant::now() + Duration::from_secs(1);
        while partials.latest().as_ref().map(|p| p.stable.as_str()) != Some("hello")
            && Instant::now() < deadline
        {
            thread::sleep(Duration::from_millis(5));
        }
        // Give the reader time to process the unnumbered partial that follows rev 4.
        thread::sleep(Duration::from_millis(50));
        let shown = partials.latest().unwrap();
        assert_eq!(shown.stable, "hello");
        assert_eq!(shown.tentative, " there");
        assert_eq!(stream.partial(), shown);

        // Trigger revision 5 and verify newer numbered partials still advance.
        stream.feed(&vec![0.1_f32; 160]).unwrap();
        let deadline = Instant::now() + Duration::from_secs(1);
        while partials.latest().as_ref().map(|p| p.stable.as_str()) != Some("hello there")
            && Instant::now() < deadline
        {
            thread::sleep(Duration::from_millis(5));
        }
        let updated = partials.latest().unwrap();
        assert_eq!(updated.stable, "hello there");
        assert_eq!(updated.tentative, " friend");

        assert_eq!(stream.finalize().unwrap(), "Hello there friend.");
        drop(stream);
        server.join().unwrap();
    }
}
