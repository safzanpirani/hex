//! Optional batch OpenAI-compatible speech-to-text (`POST <base>/audio/transcriptions`),
//! sent once on the complete clip at key release (or from `hex transcribe`) with
//! a short total deadline and automatic fallback to local models on failure or
//! blank output.

use std::time::{Duration, Instant};

use serde::Deserialize;

use crate::app_settings::RemoteTranscriptionSettings;

/// Short total deadline: 3 s base plus 50 ms per second of audio, capped at 60 s.
pub(crate) fn timeout_for_audio(audio_ms: u64) -> Duration {
    let extra_ms = audio_ms / 20;
    Duration::from_millis(3_000_u64.saturating_add(extra_ms).min(60_000))
}

#[derive(Deserialize)]
struct TranscriptionResponse {
    text: String,
}

/// Whether batch OpenAI-compatible remote STT is currently enabled and configured.
pub(crate) fn active() -> bool {
    crate::app_settings::remote_transcription().openai_active()
}

/// Outcome of attempting batch HTTP STT on the complete clip before local paths.
pub(in crate::transcription) enum HttpFinishOutcome {
    Inactive(crate::transcription::engine::Job),
    Done,
    Fallback {
        job: crate::transcription::engine::Job,
        started: Instant,
    },
}

/// Runs batch OpenAI-compatible remote transcription on the complete 16 kHz
/// clip BEFORE pause-chunk assembly or local model loading. A missing/parked
/// local model never blocks a healthy HTTP endpoint, and failure or blank
/// output falls back cleanly to local paths.
pub(in crate::transcription) fn try_worker_finish(
    clip: &[f32],
    stalled: &std::sync::atomic::AtomicBool,
    job: crate::transcription::engine::Job,
) -> HttpFinishOutcome {
    if !active() {
        return HttpFinishOutcome::Inactive(job);
    }
    if job.is_cancelled() {
        job.finish(Err("transcription was abandoned".into()));
        return HttpFinishOutcome::Done;
    }
    let started = Instant::now();
    stalled.store(false, std::sync::atomic::Ordering::Release);
    job.start();
    let lang = crate::app_settings::transcription_selection().1.language;
    let audio_ms = (clip.len() as u64 * 1_000) / 16_000;
    if let Some(text) = try_dictation(clip, audio_ms, &lang) {
        job.finish(Ok(crate::transcription::engine::Transcribed {
            model: None,
            text,
            language: None,
            ocr_prompt: None,
            source: crate::transcription::engine::Source::RemoteHttp,
            finish_ms: started.elapsed().as_millis() as u64,
        }));
        HttpFinishOutcome::Done
    } else {
        HttpFinishOutcome::Fallback { job, started }
    }
}

/// Attempts a single batch OpenAI-compatible remote transcription for one
/// dictation clip at key release. Returns `None` when disabled, blank, or on
/// failure so the caller automatically falls back to local transcription.
pub(crate) fn try_dictation(samples: &[f32], audio_ms: u64, language: &str) -> Option<String> {
    let settings = crate::app_settings::remote_transcription();
    if !settings.openai_active() {
        return None;
    }
    let terms = if settings.send_vocabulary {
        crate::dictation::vocabulary::remote_stream_terms()
    } else {
        Vec::new()
    };
    let prompt = settings
        .send_vocabulary
        .then(|| crate::dictation::vocabulary::transcription_prompt(500))
        .flatten();
    let started = Instant::now();
    match transcribe_samples(
        &settings,
        samples,
        audio_ms,
        language,
        &terms,
        prompt.as_deref(),
    ) {
        Ok(text) if !text.trim().is_empty() => {
            tracing::info!(
                audio_ms,
                finish_ms = started.elapsed().as_millis(),
                "remote HTTP transcription completed"
            );
            Some(text)
        }
        Ok(_) => {
            tracing::warn!(
                audio_ms,
                elapsed_ms = started.elapsed().as_millis(),
                "remote HTTP transcription returned blank text; falling back to local"
            );
            None
        }
        Err(reason) => {
            tracing::warn!(
                %reason,
                audio_ms,
                elapsed_ms = started.elapsed().as_millis(),
                "remote HTTP transcription failed; falling back to local"
            );
            None
        }
    }
}

/// Attempts to transcribe a file's pieces through the configured remote STT
/// endpoint (streaming WebSocket or batch HTTP) before falling back to local.
pub(crate) fn try_transcribe_cli(
    settings: &crate::app_settings::AppSettings,
    file: &std::path::Path,
    language: &str,
) -> Option<Result<String, String>> {
    let remote = &settings.remote_transcription;
    if !remote.enabled || (!remote.stream_active() && !remote.openai_active()) {
        return None;
    }
    crate::dictation::vocabulary::apply(&settings.vocabulary, settings.vocabulary_boost);
    let mut pieces = crate::transcription::pieces::Pieces::open(file).ok()?;
    let mut texts = Vec::new();
    let vocab_terms = if remote.send_vocabulary {
        crate::dictation::vocabulary::remote_stream_terms()
    } else {
        Vec::new()
    };
    let vocab_prompt = remote
        .send_vocabulary
        .then(|| crate::dictation::vocabulary::transcription_prompt(500))
        .flatten();
    loop {
        let samples = match pieces.next() {
            Ok(Some(samples)) => samples,
            Ok(None) => break,
            Err(_) => return None,
        };
        let audio_ms = (samples.len() as u64 * 1_000) / 16_000;
        let piece_result = match remote.mode {
            crate::app_settings::RemoteTranscriptionMode::Stream => {
                crate::transcription::remote_stream::transcribe_clip(
                    remote,
                    &samples,
                    language,
                    &vocab_terms,
                )
            }
            crate::app_settings::RemoteTranscriptionMode::Openai => transcribe_samples(
                remote,
                &samples,
                audio_ms,
                language,
                &vocab_terms,
                vocab_prompt.as_deref(),
            ),
        };
        match piece_result {
            Ok(text) => {
                let trimmed = text.trim();
                if !trimmed.is_empty() {
                    texts.push(trimmed.to_owned());
                } else {
                    tracing::warn!(
                        "remote CLI transcription returned blank piece; falling back to local"
                    );
                    return Some(Err("remote transcription returned blank text".into()));
                }
            }
            Err(reason) => {
                tracing::warn!(%reason, "remote CLI transcription failed; falling back to local");
                return Some(Err(reason));
            }
        }
    }
    if texts.is_empty() {
        return Some(Err("remote transcription returned blank text".into()));
    }
    Some(Ok(texts.join(" ")))
}

/// Transcribes normalized 16 kHz mono samples via `POST <base>/audio/transcriptions`.
/// Sends both `vocabulary` (JSON array, used by stream-asr) and `prompt` (used by
/// OpenAI/Whisper servers) when enabled, retrying progressively on HTTP 400/422
/// within the original total deadline. Blank output is treated as inconclusive
/// (`Err`) so callers fall back locally.
pub(crate) fn transcribe_samples(
    settings: &RemoteTranscriptionSettings,
    samples: &[f32],
    audio_ms: u64,
    language: &str,
    vocabulary_terms: &[String],
    vocabulary_prompt: Option<&str>,
) -> Result<String, String> {
    transcribe_samples_with_timeout(
        settings,
        samples,
        timeout_for_audio(audio_ms),
        language,
        vocabulary_terms,
        vocabulary_prompt,
    )
}

pub(crate) fn transcribe_samples_with_timeout(
    settings: &RemoteTranscriptionSettings,
    samples: &[f32],
    total_timeout: Duration,
    language: &str,
    vocabulary_terms: &[String],
    vocabulary_prompt: Option<&str>,
) -> Result<String, String> {
    let base_url = settings
        .base_url
        .as_deref()
        .map(str::trim)
        .filter(|url| !url.is_empty())
        .ok_or_else(|| "remote transcription base URL is not configured".to_owned())?;
    let model = settings
        .model
        .as_deref()
        .map(str::trim)
        .filter(|model| !model.is_empty())
        .ok_or_else(|| "remote transcription model is not configured".to_owned())?;
    let url = format!("{}/audio/transcriptions", base_url.trim_end_matches('/'));
    crate::app_settings::validate_remote_http_url(&url, settings.allow_plaintext)?;
    let token = settings.resolve_bearer_token()?;
    let wav = crate::transcription::pieces::wav_bytes(samples)
        .map_err(|_| "could not encode WAV for remote transcription".to_owned())?;

    let deadline = Instant::now() + total_timeout;
    let lang = Some(language.trim()).filter(|l| !l.is_empty() && !l.eq_ignore_ascii_case("auto"));
    let vocab_json = if settings.send_vocabulary && !vocabulary_terms.is_empty() {
        serde_json::to_string(vocabulary_terms).ok()
    } else {
        None
    };
    let prompt = settings
        .send_vocabulary
        .then_some(vocabulary_prompt)
        .flatten()
        .map(str::trim)
        .filter(|prompt| !prompt.is_empty());

    // Progressive fallback plan within the single original deadline:
    // 1) vocabulary + prompt (when present)
    // 2) prompt only (if vocabulary was sent and server answered 400/422)
    // 3) neither vocabulary nor prompt (if still 400/422)
    let mut attempts: Vec<(Option<&str>, Option<&str>)> = Vec::with_capacity(3);
    attempts.push((vocab_json.as_deref(), prompt));
    if vocab_json.is_some() && prompt.is_some() {
        attempts.push((None, prompt));
    }
    if vocab_json.is_some() || prompt.is_some() {
        attempts.push((None, None));
    }

    let mut last_error: Option<String> = None;
    for (idx, &(vocab_field, prompt_field)) in attempts.iter().enumerate() {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err("remote transcription timed out".into());
        }
        match post_transcription(
            &url,
            settings.allow_plaintext,
            token.as_deref(),
            model,
            lang,
            vocab_field,
            prompt_field,
            &wav,
            remaining,
        ) {
            Ok(text) => {
                let cleaned = tidy_text(&text);
                if cleaned.trim().is_empty() {
                    return Err("remote transcription returned blank text".into());
                }
                return Ok(cleaned);
            }
            Err(PostError::Rejected { status })
                if matches!(status, 400 | 422) && idx + 1 < attempts.len() =>
            {
                tracing::info!(
                    status,
                    "remote transcription server rejected vocabulary/prompt fields; retrying within deadline"
                );
                last_error = Some(format!("remote transcription answered HTTP {status}"));
            }
            Err(error) => return Err(error.into_message()),
        }
    }
    Err(last_error.unwrap_or_else(|| "remote transcription failed".into()))
}

enum PostError {
    Rejected { status: u16 },
    Other(String),
}

impl PostError {
    fn into_message(self) -> String {
        match self {
            Self::Rejected { status } => format!("remote transcription answered HTTP {status}"),
            Self::Other(message) => message,
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn post_transcription(
    url: &str,
    allow_plaintext: bool,
    bearer_token: Option<&str>,
    model: &str,
    language: Option<&str>,
    vocabulary_json: Option<&str>,
    prompt: Option<&str>,
    wav: &[u8],
    timeout: Duration,
) -> Result<String, PostError> {
    let boundary = "----hex-remote-stt-boundary-9f3a7c1d";
    let body = build_multipart(boundary, model, language, vocabulary_json, prompt, wav);
    let content_type = format!("multipart/form-data; boundary={boundary}");

    let agent = crate::app_settings::remote_http_agent(url, allow_plaintext, |config| {
        config
            .timeout_connect(Some(timeout.min(Duration::from_secs(3))))
            .timeout_global(Some(timeout))
            .http_status_as_error(false)
    });
    let mut request = agent.post(url).header("Content-Type", &content_type);
    if let Some(token) = bearer_token {
        request = request.header("Authorization", &format!("Bearer {token}"));
    }
    let response = request
        .send(&body[..])
        .map_err(|error| PostError::Other(crate::net::unreachable(url, &error)))?;
    let status = response.status().as_u16();
    if !(200..300).contains(&status) {
        return Err(PostError::Rejected { status });
    }
    let bytes = response
        .into_body()
        .with_config()
        .limit(4 * 1024 * 1024)
        .read_to_vec()
        .map_err(|_| PostError::Other("could not read remote transcription reply".into()))?;
    let parsed: TranscriptionResponse = serde_json::from_slice(&bytes)
        .map_err(|_| PostError::Other("invalid remote transcription JSON".into()))?;
    Ok(parsed.text)
}

fn build_multipart(
    boundary: &str,
    model: &str,
    language: Option<&str>,
    vocabulary_json: Option<&str>,
    prompt: Option<&str>,
    wav: &[u8],
) -> Vec<u8> {
    let mut body = Vec::with_capacity(wav.len() + 512);
    push_field(&mut body, boundary, "model", model);
    if let Some(language) = language {
        push_field(&mut body, boundary, "language", language);
    }
    if let Some(vocabulary_json) = vocabulary_json {
        push_field(&mut body, boundary, "vocabulary", vocabulary_json);
    }
    if let Some(prompt) = prompt {
        push_field(&mut body, boundary, "prompt", prompt);
    }
    body.extend_from_slice(format!("--{boundary}\r\n").as_bytes());
    body.extend_from_slice(
        b"Content-Disposition: form-data; name=\"file\"; filename=\"audio.wav\"\r\n",
    );
    body.extend_from_slice(b"Content-Type: audio/wav\r\n\r\n");
    body.extend_from_slice(wav);
    body.extend_from_slice(format!("\r\n--{boundary}--\r\n").as_bytes());
    body
}

fn push_field(body: &mut Vec<u8>, boundary: &str, name: &str, value: &str) {
    body.extend_from_slice(format!("--{boundary}\r\n").as_bytes());
    body.extend_from_slice(
        format!("Content-Disposition: form-data; name=\"{name}\"\r\n\r\n{value}\r\n").as_bytes(),
    );
}

fn tidy_text(raw: &str) -> String {
    let text = crate::transcription::cjk_spacing::tidy(raw.trim());
    let text = crate::transcription::subtitle_credits::strip(&text).map_or(text, |(kept, _)| kept);
    crate::dictation::vocabulary::correct_sounds_like_text(&text)
}

#[cfg(test)]
mod tests {
    use std::io::{Read, Write};
    use std::net::TcpListener;
    use std::sync::{Arc, Mutex};
    use std::thread;

    use super::*;
    use crate::app_settings::RemoteTranscriptionMode;

    fn read_http_request(stream: &mut std::net::TcpStream) -> (String, Vec<u8>) {
        let mut raw = Vec::new();
        let mut buf = [0u8; 4096];
        let mut header_end = None;
        let mut content_length = 0_usize;
        loop {
            let n = stream.read(&mut buf).unwrap();
            if n == 0 {
                break;
            }
            raw.extend_from_slice(&buf[..n]);
            if header_end.is_none()
                && let Some(pos) = raw.windows(4).position(|w| w == b"\r\n\r\n")
            {
                let end = pos + 4;
                header_end = Some(end);
                let headers = String::from_utf8_lossy(&raw[..end]);
                content_length = headers
                    .lines()
                    .find_map(|line| {
                        let (k, v) = line.split_once(':')?;
                        k.trim()
                            .eq_ignore_ascii_case("content-length")
                            .then(|| v.trim().parse::<usize>().ok())
                            .flatten()
                    })
                    .unwrap_or(0);
            }
            if let Some(end) = header_end
                && raw.len() >= end + content_length
            {
                let headers = String::from_utf8(raw[..end].to_vec()).unwrap();
                let body = raw[end..end + content_length].to_vec();
                return (headers, body);
            }
        }
        (String::new(), Vec::new())
    }

    #[test]
    fn timeout_scales_as_3s_plus_50ms_per_second_of_audio() {
        assert_eq!(timeout_for_audio(0), Duration::from_millis(3_000));
        assert_eq!(timeout_for_audio(4_500), Duration::from_millis(3_225));
        assert_eq!(timeout_for_audio(38_000), Duration::from_millis(4_900));
    }

    #[test]
    fn sends_vocabulary_and_prompt_and_retries_progressively_on_400() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let seen = Arc::new(Mutex::new(Vec::<(String, String)>::new()));
        let seen_server = seen.clone();

        let server = thread::spawn(move || {
            for attempt in 0..3 {
                let (mut sock, _) = listener.accept().unwrap();
                let (headers, body) = read_http_request(&mut sock);
                let body_lossy = String::from_utf8_lossy(&body).into_owned();
                seen_server
                    .lock()
                    .unwrap()
                    .push((headers, body_lossy.clone()));
                if attempt < 2 {
                    let resp = "HTTP/1.1 400 Bad Request\r\nContent-Length: 2\r\n\r\n{}";
                    sock.write_all(resp.as_bytes()).unwrap();
                } else {
                    let json = r#"{"text":"Hello from remote STT."}"#;
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{json}",
                        json.len()
                    );
                    sock.write_all(resp.as_bytes()).unwrap();
                }
            }
        });

        let settings = RemoteTranscriptionSettings {
            enabled: true,
            mode: RemoteTranscriptionMode::Openai,
            base_url: Some(format!("http://127.0.0.1:{port}/v1")),
            model: Some("fluid-speech-pro".into()),
            api_key: Some("my-token".into()),
            allow_plaintext: true,
            send_vocabulary: true,
            ..Default::default()
        };
        let terms = vec!["Hex".into(), "Parakeet".into()];
        let text = transcribe_samples(
            &settings,
            &vec![0.0; 1_600],
            100,
            "en",
            &terms,
            Some("Hex, Parakeet"),
        )
        .unwrap();
        assert_eq!(text, "Hello from remote STT.");
        server.join().unwrap();

        let recorded = seen.lock().unwrap();
        assert_eq!(recorded.len(), 3);
        // Attempt 1 has both vocabulary (JSON array for stream-asr) and prompt
        assert!(recorded[0].0.contains("POST /v1/audio/transcriptions"));
        assert!(
            recorded[0]
                .0
                .to_ascii_lowercase()
                .contains("authorization: bearer my-token")
        );
        assert!(recorded[0].1.contains("name=\"vocabulary\""));
        assert!(recorded[0].1.contains("[\"Hex\",\"Parakeet\"]"));
        assert!(recorded[0].1.contains("name=\"prompt\""));
        // Attempt 2 drops vocabulary, keeps prompt
        assert!(!recorded[1].1.contains("name=\"vocabulary\""));
        assert!(recorded[1].1.contains("name=\"prompt\""));
        // Attempt 3 drops both
        assert!(!recorded[2].1.contains("name=\"vocabulary\""));
        assert!(!recorded[2].1.contains("name=\"prompt\""));
        assert!(recorded[0].1.contains("RIFF"));
    }

    #[test]
    fn blank_remote_text_is_inconclusive_and_errors_for_local_fallback() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = thread::spawn(move || {
            let (mut sock, _) = listener.accept().unwrap();
            let _ = read_http_request(&mut sock);
            let json = r#"{"text":"   "}"#;
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{json}",
                json.len()
            );
            sock.write_all(resp.as_bytes()).unwrap();
        });

        let settings = RemoteTranscriptionSettings {
            enabled: true,
            mode: RemoteTranscriptionMode::Openai,
            base_url: Some(format!("http://127.0.0.1:{port}/v1")),
            model: Some("fluid-speech-pro".into()),
            allow_plaintext: true,
            send_vocabulary: false,
            ..Default::default()
        };
        let err =
            transcribe_samples(&settings, &vec![0.1; 1_600], 100, "en", &[], None).unwrap_err();
        assert!(err.contains("blank"), "got: {err}");
        server.join().unwrap();
    }

    #[test]
    fn retry_shares_the_original_deadline_without_restarting_timeout() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = thread::spawn(move || {
            let (mut sock, _) = listener.accept().unwrap();
            let _ = read_http_request(&mut sock);
            // Consume almost the entire 250 ms budget before answering 400.
            thread::sleep(Duration::from_millis(200));
            let resp = "HTTP/1.1 400 Bad Request\r\nContent-Length: 2\r\n\r\n{}";
            let _ = sock.write_all(resp.as_bytes());
            // Second attempt (if it starts) stalls so we verify remaining budget is tiny.
            if let Ok((mut sock2, _)) = listener.accept() {
                let _ = read_http_request(&mut sock2);
                thread::sleep(Duration::from_millis(500));
            }
        });

        let settings = RemoteTranscriptionSettings {
            enabled: true,
            mode: RemoteTranscriptionMode::Openai,
            base_url: Some(format!("http://127.0.0.1:{port}/v1")),
            model: Some("fluid-speech-pro".into()),
            allow_plaintext: true,
            send_vocabulary: true,
            ..Default::default()
        };
        let started = Instant::now();
        let result = transcribe_samples_with_timeout(
            &settings,
            &vec![0.0; 1_600],
            Duration::from_millis(250),
            "en",
            &["Hex".into()],
            None,
        );
        let elapsed = started.elapsed();
        assert!(result.is_err());
        assert!(
            elapsed < Duration::from_millis(450),
            "retry restarted timeout instead of sharing 250ms budget: elapsed {elapsed:?}"
        );
        drop(server);
    }

    #[test]
    fn http_504_watchdog_timeout_returns_error_without_retrying_for_local_fallback() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let calls_server = calls.clone();
        let server = thread::spawn(move || {
            let (mut sock, _) = listener.accept().unwrap();
            calls_server.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            let _ = read_http_request(&mut sock);
            let resp = "HTTP/1.1 504 Gateway Timeout\r\nContent-Length: 0\r\n\r\n";
            sock.write_all(resp.as_bytes()).unwrap();
        });

        let settings = RemoteTranscriptionSettings {
            enabled: true,
            mode: RemoteTranscriptionMode::Openai,
            base_url: Some(format!("http://127.0.0.1:{port}/v1")),
            model: Some("parakeet-unified-en-0.6b".into()),
            allow_plaintext: true,
            send_vocabulary: true,
            ..Default::default()
        };
        let err = transcribe_samples(
            &settings,
            &vec![0.1; 1_600],
            100,
            "en",
            &["Hex".into()],
            Some("Hex"),
        )
        .unwrap_err();
        assert!(err.contains("504"), "got: {err}");
        assert_eq!(calls.load(std::sync::atomic::Ordering::Relaxed), 1);
        server.join().unwrap();
    }
}
