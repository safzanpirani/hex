//! Optional batch OpenAI-compatible speech-to-text (`POST <base>/audio/transcriptions`),
//! sent once at key release for the final text (or from `hex transcribe`) with
//! a short timeout and automatic fallback to local models on failure.

use std::time::Duration;

use serde::Deserialize;

use crate::app_settings::RemoteTranscriptionSettings;

/// Short timeout: 3 s base plus 50 ms per second of audio, capped at 60 s.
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

/// Convenience helper for non-macOS offline finish closures.
#[cfg_attr(target_os = "macos", allow(dead_code))]
pub(in crate::transcription) fn try_clip(samples: &[f32]) -> Option<String> {
    let lang = crate::app_settings::transcription_selection().1.language;
    try_dictation(samples, (samples.len() as u64 * 1_000) / 16_000, &lang)
}

/// Attempts a single batch OpenAI-compatible remote transcription for one
/// dictation clip at key release. Returns `None` when disabled or on failure
/// so the caller automatically falls back to local transcription.
pub(crate) fn try_dictation(samples: &[f32], audio_ms: u64, language: &str) -> Option<String> {
    let settings = crate::app_settings::remote_transcription();
    if !settings.openai_active() {
        return None;
    }
    let prompt = settings
        .send_vocabulary
        .then(|| crate::dictation::vocabulary::transcription_prompt(500))
        .flatten();
    let started = std::time::Instant::now();
    match transcribe_samples(&settings, samples, audio_ms, language, prompt.as_deref()) {
        Ok(text) => {
            tracing::info!(
                audio_ms,
                finish_ms = started.elapsed().as_millis(),
                "remote HTTP transcription completed"
            );
            Some(text)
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
    let vocab_terms = crate::dictation::vocabulary::remote_stream_terms();
    let vocab_prompt = crate::dictation::vocabulary::transcription_prompt(500);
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
                vocab_prompt.as_deref(),
            ),
        };
        match piece_result {
            Ok(text) => {
                let trimmed = text.trim();
                if !trimmed.is_empty() {
                    texts.push(trimmed.to_owned());
                }
            }
            Err(reason) => {
                tracing::warn!(%reason, "remote CLI transcription failed; falling back to local");
                return Some(Err(reason));
            }
        }
    }
    Some(Ok(texts.join(" ")))
}

/// Transcribes normalized 16 kHz mono samples via `POST <base>/audio/transcriptions`.
/// Passes Hex's vocabulary terms as `prompt` when enabled, retrying once without
/// `prompt` if the server rejects it with HTTP 400 or 422.
pub(crate) fn transcribe_samples(
    settings: &RemoteTranscriptionSettings,
    samples: &[f32],
    audio_ms: u64,
    language: &str,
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
    let wav = crate::transcription::pieces::wav_bytes(samples)
        .map_err(|error| format!("could not encode WAV for remote transcription: {error:?}"))?;
    let url = format!("{}/audio/transcriptions", base_url.trim_end_matches('/'));
    crate::app_settings::validate_remote_http_url(&url, settings.allow_plaintext)?;
    let token = settings.resolve_bearer_token()?;
    let timeout = timeout_for_audio(audio_ms);
    let lang = Some(language.trim()).filter(|l| !l.is_empty() && !l.eq_ignore_ascii_case("auto"));
    let prompt = settings
        .send_vocabulary
        .then_some(vocabulary_prompt)
        .flatten()
        .map(str::trim)
        .filter(|prompt| !prompt.is_empty());

    match post_transcription(
        &url,
        settings.allow_plaintext,
        token.as_deref(),
        model,
        lang,
        prompt,
        &wav,
        timeout,
    ) {
        Ok(text) => Ok(tidy_text(&text)),
        Err(PostError::Rejected { status }) if prompt.is_some() && matches!(status, 400 | 422) => {
            tracing::info!(
                status,
                "remote transcription server rejected vocabulary prompt; retrying without prompt"
            );
            post_transcription(
                &url,
                settings.allow_plaintext,
                token.as_deref(),
                model,
                lang,
                None,
                &wav,
                timeout,
            )
            .map(|text| tidy_text(&text))
            .map_err(PostError::into_message)
        }
        Err(error) => Err(error.into_message()),
    }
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
    prompt: Option<&str>,
    wav: &[u8],
    timeout: Duration,
) -> Result<String, PostError> {
    let boundary = "----hex-remote-stt-boundary-9f3a7c1d";
    let body = build_multipart(boundary, model, language, prompt, wav);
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
        .map_err(|error| {
            PostError::Other(format!(
                "could not read remote transcription reply: {error}"
            ))
        })?;
    let parsed: TranscriptionResponse = serde_json::from_slice(&bytes)
        .map_err(|error| PostError::Other(format!("invalid remote transcription JSON: {error}")))?;
    Ok(parsed.text)
}

fn build_multipart(
    boundary: &str,
    model: &str,
    language: Option<&str>,
    prompt: Option<&str>,
    wav: &[u8],
) -> Vec<u8> {
    let mut body = Vec::with_capacity(wav.len() + 512);
    push_field(&mut body, boundary, "model", model);
    if let Some(language) = language {
        push_field(&mut body, boundary, "language", language);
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
    fn posts_multipart_audio_with_auth_and_retries_without_prompt_on_400() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let seen = Arc::new(Mutex::new(Vec::<(String, String)>::new()));
        let seen_server = seen.clone();

        let server = thread::spawn(move || {
            for attempt in 0..2 {
                let (mut sock, _) = listener.accept().unwrap();
                let (headers, body) = read_http_request(&mut sock);
                let body_lossy = String::from_utf8_lossy(&body).into_owned();
                seen_server
                    .lock()
                    .unwrap()
                    .push((headers, body_lossy.clone()));
                if attempt == 0 {
                    assert!(body_lossy.contains("name=\"prompt\""));
                    let resp = "HTTP/1.1 400 Bad Request\r\nContent-Length: 2\r\n\r\n{}";
                    sock.write_all(resp.as_bytes()).unwrap();
                } else {
                    assert!(!body_lossy.contains("name=\"prompt\""));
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
        let text = transcribe_samples(
            &settings,
            &vec![0.0; 1_600],
            100,
            "en",
            Some("Hex, Parakeet"),
        )
        .unwrap();
        assert_eq!(text, "Hello from remote STT.");
        server.join().unwrap();

        let recorded = seen.lock().unwrap();
        assert_eq!(recorded.len(), 2);
        assert!(recorded[0].0.contains("POST /v1/audio/transcriptions"));
        assert!(
            recorded[0]
                .0
                .to_ascii_lowercase()
                .contains("authorization: bearer my-token")
        );
        assert!(recorded[0].1.contains("fluid-speech-pro"));
        assert!(recorded[0].1.contains("name=\"language\""));
        assert!(recorded[0].1.contains("RIFF"));
    }
}
