//! OpenAI-compatible chat cleanup and first-class Superwhisper S1-mini text
//! normalization, wired beside Hex's existing OpenCode rewrite seam.

use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};

use crate::app_settings::{
    PostProcessingProvider, RemoteCleanupSettings, S1Context, S1Structure, S1Styling,
};
use crate::dictation::processor::ProcessingObservation;
use crate::dictation::text_replacements::ReplacementSet;
use crate::dictation::vocabulary::VocabularyEntry;

/// Exact system prompt required by Superwhisper's S1-mini normalizer.
pub(crate) const S1_MINI_SYSTEM_PROMPT: &str = "You are a text normalizer for speech-to-text transcripts. The input begins with a control line specifying the styling, structure, and context settings; clean the transcript to match those settings and output only the cleaned text.";

const DEFAULT_OPENAI_CLEANUP_PROMPT: &str = "Clean up the speech-to-text transcript into clear, natural text while preserving the speaker's intended meaning. Output only the cleaned text.";

const DEFAULT_S1_MODEL: &str = "s1-mini";

/// Outcome of one remote cleanup request.
#[derive(Debug, Eq, PartialEq)]
pub(crate) enum CleanupOutcome {
    /// Model returned cleaned text (non-empty).
    Text(String),
    /// Model returned an intentionally empty reply (e.g. filler-only input).
    Empty,
    /// Request failed, timed out, or was cancelled; caller falls back locally.
    Fallback,
}

#[derive(Serialize)]
struct ChatMessage<'a> {
    role: &'static str,
    content: &'a str,
}

#[derive(Serialize)]
struct ChatTemplateKwargs {
    enable_thinking: bool,
}

#[derive(Serialize)]
struct ChatRequest<'a> {
    model: &'a str,
    temperature: f32,
    #[serde(skip_serializing_if = "Option::is_none")]
    chat_template_kwargs: Option<ChatTemplateKwargs>,
    messages: [ChatMessage<'a>; 2],
}

#[derive(Deserialize)]
struct ChatResponse {
    choices: Vec<ChatChoice>,
}

#[derive(Deserialize)]
struct ChatChoice {
    message: ChatChoiceMessage,
}

#[derive(Deserialize)]
struct ChatChoiceMessage {
    #[serde(default)]
    content: Option<String>,
}

/// Formats S1-mini's exact control line:
/// `[Styling: semi-formal] [Structure: prose] [Context: general]`
pub(crate) fn s1_control_line(
    styling: S1Styling,
    structure: S1Structure,
    context: S1Context,
) -> String {
    format!(
        "[Styling: {}] [Structure: {}] [Context: {}]",
        styling.control_value(),
        structure.control_value(),
        context.control_value(),
    )
}

/// Builds S1-mini's exact user message: `<control line>\n<raw transcript>`.
pub(crate) fn s1_user_message(settings: &RemoteCleanupSettings, transcript: &str) -> String {
    format!(
        "{}\n{transcript}",
        s1_control_line(
            settings.s1_styling,
            settings.s1_structure,
            settings.s1_context,
        )
    )
}

/// Runs one remote cleanup request (`Openai` or `S1Mini`), returning the
/// outcome plus a `ProcessingObservation` in the exact same shape OpenCode
/// uses.
#[allow(clippy::too_many_arguments)]
pub(crate) fn run(
    profile_name: &str,
    provider: PostProcessingProvider,
    settings: &RemoteCleanupSettings,
    mode_prompt: &str,
    transcript: &str,
    deadline: Duration,
    cancelled: &AtomicBool,
    vocabulary: &[VocabularyEntry],
    global_replacements: &ReplacementSet,
    mode_replacements: &ReplacementSet,
) -> (CleanupOutcome, ProcessingObservation) {
    let started = Instant::now();
    let model_name = resolved_model(provider, settings);
    let label = format!("{}/{model_name}", provider.label().to_ascii_lowercase());

    if cancelled.load(Ordering::Acquire) {
        return (
            CleanupOutcome::Fallback,
            ProcessingObservation {
                profile: profile_name.to_owned(),
                latency_ms: 0,
                model: Some(label),
                fallback: Some("remote cleanup was cancelled".into()),
            },
        );
    }

    let result = request_cleanup(
        provider,
        settings,
        mode_prompt,
        transcript,
        &model_name,
        deadline,
    );
    let latency_ms = started.elapsed().as_millis() as u64;

    match result {
        Ok(raw_reply) => {
            if cancelled.load(Ordering::Acquire) {
                return (
                    CleanupOutcome::Fallback,
                    ProcessingObservation {
                        profile: profile_name.to_owned(),
                        latency_ms,
                        model: Some(label),
                        fallback: Some("remote cleanup was cancelled".into()),
                    },
                );
            }
            let trimmed = raw_reply.trim();
            let observation = ProcessingObservation {
                profile: profile_name.to_owned(),
                latency_ms,
                model: Some(label),
                fallback: None,
            };
            if trimmed.is_empty() {
                tracing::info!(
                    profile = profile_name,
                    latency_ms,
                    provider = provider.label(),
                    "remote cleanup returned valid empty reply"
                );
                return (CleanupOutcome::Empty, observation);
            }
            // Apply Hex's vocabulary and corrections AFTER the remote cleanup.
            let after_vocab = crate::dictation::vocabulary::apply_post_cleanup(trimmed, vocabulary);
            let after_global = global_replacements.replace(&after_vocab);
            let final_text = mode_replacements.replace(&after_global);
            tracing::info!(
                profile = profile_name,
                latency_ms,
                provider = provider.label(),
                model = %model_name,
                "remote cleanup completed"
            );
            if final_text.trim().is_empty() {
                (CleanupOutcome::Empty, observation)
            } else {
                (CleanupOutcome::Text(final_text), observation)
            }
        }
        Err(reason) => {
            tracing::warn!(
                profile = profile_name,
                latency_ms,
                provider = provider.label(),
                model = %model_name,
                %reason,
                "remote cleanup failed; falling back to local transcript"
            );
            (
                CleanupOutcome::Fallback,
                ProcessingObservation {
                    profile: profile_name.to_owned(),
                    latency_ms,
                    model: Some(label),
                    fallback: Some(reason),
                },
            )
        }
    }
}

fn resolved_model(provider: PostProcessingProvider, settings: &RemoteCleanupSettings) -> String {
    if let Some(model) = settings
        .model
        .as_deref()
        .map(str::trim)
        .filter(|model| !model.is_empty())
    {
        return model.to_owned();
    }
    match provider {
        PostProcessingProvider::S1Mini => DEFAULT_S1_MODEL.to_owned(),
        PostProcessingProvider::Openai | PostProcessingProvider::Opencode => String::new(),
    }
}

fn request_cleanup(
    provider: PostProcessingProvider,
    settings: &RemoteCleanupSettings,
    mode_prompt: &str,
    transcript: &str,
    model: &str,
    deadline: Duration,
) -> Result<String, String> {
    let base_url = settings
        .base_url
        .as_deref()
        .map(str::trim)
        .filter(|url| !url.is_empty())
        .ok_or_else(|| "remote cleanup base URL is not configured".to_owned())?;
    if model.is_empty() {
        return Err("remote cleanup model is not configured".into());
    }
    let url = format!("{}/chat/completions", base_url.trim_end_matches('/'));
    crate::app_settings::validate_remote_http_url(&url, settings.allow_plaintext)?;
    let token = settings.resolve_bearer_token()?;

    let user_content: String;
    let (system_content, user_ref, template_kwargs) = match provider {
        PostProcessingProvider::S1Mini => {
            user_content = s1_user_message(settings, transcript);
            (
                S1_MINI_SYSTEM_PROMPT,
                user_content.as_str(),
                Some(ChatTemplateKwargs {
                    enable_thinking: false,
                }),
            )
        }
        PostProcessingProvider::Openai => {
            let prompt = if mode_prompt.trim().is_empty() {
                DEFAULT_OPENAI_CLEANUP_PROMPT
            } else {
                mode_prompt.trim()
            };
            (prompt, transcript, None)
        }
        PostProcessingProvider::Opencode => {
            return Err("OpenCode provider should not route through remote cleanup".into());
        }
    };

    let payload = ChatRequest {
        model,
        temperature: 0.0,
        chat_template_kwargs: template_kwargs,
        messages: [
            ChatMessage {
                role: "system",
                content: system_content,
            },
            ChatMessage {
                role: "user",
                content: user_ref,
            },
        ],
    };
    let body = serde_json::to_vec(&payload)
        .map_err(|error| format!("could not encode remote cleanup request: {error}"))?;

    let agent = crate::app_settings::remote_http_agent(&url, settings.allow_plaintext, |config| {
        config
            .timeout_connect(Some(deadline.min(Duration::from_secs(3))))
            .timeout_global(Some(deadline))
            .http_status_as_error(false)
    });
    let mut request = agent.post(&url).header("Content-Type", "application/json");
    if let Some(token) = token.as_deref() {
        request = request.header("Authorization", &format!("Bearer {token}"));
    }
    let response = request
        .send(&body[..])
        .map_err(|error| crate::net::unreachable(&url, &error))?;
    let status = response.status().as_u16();
    if !(200..300).contains(&status) {
        return Err(format!("remote cleanup answered HTTP {status}"));
    }
    let bytes = response
        .into_body()
        .with_config()
        .limit(4 * 1024 * 1024)
        .read_to_vec()
        .map_err(|error| format!("could not read remote cleanup reply: {error}"))?;
    let parsed: ChatResponse = serde_json::from_slice(&bytes)
        .map_err(|error| format!("invalid remote cleanup JSON: {error}"))?;
    let first = parsed
        .choices
        .into_iter()
        .next()
        .ok_or_else(|| "remote cleanup returned no choices".to_owned())?;
    Ok(first.message.content.unwrap_or_default())
}

#[cfg(test)]
mod tests {
    use std::io::{Read, Write};
    use std::net::TcpListener;
    use std::sync::{Arc, Mutex};
    use std::thread;

    use super::*;
    use crate::app_settings::TextReplacement;

    fn read_http(stream: &mut std::net::TcpStream) -> (String, Vec<u8>) {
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
    fn s1_control_line_and_user_message_match_exact_spec() {
        let settings = RemoteCleanupSettings::default();
        assert_eq!(
            s1_control_line(
                settings.s1_styling,
                settings.s1_structure,
                settings.s1_context,
            ),
            "[Styling: semi-formal] [Structure: prose] [Context: general]"
        );
        assert_eq!(
            s1_user_message(&settings, "um hello there"),
            "[Styling: semi-formal] [Structure: prose] [Context: general]\num hello there"
        );
        assert_eq!(
            s1_control_line(S1Styling::SemiCasual, S1Structure::Lists, S1Context::Email),
            "[Styling: semi-casual] [Structure: lists] [Context: email]"
        );
    }

    #[test]
    fn s1_mini_sends_exact_payload_and_applies_vocabulary_and_corrections_after() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let captured = Arc::new(Mutex::new(None::<(String, serde_json::Value)>));
        let captured_server = captured.clone();

        let server = thread::spawn(move || {
            let (mut sock, _) = listener.accept().unwrap();
            let (headers, body) = read_http(&mut sock);
            let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
            *captured_server.lock().unwrap() = Some((headers, json));
            let reply = r#"{"choices":[{"message":{"role":"assistant","content":"Push to server PC with cloud and comfyui."}}]}"#;
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{reply}",
                reply.len()
            );
            sock.write_all(resp.as_bytes()).unwrap();
        });

        let settings = RemoteCleanupSettings {
            base_url: Some(format!("http://127.0.0.1:{port}/v1")),
            allow_plaintext: true,
            model: None, // defaults to s1-mini
            api_key: Some("cleanup-key".into()),
            ..Default::default()
        };
        let vocab = vec![
            VocabularyEntry {
                term: "Claude".into(),
                sounds_like: vec!["cloud".into()],
            },
            VocabularyEntry {
                term: "ComfyUI".into(),
                sounds_like: vec![],
            },
        ];
        let global = ReplacementSet::new(&[TextReplacement {
            matched_phrase: "server PC".into(),
            output: "server-pc".into(),
        }]);
        let mode_rep = ReplacementSet::default();

        let (outcome, obs) = run(
            "Global",
            PostProcessingProvider::S1Mini,
            &settings,
            "ignored for s1-mini",
            "um push to ampere no wait server pc with cloud and comfyui",
            Duration::from_secs(5),
            &AtomicBool::new(false),
            &vocab,
            &global,
            &mode_rep,
        );
        server.join().unwrap();

        assert!(obs.fallback.is_none());
        assert_eq!(
            outcome,
            CleanupOutcome::Text("Push to server-pc with Claude and ComfyUI.".into())
        );

        let (headers, req) = captured.lock().unwrap().take().unwrap();
        assert!(headers.contains("POST /v1/chat/completions"));
        assert!(
            headers
                .to_ascii_lowercase()
                .contains("authorization: bearer cleanup-key")
        );
        assert_eq!(req["model"], "s1-mini");
        assert_eq!(req["temperature"], 0.0);
        assert_eq!(req["chat_template_kwargs"]["enable_thinking"], false);
        assert_eq!(req["messages"][0]["role"], "system");
        assert_eq!(req["messages"][0]["content"], S1_MINI_SYSTEM_PROMPT);
        assert_eq!(req["messages"][1]["role"], "user");
        assert_eq!(
            req["messages"][1]["content"],
            "[Styling: semi-formal] [Structure: prose] [Context: general]\num push to ampere no wait server pc with cloud and comfyui"
        );
    }

    #[test]
    fn s1_mini_empty_reply_is_valid_and_not_a_fallback() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = thread::spawn(move || {
            let (mut sock, _) = listener.accept().unwrap();
            let _ = read_http(&mut sock);
            let reply = r#"{"choices":[{"message":{"role":"assistant","content":""}}]}"#;
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{reply}",
                reply.len()
            );
            sock.write_all(resp.as_bytes()).unwrap();
        });

        let settings = RemoteCleanupSettings {
            base_url: Some(format!("http://127.0.0.1:{port}/v1")),
            allow_plaintext: true,
            ..Default::default()
        };
        let (outcome, obs) = run(
            "Global",
            PostProcessingProvider::S1Mini,
            &settings,
            "",
            "um uh",
            Duration::from_secs(5),
            &AtomicBool::new(false),
            &[],
            &ReplacementSet::default(),
            &ReplacementSet::default(),
        );
        server.join().unwrap();

        assert!(obs.fallback.is_none());
        assert_eq!(outcome, CleanupOutcome::Empty);
    }

    #[test]
    fn remote_cleanup_error_falls_back_cleanly() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = thread::spawn(move || {
            let (mut sock, _) = listener.accept().unwrap();
            let _ = read_http(&mut sock);
            let resp = "HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\n\r\n";
            sock.write_all(resp.as_bytes()).unwrap();
        });

        let settings = RemoteCleanupSettings {
            base_url: Some(format!("http://127.0.0.1:{port}/v1")),
            allow_plaintext: true,
            ..Default::default()
        };
        let (outcome, obs) = run(
            "Global",
            PostProcessingProvider::S1Mini,
            &settings,
            "",
            "hello world",
            Duration::from_secs(5),
            &AtomicBool::new(false),
            &[],
            &ReplacementSet::default(),
            &ReplacementSet::default(),
        );
        server.join().unwrap();

        assert_eq!(outcome, CleanupOutcome::Fallback);
        assert!(obs.fallback.as_deref().unwrap_or_default().contains("503"));
    }

    #[test]
    fn profiles_pipeline_runs_s1_mini_applies_corrections_after_and_accepts_empty_reply() {
        use crate::app_settings::{
            DictationMode, DictationPostProcessing, DictationProcessingSettings,
        };
        use crate::dictation::context::ContextSnapshot;
        use crate::dictation::processor::{Profiles, Source};

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = thread::spawn(move || {
            for reply_text in ["Push to server PC.", ""] {
                let (mut sock, _) = listener.accept().unwrap();
                let _ = read_http(&mut sock);
                let reply = serde_json::json!({
                    "choices": [{ "message": { "role": "assistant", "content": reply_text } }]
                })
                .to_string();
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{reply}",
                    reply.len()
                );
                sock.write_all(resp.as_bytes()).unwrap();
            }
        });

        let settings = DictationProcessingSettings {
            default_mode: DictationMode {
                name: "Global".into(),
                replacements: vec![TextReplacement {
                    matched_phrase: "server PC".into(),
                    output: "server-pc".into(),
                }],
                post_processing: DictationPostProcessing {
                    enabled: true,
                    provider: PostProcessingProvider::S1Mini,
                    remote: RemoteCleanupSettings {
                        base_url: Some(format!("http://127.0.0.1:{port}/v1")),
                        allow_plaintext: true,
                        ..Default::default()
                    },
                    ..Default::default()
                },
                ..Default::default()
            },
            modes: Vec::new(),
        };
        let profiles = Profiles::from_settings(&settings);
        let ctx = ContextSnapshot::default();
        let cancelled = AtomicBool::new(false);

        let cleaned = profiles.process_cancellable(
            "um push to ampere no wait server pc",
            "en",
            &ctx,
            &cancelled,
            Source::Dictation,
        );
        assert!(!cleaned.nothing);
        assert_eq!(cleaned.text, "Push to server-pc.");

        let empty =
            profiles.process_cancellable("um uh", "en", &ctx, &cancelled, Source::Dictation);
        assert!(empty.nothing);
        assert!(empty.text.is_empty());

        server.join().unwrap();
    }
}
