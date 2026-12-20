//! OpenAI-compatible chat cleanup and first-class Superwhisper S1-mini text
//! normalization, wired beside Hex's existing OpenCode rewrite seam.

use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};

use super::{Processed, ProcessingObservation, Profile};
use crate::app_settings::{
    PostProcessingProvider, RemoteCleanupSettings, S1Context, S1Structure, S1Styling,
};
use crate::dictation::vocabulary::VocabularyEntry;

/// Exact system prompt required by Superwhisper's S1-mini normalizer.
pub(crate) const S1_MINI_SYSTEM_PROMPT: &str = "You are a text normalizer for speech-to-text transcripts. The input begins with a control line specifying the styling, structure, and context settings; clean the transcript to match those settings and output only the cleaned text.";

const DEFAULT_OPENAI_CLEANUP_PROMPT: &str = "Clean up the speech-to-text transcript into clear, natural text while preserving the speaker's intended meaning. Output only the cleaned text.";

const DEFAULT_S1_MODEL: &str = "s1-mini";

/// Hesitation-only words that may legitimately normalize to an empty string.
const EXTRA_FILLER_TOKENS: &[&str] = &[
    "um", "umm", "uhm", "uhmm", "uh", "uhh", "erm", "er", "ah", "ahh", "hm", "hmm", "hmmm", "mm",
    "mmm", "mhm",
];

/// Outcome of one remote cleanup request.
#[derive(Debug, Eq, PartialEq)]
pub(crate) enum CleanupOutcome {
    /// Model returned cleaned text (non-empty).
    Text(String),
    /// Model returned an intentionally empty reply for locally verified filler-only input.
    Empty,
    /// Request failed, returned invalid/refused/truncated/unexpectedly blank output,
    /// timed out, or was cancelled; caller falls back locally.
    Fallback,
}

pub(super) fn process(
    profile: &Profile,
    corrected: String,
    cancelled: &AtomicBool,
    vocabulary: &[VocabularyEntry],
) -> Processed {
    let (outcome, observation) = run(
        &profile.name,
        profile.provider,
        &profile.remote,
        &profile.prompt,
        &corrected,
        profile.deadline,
        cancelled,
        vocabulary,
    );
    let (text, nothing, remote_generated) = match outcome {
        CleanupOutcome::Text(text) => (text, false, true),
        CleanupOutcome::Empty => (String::new(), true, false),
        CleanupOutcome::Fallback => (corrected, false, false),
    };
    Processed {
        text,
        nothing,
        remote_generated,
        observation: Some(observation),
        transformations: if nothing {
            Vec::new()
        } else {
            profile.transformations.clone()
        },
    }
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
    #[serde(default)]
    finish_reason: Option<String>,
    message: ChatChoiceMessage,
}

#[derive(Deserialize)]
struct ChatChoiceMessage {
    #[serde(default)]
    role: Option<String>,
    #[serde(default)]
    content: Option<serde_json::Value>,
    #[serde(default)]
    refusal: Option<serde_json::Value>,
    #[serde(default)]
    tool_calls: Option<Vec<serde_json::Value>>,
    #[serde(default)]
    function_call: Option<serde_json::Value>,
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

/// Builds S1-mini's exact user message: `<control line>\n<transcript>`.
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

fn is_hesitation_punct(c: char) -> bool {
    matches!(c, '.' | ',' | '!' | '?' | '…')
}

fn is_extra_filler_token(raw: &str) -> bool {
    // Match lowercase or Title-case hesitations only, matching `filler_words`
    // so acronyms like "ER" or "MM" count as content.
    if raw.chars().skip(1).any(char::is_uppercase) {
        return false;
    }
    let lower = raw.to_ascii_lowercase();
    EXTRA_FILLER_TOKENS.contains(&lower.as_str())
}

/// Returns true only when local evidence confirms `corrected` consists
/// exclusively of hesitation/filler words (with optional sentence/clause
/// hesitation punctuation or spaces). Digits, symbols (such as `#` from
/// spoken "hash sign"), and non-filler words all count as content.
pub(crate) fn is_filler_only(corrected: &str) -> bool {
    if corrected.chars().all(|c| c == ' ' || c == '\t') {
        return true;
    }
    let stripped = crate::dictation::filler_words::apply(corrected);
    let removed_filler = stripped != corrected;
    let mut saw_extra_filler = false;
    let mut token = String::new();
    for c in stripped.chars() {
        if c.is_alphabetic() {
            token.push(c);
        } else if c.is_whitespace() || is_hesitation_punct(c) {
            if !token.is_empty() {
                if !is_extra_filler_token(&token) {
                    return false;
                }
                saw_extra_filler = true;
                token.clear();
            }
        } else {
            // Digits, symbols (`#`, `@`, `_`, `-`, `/`, `;`, `:`, `$`, ...),
            // quotes, emoji, etc. count as content, never filler.
            return false;
        }
    }
    if !token.is_empty() {
        if !is_extra_filler_token(&token) {
            return false;
        }
        saw_extra_filler = true;
    }
    removed_filler || saw_extra_filler
}

/// Whether a recorded `ProcessingObservation` came from a successful remote
/// cleanup (not a local fallback).
pub(crate) fn is_remote_observation(observation: &ProcessingObservation) -> bool {
    if observation.fallback.is_some() {
        return false;
    }
    observation.model.as_deref().is_some_and(|model| {
        model.starts_with("s1-mini/") || model.starts_with("openai-compatible/")
    })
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
    corrected_input: &str,
    deadline: Duration,
    cancelled: &AtomicBool,
    vocabulary: &[VocabularyEntry],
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
        corrected_input,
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
            let filler_only = is_filler_only(corrected_input);
            if trimmed.is_empty() {
                if filler_only {
                    tracing::info!(
                        profile = profile_name,
                        latency_ms,
                        provider = provider.label(),
                        "remote cleanup returned valid empty reply for filler-only input"
                    );
                    return (
                        CleanupOutcome::Empty,
                        ProcessingObservation {
                            profile: profile_name.to_owned(),
                            latency_ms,
                            model: Some(label),
                            fallback: None,
                        },
                    );
                }
                tracing::warn!(
                    profile = profile_name,
                    latency_ms,
                    provider = provider.label(),
                    model = %model_name,
                    "remote cleanup returned unexpected blank reply for non-filler input; falling back locally"
                );
                return (
                    CleanupOutcome::Fallback,
                    ProcessingObservation {
                        profile: profile_name.to_owned(),
                        latency_ms,
                        model: Some(label),
                        fallback: Some(
                            "remote cleanup returned blank reply for non-filler input".into(),
                        ),
                    },
                );
            }
            // Restore canonical vocabulary casing (idempotent) without re-running
            // global/mode replacements that already ran on `corrected_input`.
            let final_text = crate::dictation::vocabulary::apply_post_cleanup(trimmed, vocabulary);
            tracing::info!(
                profile = profile_name,
                latency_ms,
                provider = provider.label(),
                model = %model_name,
                "remote cleanup completed"
            );
            (
                CleanupOutcome::Text(final_text),
                ProcessingObservation {
                    profile: profile_name.to_owned(),
                    latency_ms,
                    model: Some(label),
                    fallback: None,
                },
            )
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

fn validate_chat_response(bytes: &[u8]) -> Result<String, String> {
    let parsed: ChatResponse = serde_json::from_slice(bytes)
        .map_err(|_| "invalid remote cleanup JSON response".to_owned())?;
    let first = parsed
        .choices
        .into_iter()
        .next()
        .ok_or_else(|| "remote cleanup returned no choices".to_owned())?;
    match first.finish_reason.as_deref() {
        Some("stop") => {}
        Some("length") => return Err("remote cleanup response was truncated (length)".into()),
        Some("content_filter") => {
            return Err("remote cleanup response was filtered (content_filter)".into());
        }
        Some("tool_calls" | "function_call") => {
            return Err("remote cleanup returned tool call instead of text".into());
        }
        Some(_) => return Err("remote cleanup returned unsupported finish_reason".into()),
        None => return Err("remote cleanup omitted finish_reason".into()),
    }
    if let Some(role) = first.message.role.as_deref()
        && role != "assistant"
    {
        return Err("remote cleanup returned unexpected message role".into());
    }
    if let Some(refusal) = first.message.refusal.as_ref()
        && !refusal.is_null()
        && refusal.as_str() != Some("")
    {
        return Err("remote cleanup returned a refusal".into());
    }
    if first
        .message
        .tool_calls
        .as_ref()
        .is_some_and(|calls| !calls.is_empty())
    {
        return Err("remote cleanup returned tool_calls".into());
    }
    if first
        .message
        .function_call
        .as_ref()
        .is_some_and(|call| !call.is_null())
    {
        return Err("remote cleanup returned function_call".into());
    }
    match first.message.content {
        Some(serde_json::Value::String(text)) => Ok(text),
        Some(serde_json::Value::Null) | None => {
            Err("remote cleanup returned missing or null content".into())
        }
        Some(_) => Err("remote cleanup returned non-string content".into()),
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
        .map_err(|_| "could not encode remote cleanup request".to_owned())?;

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
        .map_err(|_| "could not read remote cleanup reply".to_owned())?;
    validate_chat_response(&bytes)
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

    fn spawn_single_reply(reply_json: &'static str) -> (u16, thread::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = thread::spawn(move || {
            let (mut sock, _) = listener.accept().unwrap();
            let _ = read_http(&mut sock);
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{reply_json}",
                reply_json.len()
            );
            sock.write_all(resp.as_bytes()).unwrap();
        });
        (port, server)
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
    fn s1_mini_sends_exact_payload_and_restores_vocabulary_casing_after() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let captured = Arc::new(Mutex::new(None::<(String, serde_json::Value)>));
        let captured_server = captured.clone();

        let server = thread::spawn(move || {
            let (mut sock, _) = listener.accept().unwrap();
            let (headers, body) = read_http(&mut sock);
            let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
            *captured_server.lock().unwrap() = Some((headers, json));
            let reply = r#"{"choices":[{"finish_reason":"stop","message":{"role":"assistant","content":"Push to build-box with comfyui and next.js."}}]}"#;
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
                term: "ComfyUI".into(),
                sounds_like: vec![],
            },
            VocabularyEntry {
                term: "Next.js".into(),
                sounds_like: vec!["next".into()],
            },
        ];

        let (outcome, obs) = run(
            "Global",
            PostProcessingProvider::S1Mini,
            &settings,
            "ignored for s1-mini",
            "um push to staging no wait build-box with comfyui and next.js",
            Duration::from_secs(5),
            &AtomicBool::new(false),
            &vocab,
        );
        server.join().unwrap();

        assert!(obs.fallback.is_none());
        assert_eq!(
            outcome,
            CleanupOutcome::Text("Push to build-box with ComfyUI and Next.js.".into())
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
            "[Styling: semi-formal] [Structure: prose] [Context: general]\num push to staging no wait build-box with comfyui and next.js"
        );
    }

    #[test]
    fn s1_mini_empty_reply_allowed_for_filler_only_and_falls_back_for_real_speech() {
        // 1. Genuine filler-only input -> CleanupOutcome::Empty
        let (port, server) = spawn_single_reply(
            r#"{"choices":[{"finish_reason":"stop","message":{"role":"assistant","content":""}}]}"#,
        );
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
            "um, uh...",
            Duration::from_secs(5),
            &AtomicBool::new(false),
            &[],
        );
        server.join().unwrap();
        assert!(obs.fallback.is_none());
        assert_eq!(outcome, CleanupOutcome::Empty);

        // 2. Unexpected blank reply on real dictation -> CleanupOutcome::Fallback
        let (port, server) = spawn_single_reply(
            r#"{"choices":[{"finish_reason":"stop","message":{"role":"assistant","content":"   "}}]}"#,
        );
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
            "Send the quarterly report to Alice.",
            Duration::from_secs(5),
            &AtomicBool::new(false),
            &[],
        );
        server.join().unwrap();
        assert_eq!(outcome, CleanupOutcome::Fallback);
        assert!(obs.fallback.is_some());
    }

    #[test]
    fn rejects_null_content_refusals_tool_calls_truncation_and_content_filter() {
        let bad_replies = [
            // Missing content
            r#"{"choices":[{"finish_reason":"stop","message":{"role":"assistant"}}]}"#,
            // Null content
            r#"{"choices":[{"finish_reason":"stop","message":{"role":"assistant","content":null}}]}"#,
            // Refusal
            r#"{"choices":[{"finish_reason":"stop","message":{"role":"assistant","content":"","refusal":"I cannot assist with that."}}]}"#,
            // Tool call reply
            r#"{"choices":[{"finish_reason":"tool_calls","message":{"role":"assistant","content":null,"tool_calls":[{"id":"1"}]}}]}"#,
            // Tool call with finish_reason=stop
            r#"{"choices":[{"finish_reason":"stop","message":{"role":"assistant","content":"ok","tool_calls":[{"id":"1"}]}}]}"#,
            // Truncated
            r#"{"choices":[{"finish_reason":"length","message":{"role":"assistant","content":"Send the..."}}]}"#,
            // Content filter
            r#"{"choices":[{"finish_reason":"content_filter","message":{"role":"assistant","content":"..."}}]}"#,
            // Missing finish_reason
            r#"{"choices":[{"message":{"role":"assistant","content":"Hello."}}]}"#,
        ];

        for reply in bad_replies {
            let (port, server) = spawn_single_reply(reply);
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
            );
            server.join().unwrap();
            assert_eq!(outcome, CleanupOutcome::Fallback, "reply: {reply}");
            assert!(obs.fallback.is_some(), "reply: {reply}");
        }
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
        );
        server.join().unwrap();

        assert_eq!(outcome, CleanupOutcome::Fallback);
        assert!(obs.fallback.as_deref().unwrap_or_default().contains("503"));
    }

    #[test]
    fn profiles_pipeline_preserves_deterministic_formatting_marks_remote_and_falls_back_on_blank() {
        use crate::app_settings::{
            DictationMode, DictationPostProcessing, DictationProcessingSettings,
        };
        use crate::dictation::context::ContextSnapshot;
        use crate::dictation::processor::{Profiles, Source};

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let seen_inputs = Arc::new(Mutex::new(Vec::<String>::new()));
        let seen_server = seen_inputs.clone();
        let server = thread::spawn(move || {
            for reply_text in ["Push to build-box.", "", ""] {
                let (mut sock, _) = listener.accept().unwrap();
                let (_, body) = read_http(&mut sock);
                let req: serde_json::Value = serde_json::from_slice(&body).unwrap();
                seen_server
                    .lock()
                    .unwrap()
                    .push(req["messages"][1]["content"].as_str().unwrap().to_owned());
                let reply = serde_json::json!({
                    "choices": [{
                        "finish_reason": "stop",
                        "message": { "role": "assistant", "content": reply_text }
                    }]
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
                    matched_phrase: "build box".into(),
                    output: "build-box".into(),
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

        // 1. Normal dictation: replacements applied after cleanup, marked remote_generated
        let cleaned = profiles.process_cancellable(
            "um push to build box",
            "en",
            &ctx,
            &cancelled,
            Source::Dictation,
        );
        assert!(!cleaned.nothing);
        assert!(cleaned.remote_generated);
        assert_eq!(cleaned.text, "Push to build-box.");

        // 2. Genuine filler-only input -> nothing=true
        let empty =
            profiles.process_cancellable("um uh", "en", &ctx, &cancelled, Source::Dictation);
        assert!(empty.nothing);
        assert!(empty.text.is_empty());

        // 3. Unexpected blank on real speech -> falls back to corrected local text, not remote_generated
        let fallback = profiles.process_cancellable(
            "keep this sentence",
            "en",
            &ctx,
            &cancelled,
            Source::Dictation,
        );
        assert!(!fallback.nothing);
        assert!(!fallback.remote_generated);
        assert_eq!(fallback.text, "keep this sentence");

        server.join().unwrap();
        // Verify deterministic replacement (`build box` -> `build-box`) was already in corrected input!
        let inputs = seen_inputs.lock().unwrap();
        assert!(
            inputs[0].contains("build-box"),
            "expected corrected input to preserve deterministic local corrections, got: {}",
            inputs[0]
        );
    }

    #[test]
    fn remote_cleanup_does_not_reapply_replacements_and_keeps_idempotent_vocab_casing() {
        use crate::app_settings::{
            DictationMode, DictationPostProcessing, DictationProcessingSettings,
        };
        use crate::dictation::context::ContextSnapshot;
        use crate::dictation::processor::{Profiles, Source};

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let seen_input = Arc::new(Mutex::new(None::<String>));
        let seen_server = seen_input.clone();
        let server = thread::spawn(move || {
            let (mut sock, _) = listener.accept().unwrap();
            let (_, body) = read_http(&mut sock);
            let req: serde_json::Value = serde_json::from_slice(&body).unwrap();
            *seen_server.lock().unwrap() =
                Some(req["messages"][1]["content"].as_str().unwrap().to_owned());
            let reply = r#"{"choices":[{"finish_reason":"stop","message":{"role":"assistant","content":"Send bar and alpha beta using comfyui."}}]}"#;
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{reply}",
                reply.len()
            );
            sock.write_all(resp.as_bytes()).unwrap();
        });

        let settings = DictationProcessingSettings {
            default_mode: DictationMode {
                name: "Global".into(),
                // Chained + expanding replacements: applying twice would delete
                // `bar` and turn `alpha beta` into `alpha beta beta`.
                replacements: vec![
                    TextReplacement {
                        matched_phrase: "foo".into(),
                        output: "bar".into(),
                    },
                    TextReplacement {
                        matched_phrase: "bar".into(),
                        output: String::new(),
                    },
                    TextReplacement {
                        matched_phrase: "alpha".into(),
                        output: "alpha beta".into(),
                    },
                ],
                vocabulary: vec![VocabularyEntry {
                    term: "ComfyUI".into(),
                    sounds_like: vec!["bar".into()],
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
        let cleaned = profiles.process_cancellable(
            "send foo and alpha using comfyui",
            "en",
            &ContextSnapshot::default(),
            &AtomicBool::new(false),
            Source::Dictation,
        );
        server.join().unwrap();

        let sent = seen_input.lock().unwrap().take().unwrap();
        assert!(
            sent.contains("send bar and alpha beta using comfyui"),
            "expected replacements to run once on input, got: {sent}"
        );
        assert!(!cleaned.nothing);
        assert!(cleaned.remote_generated);
        assert_eq!(cleaned.text, "Send bar and alpha beta using ComfyUI.");

        // Vocabulary casing post-pass is strictly idempotent.
        let vocab = vec![
            VocabularyEntry {
                term: "ComfyUI".into(),
                sounds_like: vec!["bar".into()],
            },
            VocabularyEntry {
                term: "Next.js".into(),
                sounds_like: vec!["next".into()],
            },
        ];
        let once = crate::dictation::vocabulary::apply_post_cleanup(
            "Send bar with comfyui and next.js.",
            &vocab,
        );
        let twice = crate::dictation::vocabulary::apply_post_cleanup(&once, &vocab);
        assert_eq!(once, "Send bar with ComfyUI and Next.js.");
        assert_eq!(twice, once);
    }

    #[test]
    fn filler_only_uses_corrected_text_and_counts_symbols_and_digits_as_content() {
        use crate::app_settings::{
            DictationMode, DictationPostProcessing, DictationProcessingSettings,
        };
        use crate::dictation::context::ContextSnapshot;
        use crate::dictation::processor::{DictationLabs, Profiles, Source};

        assert!(is_filler_only(""));
        assert!(is_filler_only("   "));
        assert!(is_filler_only("um, uh..."));
        assert!(is_filler_only("Um."));
        assert!(is_filler_only("hmm?"));
        assert!(is_filler_only("um, mhm!"));

        for content in [
            "#", "um #", "@", "_", "-", "/", ",", "42", "um 0", "uh-huh", "ER", "\n",
        ] {
            assert!(
                !is_filler_only(content),
                "expected content, not filler: {content:?}"
            );
        }

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let seen_inputs = Arc::new(Mutex::new(Vec::<String>::new()));
        let seen_server = seen_inputs.clone();
        let server = thread::spawn(move || {
            for _ in 0..3 {
                let (mut sock, _) = listener.accept().unwrap();
                let (_, body) = read_http(&mut sock);
                let req: serde_json::Value = serde_json::from_slice(&body).unwrap();
                seen_server
                    .lock()
                    .unwrap()
                    .push(req["messages"][1]["content"].as_str().unwrap().to_owned());
                let reply = r#"{"choices":[{"finish_reason":"stop","message":{"role":"assistant","content":""}}]}"#;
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
                    matched_phrase: "um".into(),
                    output: "important".into(),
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
        let labs = DictationLabs {
            spoken_symbols: true,
            ..Default::default()
        };

        // 1. Spoken "hash sign" -> corrected "#" must fall back to "#", not Empty.
        let hash = profiles.process_cancellable_inner(
            "hash sign",
            "en",
            &ctx,
            &cancelled,
            Source::Dictation,
            None,
            true,
            labs,
        );
        assert!(!hash.nothing);
        assert!(!hash.remote_generated);
        assert_eq!(hash.text, "#");

        // 2. Raw "um" rewritten by user replacement to "important" must check
        //    corrected text ("important"), not raw text ("um"), and fall back.
        let replaced = profiles.process_cancellable_inner(
            "um",
            "en",
            &ctx,
            &cancelled,
            Source::Dictation,
            None,
            true,
            labs,
        );
        assert!(!replaced.nothing);
        assert!(!replaced.remote_generated);
        assert_eq!(replaced.text, "important");

        // 3. Filler + digit ("uh 42") counts digit as content -> falls back.
        let digit = profiles.process_cancellable_inner(
            "uh 42",
            "en",
            &ctx,
            &cancelled,
            Source::Dictation,
            None,
            true,
            labs,
        );
        assert!(!digit.nothing);
        assert!(!digit.remote_generated);
        assert_eq!(digit.text, "uh 42");

        server.join().unwrap();
        let inputs = seen_inputs.lock().unwrap();
        assert!(inputs[0].ends_with("\n#"), "got: {}", inputs[0]);
        assert!(inputs[1].ends_with("\nimportant"), "got: {}", inputs[1]);
        assert!(inputs[2].ends_with("\nuh 42"), "got: {}", inputs[2]);
    }
}
