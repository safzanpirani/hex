//! Settings for remote speech-to-text (streaming WebSocket and batch
//! OpenAI-compatible HTTP) and remote chat cleanup (OpenAI-compatible and
//! Superwhisper S1-mini).

use std::path::PathBuf;
use std::sync::{OnceLock, RwLock};

use serde::{Deserialize, Serialize};

static REMOTE_TRANSCRIPTION: OnceLock<RwLock<RemoteTranscriptionSettings>> = OnceLock::new();

/// How remote speech-to-text talks to the configured server.
#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum RemoteTranscriptionMode {
    /// Real-time WebSocket streaming (`ws://...`, 16 kHz mono PCM16LE frames,
    /// JSON `{"type":"partial"|"final","text":...}` events). Drives both live
    /// text and the final transcript, falling back to local models when
    /// unreachable.
    #[default]
    Stream,
    /// Batch OpenAI-compatible transcription (`POST <base>/audio/transcriptions`),
    /// sent once at key release for the final transcript, falling back to local
    /// models when unreachable or timed out.
    Openai,
}

impl RemoteTranscriptionMode {
    pub const ALL: [Self; 2] = [Self::Stream, Self::Openai];

    pub const fn label(self) -> &'static str {
        match self {
            Self::Stream => "Streaming (WebSocket)",
            Self::Openai => "OpenAI-compatible (HTTP)",
        }
    }
}

/// Optional remote speech-to-text configuration; off by default so Hex stays
/// local-only unless configured.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(default)]
pub struct RemoteTranscriptionSettings {
    pub enabled: bool,
    pub mode: RemoteTranscriptionMode,
    /// WebSocket URL for `stream` mode (e.g. `ws://localhost:8096`).
    pub stream_url: Option<String>,
    /// OpenAI-compatible API base URL for `openai` mode (e.g. `http://localhost:8094/v1`).
    pub base_url: Option<String>,
    /// Model name sent as multipart `model` in `openai` mode.
    pub model: Option<String>,
    /// Optional bearer token. Never logged.
    pub api_key: Option<String>,
    /// Optional path to a file containing the bearer token (trimmed).
    pub api_key_file: Option<PathBuf>,
    /// Send Hex's vocabulary terms (opening config in `stream` mode; `prompt`
    /// form field in `openai` mode).
    pub send_vocabulary: bool,
}

impl Default for RemoteTranscriptionSettings {
    fn default() -> Self {
        Self {
            enabled: false,
            mode: RemoteTranscriptionMode::Stream,
            stream_url: None,
            base_url: None,
            model: None,
            api_key: None,
            api_key_file: None,
            send_vocabulary: true,
        }
    }
}

impl RemoteTranscriptionSettings {
    /// Whether real-time remote WebSocket streaming is enabled and has a URL.
    pub fn stream_active(&self) -> bool {
        self.enabled
            && self.mode == RemoteTranscriptionMode::Stream
            && self
                .stream_url
                .as_deref()
                .is_some_and(|url| !url.trim().is_empty())
    }

    /// Whether batch OpenAI-compatible remote STT is enabled and has a URL and model.
    pub fn openai_active(&self) -> bool {
        self.enabled
            && self.mode == RemoteTranscriptionMode::Openai
            && self
                .base_url
                .as_deref()
                .is_some_and(|url| !url.trim().is_empty())
            && self
                .model
                .as_deref()
                .is_some_and(|model| !model.trim().is_empty())
    }

    /// Resolves the optional bearer token from `api_key`, falling back to the
    /// trimmed contents of `api_key_file`. Never logs token contents.
    pub fn bearer_token(&self) -> Option<String> {
        resolve_bearer_token(self.api_key.as_deref(), self.api_key_file.as_deref())
    }
}

/// Which backend runs a mode's rewrite / cleanup step.
#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum PostProcessingProvider {
    #[default]
    Opencode,
    Openai,
    S1Mini,
}

impl PostProcessingProvider {
    pub const ALL: [Self; 3] = [Self::Opencode, Self::Openai, Self::S1Mini];

    pub const fn label(self) -> &'static str {
        match self {
            Self::Opencode => "OpenCode",
            Self::Openai => "OpenAI-compatible",
            Self::S1Mini => "S1-mini",
        }
    }
}

/// Styling control for Superwhisper's S1-mini normalizer.
#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum S1Styling {
    Casual,
    SemiCasual,
    #[default]
    SemiFormal,
    Formal,
}

impl S1Styling {
    pub const ALL: [Self; 4] = [
        Self::Casual,
        Self::SemiCasual,
        Self::SemiFormal,
        Self::Formal,
    ];

    pub const fn control_value(self) -> &'static str {
        match self {
            Self::Casual => "casual",
            Self::SemiCasual => "semi-casual",
            Self::SemiFormal => "semi-formal",
            Self::Formal => "formal",
        }
    }

    pub const fn label(self) -> &'static str {
        match self {
            Self::Casual => "Casual",
            Self::SemiCasual => "Semi-casual",
            Self::SemiFormal => "Semi-formal",
            Self::Formal => "Formal",
        }
    }
}

/// Structure control for Superwhisper's S1-mini normalizer.
#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum S1Structure {
    #[default]
    Prose,
    Lists,
}

impl S1Structure {
    pub const ALL: [Self; 2] = [Self::Prose, Self::Lists];

    pub const fn control_value(self) -> &'static str {
        match self {
            Self::Prose => "prose",
            Self::Lists => "lists",
        }
    }

    pub const fn label(self) -> &'static str {
        match self {
            Self::Prose => "Prose",
            Self::Lists => "Lists",
        }
    }
}

/// Context control for Superwhisper's S1-mini normalizer.
#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum S1Context {
    #[default]
    General,
    Email,
}

impl S1Context {
    pub const ALL: [Self; 2] = [Self::General, Self::Email];

    pub const fn control_value(self) -> &'static str {
        match self {
            Self::General => "general",
            Self::Email => "email",
        }
    }

    pub const fn label(self) -> &'static str {
        match self {
            Self::General => "General",
            Self::Email => "Email",
        }
    }
}

/// Settings for OpenAI-compatible and S1-mini remote cleanup endpoints on one
/// dictation mode.
#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(default)]
pub struct RemoteCleanupSettings {
    /// Base URL for OpenAI-compatible chat completions (e.g. `http://localhost:8093/v1`).
    pub base_url: Option<String>,
    /// Model identifier; for `s1_mini`, defaults to `"s1-mini"` when unset.
    pub model: Option<String>,
    /// Optional bearer token. Never logged.
    pub api_key: Option<String>,
    /// Optional path to a file containing the bearer token (trimmed).
    pub api_key_file: Option<PathBuf>,
    pub s1_styling: S1Styling,
    pub s1_structure: S1Structure,
    pub s1_context: S1Context,
}

impl RemoteCleanupSettings {
    /// Resolves the optional bearer token from `api_key`, falling back to
    /// `api_key_file`. Never logs token contents.
    pub fn bearer_token(&self) -> Option<String> {
        resolve_bearer_token(self.api_key.as_deref(), self.api_key_file.as_deref())
    }
}

/// Resolves a bearer token from an inline value or a trimmed file on disk.
pub(crate) fn resolve_bearer_token(
    inline: Option<&str>,
    file: Option<&std::path::Path>,
) -> Option<String> {
    if let Some(token) = inline.map(str::trim).filter(|token| !token.is_empty()) {
        return Some(token.to_owned());
    }
    let path = file?;
    match std::fs::read_to_string(path) {
        Ok(contents) => {
            let trimmed = contents.trim();
            (!trimmed.is_empty()).then(|| trimmed.to_owned())
        }
        Err(error) => {
            tracing::warn!(%error, path = %path.display(), "could not read bearer token file");
            None
        }
    }
}

/// Current runtime remote transcription settings.
pub fn remote_transcription() -> RemoteTranscriptionSettings {
    REMOTE_TRANSCRIPTION
        .get_or_init(Default::default)
        .read()
        .unwrap_or_else(|error| error.into_inner())
        .clone()
}

/// Publishes saved remote transcription settings into runtime state.
pub(crate) fn apply_remote_transcription(settings: &RemoteTranscriptionSettings) {
    *REMOTE_TRANSCRIPTION
        .get_or_init(Default::default)
        .write()
        .unwrap_or_else(|error| error.into_inner()) = settings.clone();
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_keep_remote_stt_off_and_s1_defaults_exact() {
        let stt = RemoteTranscriptionSettings::default();
        assert!(!stt.enabled);
        assert_eq!(stt.mode, RemoteTranscriptionMode::Stream);
        assert!(stt.send_vocabulary);
        assert!(!stt.stream_active());
        assert!(!stt.openai_active());

        let cleanup = RemoteCleanupSettings::default();
        assert_eq!(cleanup.s1_styling, S1Styling::SemiFormal);
        assert_eq!(cleanup.s1_styling.control_value(), "semi-formal");
        assert_eq!(cleanup.s1_structure, S1Structure::Prose);
        assert_eq!(cleanup.s1_structure.control_value(), "prose");
        assert_eq!(cleanup.s1_context, S1Context::General);
        assert_eq!(cleanup.s1_context.control_value(), "general");
    }

    #[test]
    fn bearer_token_prefers_inline_and_falls_back_to_trimmed_file() {
        let dir = std::env::temp_dir().join(format!("hex-remote-token-{}", std::process::id()));
        let _ = std::fs::create_dir_all(&dir);
        let path = dir.join("token");
        std::fs::write(&path, "  file-secret\n").unwrap();

        assert_eq!(
            resolve_bearer_token(Some("  inline-secret "), Some(&path)).as_deref(),
            Some("inline-secret")
        );
        assert_eq!(
            resolve_bearer_token(Some("   "), Some(&path)).as_deref(),
            Some("file-secret")
        );
        assert_eq!(
            resolve_bearer_token(None, Some(&path)).as_deref(),
            Some("file-secret")
        );

        let _ = std::fs::remove_dir_all(&dir);
    }
}
