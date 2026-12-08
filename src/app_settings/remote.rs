//! Settings for remote speech-to-text (streaming WebSocket and batch
//! OpenAI-compatible HTTP) and remote chat cleanup (OpenAI-compatible and
//! Superwhisper S1-mini).

use std::fmt;
use std::fs::File;
use std::io::Read;
use std::net::IpAddr;
use std::path::{Path, PathBuf};
use std::sync::{OnceLock, RwLock};

use serde::{Deserialize, Serialize};
use url::Url;

static REMOTE_TRANSCRIPTION: OnceLock<RwLock<RemoteTranscriptionSettings>> = OnceLock::new();

/// Maximum size allowed for a bearer token file on disk.
pub(crate) const MAX_TOKEN_FILE_BYTES: u64 = 4096;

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
#[derive(Clone, Deserialize, Eq, PartialEq, Serialize)]
#[serde(default)]
pub struct RemoteTranscriptionSettings {
    pub enabled: bool,
    pub mode: RemoteTranscriptionMode,
    /// WebSocket URL for `stream` mode (e.g. `ws://100.101.102.103:8096/v1/stream`).
    pub stream_url: Option<String>,
    /// OpenAI-compatible API base URL for `openai` mode (e.g. `http://100.101.102.103:8094/v1`).
    pub base_url: Option<String>,
    /// Model name sent as multipart `model` in `openai` mode.
    pub model: Option<String>,
    /// Optional inline bearer token. Write-only in UI/CLI; redacted from Debug; prefer `api_key_file`.
    pub api_key: Option<String>,
    /// Optional path to a small regular file containing the bearer token (trimmed).
    pub api_key_file: Option<PathBuf>,
    /// Explicitly allow plaintext `ws://` / `http://` endpoints restricted to
    /// loopback or Tailscale (`100.64.0.0/10`, `fd7a:115c:a1e0::/48`); off by default.
    pub allow_plaintext: bool,
    /// Send Hex's vocabulary terms (opening config in `stream` mode; `vocabulary`
    /// and `prompt` form fields in `openai` mode).
    pub send_vocabulary: bool,
}

impl fmt::Debug for RemoteTranscriptionSettings {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RemoteTranscriptionSettings")
            .field("enabled", &self.enabled)
            .field("mode", &self.mode)
            .field("stream_url", &self.stream_url)
            .field("base_url", &self.base_url)
            .field("model", &self.model)
            .field(
                "api_key",
                &self
                    .api_key
                    .as_deref()
                    .filter(|value| !value.is_empty())
                    .map(|_| "<redacted>"),
            )
            .field("api_key_file", &self.api_key_file)
            .field("allow_plaintext", &self.allow_plaintext)
            .field("send_vocabulary", &self.send_vocabulary)
            .finish()
    }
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
            allow_plaintext: false,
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

    /// Resolves and validates the optional bearer token from `api_key` or
    /// `api_key_file`. Fails closed if a configured token or file is invalid or
    /// unreadable. Never logs token contents.
    pub fn resolve_bearer_token(&self) -> Result<Option<String>, String> {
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
#[derive(Clone, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(default)]
pub struct RemoteCleanupSettings {
    /// Base URL for OpenAI-compatible chat completions (e.g. `http://100.101.102.103:8093/v1`).
    pub base_url: Option<String>,
    /// Model identifier; for `s1_mini`, defaults to `"s1-mini"` when unset.
    pub model: Option<String>,
    /// Optional inline bearer token. Write-only in UI/CLI; redacted from Debug; prefer `api_key_file`.
    pub api_key: Option<String>,
    /// Optional path to a small regular file containing the bearer token (trimmed).
    pub api_key_file: Option<PathBuf>,
    /// Explicitly allow plaintext `http://` endpoints restricted to loopback or
    /// Tailscale (`100.64.0.0/10`, `fd7a:115c:a1e0::/48`); off by default.
    pub allow_plaintext: bool,
    pub s1_styling: S1Styling,
    pub s1_structure: S1Structure,
    pub s1_context: S1Context,
}

impl fmt::Debug for RemoteCleanupSettings {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RemoteCleanupSettings")
            .field("base_url", &self.base_url)
            .field("model", &self.model)
            .field(
                "api_key",
                &self
                    .api_key
                    .as_deref()
                    .filter(|value| !value.is_empty())
                    .map(|_| "<redacted>"),
            )
            .field("api_key_file", &self.api_key_file)
            .field("allow_plaintext", &self.allow_plaintext)
            .field("s1_styling", &self.s1_styling)
            .field("s1_structure", &self.s1_structure)
            .field("s1_context", &self.s1_context)
            .finish()
    }
}

impl RemoteCleanupSettings {
    /// Resolves and validates the optional bearer token from `api_key` or
    /// `api_key_file`. Fails closed if a configured token or file is invalid or
    /// unreadable. Never logs token contents.
    pub fn resolve_bearer_token(&self) -> Result<Option<String>, String> {
        resolve_bearer_token(self.api_key.as_deref(), self.api_key_file.as_deref())
    }
}

/// Validates a bearer token for safe use in an HTTP `Authorization: Bearer` header.
/// Allows only non-empty visible ASCII (`0x21..=0x7E`), rejecting CR/LF/CTL/whitespace.
pub(crate) fn validate_bearer_token(token: &str) -> Result<&str, String> {
    if token.is_empty() {
        return Err("bearer token is empty".into());
    }
    if !token.bytes().all(|byte| (0x21..=0x7E).contains(&byte)) {
        return Err("bearer token contains invalid header characters".into());
    }
    Ok(token)
}

/// Resolves and validates a bearer token from an inline value or a small regular
/// file on disk. Fails closed whenever a configured token or file cannot be read
/// or contains invalid header bytes.
pub(crate) fn resolve_bearer_token(
    inline: Option<&str>,
    file: Option<&Path>,
) -> Result<Option<String>, String> {
    if let Some(raw) = inline {
        let trimmed = raw.trim();
        if !trimmed.is_empty() {
            return Ok(Some(validate_bearer_token(trimmed)?.to_owned()));
        }
    }
    let Some(path) = file else {
        return Ok(None);
    };
    let meta = std::fs::metadata(path)
        .map_err(|_| "bearer token file could not be inspected".to_owned())?;
    if !meta.is_file() {
        return Err("bearer token path is not a regular file".into());
    }
    if meta.len() > MAX_TOKEN_FILE_BYTES {
        return Err(format!(
            "bearer token file exceeds {MAX_TOKEN_FILE_BYTES} bytes"
        ));
    }
    let handle =
        File::open(path).map_err(|_| "bearer token file could not be opened".to_owned())?;
    let mut bytes = Vec::with_capacity((meta.len() as usize).min(MAX_TOKEN_FILE_BYTES as usize));
    handle
        .take(MAX_TOKEN_FILE_BYTES + 1)
        .read_to_end(&mut bytes)
        .map_err(|_| "bearer token file could not be read".to_owned())?;
    if bytes.len() as u64 > MAX_TOKEN_FILE_BYTES {
        return Err(format!(
            "bearer token file exceeds {MAX_TOKEN_FILE_BYTES} bytes"
        ));
    }
    let contents =
        String::from_utf8(bytes).map_err(|_| "bearer token file is not valid UTF-8".to_owned())?;
    let trimmed = contents.trim();
    if trimmed.is_empty() {
        return Err("bearer token file is empty".into());
    }
    Ok(Some(validate_bearer_token(trimmed)?.to_owned()))
}

/// Whether `ip` is permitted for plaintext (`ws://` or `http://`) remote endpoints:
/// loopback (`127.0.0.0/8`, `::1`) or Tailscale (`100.64.0.0/10`, `fd7a:115c:a1e0::/48`).
pub(crate) fn is_plaintext_allowed_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => {
            v4.is_loopback() || (v4.octets()[0] == 100 && (v4.octets()[1] & 0xC0) == 64)
        }
        IpAddr::V6(v6) => {
            if v6.is_loopback() {
                return true;
            }
            let seg = v6.segments();
            if seg[0] == 0xfd7a && seg[1] == 0x115c && seg[2] == 0xa1e0 {
                return true;
            }
            v6.to_ipv4_mapped()
                .is_some_and(|v4| is_plaintext_allowed_ip(IpAddr::V4(v4)))
        }
    }
}

/// Validates a remote HTTP endpoint URL against the plaintext policy.
pub(crate) fn validate_remote_http_url(
    raw_url: &str,
    allow_plaintext: bool,
) -> Result<Url, String> {
    let trimmed = raw_url.trim();
    if trimmed.contains('\r') || trimmed.contains('\n') {
        return Err("remote URL contains invalid header characters".into());
    }
    let url = Url::parse(trimmed).map_err(|_| "invalid remote endpoint URL".to_owned())?;
    if url.host_str().is_none() {
        return Err("remote endpoint URL is missing a host".into());
    }
    match url.scheme() {
        "https" => Ok(url),
        "http" => {
            if !allow_plaintext {
                return Err(
                    "plaintext http:// requires allow_plaintext=true (Tailscale or loopback only)"
                        .into(),
                );
            }
            Ok(url)
        }
        _ => Err("unsupported remote endpoint URL scheme".into()),
    }
}

/// Validates a remote WebSocket URL against the plaintext policy.
pub(crate) fn validate_ws_url(raw_url: &str, allow_plaintext: bool) -> Result<Url, String> {
    let trimmed = raw_url.trim();
    if trimmed.contains('\r') || trimmed.contains('\n') {
        return Err("WebSocket URL contains invalid header characters".into());
    }
    let url = Url::parse(trimmed).map_err(|_| "invalid WebSocket URL".to_owned())?;
    if url.host_str().is_none() {
        return Err("WebSocket URL is missing a host".into());
    }
    match url.scheme() {
        "ws" => {
            if !allow_plaintext {
                return Err(
                    "plaintext ws:// requires allow_plaintext=true (Tailscale or loopback only)"
                        .into(),
                );
            }
            Ok(url)
        }
        "wss" => Err("wss:// is not supported yet; use ws:// over Tailscale or localhost".into()),
        _ => Err("unsupported WebSocket scheme".into()),
    }
}

/// DNS resolver for remote HTTP endpoints: allows `https://` to any resolved
/// address, and allows `http://` ONLY when `allow_plaintext` is true AND every
/// resolved address is loopback or Tailscale (`100.64.0.0/10`, `fd7a:115c:a1e0::/48`).
#[derive(Debug)]
pub(crate) struct RemoteHttpResolver {
    pub(crate) allow_plaintext: bool,
}

impl ureq::unversioned::resolver::Resolver for RemoteHttpResolver {
    fn resolve(
        &self,
        uri: &ureq::http::Uri,
        config: &ureq::config::Config,
        timeout: ureq::unversioned::transport::NextTimeout,
    ) -> Result<ureq::unversioned::resolver::ResolvedSocketAddrs, ureq::Error> {
        // ureq resolves the HTTP CONNECT proxy URI through the agent's resolver;
        // enforce the endpoint plaintext policy against target endpoints only.
        let is_connect_proxy = config.proxy().is_some_and(|proxy| {
            matches!(
                proxy.protocol(),
                ureq::ProxyProtocol::Http | ureq::ProxyProtocol::Https
            ) && proxy.uri() == uri
        });
        if is_connect_proxy {
            return ureq::unversioned::resolver::DefaultResolver::default()
                .resolve(uri, config, timeout);
        }
        let is_http = uri
            .scheme_str()
            .is_some_and(|scheme| scheme.eq_ignore_ascii_case("http"));
        if is_http && !self.allow_plaintext {
            return Err(ureq::Error::Io(std::io::Error::new(
                std::io::ErrorKind::PermissionDenied,
                "plaintext http:// requires allow_plaintext=true",
            )));
        }
        let resolved = ureq::unversioned::resolver::DefaultResolver::default()
            .resolve(uri, config, timeout)?;
        if is_http
            && !resolved
                .iter()
                .all(|addr| is_plaintext_allowed_ip(addr.ip()))
        {
            return Err(ureq::Error::Io(std::io::Error::new(
                std::io::ErrorKind::PermissionDenied,
                "plaintext http:// is only allowed to Tailscale (100.64.0.0/10) or loopback",
            )));
        }
        Ok(resolved)
    }
}

/// Builds a `ureq::Agent` for remote HTTP endpoints through `crate::net`,
/// enforcing the plaintext Tailscale/loopback resolver policy on every target
/// connect and redirect without blocking HTTP CONNECT proxies.
pub(crate) fn remote_http_agent(
    url: &str,
    allow_plaintext: bool,
    configure: impl FnOnce(crate::net::Config) -> crate::net::Config,
) -> ureq::Agent {
    let is_https = Url::parse(url)
        .ok()
        .is_some_and(|parsed| parsed.scheme().eq_ignore_ascii_case("https"));
    crate::net::agent_with_resolver(
        if is_https { Some(url) } else { None },
        RemoteHttpResolver { allow_plaintext },
        move |config| configure(config).https_only(is_https || !allow_plaintext),
    )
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
    use std::net::{Ipv4Addr, Ipv6Addr};

    use super::*;

    #[test]
    fn defaults_keep_remote_stt_off_and_s1_defaults_exact() {
        let stt = RemoteTranscriptionSettings::default();
        assert!(!stt.enabled);
        assert!(!stt.allow_plaintext);
        assert_eq!(stt.mode, RemoteTranscriptionMode::Stream);
        assert!(stt.send_vocabulary);
        assert!(!stt.stream_active());
        assert!(!stt.openai_active());

        let cleanup = RemoteCleanupSettings::default();
        assert!(!cleanup.allow_plaintext);
        assert_eq!(cleanup.s1_styling, S1Styling::SemiFormal);
        assert_eq!(cleanup.s1_styling.control_value(), "semi-formal");
        assert_eq!(cleanup.s1_structure, S1Structure::Prose);
        assert_eq!(cleanup.s1_structure.control_value(), "prose");
        assert_eq!(cleanup.s1_context, S1Context::General);
        assert_eq!(cleanup.s1_context.control_value(), "general");
    }

    #[test]
    fn debug_redacts_inline_api_keys() {
        let stt = RemoteTranscriptionSettings {
            api_key: Some("super-secret-stt-key".into()),
            ..Default::default()
        };
        let stt_dbg = format!("{stt:?}");
        assert!(
            !stt_dbg.contains("super-secret-stt-key"),
            "leaked: {stt_dbg}"
        );
        assert!(stt_dbg.contains("<redacted>"));

        let cleanup = RemoteCleanupSettings {
            api_key: Some("super-secret-cleanup-key".into()),
            ..Default::default()
        };
        let cleanup_dbg = format!("{cleanup:?}");
        assert!(
            !cleanup_dbg.contains("super-secret-cleanup-key"),
            "leaked: {cleanup_dbg}"
        );
        assert!(cleanup_dbg.contains("<redacted>"));
    }

    #[test]
    fn bearer_token_prefers_inline_and_falls_back_to_trimmed_file() {
        let dir = std::env::temp_dir().join(format!("hex-remote-token-{}", std::process::id()));
        let _ = std::fs::create_dir_all(&dir);
        let path = dir.join("token");
        std::fs::write(&path, "  file-secret\n").unwrap();

        assert_eq!(
            resolve_bearer_token(Some("  inline-secret "), Some(&path))
                .unwrap()
                .as_deref(),
            Some("inline-secret")
        );
        assert_eq!(
            resolve_bearer_token(Some("   "), Some(&path))
                .unwrap()
                .as_deref(),
            Some("file-secret")
        );
        assert_eq!(
            resolve_bearer_token(None, Some(&path)).unwrap().as_deref(),
            Some("file-secret")
        );
        assert_eq!(resolve_bearer_token(None, None).unwrap(), None);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn bearer_token_fails_closed_on_missing_oversized_nonregular_or_header_injection() {
        let dir = std::env::temp_dir().join(format!("hex-remote-token-err-{}", std::process::id()));
        let _ = std::fs::create_dir_all(&dir);

        // Missing file fails closed
        let missing = dir.join("does-not-exist");
        assert!(resolve_bearer_token(None, Some(&missing)).is_err());

        // Directory (non-regular file) fails closed
        assert!(resolve_bearer_token(None, Some(&dir)).is_err());

        // Oversized file fails closed
        let big = dir.join("big");
        std::fs::write(&big, vec![b'a'; (MAX_TOKEN_FILE_BYTES + 1) as usize]).unwrap();
        assert!(resolve_bearer_token(None, Some(&big)).is_err());

        // Empty file fails closed
        let empty = dir.join("empty");
        std::fs::write(&empty, "  \n ").unwrap();
        assert!(resolve_bearer_token(None, Some(&empty)).is_err());

        // Header injection (CR/LF/space/control) fails closed
        assert!(resolve_bearer_token(Some("tok\r\nX-Evil: 1"), None).is_err());
        assert!(resolve_bearer_token(Some("tok\nbar"), None).is_err());
        assert!(resolve_bearer_token(Some("tok with space"), None).is_err());

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn plaintext_policy_requires_opt_in_and_scopes_to_tailscale_or_loopback() {
        assert!(validate_ws_url("ws://127.0.0.1:8096/v1/stream", false).is_err());
        assert!(validate_ws_url("ws://127.0.0.1:8096/v1/stream", true).is_ok());
        assert!(validate_remote_http_url("http://100.101.102.103:8094/v1", false).is_err());
        assert!(validate_remote_http_url("http://100.101.102.103:8094/v1", true).is_ok());
        assert!(validate_remote_http_url("https://api.example.com/v1", false).is_ok());

        // Loopback
        assert!(is_plaintext_allowed_ip(IpAddr::V4(Ipv4Addr::LOCALHOST)));
        assert!(is_plaintext_allowed_ip(IpAddr::V6(Ipv6Addr::LOCALHOST)));
        // Tailscale 100.64.0.0/10
        assert!(is_plaintext_allowed_ip(IpAddr::V4(Ipv4Addr::new(
            100, 64, 0, 1
        ))));
        assert!(is_plaintext_allowed_ip(IpAddr::V4(Ipv4Addr::new(
            100, 91, 226, 87
        ))));
        assert!(is_plaintext_allowed_ip(IpAddr::V4(Ipv4Addr::new(
            100, 127, 255, 254
        ))));
        // Tailscale IPv6 ULA
        assert!(is_plaintext_allowed_ip(IpAddr::V6(
            "fd7a:115c:a1e0::1".parse().unwrap()
        )));
        // Rejected: public, RFC1918 LAN, adjacent 100.x ranges
        assert!(!is_plaintext_allowed_ip(IpAddr::V4(Ipv4Addr::new(
            100, 63, 255, 255
        ))));
        assert!(!is_plaintext_allowed_ip(IpAddr::V4(Ipv4Addr::new(
            100, 128, 0, 1
        ))));
        assert!(!is_plaintext_allowed_ip(IpAddr::V4(Ipv4Addr::new(
            192, 168, 1, 10
        ))));
        assert!(!is_plaintext_allowed_ip(IpAddr::V4(Ipv4Addr::new(
            10, 0, 0, 5
        ))));
        assert!(!is_plaintext_allowed_ip(IpAddr::V4(Ipv4Addr::new(
            8, 8, 8, 8
        ))));
    }

    #[test]
    fn resolver_allows_http_connect_proxy_while_enforcing_target_plaintext_policy() {
        use std::io::{Read, Write};
        use std::net::TcpListener;
        use std::thread;
        use ureq::unversioned::resolver::Resolver as _;

        let proxy = ureq::Proxy::new("http://192.168.1.10:8080").unwrap();
        let config = ureq::Agent::config_builder().proxy(Some(proxy)).build();
        let proxy_uri = config.proxy().unwrap().uri();
        let timeout = ureq::unversioned::transport::NextTimeout {
            after: ureq::unversioned::transport::time::Duration::NotHappening,
            reason: ureq::Timeout::Resolve,
        };

        // 1. Direct resolver check: HTTP CONNECT proxy URI bypasses endpoint
        //    plaintext policy (even with allow_plaintext=false and RFC1918 IP),
        //    while target http:// endpoints remain governed by the policy.
        let strict = RemoteHttpResolver {
            allow_plaintext: false,
        };
        let proxy_addrs = strict.resolve(proxy_uri, &config, timeout).unwrap();
        assert!(
            proxy_addrs
                .iter()
                .any(|addr| addr.ip() == IpAddr::V4(Ipv4Addr::new(192, 168, 1, 10)))
        );
        let loopback_target: ureq::http::Uri = "http://127.0.0.1:8094/v1".parse().unwrap();
        assert!(strict.resolve(&loopback_target, &config, timeout).is_err());

        let plaintext = RemoteHttpResolver {
            allow_plaintext: true,
        };
        let proxy_addrs = plaintext.resolve(proxy_uri, &config, timeout).unwrap();
        assert!(!proxy_addrs.is_empty());
        let lan_target: ureq::http::Uri = "http://192.168.1.10:8094/v1".parse().unwrap();
        assert!(plaintext.resolve(&lan_target, &config, timeout).is_err());
        let tailscale_target: ureq::http::Uri = "http://100.101.102.103:8094/v1".parse().unwrap();
        assert!(
            plaintext
                .resolve(&tailscale_target, &config, timeout)
                .is_ok()
        );

        // 2. End-to-end ureq Agent check: HTTPS target through an http:// CONNECT
        //    proxy reaches the proxy with CONNECT instead of failing plaintext policy.
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = thread::spawn(move || {
            let (mut sock, _) = listener.accept().unwrap();
            let mut buf = [0u8; 1024];
            let n = sock.read(&mut buf).unwrap();
            let req = String::from_utf8_lossy(&buf[..n]).into_owned();
            let _ = sock.write_all(b"HTTP/1.1 502 Bad Gateway\r\nContent-Length: 0\r\n\r\n");
            req
        });
        let agent_config = ureq::Agent::config_builder()
            .proxy(Some(
                ureq::Proxy::new(&format!("http://127.0.0.1:{port}")).unwrap(),
            ))
            .https_only(true)
            .build();
        let agent = ureq::Agent::with_parts(
            agent_config,
            ureq::unversioned::transport::DefaultConnector::new(),
            RemoteHttpResolver {
                allow_plaintext: false,
            },
        );
        let err = agent.get("https://api.example.com/v1").call().unwrap_err();
        assert!(
            matches!(err, ureq::Error::ConnectProxyFailed(_)),
            "expected proxy CONNECT to run instead of resolver rejection, got: {err:?}"
        );
        let received = server.join().unwrap();
        assert!(
            received.starts_with("CONNECT api.example.com:443 HTTP/1.1"),
            "unexpected proxy request: {received:?}"
        );

        // Plaintext target endpoint is still blocked even when a proxy is configured.
        let http_err = agent.get("http://api.example.com/v1").call().unwrap_err();
        assert!(
            matches!(http_err, ureq::Error::RequireHttpsOnly(_)),
            "expected plaintext target rejection, got: {http_err:?}"
        );
    }
}
