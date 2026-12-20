//! Settings UI for remote speech-to-text (General pane) and remote cleanup
//! (Output pane and Modes pane), built with `rune-kit` components and
//! `rune-theme-opencode` tokens.

use std::path::PathBuf;

use rune::{El, TextEdit, col, row, text};
use rune_kit::{TextArea, TextInput};

use super::controls::{
    CardRow, Choice, DESCRIPTION, METRICS, Paint, quiet_button, section, select_sized, setting_row,
    toggle_row,
};
use super::settings::toggle_menu;
use super::{Menu, Ui};
use crate::app_settings::{
    AppSettings, PostProcessingProvider, RemoteCleanupSettings, RemoteTranscriptionMode,
    RemoteTranscriptionSettings, S1Context, S1Structure, S1Styling,
};
use crate::desktop::i18n::tr;

const FIELD_WIDTH: f32 = 260.0;
const SELECT_WIDTH: f32 = 210.0;

#[derive(Default)]
pub(super) struct RemoteEditor {
    base_stt: RemoteTranscriptionSettings,
    base_cleanup: RemoteCleanupSettings,
    base_prompt: String,
    base_deadline: String,
    stt_stream_url: TextEdit,
    stt_base_url: TextEdit,
    stt_model: TextEdit,
    stt_api_key: TextEdit,
    stt_api_key_file: TextEdit,
    cleanup_base_url: TextEdit,
    cleanup_model: TextEdit,
    cleanup_api_key: TextEdit,
    cleanup_api_key_file: TextEdit,
    cleanup_prompt: TextEdit,
    cleanup_deadline: TextEdit,
}

impl RemoteEditor {
    pub(super) fn new(settings: &AppSettings) -> Self {
        let mut editor = Self::default();
        editor.load_from(settings);
        editor
    }

    fn load_from(&mut self, settings: &AppSettings) {
        let stt = &settings.remote_transcription;
        let pp = &settings.dictation_processing.default_mode.post_processing;
        self.base_stt = stt.clone();
        self.base_cleanup = pp.remote.clone();
        self.base_prompt = pp.prompt.clone();
        self.base_deadline = pp.deadline_seconds.to_string();

        self.stt_stream_url = TextEdit::new(opt_str(&stt.stream_url));
        self.stt_base_url = TextEdit::new(opt_str(&stt.base_url));
        self.stt_model = TextEdit::new(opt_str(&stt.model));
        // Inline API keys are write-only in the UI and never prefilled.
        self.stt_api_key = TextEdit::new(String::new());
        self.stt_api_key_file = TextEdit::new(opt_path(&stt.api_key_file));

        self.cleanup_base_url = TextEdit::new(opt_str(&pp.remote.base_url));
        self.cleanup_model = TextEdit::new(opt_str(&pp.remote.model));
        self.cleanup_api_key = TextEdit::new(String::new());
        self.cleanup_api_key_file = TextEdit::new(opt_path(&pp.remote.api_key_file));
        self.cleanup_prompt = TextEdit::new(pp.prompt.clone());
        self.cleanup_deadline = TextEdit::new(pp.deadline_seconds.to_string());
    }

    /// Applies edited remote text fields onto `settings`. Only fields whose
    /// draft differs from the last committed/adopted base overwrite `settings`,
    /// avoiding fights with `ModesPane` over shared Global fields.
    pub(super) fn project(&self, settings: &mut AppSettings) {
        let stt = &mut settings.remote_transcription;
        if self.stt_stream_url.text != opt_str(&self.base_stt.stream_url) {
            stt.stream_url = trimmed_opt(&self.stt_stream_url.text);
        }
        if self.stt_base_url.text != opt_str(&self.base_stt.base_url) {
            stt.base_url = trimmed_opt(&self.stt_base_url.text);
        }
        if self.stt_model.text != opt_str(&self.base_stt.model) {
            stt.model = trimmed_opt(&self.stt_model.text);
        }
        if let Some(replacement) = trimmed_opt(&self.stt_api_key.text) {
            stt.api_key = Some(replacement);
        }
        if self.stt_api_key_file.text != opt_path(&self.base_stt.api_key_file) {
            stt.api_key_file = trimmed_path(&self.stt_api_key_file.text);
        }

        let pp = &mut settings.dictation_processing.default_mode.post_processing;
        if self.cleanup_base_url.text != opt_str(&self.base_cleanup.base_url) {
            pp.remote.base_url = trimmed_opt(&self.cleanup_base_url.text);
        }
        if self.cleanup_model.text != opt_str(&self.base_cleanup.model) {
            pp.remote.model = trimmed_opt(&self.cleanup_model.text);
        }
        if let Some(replacement) = trimmed_opt(&self.cleanup_api_key.text) {
            pp.remote.api_key = Some(replacement);
        }
        if self.cleanup_api_key_file.text != opt_path(&self.base_cleanup.api_key_file) {
            pp.remote.api_key_file = trimmed_path(&self.cleanup_api_key_file.text);
        }
        if self.cleanup_prompt.text != self.base_prompt {
            pp.prompt = self.cleanup_prompt.text.trim().to_owned();
        }
        if self.cleanup_deadline.text != self.base_deadline
            && let Ok(secs) = self.cleanup_deadline.text.trim().parse::<u64>()
        {
            pp.deadline_seconds = secs.clamp(1, 300);
        }
    }

    pub(super) fn dirty(&self, settings: &AppSettings) -> bool {
        let mut candidate = settings.clone();
        self.project(&mut candidate);
        candidate.remote_transcription != settings.remote_transcription
            || candidate.dictation_processing.default_mode.post_processing
                != settings.dictation_processing.default_mode.post_processing
    }

    pub(super) fn committed(&mut self, settings: &AppSettings) {
        self.adopt(settings, false);
    }

    pub(super) fn adopt(&mut self, settings: &AppSettings, keep_drafts: bool) {
        let stt = &settings.remote_transcription;
        let pp = &settings.dictation_processing.default_mode.post_processing;
        rebase_field(
            &mut self.stt_stream_url,
            &opt_str(&self.base_stt.stream_url),
            &opt_str(&stt.stream_url),
            keep_drafts,
        );
        rebase_field(
            &mut self.stt_base_url,
            &opt_str(&self.base_stt.base_url),
            &opt_str(&stt.base_url),
            keep_drafts,
        );
        rebase_field(
            &mut self.stt_model,
            &opt_str(&self.base_stt.model),
            &opt_str(&stt.model),
            keep_drafts,
        );
        if !keep_drafts && !self.stt_api_key.text.is_empty() {
            self.stt_api_key = TextEdit::new(String::new());
        }
        rebase_field(
            &mut self.stt_api_key_file,
            &opt_path(&self.base_stt.api_key_file),
            &opt_path(&stt.api_key_file),
            keep_drafts,
        );
        rebase_field(
            &mut self.cleanup_base_url,
            &opt_str(&self.base_cleanup.base_url),
            &opt_str(&pp.remote.base_url),
            keep_drafts,
        );
        rebase_field(
            &mut self.cleanup_model,
            &opt_str(&self.base_cleanup.model),
            &opt_str(&pp.remote.model),
            keep_drafts,
        );
        if !keep_drafts && !self.cleanup_api_key.text.is_empty() {
            self.cleanup_api_key = TextEdit::new(String::new());
        }
        rebase_field(
            &mut self.cleanup_api_key_file,
            &opt_path(&self.base_cleanup.api_key_file),
            &opt_path(&pp.remote.api_key_file),
            keep_drafts,
        );
        rebase_field(
            &mut self.cleanup_prompt,
            &self.base_prompt,
            &pp.prompt,
            keep_drafts,
        );
        let next_deadline = pp.deadline_seconds.to_string();
        rebase_field(
            &mut self.cleanup_deadline,
            &self.base_deadline,
            &next_deadline,
            keep_drafts,
        );
        self.base_stt = stt.clone();
        self.base_cleanup = pp.remote.clone();
        self.base_prompt = pp.prompt.clone();
        self.base_deadline = next_deadline;
    }
}

fn rebase_field(field: &mut TextEdit, before: &str, after: &str, keep_drafts: bool) {
    if (!keep_drafts || field.text == before) && field.text != after {
        *field = TextEdit::new(after.to_owned());
    }
}

fn opt_str(value: &Option<String>) -> String {
    value.clone().unwrap_or_default()
}

fn opt_path(value: &Option<PathBuf>) -> String {
    value
        .as_ref()
        .map(|path| path.to_string_lossy().into_owned())
        .unwrap_or_default()
}

fn trimmed_opt(value: &str) -> Option<String> {
    let trimmed = value.trim();
    (!trimmed.is_empty()).then(|| trimmed.to_owned())
}

#[allow(clippy::too_many_arguments)]
fn secret_input_control(
    p: Paint,
    edit: &TextEdit,
    has_saved: bool,
    input_key: &'static str,
    input_label: &str,
    on_edit: fn(&mut Ui) -> &mut TextEdit,
    clear_key: &'static str,
    clear_label: &str,
    on_clear: fn(&mut Ui),
) -> El {
    let placeholder = if has_saved {
        tr("Configured (type to replace)")
    } else {
        tr("Optional")
    };
    let field = TextInput::new(edit)
        .label(input_label)
        .placeholder(placeholder)
        .width(Some(if has_saved {
            FIELD_WIDTH - 64.0
        } else {
            FIELD_WIDTH
        }))
        .on_edit(on_edit)
        .build(p.k)
        .key(input_key);
    if has_saved {
        row().gap(6.0).center().child(field).child(quiet_button(
            p,
            clear_key,
            tr("Clear"),
            clear_label,
            on_clear,
        ))
    } else {
        field
    }
}

fn trimmed_path(value: &str) -> Option<PathBuf> {
    let trimmed = value.trim();
    if trimmed.is_empty() {
        return None;
    }
    let path = match trimmed.strip_prefix("~/") {
        Some(rest) => {
            crate::app_paths::home_dir().map_or_else(|| PathBuf::from(trimmed), |h| h.join(rest))
        }
        None => PathBuf::from(trimmed),
    };
    Some(path)
}

/// General pane section: optional remote speech-to-text endpoint with local
/// fallback. Default off so local models stay the default.
pub(super) fn stt_section(ui: &Ui, p: Paint, layer: &mut Vec<El>) -> El {
    let stt = &ui.settings.remote_transcription;
    let enabled = stt.enabled;
    let mut rows: Vec<CardRow> = vec![
        toggle_row(
            p,
            "remote-stt-enabled",
            tr("Use remote speech-to-text"),
            tr("Send dictation audio to your own server, falling back to local models when unreachable"),
            enabled,
            |ui: &mut Ui| {
                let next = !ui.settings.remote_transcription.enabled;
                ui.update(|settings| settings.remote_transcription.enabled = next);
            },
        )
        .into(),
    ];
    if enabled {
        let mode = stt.mode;
        let choices = RemoteTranscriptionMode::ALL
            .into_iter()
            .map(|candidate| Choice {
                label: tr(candidate.label()).to_owned(),
                detail: None,
                selected: candidate == mode,
                choose: Box::new(move |ui| {
                    ui.open = None;
                    ui.update(|settings| settings.remote_transcription.mode = candidate);
                }),
            })
            .collect();
        rows.push(
            setting_row(
                p,
                "remote-stt-mode-row",
                tr("Transport"),
                Some(tr("WebSocket streams live words and final text; HTTP sends one request at key release")),
                select_sized(
                    p,
                    "remote-stt-mode",
                    tr("Remote transcription transport"),
                    tr(mode.label()),
                    None,
                    ui.open == Some(Menu::Pick("remote-stt-mode")),
                    choices,
                    Vec::new(),
                    |ui| toggle_menu(ui, Menu::Pick("remote-stt-mode")),
                    layer,
                    SELECT_WIDTH,
                ),
            )
            .into(),
        );
        match mode {
            RemoteTranscriptionMode::Stream => {
                rows.push(
                    setting_row(
                        p,
                        "remote-stt-stream-url-row",
                        tr("WebSocket URL"),
                        Some(tr("16 kHz PCM16 streaming endpoint")),
                        TextInput::new(&ui.remote.stt_stream_url)
                            .label(tr("WebSocket URL"))
                            .placeholder("ws://localhost:8096")
                            .width(Some(FIELD_WIDTH))
                            .on_edit(|ui: &mut Ui| &mut ui.remote.stt_stream_url)
                            .build(p.k)
                            .key("remote-stt-stream-url"),
                    )
                    .into(),
                );
            }
            RemoteTranscriptionMode::Openai => {
                rows.push(
                    setting_row(
                        p,
                        "remote-stt-base-url-row",
                        tr("Base URL"),
                        Some(tr("OpenAI-compatible /audio/transcriptions base URL")),
                        TextInput::new(&ui.remote.stt_base_url)
                            .label(tr("Remote speech-to-text base URL"))
                            .placeholder("http://localhost:8094/v1")
                            .width(Some(FIELD_WIDTH))
                            .on_edit(|ui: &mut Ui| &mut ui.remote.stt_base_url)
                            .build(p.k)
                            .key("remote-stt-base-url"),
                    )
                    .into(),
                );
                rows.push(
                    setting_row(
                        p,
                        "remote-stt-model-row",
                        tr("Model"),
                        None,
                        TextInput::new(&ui.remote.stt_model)
                            .label(tr("Remote speech-to-text model"))
                            .placeholder("whisper-1")
                            .width(Some(FIELD_WIDTH))
                            .on_edit(|ui: &mut Ui| &mut ui.remote.stt_model)
                            .build(p.k)
                            .key("remote-stt-model"),
                    )
                    .into(),
                );
            }
        }
        rows.push(
            setting_row(
                p,
                "remote-stt-api-key-file-row",
                tr("Bearer key file"),
                Some(tr("Recommended: path to a small regular token file")),
                TextInput::new(&ui.remote.stt_api_key_file)
                    .label(tr("Remote speech-to-text bearer key file"))
                    .placeholder("~/.config/service/token")
                    .width(Some(FIELD_WIDTH))
                    .on_edit(|ui: &mut Ui| &mut ui.remote.stt_api_key_file)
                    .build(p.k)
                    .key("remote-stt-api-key-file"),
            )
            .into(),
        );
        rows.push(
            setting_row(
                p,
                "remote-stt-api-key-row",
                tr("Bearer key"),
                Some(tr(
                    "Write-only inline key (hidden once saved; prefer key file)",
                )),
                secret_input_control(
                    p,
                    &ui.remote.stt_api_key,
                    stt.api_key
                        .as_deref()
                        .is_some_and(|key| !key.trim().is_empty()),
                    "remote-stt-api-key",
                    tr("Remote speech-to-text bearer key"),
                    |ui: &mut Ui| &mut ui.remote.stt_api_key,
                    "remote-stt-api-key-clear",
                    tr("Clear remote speech-to-text bearer key"),
                    |ui: &mut Ui| {
                        ui.remote.stt_api_key = TextEdit::new(String::new());
                        ui.update(|settings| settings.remote_transcription.api_key = None);
                    },
                ),
            )
            .into(),
        );
        rows.push(
            toggle_row(
                p,
                "remote-stt-allow-plaintext",
                tr("Allow plaintext on Tailscale or localhost"),
                tr("Permit ws:// or http:// only to loopback or Tailscale (100.64.0.0/10)"),
                stt.allow_plaintext,
                |ui: &mut Ui| {
                    let next = !ui.settings.remote_transcription.allow_plaintext;
                    ui.update(|settings| settings.remote_transcription.allow_plaintext = next);
                },
            )
            .into(),
        );
        rows.push(
            toggle_row(
                p,
                "remote-stt-send-vocab",
                tr("Send vocabulary"),
                tr("Pass Hex's vocabulary terms to the remote endpoint when supported"),
                stt.send_vocabulary,
                |ui: &mut Ui| {
                    let next = !ui.settings.remote_transcription.send_vocabulary;
                    ui.update(|settings| settings.remote_transcription.send_vocabulary = next);
                },
            )
            .into(),
        );
    }
    section(p, "remote-stt", tr("Remote speech-to-text"), rows)
}

/// Output pane section: remote cleanup (S1-mini or OpenAI-compatible chat) for
/// the Global mode, reachable directly from the default Output pane.
pub(super) fn cleanup_section(ui: &Ui, p: Paint, layer: &mut Vec<El>) -> El {
    let pp = &ui
        .settings
        .dictation_processing
        .default_mode
        .post_processing;
    let enabled = pp.enabled;
    let provider = pp.provider;
    let mut rows: Vec<CardRow> = vec![
        toggle_row(
            p,
            "remote-cleanup-enabled",
            tr("Rewrite dictation"),
            tr("Run Global mode cleanup via OpenCode, an OpenAI-compatible chat endpoint, or S1-mini"),
            enabled,
            |ui: &mut Ui| {
                let next = !ui.settings.dictation_processing.default_mode.post_processing.enabled;
                ui.update(|settings| {
                    settings.dictation_processing.default_mode.post_processing.enabled = next;
                });
            },
        )
        .into(),
    ];
    if enabled {
        let provider_choices = PostProcessingProvider::ALL
            .into_iter()
            .map(|candidate| Choice {
                label: tr(candidate.label()).to_owned(),
                detail: None,
                selected: candidate == provider,
                choose: Box::new(move |ui| {
                    ui.open = None;
                    ui.update(|settings| {
                        settings
                            .dictation_processing
                            .default_mode
                            .post_processing
                            .provider = candidate;
                    });
                }),
            })
            .collect();
        rows.push(
            setting_row(
                p,
                "remote-cleanup-provider-row",
                tr("Provider"),
                None,
                select_sized(
                    p,
                    "remote-cleanup-provider",
                    tr("Cleanup provider"),
                    tr(provider.label()),
                    None,
                    ui.open == Some(Menu::Pick("remote-cleanup-provider")),
                    provider_choices,
                    Vec::new(),
                    |ui| toggle_menu(ui, Menu::Pick("remote-cleanup-provider")),
                    layer,
                    SELECT_WIDTH,
                ),
            )
            .into(),
        );
        if provider != PostProcessingProvider::Opencode {
            rows.push(
                setting_row(
                    p,
                    "remote-cleanup-base-url-row",
                    tr("Base URL"),
                    Some(tr("OpenAI-compatible /chat/completions base URL")),
                    TextInput::new(&ui.remote.cleanup_base_url)
                        .label(tr("Remote cleanup base URL"))
                        .placeholder("http://localhost:8093/v1")
                        .width(Some(FIELD_WIDTH))
                        .on_edit(|ui: &mut Ui| &mut ui.remote.cleanup_base_url)
                        .build(p.k)
                        .key("remote-cleanup-base-url"),
                )
                .into(),
            );
            rows.push(
                setting_row(
                    p,
                    "remote-cleanup-model-row",
                    tr("Model"),
                    Some(if provider == PostProcessingProvider::S1Mini {
                        tr("Defaults to s1-mini when left blank")
                    } else {
                        tr("Model name sent in chat completion requests")
                    }),
                    TextInput::new(&ui.remote.cleanup_model)
                        .label(tr("Remote cleanup model"))
                        .placeholder(if provider == PostProcessingProvider::S1Mini {
                            "s1-mini"
                        } else {
                            "gpt-4.1-mini"
                        })
                        .width(Some(FIELD_WIDTH))
                        .on_edit(|ui: &mut Ui| &mut ui.remote.cleanup_model)
                        .build(p.k)
                        .key("remote-cleanup-model"),
                )
                .into(),
            );
            rows.push(
                setting_row(
                    p,
                    "remote-cleanup-api-key-file-row",
                    tr("Bearer key file"),
                    Some(tr("Recommended: path to a small regular token file")),
                    TextInput::new(&ui.remote.cleanup_api_key_file)
                        .label(tr("Remote cleanup bearer key file"))
                        .placeholder("~/.config/service/token")
                        .width(Some(FIELD_WIDTH))
                        .on_edit(|ui: &mut Ui| &mut ui.remote.cleanup_api_key_file)
                        .build(p.k)
                        .key("remote-cleanup-api-key-file"),
                )
                .into(),
            );
            rows.push(
                setting_row(
                    p,
                    "remote-cleanup-api-key-row",
                    tr("Bearer key"),
                    Some(tr(
                        "Write-only inline key (hidden once saved; prefer key file)",
                    )),
                    secret_input_control(
                        p,
                        &ui.remote.cleanup_api_key,
                        pp.remote
                            .api_key
                            .as_deref()
                            .is_some_and(|key| !key.trim().is_empty()),
                        "remote-cleanup-api-key",
                        tr("Remote cleanup bearer key"),
                        |ui: &mut Ui| &mut ui.remote.cleanup_api_key,
                        "remote-cleanup-api-key-clear",
                        tr("Clear remote cleanup bearer key"),
                        |ui: &mut Ui| {
                            ui.remote.cleanup_api_key = TextEdit::new(String::new());
                            ui.update(|settings| {
                                settings
                                    .dictation_processing
                                    .default_mode
                                    .post_processing
                                    .remote
                                    .api_key = None;
                            });
                        },
                    ),
                )
                .into(),
            );
            rows.push(
                toggle_row(
                    p,
                    "remote-cleanup-allow-plaintext",
                    tr("Allow plaintext on Tailscale or localhost"),
                    tr("Permit http:// only to loopback or Tailscale (100.64.0.0/10)"),
                    pp.remote.allow_plaintext,
                    |ui: &mut Ui| {
                        let next = !ui
                            .settings
                            .dictation_processing
                            .default_mode
                            .post_processing
                            .remote
                            .allow_plaintext;
                        ui.update(|settings| {
                            settings
                                .dictation_processing
                                .default_mode
                                .post_processing
                                .remote
                                .allow_plaintext = next;
                        });
                    },
                )
                .into(),
            );
            if provider == PostProcessingProvider::S1Mini {
                rows.extend(s1_control_rows(
                    ui,
                    p,
                    pp.remote.s1_styling,
                    pp.remote.s1_structure,
                    pp.remote.s1_context,
                    layer,
                ));
            } else {
                rows.push(
                    col()
                        .key("remote-cleanup-prompt-row")
                        .px(METRICS.row_px)
                        .py(8.0)
                        .gap(6.0)
                        .child(
                            text(tr("Prompt"))
                                .key("title")
                                .font(p.k.ty.ui)
                                .color(p.text()),
                        )
                        .child(
                            text(tr("System instructions for the remote chat endpoint"))
                                .key("description")
                                .font(DESCRIPTION)
                                .color(p.muted()),
                        )
                        .child(
                            TextArea::new(&ui.remote.cleanup_prompt)
                                .placeholder(tr("Describe how to clean up the transcript…"))
                                .rows(3)
                                .width(None)
                                .on_edit(|ui: &mut Ui| &mut ui.remote.cleanup_prompt)
                                .build(p.k)
                                .key("remote-cleanup-prompt"),
                        )
                        .into(),
                );
            }
            rows.push(
                setting_row(
                    p,
                    "remote-cleanup-deadline-row",
                    tr("Deadline"),
                    Some(tr("Seconds before falling back locally")),
                    TextInput::new(&ui.remote.cleanup_deadline)
                        .label(tr("Remote cleanup deadline"))
                        .placeholder("30")
                        .width(Some(96.0))
                        .on_edit(|ui: &mut Ui| &mut ui.remote.cleanup_deadline)
                        .build(p.k)
                        .key("remote-cleanup-deadline"),
                )
                .into(),
            );
        }
    }
    section(p, "remote-cleanup", tr("Remote cleanup"), rows)
}

fn s1_control_rows(
    ui: &Ui,
    p: Paint,
    styling: S1Styling,
    structure: S1Structure,
    context: S1Context,
    layer: &mut Vec<El>,
) -> Vec<CardRow> {
    let styling_choices = S1Styling::ALL
        .into_iter()
        .map(|candidate| Choice {
            label: tr(candidate.label()).to_owned(),
            detail: None,
            selected: candidate == styling,
            choose: Box::new(move |ui| {
                ui.open = None;
                ui.update(|settings| {
                    settings
                        .dictation_processing
                        .default_mode
                        .post_processing
                        .remote
                        .s1_styling = candidate;
                });
            }),
        })
        .collect();
    let structure_choices = S1Structure::ALL
        .into_iter()
        .map(|candidate| Choice {
            label: tr(candidate.label()).to_owned(),
            detail: None,
            selected: candidate == structure,
            choose: Box::new(move |ui| {
                ui.open = None;
                ui.update(|settings| {
                    settings
                        .dictation_processing
                        .default_mode
                        .post_processing
                        .remote
                        .s1_structure = candidate;
                });
            }),
        })
        .collect();
    let context_choices = S1Context::ALL
        .into_iter()
        .map(|candidate| Choice {
            label: tr(candidate.label()).to_owned(),
            detail: None,
            selected: candidate == context,
            choose: Box::new(move |ui| {
                ui.open = None;
                ui.update(|settings| {
                    settings
                        .dictation_processing
                        .default_mode
                        .post_processing
                        .remote
                        .s1_context = candidate;
                });
            }),
        })
        .collect();
    vec![
        setting_row(
            p,
            "s1-styling-row",
            tr("Styling"),
            None,
            select_sized(
                p,
                "s1-styling",
                tr("S1-mini styling"),
                tr(styling.label()),
                None,
                ui.open == Some(Menu::Pick("s1-styling")),
                styling_choices,
                Vec::new(),
                |ui| toggle_menu(ui, Menu::Pick("s1-styling")),
                layer,
                SELECT_WIDTH,
            ),
        )
        .into(),
        setting_row(
            p,
            "s1-structure-row",
            tr("Structure"),
            None,
            select_sized(
                p,
                "s1-structure",
                tr("S1-mini structure"),
                tr(structure.label()),
                None,
                ui.open == Some(Menu::Pick("s1-structure")),
                structure_choices,
                Vec::new(),
                |ui| toggle_menu(ui, Menu::Pick("s1-structure")),
                layer,
                SELECT_WIDTH,
            ),
        )
        .into(),
        setting_row(
            p,
            "s1-context-row",
            tr("Context"),
            None,
            select_sized(
                p,
                "s1-context",
                tr("S1-mini context"),
                tr(context.label()),
                None,
                ui.open == Some(Menu::Pick("s1-context")),
                context_choices,
                Vec::new(),
                |ui| toggle_menu(ui, Menu::Pick("s1-context")),
                layer,
                SELECT_WIDTH,
            ),
        )
        .into(),
    ]
}

/// Step label shown in Output › Every dictation for a mode's rewrite step.
pub(super) fn rewrite_step_summary(
    pp: &crate::app_settings::DictationPostProcessing,
) -> (String, Option<String>) {
    match pp.provider {
        PostProcessingProvider::Opencode => (tr("Rewrite with OpenCode").into(), pp.model.clone()),
        PostProcessingProvider::Openai => (
            tr("Rewrite with remote endpoint").into(),
            pp.remote
                .model
                .clone()
                .or_else(|| pp.remote.base_url.clone()),
        ),
        PostProcessingProvider::S1Mini => (
            tr("Clean up with S1-mini").into(),
            Some(format!(
                "{} · {} · {}",
                pp.remote.s1_styling.label(),
                pp.remote.s1_structure.label(),
                pp.remote.s1_context.label(),
            )),
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn write_only_editor_never_prefills_saved_inline_api_keys() {
        let mut settings = AppSettings::default();
        settings.remote_transcription.api_key = Some("saved-stt-secret".into());
        settings
            .dictation_processing
            .default_mode
            .post_processing
            .remote
            .api_key = Some("saved-cleanup-secret".into());

        let mut editor = RemoteEditor::new(&settings);
        assert!(editor.stt_api_key.text.is_empty());
        assert!(editor.cleanup_api_key.text.is_empty());

        // Projecting without typing preserves existing saved secrets.
        let mut projected = settings.clone();
        editor.project(&mut projected);
        assert_eq!(
            projected.remote_transcription.api_key.as_deref(),
            Some("saved-stt-secret")
        );
        assert_eq!(
            projected
                .dictation_processing
                .default_mode
                .post_processing
                .remote
                .api_key
                .as_deref(),
            Some("saved-cleanup-secret")
        );

        // Typing a replacement writes it, and committed() clears the write-only input.
        editor.stt_api_key = TextEdit::new("new-stt-secret");
        editor.project(&mut projected);
        assert_eq!(
            projected.remote_transcription.api_key.as_deref(),
            Some("new-stt-secret")
        );
        editor.committed(&projected);
        assert!(editor.stt_api_key.text.is_empty());
    }
}
