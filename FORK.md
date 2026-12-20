# Hex with remote speech-to-text and cleanup

This fork of [anomalyco/hex](https://github.com/anomalyco/hex) (branch `feat/remote-endpoints`) lets
Hex send dictation to a speech-to-text server and a cleanup model on another machine, so a laptop
records and pastes while a desktop GPU does the work. Hex's local models stay installed and take
over within about a second whenever the server is unreachable, slow, returns nothing, or the
language is not English.

The matching server is [stream-asr](https://github.com/safzanpirani/stream-asr) (streaming
Parakeet over WebSocket plus an OpenAI-style batch endpoint). For cleanup, any OpenAI-compatible
chat endpoint works; [Superwhisper's S1-mini](https://huggingface.co/superwhisper/s1-mini-GGUF)
under llama.cpp has a dedicated provider.

## Quick setup

With stream-asr and llama.cpp (serving S1-mini) on a machine reachable over Tailscale at
`100.101.102.103`:

```sh
hex settings set remote_transcription.stream_url ws://100.101.102.103:8096/v1/stream
hex settings set remote_transcription.allow_plaintext true
hex settings set remote_transcription.enabled true

P=dictation_processing.default_mode.post_processing
hex settings set $P.provider s1_mini
hex settings set $P.remote.base_url http://100.101.102.103:8093/v1
hex settings set $P.remote.model s1-mini
hex settings set $P.remote.allow_plaintext true
hex settings set $P.enabled true
```

The same settings are in the Settings window under **General › Remote speech-to-text** and
**Output › Remote cleanup**. Plain `ws://`/`http://` is accepted only to loopback and Tailscale
addresses; anything else needs `wss://`/`https://`.

## What this fork adds

1. **Remote streaming speech-to-text (WebSocket Protocol v2, off by default)**
   - Plugs behind Hex's existing `StreamFeed` seam in `TranscriptionEngine` so live text, vocabulary biasing, cleanup, and automatic fallback to local models all keep working while moving continuous streaming ASR off the laptop.
   - Pinned to `stream-asr` **Protocol v2** (`protocol_version: 2`, `ws://<tailscale-or-loopback>:8096/v1/stream`):
     - Opening JSON text frame: `{"type":"start","sample_rate":16000,"channels":1,"encoding":"pcm_s16le","vocabulary":[...]}`.
     - Waits for `{"type":"ready","protocol_version":2,"utterance_id":"...","queued":...}` before sending any 16 kHz mono PCM16LE binary frames.
     - Scopes `partial`, `final`, `cancelled`, and terminal `error` events by `utterance_id`; sends `utterance_id` on `end` and `cancel`; rejects premature `final` before `end`; treats `error.terminal: false` after `ready` as a non-terminal validation error and `terminal: true` as immediate utterance failure.
     - Reader thread exclusively owns remote live-partial publication with strictly monotonic per-utterance revisions (no HUD rollback).
   - English-only routing: non-English languages automatically route locally.
   - Reliability: absolute deadlines over DNS, TCP connect, RFC 6455 upgrade, partial frames, and reassembly; bounded outbound queue (`16` chunks / `128 KiB`) that abandons on backpressure while keeping the full clip independent; one release budget covering tail drain, `end`, `final` wait, and teardown; key-release watchdog `CancelToken` immediately shuts the socket and triggers full-clip local fallback.
   - When remote streaming is active at startup, the local GGUF model stays parked until a fallback needs it.

2. **Remote cleanup (OpenAI-compatible chat + first-class Superwhisper S1-mini)**
   - Added as a per-mode rewrite provider (`opencode`, `openai`, `s1_mini`) beside Hex's existing OpenCode rewrite, and exposed directly on the default **Output** pane for Global mode.
   - **S1-mini** sends the exact required system prompt, control line (`[Styling: casual|semi-casual|semi-formal|formal] [Structure: prose|lists] [Context: general|email]`, defaults `semi-formal`, `prose`, `general`), `temperature: 0`, and `chat_template_kwargs: {"enable_thinking": false}`.
   - Preserves Hex's deterministic formatting/local cleanup across remote cleanup, and applies Hex's vocabulary (`sounds_like` spellings and canonical casing) and Global/mode replacements **after** remote cleanup.
   - Strict response validation: requires `finish_reason == "stop"`, string `content`, assistant role when present, and no `refusal`, `tool_calls`, or `function_call`. Empty replies are allowed **only** when local evidence confirms filler-only input; missing/refused/truncated/unexpectedly blank replies fall back to the locally corrected transcript.
   - YOLO mode never auto-submits remote-generated text (remote cleanup or remote STT) without user review.

3. **Optional batch OpenAI-compatible speech-to-text (HTTP, off by default)**
   - Runs on the complete 16 kHz clip inside the engine worker **before** pause-chunk assembly or local model reload, so a missing local model never blocks a healthy endpoint.
   - `POST <base>/audio/transcriptions` (`multipart/form-data` with `file`, `model`, optional `language`, optional `vocabulary` JSON array for `stream-asr` and `prompt` for OpenAI/Whisper servers, retrying progressively on HTTP 400/422 strictly within the single original deadline `3 s + 0.05 s * audio_secs`).
   - Blank remote text and HTTP 504 watchdog timeouts are treated as inconclusive and fall back to local transcription.
   - Also wired into `hex transcribe <file>` when enabled and no explicit `--model` flag is passed.

4. **Security, secret hygiene, and CLI / Desktop UI parity**
   - Every new setting is reachable through both `hex settings get/set` and the Settings window (**General › Remote speech-to-text** and **Output › Remote cleanup**).
   - Prefer `api_key_file` (small regular file `<= 4 KiB`, header-validated, fail-closed on missing/unreadable/invalid files). Inline `api_key` values are write-only in the UI (with a Clear button), masked as `[redacted]` in `hex settings list/get` (including nested mode JSON), and redacted from `Debug`.
   - Plaintext `ws://` and `http://` endpoints are **off by default** (`allow_plaintext: false`); enabling `allow_plaintext` restricts plaintext connections (including HTTP redirects) exclusively to loopback (`127.0.0.0/8`, `::1`) or Tailscale (`100.64.0.0/10`, `fd7a:115c:a1e0::/48`).
   - Server errors are classified by allowlisted code only; arbitrary peer message text is never logged.

## Settings keys

Remote speech-to-text:
- `remote_transcription.enabled` (`true` / `false`, default `false`)
- `remote_transcription.mode` (`stream` / `openai`, default `stream`)
- `remote_transcription.stream_url` (`ws://...` or `none`)
- `remote_transcription.base_url` (`http://.../v1` or `https://.../v1` or `none`)
- `remote_transcription.model` (model id or `none`)
- `remote_transcription.api_key` (write-only bearer key, masked in listings, or `none`)
- `remote_transcription.api_key_file` (recommended absolute path to a token file, or `none`)
- `remote_transcription.allow_plaintext` (`true` / `false`, default `false`; Tailscale/loopback only)
- `remote_transcription.send_vocabulary` (`true` / `false`, default `true`)

Global mode remote cleanup:
- `dictation_processing.default_mode.post_processing.enabled` (`true` / `false`)
- `dictation_processing.default_mode.post_processing.provider` (`opencode` / `openai` / `s1_mini`, default `opencode`)
- `dictation_processing.default_mode.post_processing.prompt` (system prompt for `opencode` / `openai`)
- `dictation_processing.default_mode.post_processing.deadline_seconds` (`1`..`300`, default `30`)
- `dictation_processing.default_mode.post_processing.remote.base_url` (`http://.../v1` or `https://.../v1` or `none`)
- `dictation_processing.default_mode.post_processing.remote.model` (defaults to `s1-mini` for `s1_mini`)
- `dictation_processing.default_mode.post_processing.remote.api_key` (write-only bearer key, masked in listings, or `none`)
- `dictation_processing.default_mode.post_processing.remote.api_key_file` (recommended absolute path to a token file, or `none`)
- `dictation_processing.default_mode.post_processing.remote.allow_plaintext` (`true` / `false`, default `false`; Tailscale/loopback only)
- `dictation_processing.default_mode.post_processing.remote.s1_styling` (`casual` / `semi_casual` / `semi_formal` / `formal`)
- `dictation_processing.default_mode.post_processing.remote.s1_structure` (`prose` / `lists`)
- `dictation_processing.default_mode.post_processing.remote.s1_context` (`general` / `email`)

## Files added and touched

New files (hold almost all fork logic):
- `src/app_settings/remote.rs`
- `src/transcription/ws_client.rs`
- `src/transcription/remote_stream.rs`
- `src/transcription/remote_http.rs`
- `src/dictation/processor/remote_cleanup.rs`
- `src/rune_ui/remote.rs`
- `FORK.md`

Minimal wiring in existing files:
- `src/app_settings.rs`, `src/app_settings/dictation_processing.rs`, `src/net.rs`
- `src/transcription.rs`, `src/transcription/engine.rs`, `src/transcription/engine/streaming.rs`
- `src/parakeet.rs`, `src/linux/dictation.rs`, `src/linux/dictation/output.rs`, `src/windows/dictation/output.rs`
- `src/dictation/vocabulary.rs`, `src/dictation/processor.rs`, `src/dictation/processor/processed.rs`, `src/dictation/modes.rs`, `src/dictation/modes/output.rs`
- `src/control/cli/transcribe.rs`, `src/control/settings.rs`, `src/control/settings/registry.rs`, `src/control/settings/choice_tests.rs`
- `src/rune_ui.rs`, `src/rune_ui/general/page.rs`, `src/rune_ui/output.rs`, `src/labs/gates.rs`

Zero changes to `Cargo.toml` or `Cargo.lock`.

## Rebasing on a new upstream release

```sh
git fetch upstream --tags
git checkout feat/remote-endpoints
git rebase upstream/dev   # or a specific tag, e.g. v3.8.0
```

Because almost all new logic lives in the six new modules above, rebasing only touches the small wiring hunks listed above. After rebasing, run the checks below (including `scripts/code-shape.py --check` and `control::settings` drift tests).

## Building and installing

### Checks and unit tests (on a Linux build host)

```sh
python3 scripts/code-shape.py --check
cargo clippy --locked --bin hex --all-targets -- -D warnings && cargo test --locked --bin hex -- remote ws_client control::settings dictation::modes::output dictation::processor transcription::engine rune_ui::accessibility_tests
```

### Building the macOS `.app` bundle (on macOS with Xcode SDK)

Hex's macOS bundle compiles Swift bridges (`apple_speech.swift`, `apple_intelligence.swift`, `calendar.swift`, `cleanup_tagger.swift`, `voice_processing.swift`), `HexMicrophone.driver`, `scrawl-helper`, and `AppIcon.icon` via `xcrun actool`, so the `.app` bundle builds on macOS:

```sh
# Ad-hoc local release bundle (keeps Hex bundle id & settings, disables auto-update):
HEX_RELEASE_UNSIGNED=1 HEX_LOCAL_BUILD=1 ./scripts/build-app.sh
# Output: target/app/Hex.app
```

To build a side-by-side test bundle (`Hex Test.app`, separate bundle ID `anomaly.hex.test`):

```sh
HEX_TEST_BUILD=1 ./scripts/build-app.sh
# Output: target/app/Hex Test.app
```

### Installing

Quit the running Hex first, back up `/Applications/Hex.app`, then copy the built bundle:

```sh
/Applications/Hex.app/Contents/MacOS/hex quit
mv /Applications/Hex.app /Applications/Hex.app.upstream-bak
cp -R target/app/Hex.app /Applications/Hex.app
open /Applications/Hex.app
```
