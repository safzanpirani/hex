# Hex with remote speech-to-text and cleanup

`feat/remote-endpoints` builds on [Hex 3.9.1](https://github.com/anomalyco/hex/releases/tag/v3.9.1).
Speech recognition and cleanup have separate switches. Remote speech sends audio
and, by default, vocabulary to your server. Remote cleanup sends the corrected
transcript to a chat endpoint. Leave both off for local dictation. Keep a local
speech model installed so Hex can transcribe the recording if the server fails.

The matching server is [stream-asr](https://github.com/safzanpirani/stream-asr) (streaming
Parakeet over WebSocket plus an OpenAI-style batch endpoint). For cleanup, any OpenAI-compatible
chat endpoint works; [Superwhisper's S1-mini](https://huggingface.co/superwhisper/s1-mini-GGUF)
under llama.cpp has a dedicated provider.

## Quick setup

With stream-asr and llama.cpp (serving S1-mini) on a machine reachable over Tailscale at
`100.101.102.103`:

```sh
hex settings set remote_transcription.mode stream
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

In Settings, search for **Remote speech-to-text** under **General** or **Remote
cleanup** under **Output**. Both General layouts include the speech controls.
Streaming accepts `ws://` over Tailscale or loopback with `allow_plaintext` on.
Hex does not support `wss://`. For other networks, use batch speech and cleanup
over HTTPS. Give each service its own base URL ending in `/v1`.

### Check a dictation

Run `hex status --json` and check that the listener is enabled. Run
`hex dictation start`, speak, then run `hex dictation stop --print`. Check
`hex logs --process` for `remote-stream` or `remote-http` and the cleanup result.
A transcript alone does not prove the server answered: Hex can fall back locally.
If the text arrives late, check speech and cleanup separately. Cleanup can still
wait for its own deadline after speech has fallen back.

`hex transcribe clip.wav` uses the configured speech endpoint but skips cleanup.
`hex transcribe clip.wav --model parakeet_unified_en` provides a local comparison
when that English model is installed. See the [CLI guide](docs/cli.md).

## What this fork adds

1. **Remote streaming speech-to-text (WebSocket Protocol v2, off by default)**
   - Plugs behind Hex's existing `StreamFeed` seam in `TranscriptionEngine` so live text, vocabulary biasing, cleanup, and automatic fallback to local models all keep working while moving continuous streaming ASR off the laptop.
   - Pinned to `stream-asr` **Protocol v2** (`protocol_version: 2`, `ws://<tailscale-or-loopback>:8096/v1/stream`):
     - Opening JSON text frame: `{"type":"start","sample_rate":16000,"channels":1,"encoding":"pcm_s16le","vocabulary":[...]}`.
     - Waits for `{"type":"ready","protocol_version":2,"utterance_id":"...","queued":...}` before sending any 16 kHz mono PCM16LE binary frames.
     - Scopes `partial`, `final`, `cancelled`, and terminal `error` events by `utterance_id`; sends `utterance_id` on `end` and `cancel`; rejects premature `final` before `end`; treats `error.terminal: false` after `ready` as a non-terminal validation error and `terminal: true` as immediate utterance failure.
     - Reader thread exclusively owns remote live-partial publication with strictly monotonic per-utterance revisions (no HUD rollback).
   - English-only routing: non-English languages automatically route locally.
   - The handshake and `ready` share a one-second deadline. After release, the server has 2.5 seconds to finish, plus five seconds if it reported a queued session. A stalled stream or full send queue triggers local transcription of the saved clip.
   - With `send_vocabulary` on, the WebSocket gets saved terms, including the active mode’s terms, but not words captured from the screen.
   - On macOS, Hex can leave the local GGUF model unloaded until fallback. Other platforms may load it at startup.

2. **Remote cleanup (OpenAI-compatible chat + first-class Superwhisper S1-mini)**
   - Added as a per-mode rewrite provider (`opencode`, `openai`, `s1_mini`) beside Hex's existing OpenCode rewrite, and exposed directly on the default **Output** pane for Global mode.
   - **S1-mini** sends the exact required system prompt, control line (`[Styling: casual|semi-casual|semi-formal|formal] [Structure: prose|lists] [Context: general|email]`, defaults `semi-formal`, `prose`, `general`), `temperature: 0`, and `chat_template_kwargs: {"enable_thinking": false}`.
   - Hex corrects spellings and applies Global and mode replacements before sending the text. It restores vocabulary casing after cleanup without running the replacements twice.
   - Strict response validation: requires `finish_reason == "stop"`, string `content`, assistant role when present, and no `refusal`, `tool_calls`, or `function_call`. Empty replies are allowed **only** when local evidence confirms filler-only input; missing/refused/truncated/unexpectedly blank replies fall back to the locally corrected transcript.
   - YOLO mode never auto-submits remote-generated text (remote cleanup or remote STT) without user review.

3. **Optional batch OpenAI-compatible speech-to-text (HTTP, off by default)**
   - Hex sends the complete 16 kHz recording on release, even if a local preview stream is open. The worker tries HTTP before it assembles pause chunks or reloads a local model.
   - `POST <base>/audio/transcriptions` uses multipart `file`, `model` and optional `language`. With `send_vocabulary` on it also tries a `vocabulary` array and `prompt`. A 400 or 422 can trigger a retry with fewer fields. All attempts share three seconds plus 50 ms per second of audio, capped at 60 seconds.
   - Blank remote text and HTTP 504 watchdog timeouts are treated as inconclusive and fall back to local transcription.
   - For batch speech, set `remote_transcription.base_url` and `remote_transcription.model`, select `remote_transcription.mode` = `openai`, then enable `remote_transcription.enabled`.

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

## Updating the fork

Start from a published `anomalyco/hex` tag. Compare it with the previous release
before porting the fork changes. Keep the old branch tip until the new build passes
the checks below. A stock download or a checkout of upstream `dev` lacks the
remote settings.

Check both General layouts, Settings search and the Output pane. Exercise both
speech modes with a local preview open, then repeat with an unreachable endpoint.
Check that `--model` stays local, screen words stay out of the WebSocket vocabulary,
and a failed rewrite returns the corrected transcript. Review the settings registry
and both screenshot suites when moving the controls.

## Building and installing

### Checks and unit tests (on a Linux build host)

```sh
export HEX_NO_AUDIO=1 NEXTEST_PROFILE=ci
scripts/check --retries 0 remote ws_client control::settings dictation::modes::output \
  dictation::processor dictation::vocabulary transcription::engine a_draft legacy_replacements
cargo clippy --locked --bin hex --all-targets -- -D warnings
HEX_REQUIRE_GPU=1 scripts/check --retries 0 -j 2 rune_ui::tests::goldens \
  rune_ui::tests::panes::platform_goldens rune_ui::accessibility_tests rune_ui::find_popover
```

The `ci` profile gives the rendering tests a longer timeout. The last command needs
a working GPU. Run the builds below from the repository root in a fresh shell.

### Linux

Follow the [Linux prerequisites](docs/linux.md). For a release that will run on
another machine of the same architecture, disable host-specific CPU tuning:

```sh
HEX_LOCAL_BUILD=1 HEX_COMMIT="$(git rev-parse HEAD)" \
  TRANSCRIBE_CMAKE_ARGS='-DGGML_NATIVE=OFF -DTRANSCRIBE_USE_SYSTEM_BLAS=OFF' \
  cargo build --locked --release --bin hex
```

Check `target/release/hex --version` before replacing your existing binary. If a
user service launches Hex, check its executable path as well as your shell's `PATH`.

### Windows x64

Use the [MSVC and Vulkan prerequisites](docs/windows.md#requirements-for-source-builds).
Build the app and console launcher together in PowerShell:

```powershell
$env:HEX_LOCAL_BUILD = '1'
$env:HEX_COMMIT = git rev-parse HEAD
$env:TRANSCRIBE_CMAKE_ARGS = '-DGGML_NATIVE=OFF'
cargo build --locked --release --target x86_64-pc-windows-msvc -p hex@3.9.1 -p hex-console
```

From `target\x86_64-pc-windows-msvc\release`, copy `hex.exe` and `hex-console.exe`
into the same installation folder. Name the console copy `hex.com`. In that folder,
run `.\hex.com --version`, then `.\hex.com app --hidden` and `.\hex.com status --json`.
Use `.\hex.com launch-at-login on` if you want it to start at sign-in.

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

### Installing on macOS

Wait for dictation and meetings to stop. Quit Hex, back up `/Applications/Hex.app`
and `~/Library/Application Support/hex/settings.json`, then copy the new bundle to
`/Applications/Hex.app`. Open it and check `/Applications/Hex.app/Contents/MacOS/hex status --json`.

macOS may require fresh Microphone and Accessibility grants after an ad-hoc build.
Allow the microphone in Hex, then check **Privacy & Security** in System Settings.
If the old Accessibility entry is enabled but Hex still lacks access, remove the stale
entry and add the new app. If a copied model shows as unverified, select the same
installed model again. For Parakeet Unified English, use
`hex model use parakeet_unified_en --language en --json`.
