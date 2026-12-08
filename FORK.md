# Personal Fork of Hex

This fork of [anomalyco/hex](https://github.com/anomalyco/hex) lives on branch `feat/remote-endpoints` and adds optional remote speech-to-text and remote cleanup endpoints while keeping Hex's local models and local fallback intact.

## What this fork adds

1. **Remote streaming speech-to-text (WebSocket, off by default)**
   - Plugs behind Hex's existing `StreamFeed` seam in `TranscriptionEngine` so live text, vocabulary biasing, cleanup, and automatic fallback to local models all keep working while moving continuous streaming ASR off the laptop.
   - Protocol: `ws://<host>:8096/v1/stream` (16 kHz mono signed 16-bit LE PCM in WebSocket Binary frames; opening JSON `{"type":"start","sample_rate":16000,"channels":1,"encoding":"pcm_s16le","vocabulary":[...]}`; server emits `{"type":"ready",...}`, `{"type":"partial","text":"...","committed":"...","tentative":"..."}`, and `{"type":"final","text":"..."}` after client sends `{"type":"end"}`; dropping early sends `{"type":"cancel"}`).
   - Short connect timeout (1 s) and finalize timeout (2.5 s); if the server is unreachable or errors, Hex automatically falls back to its local model on the full clip.
   - When remote streaming is active at startup, the local GGUF model stays parked until a fallback needs it.

2. **Remote cleanup (OpenAI-compatible chat + first-class Superwhisper S1-mini)**
   - Added as a per-mode rewrite provider (`opencode`, `openai`, `s1_mini`) beside Hex's existing OpenCode rewrite, and exposed directly on the default **Output** pane for Global mode.
   - **S1-mini** sends the exact required system prompt, control line (`[Styling: casual|semi-casual|semi-formal|formal] [Structure: prose|lists] [Context: general|email]`, defaults `semi-formal`, `prose`, `general`), `temperature: 0`, and `chat_template_kwargs: {"enable_thinking": false}`.
   - An empty reply (filler-only input) is treated as valid and finishes quietly without error tone or paste.
   - Hex's vocabulary (`sounds_like` spellings and canonical casing) and Global/mode replacements are applied **after** the remote cleanup pass.
   - Any timeout or HTTP error falls back to Hex's locally corrected transcript.

3. **Optional batch OpenAI-compatible speech-to-text (HTTP, off by default)**
   - `POST <base>/audio/transcriptions` (`multipart/form-data` with `file`, `model`, optional `language`, optional `prompt` carrying Hex's vocabulary terms with automatic single retry without `prompt` on HTTP 400/422).
   - Sends only one request at key release (local live preview is left alone), with a short timeout (`3 s + 0.05 s * audio_secs`) and automatic fallback to local transcription.
   - Also wired into `hex transcribe <file>` when enabled and no explicit `--model` flag is passed.

4. **CLI (`hex settings`) and Desktop UI parity**
   - Every new setting is reachable through both `hex settings get/set` and the Settings window (**General › Remote speech-to-text** and **Output › Remote cleanup**).
   - Supports optional inline `api_key` or `api_key_file` (trimmed path on disk so bearer tokens do not have to live in `settings.json`).

## Settings keys

Remote speech-to-text:
- `remote_transcription.enabled` (`true` / `false`, default `false`)
- `remote_transcription.mode` (`stream` / `openai`, default `stream`)
- `remote_transcription.stream_url` (`ws://...` or `none`)
- `remote_transcription.base_url` (`http://.../v1` or `none`)
- `remote_transcription.model` (model id or `none`)
- `remote_transcription.api_key` (bearer token or `none`)
- `remote_transcription.api_key_file` (absolute path or `none`)
- `remote_transcription.send_vocabulary` (`true` / `false`, default `true`)

Global mode remote cleanup:
- `dictation_processing.default_mode.post_processing.enabled` (`true` / `false`)
- `dictation_processing.default_mode.post_processing.provider` (`opencode` / `openai` / `s1_mini`, default `opencode`)
- `dictation_processing.default_mode.post_processing.prompt` (system prompt for `opencode` / `openai`)
- `dictation_processing.default_mode.post_processing.deadline_seconds` (`1`..`300`, default `30`)
- `dictation_processing.default_mode.post_processing.remote.base_url` (`http://.../v1` or `none`)
- `dictation_processing.default_mode.post_processing.remote.model` (defaults to `s1-mini` for `s1_mini`)
- `dictation_processing.default_mode.post_processing.remote.api_key` (bearer token or `none`)
- `dictation_processing.default_mode.post_processing.remote.api_key_file` (absolute path or `none`)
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
- `src/app_settings.rs`, `src/app_settings/dictation_processing.rs`
- `src/transcription.rs`, `src/transcription/engine.rs`, `src/transcription/engine/streaming.rs`
- `src/parakeet.rs`, `src/dictation/vocabulary.rs`, `src/dictation/processor.rs`, `src/dictation/modes.rs`
- `src/control/cli/transcribe.rs`, `src/control/settings/registry.rs`, `src/control/settings/choice_tests.rs`
- `src/rune_ui.rs`, `src/rune_ui/general/page.rs`, `src/rune_ui/output.rs`

Zero changes to `Cargo.toml` or `Cargo.lock`.

## Rebasing on a new upstream release

```sh
git fetch upstream --tags
git checkout feat/remote-endpoints
git rebase upstream/dev   # or a specific tag, e.g. v3.8.0
```

Because almost all new logic lives in the six new modules above, rebasing only touches the small wiring hunks listed above. After rebasing, run the checks below (including `scripts/code-shape.py --check` and `control::settings` drift tests).

## Building and installing

### Checks and unit tests (via offbox / Linux build host)

```sh
python3 scripts/code-shape.py --check
offbox run -- 'cargo fmt --all --check && mbx clippy --locked --bin hex --all-targets -- -D warnings && mbx test --locked --bin hex remote ws_client control::settings rune_ui::accessibility_tests'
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
