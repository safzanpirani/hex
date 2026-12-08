# Hex Fork Handoff (`feat/remote-endpoints`)

Repo: `/Users/safzan/Development/projects/hex`
Branch: `feat/remote-endpoints` (local commits ahead of `origin/feat/remote-endpoints` — needs `git push origin feat/remote-endpoints` after verification).

## Completed Review Items (`FORK-REVIEW-1.md`)

All 13 findings from `FORK-REVIEW-1.md` have been implemented with unit tests (and pinned to `stream-asr` Protocol v2 at `fa554bb`):

1. **`5cf692bfc` — Findings #11 & #12 (Secrets, key masking, transport policy)**
   - Masked inline `api_key` in `Debug`, `hex settings list/get` (including nested `dictation_processing.default_mode`/`modes` JSON), and made UI bearer-key inputs write-only with a `Clear` button while moving `api_key_file` above inline `api_key`.
   - Hardened `resolve_bearer_token()` (`src/app_settings/remote.rs`): checks regular file via `fs::metadata`, bounds size to `<= 4096` bytes with `Read::take`, validates header ASCII (`0x21..=0x7E`), fails closed on missing/unreadable/invalid files.
   - Added explicit `allow_plaintext: bool` (default `false`) on both `RemoteTranscriptionSettings` and `RemoteCleanupSettings`; plaintext `ws://`/`http://` is permitted only with `allow_plaintext=true` and only when every resolved IP (including HTTP redirects via `RemoteHttpResolver` in `src/net.rs`) is loopback (`127.0.0.0/8`, `::1`) or Tailscale (`100.64.0.0/10`, `fd7a:115c:a1e0::/48`).
   - Verified via `offbox` on `server-pc`: `rustfmt`, `mbx clippy -D warnings`, 130/130 tests (`remote`, `ws_client`, `control::settings`, `rune_ui::accessibility_tests`).

2. **`846630891` — Findings #9 & #10 (Remote cleanup validation, deterministic formatting, YOLO guard)**
   - Strict OpenAI/S1-mini response validation in `src/dictation/processor/remote_cleanup.rs`: requires `finish_reason == "stop"`, assistant role when present, string `content`, and no `refusal`, `tool_calls`, or `function_call`.
   - Blank cleanup replies return `CleanupOutcome::Empty` ONLY when local evidence (`is_filler_only`) confirms filler-only input; unexpectedly blank replies on real dictation return `CleanupOutcome::Fallback` so locally corrected text still pastes and saves to History/Paste Last.
   - Passed `&corrected` (preserving deterministic spoken formatting, spoken symbols, local cleanup, and casing) into `remote_cleanup::run`, and kept vocabulary/replacement post-passes after cleanup.
   - Blocked YOLO auto-submit for remote-generated text (both remote cleanup via `Processed::remote_generated` + `is_remote_observation` in `src/dictation/modes/output.rs`, and remote STT via `Source::is_remote()` across macOS/Linux/Windows).
   - Verified via `offbox` on `server-pc`: `mbx clippy -D warnings`, 74/74 tests (`remote_cleanup`, `dictation::modes::output`, `dictation::processor`).

3. **`3008cd14b` — Findings #3 & #4 (Batch HTTP clip-first, blank/504 fallback, shared retry deadline, `vocabulary`)**
   - Wired `try_worker_finish` (`src/transcription/remote_http.rs`) into `Worker::finish_dictation` (`src/transcription/engine/streaming.rs`) so batch HTTP runs on the complete 16 kHz clip BEFORE pause-chunk assembly or local model reload (`Source::RemoteHttp`); disabled `pause_chunks` and allowed parking local GGUF when `remote_http::active()`.
   - Blank remote HTTP replies and HTTP 504 watchdog timeouts return `Err` so dictation and `hex transcribe` fall back locally.
   - Sent both `vocabulary` (JSON array for `stream-asr`) and `prompt` (for OpenAI/Whisper), retrying progressively on HTTP 400/422 strictly within one original `deadline`.
   - Verified: `code-shape.py --check` exit 0 (`engine.rs` 1,499 lines), `mbx clippy -D warnings`, 7/7 tests (`remote_http` + `engine`).

4. **`8110290a3` — Findings #1 & #7 (`ws_client.rs` RFC 6455 compliance + absolute deadlines)**
   - Enforced one absolute deadline across DNS (IP-literal fast path; detached resolver thread with poll/cancel), TCP connect, and upgrade read/write.
   - Bounded partial-frame reads and fragmented message reassembly with deadlines and stop checks (never retries forever).
   - Verified exact `HTTP/1.1 101` status code (no substring match), required `Upgrade: websocket`, `Connection: Upgrade`, and single `Sec-WebSocket-Accept`, classifying errors without leaking peer status text.
   - Preserved fragmented messages across interleaved Ping/Pong; rejected masked server frames, RSV bits, reserved opcodes, fragmented/oversized control frames, non-canonical 16/64-bit lengths, invalid close codes/lengths; exposed lock-free `WsShutdown`.
   - Verified via `offbox` on `server-pc`: `rustfmt`, `mbx clippy -D warnings`, 14/14 tests (`ws_client`, `remote_stream`).

5. **`423bbcb7a` — Findings #1, #2, #5, #6, #8, #13 (`remote_stream.rs`, Protocol v2, backpressure, cancel, language, partials, unified settlement)**
   - Pinned `stream-asr` Protocol v2 (`PROTOCOL_VERSION = 2`): waits for validated `ready` (`protocol_version == 2`, non-empty `utterance_id`) before sending PCM, scopes `partial`/`final`/`cancelled`/terminal `error` by `utterance_id`, sends `utterance_id` on `end`/`cancel`, rejects premature `final` before `end`, treats `error.terminal == false` after `ready` as non-terminal validation, logs classified error codes only.
   - Dedicated writer thread with bounded queue (`16` chunks / `128 KiB`), non-blocking `feed()` abandoning immediately on backpressure while keeping the full clip independent, ONE release budget in `finalize()` covering drain + `end` + `final` wait + teardown, and bounded `Drop`.
   - Wired engine `CancelToken` through `RemoteStream` connect/feed/finalize/reader/writer so watchdog expiry shuts down the socket and falls back to full-clip local decode.
   - Gated `remote_stream` to English only (`supports_language`); non-English routes locally.
   - Added `StreamFeed::publishes_partials()` so the reader thread exclusively owns remote partial publishing with strictly monotonic per-utterance revisions (`rev > last_revision`).
   - Unified local and remote stream settlement/fallback in `Worker::settle_stream_end` (`src/transcription/engine/streaming.rs`), removing `RemoteFallback`/`RemoteWorkerOutcome`/`finish_worker_stream`.
   - Note on #13 split: `src/labs/gates.rs` macOS cfg fix was already pushed in earlier commit `b1c2aea79` (not rewritten to avoid force-pushing published history).
   - Verified: `code-shape.py --check` exit 0, `mbx clippy -D warnings`, 109/109 tests (`remote_stream`, `ws_client`, `transcription::engine`).

6. **WIP Commit (just committed below) — Finding #13 goldens + `FORK.md`**
   - Refreshed the 7 affected General/Output golden PNGs on `server-pc` (`rune-portal-dark/light`, `rune-menus-light`, `rune-language-menu-light`, `rune-output-dark/light`, `rune-output-trust-light`) via `HEX_REQUIRE_GPU=1 HEX_UPDATE_GOLDENS=1`.
   - Updated `FORK.md` to document Protocol v2, `allow_plaintext`, write-only/masked keys, validation, and YOLO guard.

## What Was In Progress / Remaining

Stopped right as the final `offbox` verification pass started (interrupted cleanly). Remaining steps:

1. **Finish verification on `server-pc` via `offbox`:**
   ```sh
   cd /Users/safzan/Development/projects/hex
   python3 scripts/code-shape.py --check
   offbox run --on spc -- 'HEX_REQUIRE_GPU=1 mbx clippy --locked --bin hex --all-targets -- -D warnings && HEX_REQUIRE_GPU=1 mbx test --locked --bin hex -- rune_ui::tests::goldens remote ws_client control::settings dictation::modes::output dictation::processor transcription::engine rune_ui::accessibility_tests'
   ```
   Also check `git status` and push `feat/remote-endpoints`:
   ```sh
   git -C /Users/safzan/Development/projects/hex push origin feat/remote-endpoints
   ```

2. **Rebuild macOS `.app` bundle on `max` (do NOT replace `/Applications/Hex.app` or quit running Hex):**
   ```sh
   cd /Users/safzan/Development/projects/hex
   HEX_RELEASE_UNSIGNED=1 HEX_LOCAL_BUILD=1 ./scripts/build-app.sh
   # Output: /Users/safzan/Development/projects/hex/target/app/Hex.app
   ```

3. **Run live end-to-end checks with the newly built `target/app/Hex.app/Contents/MacOS/hex`:**
   - Note: `remote_transcription.allow_plaintext` and `...remote.allow_plaintext` now default to `false`! Test with an isolated temporary settings dir or `--config` (do not break the running `/Applications/Hex.app` settings, or restore them cleanly if touched), setting `allow_plaintext: true` for Tailscale `100.64.204.3`:
     - Live `hex transcribe <wav>` against `ws://100.64.204.3:8096/v1/stream` (Protocol v2 — verify `GET http://100.64.204.3:8096/health` reports `protocol_version: 2`) using WAVs from `~/Library/Application Support/com.pais.handy/recordings/`.
     - Live `hex transcribe <wav>` in `openai` batch HTTP mode against `http://100.64.204.3:8096/v1` and/or `http://100.64.204.3:8094/v1` (`fluid-speech-pro`).
     - Live S1-mini cleanup check against `http://100.64.204.3:8093/v1` (`model: s1-mini`, real speech + filler-only `"um uh"`).
     - Live fallback & hang checks (server stops reading, DNS stall, blank cleanup reply on real dictation, unreachable endpoint -> local fallback).

## Background Processes

- None left running on `max` or `server-pc` (the interrupted `offbox` run was cancelled cleanly; verify `offbox status -C /Users/safzan/Development/projects/hex` if a lock lingers briefly on `server-pc`).
