# Fork review round 1 (read-only GPT-6.2 Sol, 2026-12-08): do NOT install b1c2aea79. Fix all, test each.

Reliability
1. BLOCKER ws_client.rs:57,264,316; engine.rs:425-467,1387 — DNS can block before the connect timeout; upgrade
   has only per-read timeouts; partial frames retry read timeouts forever; the key-release watchdog cancels a
   token the remote stream never checks. => absolute deadlines over DNS, connect, upgrade, I/O and teardown;
   release/cancel shuts the socket; fallback decodes the retained full clip.
2. MAJOR remote_stream.rs:190-212,249-263,346-350 — a peer that stops reading delays release behind queued PCM,
   pong, tail and `end` writes before the 2.5 s final wait starts. => cap queued audio, abandon on backpressure,
   ONE release budget covering final + teardown; keep the full clip independent of the remote queue.
3. MAJOR engine.rs:662,716-724,1540; parakeet.rs:458-475 — batch HTTP runs inside the local offline callback
   (a missing local model blocks a healthy endpoint; pause-chunk prefixes can make it tail-only). => batch HTTP
   on the complete clip first, local paths only on fallback.
4. MAJOR remote_http.rs:47-54,111-116,159-166 — blank remote text suppresses fallback; retry restarts the full
   timeout. => blank = inconclusive -> local; retry within the original deadline; for stream-asr send
   `vocabulary` (it ignores `prompt`).
5. MAJOR remote_stream.rs:304 — language ignored; server is English-only. => route non-English locally.

Protocol / WebSocket
6. BLOCKER remote_stream.rs:51-65,146-155,509-560 — ignores `ready`, no version/utterance-id check, accepts
   `final` before `end`, ignores `cancelled`, treats every `error` alike. stream-asr is being revised now
   (/Users/safzan/Development/stream-asr/REVIEW-2.md item 6: utterance-scoped events, protocol version in
   `ready`, distinct validation vs terminal errors, fresh `start` after terminal errors). Implement against
   that revision: wait for a supported `ready` before PCM, bind to its utterance id, accept only a matching
   `final` after `end`, handle `cancelled`/terminal errors at once, one socket per capture, close + local
   fallback on terminal failure. Pin the version from the updated PROTOCOL.md once it lands (check
   `git -C /Users/safzan/Development/stream-asr log` and pull); test against a mock until then.
7. MAJOR ws_client.rs:179-260,340-358 — ping/pong between fragments drops the message; accepts masked server
   frames, reserved bits, noncanonical lengths, fragmented/oversized control frames; close payload discarded and
   ack delayed; upgrade check doesn't verify Upgrade/Connection and substring-matches the status. => fix all
   (or use a maintained RFC 6455 crate ONLY if Hex already depends on one, e.g. tungstenite, via Cargo.lock; do
   not add new dependencies).
8. MINOR remote_stream.rs:533-539; engine/streaming.rs:623 — two publishers of partials can roll the HUD back.
   => reader owns remote partials; honor per-utterance revision.

Text and secrets
9. BLOCKER remote_cleanup.rs:159-177,309-314; processor.rs:753-757 — missing/null content, refusals, tool-call
   replies, truncation and unexpected blank output become silence or replace the dictation; empty path skips
   paste, History, Paste Last. => validate shape and finish_reason; fall back to the locally corrected text on
   missing/refused/filtered/truncated/unexpectedly blank output; blank allowed only when local evidence says
   filler-only.
10. MAJOR processor.rs:628-656,739-776; modes/output.rs:371-376 — remote rewrite of raw input undoes spoken
    formatting/local cleanup; YOLO can auto-submit remote text. => keep deterministic formatting across remote
    success; no auto-submit of remote-generated text without review.
11. MAJOR registry.rs:347,434; settings.rs:135-151,201-216; rune_ui/remote.rs:355,512 — inline keys shown in
    listings and UI. => write-only/masked, redacted from Debug, prefer key file.
12. MAJOR app_settings/remote.rs:249-265; ws_client.rs:43-48,92,344; remote_stream.rs:487,550-556 — key file read
    synchronous/unbounded; unreadable file silently sends unauthenticated; bearer header unvalidated over
    plaintext ws://; peer text in logs. => resolve/validate before capture, small regular file, fail closed,
    validate header values; allow plaintext only to Tailscale 100.64.0.0/10 or loopback with an explicit
    setting; log classified errors only.

Rebase
13. MINOR engine.rs:1386-1392; labs/gates.rs:749; rune_ui/output.rs:225-228 — keep settlement/fallback in the
    existing engine; split the macOS cfg fix into its own commit; refresh the Output golden.
