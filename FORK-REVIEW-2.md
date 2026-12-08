# Fork review round 2 (read-only GPT-6.2 Sol, 2026-12-08, at bd500e43d). Fix ONLY these; keep each fix minimal, with a test.

1. BLOCKER: cancelling a capture can wedge all later dictation. If the outbound queue is full, Drop fails to enqueue
   Cancel and Close, then joins the writer before shutting down the socket; the writer blocks on recv() because the idle
   reader still owns a sender. Fix: in Drop, shut the socket down (and signal the writer) BEFORE joining, and bound the
   join; never block the engine thread on teardown. src/transcription/remote_stream.rs:521-550,655-661,729-758;
   src/transcription/engine.rs:404-408; src/transcription/engine/streaming.rs:662.
2. MAJOR: a premature WS `final` can truncate dictation. end_sent is set before the writer drains PCM and writes `end`;
   an early matching final then settles as success with audio still queued. Fix: set end_sent only after `end` is
   written; a final that arrives before that is a protocol error -> local fallback on the full clip.
   src/transcription/remote_stream.rs:439-462,668-692,770-773,928-943; engine/streaming.rs:769-782.
3. MAJOR: replacements applied twice. Cleanup input already went through global+mode replacements and the reply goes
   through them again (foo->bar, bar->"" deletes words). Fix: do not re-run replacements on the cleanup reply (keep
   vocabulary casing only if it is idempotent). src/dictation/processor.rs:464-475,741-753; remote_cleanup.rs:176-183,238-264.
4. MAJOR (small): resolver applies the endpoint plaintext policy to an HTTP CONNECT proxy URI. Fix: check the policy
   against the target endpoint only, not the proxy. src/app_settings/remote.rs:451-498.
5. Partial #9: filler-only check must use the corrected text and count symbols/digits as content (spoken "hash sign"
   -> "#" must not be treated as filler). src/dictation/processor/remote_cleanup.rs:114-129,199-217.
6. Partial #8: a partial with no revision must not overwrite a newer numbered one. remote_stream.rs:905-925.
