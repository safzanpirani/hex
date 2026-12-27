# Blood Hex with remote speech-to-text and cleanup

version: 4.0.0-beta.6+fork.3

This branch adds your own speech and cleanup servers to [Blood Hex](https://github.com/anomalyco/hex/tree/blood).
Speech recognition and cleanup have separate switches, and both are off until you set an address.
Keep a local speech model installed: Hex transcribes the recording itself whenever a server fails.

The matching speech server is [stream-asr](https://github.com/safzanpirani/stream-asr). For cleanup,
[Superwhisper's S1-mini](https://huggingface.co/superwhisper/s1-mini-GGUF) under llama.cpp has its own
provider, and any OpenAI-compatible chat server works. The Rust version of this fork (Hex 3.9.1) is on
the `feat/remote-endpoints` branch.

## Quick setup

With stream-asr and llama.cpp on a machine reachable over Tailscale at `100.101.102.103`, and Hex running:

```sh
scripts/ctl.sh set remote_speech_url ws://100.101.102.103:8096/v1/stream
scripts/ctl.sh set remote_speech 1
scripts/ctl.sh set remote_cleanup_url http://100.101.102.103:8093/v1
scripts/ctl.sh set remote_cleanup 1
```

Coming from the Rust fork, **Settings > Import from Hex 3** (or `scripts/ctl.sh import-hex`) copies
these addresses and choices. Inline API keys are not copied.

The server can be left out: Parakeet and the built-in cleanup run on the Mac, and `cleanup_look casual`
keeps the casual writing. On an M4 MacBook Air speech takes 0.1 to 0.3 s and
cleanup about 0.01 s; with the listening tail the text appears about 0.35 s after the release (`remote_speech 0`, `remote_cleanup 0`, `cleanup_enabled 1`, `cleanup_look casual`).

Hex writes one line per step to its error output: `remote_speech ... final_ms`, `remote_cleanup ... ms`,
or why a server was not used. Pasted text alone does not prove that a server answered.

## Settings

| Key | Values | Default |
|---|---|---|
| `remote_speech` | `0`, `1` | `0` |
| `remote_speech_url` | `ws://...` streams while you speak; `http://.../v1` uploads the recording after the release | |
| `remote_speech_model` | model name, needed for uploads | |
| `remote_speech_key_file` | path to a file with a bearer token | |
| `remote_speech_vocabulary` | `0`, `1`: send your saved spellings | `1` |
| `remote_cleanup` | `0`, `1` | `0` |
| `remote_cleanup_url` | `http://.../v1` | |
| `remote_cleanup_provider` | `s1_mini`, `openai` | `s1_mini` |
| `remote_cleanup_model` | model name | `s1-mini` for S1-mini |
| `remote_cleanup_prompt` | system prompt for `openai` | |
| `remote_cleanup_key_file` | path to a file with a bearer token | |
| `remote_cleanup_styling` | `casual`, `semi-casual`, `semi-formal`, `formal` | `semi-formal` |
| `remote_cleanup_structure` | `prose`, `lists` | `prose` |
| `remote_cleanup_context` | `general`, `email` | `general` |
| `remote_cleanup_while_speaking` | `0`, `1` | `1` |
| `remote_cleanup_seconds` | `1` to `60` | `30` |
| `cleanup_look` | `app`, `casual`: text finished on this computer gets small letters, no commas or apostrophes and no last full stop, like S1-mini's casual style | `app` |
| `vocabulary_hints` | words the recognizer should expect, separated by commas; they never rewrite text | |

## How it behaves

- **Addresses:** connections are not encrypted, so only literal loopback and Tailscale addresses are
  accepted. Names are never looked up. `https://` and `wss://` are not supported.
- **Speech:** the server must speak stream-asr protocol 2 and hears English only; other languages stay
  local. It has one second to answer the key press and 2.5 seconds after the release (five more when it
  was busy). Screen words never leave the Mac.
- **Cleanup:** the text goes out with your spellings already applied. The answer keeps the server's
  capitals and punctuation. A refused, cut or empty answer falls back to the local cleanup. Modes with
  cleanup off, or with the Verbatim style, send nothing.
- **Cleaning while you speak:** with streaming speech and S1-mini, settled sentences are cleaned during the
  dictation. After the release Hex asks again for the few words the model was least sure of and lets it
  write only the rest. This needs a server that continues a trailing assistant message and reports
  `logprobs`, as `llama-server` does; others get the whole text once.
- **Sending:** text a server wrote is never submitted automatically.

## Building and installing on macOS

```sh
scripts/install-toolchain.sh && scripts/bootstrap.sh
scripts/build-fork.sh        # .build/unsigned/Hex.app
```

`build-fork.sh` signs with a certificate it makes once, so later builds keep their macOS permissions.
The app takes the place of `/Applications/Hex.app`; quit Hex and keep a copy of the old one first. The
`+fork` version keeps the built-in updater off.

If a build ends with `source was superseded by a newer owner`, put Blood's store on a local disk with
`BLOOD_DB=/path/to/store`.

## Updating

Merge upstream's `blood` branch, raise `version:` above, and run `scripts/test.sh`. The fork lives in
`src/remote/`, `src/host/remote.blood`, `libs/hex_net/remote_*.blood` and `ws_frame.blood`; elsewhere it
only adds single calls. With real servers, `src/remote/live_tests.blood` runs whole dictations:

```sh
HEX_REMOTE_WAV=clip-16k.wav HEX_REMOTE_SPEECH_URL=ws://... HEX_REMOTE_CLEANUP_URL=http://... \
  .toolchain/blood-0.0.23 test src/remote/live_tests.blood
```
