#!/usr/bin/env bash
# Builds the fork's Hex.app (macOS, Apple silicon) and signs it with a lasting local certificate.
#
# macOS ties Microphone and Accessibility grants to "anomaly.hex signed by this certificate", which
# every later build meets, so an update costs no new grants. The key lives in its own keychain in
# ~/.config/hex-signing; losing it costs one more grant. The `+fork` version keeps upstream's
# updater from replacing the build.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
DIR="$HOME/.config/hex-signing"; KEYCHAIN="$DIR/hex-signing.keychain-db"; NAME='Hex local build'
if [ ! -f "$KEYCHAIN" ]; then
  umask 077; mkdir -p "$DIR"; TMP="$(mktemp -d)"; trap 'rm -rf "$TMP"' EXIT
  /usr/bin/openssl rand -hex 24 > "$DIR/password"
  printf '%s\n' '[req]' 'distinguished_name=dn' 'x509_extensions=ext' 'prompt=no' '[dn]' "CN=$NAME" '[ext]' \
    'basicConstraints=critical,CA:false' 'keyUsage=critical,digitalSignature' 'extendedKeyUsage=critical,codeSigning' > "$TMP/conf"
  /usr/bin/openssl req -x509 -newkey rsa:2048 -nodes -days 7300 -config "$TMP/conf" -keyout "$TMP/key.pem" -out "$TMP/cert.pem" 2>/dev/null
  /usr/bin/openssl pkcs12 -export -inkey "$TMP/key.pem" -in "$TMP/cert.pem" -out "$TMP/id.p12" -passout "file:$DIR/password"
  PASSWORD="$(cat "$DIR/password")"
  security create-keychain -p "$PASSWORD" "$KEYCHAIN.new"
  security set-keychain-settings "$KEYCHAIN.new"
  security import "$TMP/id.p12" -k "$KEYCHAIN.new" -P "$PASSWORD" -T /usr/bin/codesign >/dev/null
  security set-key-partition-list -S apple-tool:,apple: -s -k "$PASSWORD" "$KEYCHAIN.new" >/dev/null
  mv "$KEYCHAIN.new" "$KEYCHAIN"
fi
VERSION="$(sed -nE 's/^version: *([^ ]+).*/\1/p' FORK.md | head -n 1)"
"$ROOT/scripts/build.sh" --release --fast --unsigned --name Hex --id anomaly.hex --version "${VERSION:?FORK.md names no version}"
APP="$ROOT/.build/unsigned/Hex.app"
# Upstream says "Audio stays on this Mac", which a speech server makes untrue.
plutil -replace NSMicrophoneUsageDescription -string "Hex uses your microphone to dictate text and to record your side of meetings. If you set a speech server, dictation audio goes there." "$APP/Contents/Info.plist"
security unlock-keychain -p "$(cat "$DIR/password")" "$KEYCHAIN"
SHA="$(security find-certificate -c "$NAME" -Z "$KEYCHAIN" | sed -n 's/^SHA-1 hash: //p')"
sign() { codesign --force --timestamp=none --keychain "$KEYCHAIN" --sign "$SHA" "$@"; }
sign "$APP/Contents/Frameworks/libhex_dsp.dylib"
sign --entitlements "$ROOT/scripts/entitlements-release.plist" --identifier anomaly.hex "$APP"
codesign --verify --deep --strict "$APP"
codesign -d -r- "$APP"
echo "build-fork.sh: $APP"
