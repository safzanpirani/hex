//! Minimal, zero-dependency RFC 6455 WebSocket client (`ws://`) for remote
//! streaming speech-to-text over local networks and Tailscale.

use std::io::{self, Read, Write};
use std::net::{TcpStream, ToSocketAddrs};
use std::time::Duration;

const WS_GUID: &str = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11";
const MAX_FRAME_BYTES: usize = 16 * 1024 * 1024;
const MAX_HANDSHAKE_BYTES: usize = 16 * 1024;

#[derive(Debug, Eq, PartialEq)]
pub(crate) enum Message {
    Text(String),
    Binary(Vec<u8>),
    Ping(Vec<u8>),
    Pong(Vec<u8>),
    Close,
}

pub(crate) struct WsWriter {
    stream: TcpStream,
}

pub(crate) struct WsReader {
    stream: TcpStream,
    buffered: Vec<u8>,
    offset: usize,
}

/// Connects to a `ws://` URL, completes the RFC 6455 handshake, and splits
/// the socket into independent writer and reader halves.
pub(crate) fn connect(
    raw_url: &str,
    allow_plaintext: bool,
    bearer_token: Option<&str>,
    connect_timeout: Duration,
    io_timeout: Duration,
) -> Result<(WsWriter, WsReader), String> {
    let url = crate::app_settings::validate_ws_url(raw_url, allow_plaintext)?;
    if let Some(token) = bearer_token {
        crate::app_settings::validate_bearer_token(token)?;
    }
    let host = url
        .host_str()
        .ok_or_else(|| "WebSocket URL is missing a host".to_owned())?;
    let port = url.port_or_known_default().unwrap_or(80);
    let addrs: Vec<_> = format!("{host}:{port}")
        .to_socket_addrs()
        .map_err(|_| "could not resolve WebSocket host".to_owned())?
        .collect();
    if addrs.is_empty() {
        return Err("no address resolved for WebSocket host".into());
    }
    if !addrs
        .iter()
        .all(|addr| crate::app_settings::is_plaintext_allowed_ip(addr.ip()))
    {
        return Err(
            "plaintext ws:// is only allowed to Tailscale (100.64.0.0/10) or loopback".into(),
        );
    }
    let addr = addrs[0];

    let mut stream = TcpStream::connect_timeout(&addr, connect_timeout)
        .map_err(|error| format!("could not connect to {host}:{port}: {error}"))?;
    let _ = stream.set_nodelay(true);
    let _ = stream.set_read_timeout(Some(connect_timeout));
    let _ = stream.set_write_timeout(Some(io_timeout));

    let mut nonce = [0u8; 16];
    getrandom::fill(&mut nonce)
        .map_err(|error| format!("could not generate WebSocket key: {error}"))?;
    let ws_key = base64_encode(&nonce);
    let path = match url.query() {
        Some(query) => format!("{}?{query}", url.path()),
        None => url.path().to_owned(),
    };
    let host_header = match url.port() {
        Some(explicit) => format!("{host}:{explicit}"),
        None => host.to_owned(),
    };
    let mut request = format!(
        "GET {path} HTTP/1.1\r\n\
         Host: {host_header}\r\n\
         Upgrade: websocket\r\n\
         Connection: Upgrade\r\n\
         Sec-WebSocket-Key: {ws_key}\r\n\
         Sec-WebSocket-Version: 13\r\n"
    );
    if let Some(token) = bearer_token
        .map(str::trim)
        .filter(|token| !token.is_empty())
    {
        request.push_str(&format!("Authorization: Bearer {token}\r\n"));
    }
    request.push_str("\r\n");

    stream
        .write_all(request.as_bytes())
        .map_err(|error| format!("failed to send WebSocket handshake: {error}"))?;
    stream
        .flush()
        .map_err(|error| format!("failed to flush WebSocket handshake: {error}"))?;

    let (headers, residual) = read_handshake_response(&mut stream)?;
    verify_handshake(&headers, &ws_key)?;

    let _ = stream.set_read_timeout(Some(io_timeout));
    let read_stream = stream
        .try_clone()
        .map_err(|error| format!("failed to clone WebSocket socket: {error}"))?;
    Ok((
        WsWriter { stream },
        WsReader {
            stream: read_stream,
            buffered: residual,
            offset: 0,
        },
    ))
}

impl WsWriter {
    pub(crate) fn send_text(&mut self, text: &str) -> Result<(), String> {
        self.write_frame(0x1, text.as_bytes())
    }

    pub(crate) fn send_binary(&mut self, payload: &[u8]) -> Result<(), String> {
        self.write_frame(0x2, payload)
    }

    pub(crate) fn send_pong(&mut self, payload: &[u8]) -> Result<(), String> {
        self.write_frame(0xA, payload)
    }

    pub(crate) fn send_close(&mut self) -> Result<(), String> {
        self.write_frame(0x8, &[])
    }

    pub(crate) fn shutdown(&mut self) {
        let _ = self.stream.shutdown(std::net::Shutdown::Both);
    }

    fn write_frame(&mut self, opcode: u8, payload: &[u8]) -> Result<(), String> {
        let mut mask = [0u8; 4];
        getrandom::fill(&mut mask)
            .map_err(|error| format!("could not generate WebSocket mask: {error}"))?;
        let mut header = Vec::with_capacity(14);
        header.push(0x80 | (opcode & 0x0F));
        let len = payload.len();
        if len < 126 {
            header.push(0x80 | len as u8);
        } else if len <= u16::MAX as usize {
            header.push(0x80 | 126);
            header.extend_from_slice(&(len as u16).to_be_bytes());
        } else {
            header.push(0x80 | 127);
            header.extend_from_slice(&(len as u64).to_be_bytes());
        }
        header.extend_from_slice(&mask);

        let mut masked = Vec::with_capacity(header.len() + len);
        masked.extend_from_slice(&header);
        for (i, &byte) in payload.iter().enumerate() {
            masked.push(byte ^ mask[i & 3]);
        }
        self.stream
            .write_all(&masked)
            .map_err(|error| format!("WebSocket write failed: {error}"))?;
        Ok(())
    }
}

impl WsReader {
    pub(crate) fn set_read_timeout(&self, timeout: Duration) {
        let _ = self.stream.set_read_timeout(Some(timeout));
    }

    /// Reads the next complete WebSocket message, reassembling fragmented
    /// text/binary frames. Returns `Ok(None)` on a read timeout so callers can
    /// check shutdown flags without losing framing alignment.
    pub(crate) fn read_message(&mut self) -> Result<Option<Message>, String> {
        let mut assembled_opcode: Option<u8> = None;
        let mut assembled = Vec::new();
        loop {
            let Some((fin, opcode, payload)) = self.read_frame()? else {
                if assembled_opcode.is_some() {
                    continue;
                }
                return Ok(None);
            };
            match opcode {
                0x8 => return Ok(Some(Message::Close)),
                0x9 => return Ok(Some(Message::Ping(payload))),
                0xA => return Ok(Some(Message::Pong(payload))),
                0x1 | 0x2 => {
                    if fin {
                        return decode_data_message(opcode, payload).map(Some);
                    }
                    assembled_opcode = Some(opcode);
                    assembled = payload;
                }
                0x0 => {
                    let Some(first) = assembled_opcode else {
                        return Err("unexpected WebSocket continuation frame".into());
                    };
                    if assembled.len().saturating_add(payload.len()) > MAX_FRAME_BYTES {
                        return Err("WebSocket message exceeded maximum size".into());
                    }
                    assembled.extend_from_slice(&payload);
                    if fin {
                        let out = std::mem::take(&mut assembled);
                        return decode_data_message(first, out).map(Some);
                    }
                }
                other => return Err(format!("unsupported WebSocket opcode 0x{other:x}")),
            }
        }
    }

    fn read_frame(&mut self) -> Result<Option<(bool, u8, Vec<u8>)>, String> {
        let mut head = [0u8; 2];
        if !self.read_exact_or_timeout(&mut head, true)? {
            return Ok(None);
        }
        let fin = (head[0] & 0x80) != 0;
        let opcode = head[0] & 0x0F;
        let masked = (head[1] & 0x80) != 0;
        let len_code = head[1] & 0x7F;
        let len = match len_code {
            0..=125 => usize::from(len_code),
            126 => {
                let mut ext = [0u8; 2];
                self.read_exact_or_timeout(&mut ext, false)?;
                usize::from(u16::from_be_bytes(ext))
            }
            127 => {
                let mut ext = [0u8; 8];
                self.read_exact_or_timeout(&mut ext, false)?;
                usize::try_from(u64::from_be_bytes(ext))
                    .map_err(|_| "WebSocket frame length overflow".to_owned())?
            }
            _ => unreachable!(),
        };
        if len > MAX_FRAME_BYTES {
            return Err(format!("WebSocket frame too large ({len} bytes)"));
        }
        let mask = if masked {
            let mut key = [0u8; 4];
            self.read_exact_or_timeout(&mut key, false)?;
            Some(key)
        } else {
            None
        };
        let mut payload = vec![0u8; len];
        if len > 0 {
            self.read_exact_or_timeout(&mut payload, false)?;
        }
        if let Some(key) = mask {
            for (i, byte) in payload.iter_mut().enumerate() {
                *byte ^= key[i & 3];
            }
        }
        Ok(Some((fin, opcode, payload)))
    }

    fn read_exact_or_timeout(
        &mut self,
        buf: &mut [u8],
        allow_idle_timeout: bool,
    ) -> Result<bool, String> {
        let mut filled = 0;
        while filled < buf.len() {
            if self.offset < self.buffered.len() {
                let avail = self.buffered.len() - self.offset;
                let take = avail.min(buf.len() - filled);
                buf[filled..filled + take]
                    .copy_from_slice(&self.buffered[self.offset..self.offset + take]);
                self.offset += take;
                filled += take;
                if self.offset == self.buffered.len() {
                    self.buffered.clear();
                    self.offset = 0;
                }
                continue;
            }
            match self.stream.read(&mut buf[filled..]) {
                Ok(0) => return Err("WebSocket closed by server".into()),
                Ok(n) => filled += n,
                Err(error)
                    if matches!(
                        error.kind(),
                        io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut
                    ) =>
                {
                    if filled == 0 && allow_idle_timeout {
                        return Ok(false);
                    }
                    // Mid-frame: keep reading until the frame completes or EOF.
                }
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                Err(error) => return Err(format!("WebSocket read failed: {error}")),
            }
        }
        Ok(true)
    }
}

fn decode_data_message(opcode: u8, payload: Vec<u8>) -> Result<Message, String> {
    if opcode == 0x1 {
        String::from_utf8(payload)
            .map(Message::Text)
            .map_err(|_| "WebSocket text frame was not valid UTF-8".to_owned())
    } else {
        Ok(Message::Binary(payload))
    }
}

fn read_handshake_response(stream: &mut TcpStream) -> Result<(String, Vec<u8>), String> {
    let mut response = Vec::with_capacity(512);
    let mut chunk = [0u8; 512];
    loop {
        let n = stream
            .read(&mut chunk)
            .map_err(|error| format!("WebSocket handshake read failed: {error}"))?;
        if n == 0 {
            return Err("server closed connection during WebSocket handshake".into());
        }
        response.extend_from_slice(&chunk[..n]);
        if let Some(end) = response.windows(4).position(|window| window == b"\r\n\r\n") {
            let header_end = end + 4;
            let headers = String::from_utf8(response[..header_end].to_vec())
                .map_err(|_| "WebSocket handshake headers were not valid UTF-8".to_owned())?;
            let residual = response[header_end..].to_vec();
            return Ok((headers, residual));
        }
        if response.len() > MAX_HANDSHAKE_BYTES {
            return Err("WebSocket handshake response headers too large".into());
        }
    }
}

fn verify_handshake(headers: &str, ws_key: &str) -> Result<(), String> {
    let mut lines = headers.split("\r\n");
    let status = lines.next().unwrap_or_default();
    if !status.contains(" 101 ") {
        return Err(format!("WebSocket upgrade rejected: {status}"));
    }
    let expected = accept_key(ws_key);
    let mut accept = None;
    for line in lines {
        if let Some((name, value)) = line.split_once(':')
            && name.trim().eq_ignore_ascii_case("sec-websocket-accept")
        {
            accept = Some(value.trim());
        }
    }
    if accept != Some(expected.as_str()) {
        return Err("WebSocket server returned an invalid Sec-WebSocket-Accept header".into());
    }
    Ok(())
}

/// Computes RFC 6455 `Sec-WebSocket-Accept = base64(SHA-1(key || WS_GUID))`.
pub(crate) fn accept_key(ws_key: &str) -> String {
    let mut input = Vec::with_capacity(ws_key.len() + WS_GUID.len());
    input.extend_from_slice(ws_key.as_bytes());
    input.extend_from_slice(WS_GUID.as_bytes());
    base64_encode(&sha1(&input))
}

fn sha1(data: &[u8]) -> [u8; 20] {
    let mut h: [u32; 5] = [0x67452301, 0xEFCDAB89, 0x98BADCFE, 0x10325476, 0xC3D2E1F0];
    let bit_len = (data.len() as u64).wrapping_mul(8);
    let mut padded = data.to_vec();
    padded.push(0x80);
    while padded.len() % 64 != 56 {
        padded.push(0);
    }
    padded.extend_from_slice(&bit_len.to_be_bytes());

    for block in padded.as_chunks::<64>().0 {
        let mut w = [0u32; 80];
        for (i, word) in block.as_chunks::<4>().0.iter().enumerate() {
            w[i] = u32::from_be_bytes(*word);
        }
        for i in 16..80 {
            w[i] = (w[i - 3] ^ w[i - 8] ^ w[i - 14] ^ w[i - 16]).rotate_left(1);
        }
        let [mut a, mut b, mut c, mut d, mut e] = h;
        for (i, &wi) in w.iter().enumerate() {
            let (f, k) = match i {
                0..=19 => ((b & c) | ((!b) & d), 0x5A827999u32),
                20..=39 => (b ^ c ^ d, 0x6ED9EBA1u32),
                40..=59 => ((b & c) | (b & d) | (c & d), 0x8F1BBCDCu32),
                _ => (b ^ c ^ d, 0xCA62C1D6u32),
            };
            let temp = a
                .rotate_left(5)
                .wrapping_add(f)
                .wrapping_add(e)
                .wrapping_add(k)
                .wrapping_add(wi);
            e = d;
            d = c;
            c = b.rotate_left(30);
            b = a;
            a = temp;
        }
        h[0] = h[0].wrapping_add(a);
        h[1] = h[1].wrapping_add(b);
        h[2] = h[2].wrapping_add(c);
        h[3] = h[3].wrapping_add(d);
        h[4] = h[4].wrapping_add(e);
    }
    let mut out = [0u8; 20];
    for (i, word) in h.iter().enumerate() {
        out[i * 4..(i + 1) * 4].copy_from_slice(&word.to_be_bytes());
    }
    out
}

fn base64_encode(bytes: &[u8]) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(bytes.len().div_ceil(3) * 4);
    for chunk in bytes.chunks(3) {
        let b0 = u32::from(chunk[0]);
        let b1 = if chunk.len() > 1 {
            u32::from(chunk[1])
        } else {
            0
        };
        let b2 = if chunk.len() > 2 {
            u32::from(chunk[2])
        } else {
            0
        };
        let triple = (b0 << 16) | (b1 << 8) | b2;
        out.push(TABLE[((triple >> 18) & 0x3F) as usize] as char);
        out.push(TABLE[((triple >> 12) & 0x3F) as usize] as char);
        out.push(if chunk.len() > 1 {
            TABLE[((triple >> 6) & 0x3F) as usize] as char
        } else {
            '='
        });
        out.push(if chunk.len() > 2 {
            TABLE[(triple & 0x3F) as usize] as char
        } else {
            '='
        });
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rfc6455_example_accept_key_matches_spec() {
        assert_eq!(
            accept_key("dGhlIHNhbXBsZSBub25jZQ=="),
            "s3pPLMBiTxaQ9kYGzzhZRbK+xOo="
        );
    }

    #[test]
    fn rejects_unsupported_schemes() {
        let err = connect(
            "https://127.0.0.1:8096",
            true,
            None,
            Duration::from_millis(100),
            Duration::from_millis(100),
        )
        .err()
        .unwrap();
        assert!(err.contains("unsupported WebSocket scheme"));
    }
}
