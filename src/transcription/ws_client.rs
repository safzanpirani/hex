//! Minimal, zero-dependency RFC 6455 WebSocket client (`ws://`) for remote
//! streaming speech-to-text over Tailscale and localhost, with absolute
//! deadlines over DNS, connect, upgrade, framing, and teardown.

use std::io::{self, Read, Write};
use std::net::{SocketAddr, TcpStream, ToSocketAddrs};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, mpsc};
use std::thread;
use std::time::{Duration, Instant};

use url::Host;

const WS_GUID: &str = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11";
const MAX_FRAME_BYTES: usize = 16 * 1024 * 1024;
const MAX_HANDSHAKE_BYTES: usize = 16 * 1024;
const POLL_SLICE: Duration = Duration::from_millis(25);
const DEFAULT_FRAME_TIMEOUT: Duration = Duration::from_secs(2);
const REASSEMBLY_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Debug, Eq, PartialEq)]
pub(crate) enum Message {
    Text(String),
    Binary(Vec<u8>),
    Ping(Vec<u8>),
    Pong(Vec<u8>),
    Close(Option<u16>),
}

/// Lock-free socket shutdown handle that interrupts blocked reads and writes
/// immediately without contending on the writer mutex.
#[derive(Clone)]
pub(crate) struct WsShutdown {
    stream: Arc<TcpStream>,
}

impl WsShutdown {
    pub(crate) fn shutdown(&self) {
        let _ = self.stream.shutdown(std::net::Shutdown::Both);
    }
}

pub(crate) struct WsWriter {
    stream: TcpStream,
}

pub(crate) struct WsReader {
    stream: TcpStream,
    buffered: Vec<u8>,
    offset: usize,
    assembled_opcode: Option<u8>,
    assembled: Vec<u8>,
    reassembly_deadline: Option<Instant>,
}

/// Connects to a `ws://` URL within one absolute `connect_timeout` covering DNS
/// resolution, TCP connect, and the RFC 6455 upgrade handshake. Splits the
/// socket into writer, reader, and lock-free shutdown handles.
pub(crate) fn connect(
    raw_url: &str,
    allow_plaintext: bool,
    bearer_token: Option<&str>,
    connect_timeout: Duration,
    io_timeout: Duration,
    is_cancelled: impl Fn() -> bool,
) -> Result<(WsWriter, WsReader, WsShutdown), String> {
    let deadline = Instant::now() + connect_timeout;
    let url = crate::app_settings::validate_ws_url(raw_url, allow_plaintext)?;
    if let Some(token) = bearer_token {
        crate::app_settings::validate_bearer_token(token)?;
    }
    if is_cancelled() {
        return Err("WebSocket connection cancelled".into());
    }
    let host_str = url
        .host_str()
        .ok_or_else(|| "WebSocket URL is missing a host".to_owned())?;
    let port = url.port_or_known_default().unwrap_or(80);

    let addrs = resolve_url_host(&url, port, deadline, &is_cancelled)?;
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

    let mut stream = connect_addrs(&addrs, deadline, &is_cancelled)?;
    let _ = stream.set_nodelay(true);

    let mut nonce = [0u8; 16];
    getrandom::fill(&mut nonce).map_err(|_| "could not generate WebSocket key".to_owned())?;
    let ws_key = base64_encode(&nonce);
    let path = match url.query() {
        Some(query) => format!("{}?{query}", url.path()),
        None => url.path().to_owned(),
    };
    let host_header = match url.port() {
        Some(explicit) => format!("{host_str}:{explicit}"),
        None => host_str.to_owned(),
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

    write_all_deadline(&mut stream, request.as_bytes(), deadline, &is_cancelled)
        .map_err(|reason| format!("WebSocket handshake write failed: {reason}"))?;

    let (headers, residual) = read_handshake_response(&mut stream, deadline, &is_cancelled)?;
    verify_handshake(&headers, &ws_key)?;

    let _ = stream.set_read_timeout(Some(io_timeout));
    let _ = stream.set_write_timeout(Some(io_timeout));
    let read_stream = stream
        .try_clone()
        .map_err(|_| "failed to clone WebSocket reader socket".to_owned())?;
    let shutdown_stream = stream
        .try_clone()
        .map_err(|_| "failed to clone WebSocket shutdown socket".to_owned())?;
    Ok((
        WsWriter { stream },
        WsReader {
            stream: read_stream,
            buffered: residual,
            offset: 0,
            assembled_opcode: None,
            assembled: Vec::new(),
            reassembly_deadline: None,
        },
        WsShutdown {
            stream: Arc::new(shutdown_stream),
        },
    ))
}

fn resolve_url_host(
    url: &url::Url,
    port: u16,
    deadline: Instant,
    is_cancelled: &impl Fn() -> bool,
) -> Result<Vec<SocketAddr>, String> {
    match url.host() {
        Some(Host::Ipv4(ip)) => Ok(vec![SocketAddr::new(ip.into(), port)]),
        Some(Host::Ipv6(ip)) => Ok(vec![SocketAddr::new(ip.into(), port)]),
        Some(Host::Domain(domain)) => {
            let owned_domain = domain.to_owned();
            resolve_with_deadline(deadline, is_cancelled, move || {
                (owned_domain.as_str(), port)
                    .to_socket_addrs()
                    .map(Iterator::collect)
                    .map_err(|_| "could not resolve WebSocket host".to_owned())
            })
        }
        None => Err("WebSocket URL is missing a host".into()),
    }
}

fn resolve_with_deadline<F>(
    deadline: Instant,
    is_cancelled: &impl Fn() -> bool,
    lookup: F,
) -> Result<Vec<SocketAddr>, String>
where
    F: FnOnce() -> Result<Vec<SocketAddr>, String> + Send + 'static,
{
    let (tx, rx) = mpsc::channel();
    thread::Builder::new()
        .name("ws-dns-lookup".into())
        .spawn(move || {
            let _ = tx.send(lookup());
        })
        .map_err(|_| "could not spawn WebSocket DNS resolver".to_owned())?;

    loop {
        if is_cancelled() {
            return Err("WebSocket DNS resolution cancelled".into());
        }
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err("WebSocket DNS resolution timed out".into());
        }
        match rx.recv_timeout(remaining.min(POLL_SLICE)) {
            Ok(result) => return result,
            Err(mpsc::RecvTimeoutError::Timeout) => continue,
            Err(mpsc::RecvTimeoutError::Disconnected) => {
                return Err("WebSocket DNS resolver stopped unexpectedly".into());
            }
        }
    }
}

fn connect_addrs(
    addrs: &[SocketAddr],
    deadline: Instant,
    is_cancelled: &impl Fn() -> bool,
) -> Result<TcpStream, String> {
    let mut last_err = "could not connect to WebSocket server".to_owned();
    for &addr in addrs {
        if is_cancelled() {
            return Err("WebSocket connection cancelled".into());
        }
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err("WebSocket connect timed out".into());
        }
        match TcpStream::connect_timeout(&addr, remaining) {
            Ok(stream) => return Ok(stream),
            Err(error) if error.kind() == io::ErrorKind::TimedOut => {
                last_err = "WebSocket connect timed out".into();
            }
            Err(_) => {
                last_err = "could not connect to WebSocket server".into();
            }
        }
    }
    Err(last_err)
}

fn write_all_deadline(
    stream: &mut TcpStream,
    bytes: &[u8],
    deadline: Instant,
    is_cancelled: &impl Fn() -> bool,
) -> Result<(), String> {
    let mut written = 0;
    while written < bytes.len() {
        if is_cancelled() {
            return Err("cancelled".into());
        }
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err("timed out".into());
        }
        let _ = stream.set_write_timeout(Some(remaining.min(POLL_SLICE)));
        match stream.write(&bytes[written..]) {
            Ok(0) => return Err("socket closed during write".into()),
            Ok(n) => written += n,
            Err(error)
                if matches!(
                    error.kind(),
                    io::ErrorKind::WouldBlock
                        | io::ErrorKind::TimedOut
                        | io::ErrorKind::Interrupted
                ) =>
            {
                continue;
            }
            Err(_) => return Err("I/O write failed".into()),
        }
    }
    Ok(())
}

impl WsWriter {
    pub(crate) fn send_text_until(
        &mut self,
        text: &str,
        deadline: Instant,
        stop: &AtomicBool,
    ) -> Result<(), String> {
        self.write_frame_until(0x1, text.as_bytes(), deadline, stop)
    }

    pub(crate) fn send_binary_until(
        &mut self,
        payload: &[u8],
        deadline: Instant,
        stop: &AtomicBool,
    ) -> Result<(), String> {
        self.write_frame_until(0x2, payload, deadline, stop)
    }

    pub(crate) fn send_pong_until(
        &mut self,
        payload: &[u8],
        deadline: Instant,
        stop: &AtomicBool,
    ) -> Result<(), String> {
        if payload.len() > 125 {
            return Err("WebSocket pong payload exceeds 125 bytes".into());
        }
        self.write_frame_until(0xA, payload, deadline, stop)
    }

    pub(crate) fn send_close_code_until(
        &mut self,
        code: Option<u16>,
        deadline: Instant,
        stop: &AtomicBool,
    ) -> Result<(), String> {
        match code {
            Some(c) => self.write_frame_until(0x8, &c.to_be_bytes(), deadline, stop),
            None => self.write_frame_until(0x8, &[], deadline, stop),
        }
    }

    pub(crate) fn send_text(&mut self, text: &str) -> Result<(), String> {
        let stop = AtomicBool::new(false);
        self.send_text_until(text, Instant::now() + Duration::from_secs(2), &stop)
    }

    pub(crate) fn send_binary(&mut self, payload: &[u8]) -> Result<(), String> {
        let stop = AtomicBool::new(false);
        self.send_binary_until(payload, Instant::now() + Duration::from_secs(2), &stop)
    }

    pub(crate) fn send_pong(&mut self, payload: &[u8]) -> Result<(), String> {
        let stop = AtomicBool::new(false);
        self.send_pong_until(payload, Instant::now() + Duration::from_secs(2), &stop)
    }

    pub(crate) fn send_close(&mut self) -> Result<(), String> {
        let stop = AtomicBool::new(false);
        self.send_close_code_until(
            Some(1000),
            Instant::now() + Duration::from_millis(200),
            &stop,
        )
    }

    pub(crate) fn shutdown(&mut self) {
        let _ = self.stream.shutdown(std::net::Shutdown::Both);
    }

    fn write_frame_until(
        &mut self,
        opcode: u8,
        payload: &[u8],
        deadline: Instant,
        stop: &AtomicBool,
    ) -> Result<(), String> {
        let mut mask = [0u8; 4];
        getrandom::fill(&mut mask).map_err(|_| "could not generate WebSocket mask".to_owned())?;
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
        write_all_deadline(&mut self.stream, &masked, deadline, &|| {
            stop.load(Ordering::Acquire)
        })
        .map_err(|reason| format!("WebSocket write failed: {reason}"))
    }
}

impl WsReader {
    pub(crate) fn set_read_timeout(&self, timeout: Duration) {
        let _ = self.stream.set_read_timeout(Some(timeout));
    }

    /// Reads the next complete WebSocket message, preserving in-progress
    /// fragmented messages across interleaved Ping/Pong control frames and
    /// enforcing bounded deadlines on partial frames and reassembly.
    pub(crate) fn read_message(&mut self, stop: &AtomicBool) -> Result<Option<Message>, String> {
        self.read_message_with_timeout(stop, DEFAULT_FRAME_TIMEOUT)
    }

    pub(crate) fn read_message_with_timeout(
        &mut self,
        stop: &AtomicBool,
        frame_timeout: Duration,
    ) -> Result<Option<Message>, String> {
        loop {
            if stop.load(Ordering::Acquire) {
                return Err("WebSocket reader stopped".into());
            }
            if let Some(deadline) = self.reassembly_deadline
                && Instant::now() >= deadline
            {
                return Err("WebSocket fragmented message timed out".into());
            }
            let Some((fin, opcode, payload)) = self.read_frame(stop, frame_timeout)? else {
                if let Some(deadline) = self.reassembly_deadline
                    && Instant::now() >= deadline
                {
                    return Err("WebSocket fragmented message timed out".into());
                }
                return Ok(None);
            };
            match opcode {
                0x8 => {
                    let code = parse_close_payload(&payload)?;
                    return Ok(Some(Message::Close(code)));
                }
                0x9 => return Ok(Some(Message::Ping(payload))),
                0xA => return Ok(Some(Message::Pong(payload))),
                0x1 | 0x2 => {
                    if self.assembled_opcode.is_some() {
                        return Err(
                            "unexpected WebSocket data frame during fragmented message".into()
                        );
                    }
                    if fin {
                        return decode_data_message(opcode, payload).map(Some);
                    }
                    self.assembled_opcode = Some(opcode);
                    self.assembled = payload;
                    self.reassembly_deadline =
                        Some(Instant::now() + REASSEMBLY_TIMEOUT.max(frame_timeout));
                }
                0x0 => {
                    let Some(first) = self.assembled_opcode else {
                        return Err("unexpected WebSocket continuation frame".into());
                    };
                    if self.assembled.len().saturating_add(payload.len()) > MAX_FRAME_BYTES {
                        return Err("WebSocket message exceeded maximum size".into());
                    }
                    self.assembled.extend_from_slice(&payload);
                    if fin {
                        self.assembled_opcode = None;
                        self.reassembly_deadline = None;
                        let out = std::mem::take(&mut self.assembled);
                        return decode_data_message(first, out).map(Some);
                    }
                }
                _ => return Err("unsupported WebSocket opcode".into()),
            }
        }
    }

    fn read_frame(
        &mut self,
        stop: &AtomicBool,
        frame_timeout: Duration,
    ) -> Result<Option<(bool, u8, Vec<u8>)>, String> {
        let mut head = [0u8; 2];
        let mut frame_deadline: Option<Instant> = None;
        if !self.read_exact_bounded(&mut head, true, &mut frame_deadline, frame_timeout, stop)? {
            return Ok(None);
        }
        let fin = (head[0] & 0x80) != 0;
        let rsv = head[0] & 0x70;
        if rsv != 0 {
            return Err("WebSocket frame has non-zero reserved bits".into());
        }
        let opcode = head[0] & 0x0F;
        if !matches!(opcode, 0x0 | 0x1 | 0x2 | 0x8 | 0x9 | 0xA) {
            return Err("unsupported WebSocket opcode".into());
        }
        let masked = (head[1] & 0x80) != 0;
        if masked {
            return Err("WebSocket server sent masked frame".into());
        }
        let len_code = head[1] & 0x7F;
        let is_control = opcode >= 0x8;
        if is_control {
            if !fin {
                return Err("fragmented WebSocket control frame".into());
            }
            if len_code > 125 {
                return Err("oversized WebSocket control frame".into());
            }
        }
        let len = match len_code {
            0..=125 => usize::from(len_code),
            126 => {
                let mut ext = [0u8; 2];
                self.read_exact_bounded(&mut ext, false, &mut frame_deadline, frame_timeout, stop)?;
                let value = u16::from_be_bytes(ext);
                if value < 126 {
                    return Err("non-canonical WebSocket 16-bit frame length".into());
                }
                usize::from(value)
            }
            127 => {
                let mut ext = [0u8; 8];
                self.read_exact_bounded(&mut ext, false, &mut frame_deadline, frame_timeout, stop)?;
                let value = u64::from_be_bytes(ext);
                if (value & (1u64 << 63)) != 0 || value <= u64::from(u16::MAX) {
                    return Err("non-canonical WebSocket 64-bit frame length".into());
                }
                usize::try_from(value).map_err(|_| "WebSocket frame length overflow".to_owned())?
            }
            _ => unreachable!(),
        };
        if len > MAX_FRAME_BYTES {
            return Err("WebSocket frame exceeded maximum size".into());
        }
        let mut payload = vec![0u8; len];
        if len > 0 {
            self.read_exact_bounded(
                &mut payload,
                false,
                &mut frame_deadline,
                frame_timeout,
                stop,
            )?;
        }
        Ok(Some((fin, opcode, payload)))
    }

    fn read_exact_bounded(
        &mut self,
        buf: &mut [u8],
        allow_idle_timeout: bool,
        frame_deadline: &mut Option<Instant>,
        frame_timeout: Duration,
        stop: &AtomicBool,
    ) -> Result<bool, String> {
        let mut filled = 0;
        while filled < buf.len() {
            if stop.load(Ordering::Acquire) {
                return Err("WebSocket reader stopped".into());
            }
            if self.offset < self.buffered.len() {
                let avail = self.buffered.len() - self.offset;
                let take = avail.min(buf.len() - filled);
                buf[filled..filled + take]
                    .copy_from_slice(&self.buffered[self.offset..self.offset + take]);
                self.offset += take;
                filled += take;
                if frame_deadline.is_none() {
                    *frame_deadline = Some(Instant::now() + frame_timeout);
                }
                if self.offset == self.buffered.len() {
                    self.buffered.clear();
                    self.offset = 0;
                }
                continue;
            }
            if let Some(deadline) = *frame_deadline {
                let remaining = deadline.saturating_duration_since(Instant::now());
                if remaining.is_zero() {
                    return Err("WebSocket partial frame read timed out".into());
                }
                let _ = self
                    .stream
                    .set_read_timeout(Some(remaining.min(POLL_SLICE)));
            }
            match self.stream.read(&mut buf[filled..]) {
                Ok(0) => return Err("WebSocket closed by server".into()),
                Ok(n) => {
                    filled += n;
                    if frame_deadline.is_none() {
                        *frame_deadline = Some(Instant::now() + frame_timeout);
                    }
                }
                Err(error)
                    if matches!(
                        error.kind(),
                        io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut
                    ) =>
                {
                    if filled == 0 && allow_idle_timeout {
                        return Ok(false);
                    }
                    let deadline =
                        *frame_deadline.get_or_insert_with(|| Instant::now() + frame_timeout);
                    if Instant::now() >= deadline {
                        return Err("WebSocket partial frame read timed out".into());
                    }
                }
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                Err(_) => return Err("WebSocket read failed".into()),
            }
        }
        Ok(true)
    }
}

fn parse_close_payload(payload: &[u8]) -> Result<Option<u16>, String> {
    match payload.len() {
        0 => Ok(None),
        1 => Err("invalid WebSocket close payload length".into()),
        _ => {
            let code = u16::from_be_bytes([payload[0], payload[1]]);
            if !is_valid_close_code(code) {
                return Err("invalid WebSocket close status code".into());
            }
            if std::str::from_utf8(&payload[2..]).is_err() {
                return Err("WebSocket close reason was not valid UTF-8".into());
            }
            Ok(Some(code))
        }
    }
}

fn is_valid_close_code(code: u16) -> bool {
    matches!(
        code,
        1000..=1003 | 1007..=1014 | 3000..=4999
    )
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

fn read_handshake_response(
    stream: &mut TcpStream,
    deadline: Instant,
    is_cancelled: &impl Fn() -> bool,
) -> Result<(String, Vec<u8>), String> {
    let mut response = Vec::with_capacity(512);
    let mut chunk = [0u8; 512];
    loop {
        if is_cancelled() {
            return Err("WebSocket handshake cancelled".into());
        }
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err("WebSocket handshake timed out".into());
        }
        let _ = stream.set_read_timeout(Some(remaining.min(POLL_SLICE)));
        match stream.read(&mut chunk) {
            Ok(0) => return Err("server closed connection during WebSocket handshake".into()),
            Ok(n) => {
                response.extend_from_slice(&chunk[..n]);
                if let Some(end) = response.windows(4).position(|window| window == b"\r\n\r\n") {
                    let header_end = end + 4;
                    let headers =
                        String::from_utf8(response[..header_end].to_vec()).map_err(|_| {
                            "WebSocket handshake headers were not valid UTF-8".to_owned()
                        })?;
                    let residual = response[header_end..].to_vec();
                    return Ok((headers, residual));
                }
                if response.len() > MAX_HANDSHAKE_BYTES {
                    return Err("WebSocket handshake response headers too large".into());
                }
            }
            Err(error)
                if matches!(
                    error.kind(),
                    io::ErrorKind::WouldBlock
                        | io::ErrorKind::TimedOut
                        | io::ErrorKind::Interrupted
                ) =>
            {
                continue;
            }
            Err(_) => return Err("WebSocket handshake read failed".into()),
        }
    }
}

fn verify_handshake(headers: &str, ws_key: &str) -> Result<(), String> {
    let mut lines = headers.split("\r\n");
    let status = lines.next().unwrap_or_default();
    let mut parts = status.split(' ');
    let version = parts.next().unwrap_or_default();
    let code = parts.next().unwrap_or_default();
    if !version.starts_with("HTTP/1.") || version.len() != 8 || version.as_bytes()[7] < b'1' {
        return Err("WebSocket upgrade rejected (invalid HTTP status line)".into());
    }
    if code != "101" {
        if code.len() == 3 && code.bytes().all(|b| b.is_ascii_digit()) {
            return Err(format!("WebSocket upgrade rejected (HTTP {code})"));
        }
        return Err("WebSocket upgrade rejected (invalid status code)".into());
    }

    let expected = accept_key(ws_key);
    let mut accept: Option<&str> = None;
    let mut accept_count = 0_usize;
    let mut has_upgrade_ws = false;
    let mut has_conn_upgrade = false;
    for line in lines {
        if line.is_empty() {
            break;
        }
        let Some((name, value)) = line.split_once(':') else {
            continue;
        };
        let header_name = name.trim();
        if header_name.eq_ignore_ascii_case("sec-websocket-accept") {
            accept_count += 1;
            accept = Some(value.trim());
        } else if header_name.eq_ignore_ascii_case("upgrade") {
            if value
                .split(',')
                .any(|token| token.trim().eq_ignore_ascii_case("websocket"))
            {
                has_upgrade_ws = true;
            }
        } else if header_name.eq_ignore_ascii_case("connection")
            && value
                .split(',')
                .any(|token| token.trim().eq_ignore_ascii_case("upgrade"))
        {
            has_conn_upgrade = true;
        }
    }
    if !has_upgrade_ws {
        return Err("WebSocket server response missing Upgrade: websocket header".into());
    }
    if !has_conn_upgrade {
        return Err("WebSocket server response missing Connection: Upgrade header".into());
    }
    if accept_count != 1 || accept != Some(expected.as_str()) {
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
    use std::net::TcpListener;

    use super::*;

    fn handshake_accept(sock: &mut TcpStream) {
        let mut req = Vec::new();
        let mut buf = [0u8; 1024];
        while !req.windows(4).any(|w| w == b"\r\n\r\n") {
            let n = sock.read(&mut buf).unwrap();
            assert!(n > 0);
            req.extend_from_slice(&buf[..n]);
        }
        let text = String::from_utf8_lossy(&req);
        let key = text
            .lines()
            .find_map(|line| {
                let (k, v) = line.split_once(':')?;
                k.trim()
                    .eq_ignore_ascii_case("sec-websocket-key")
                    .then(|| v.trim().to_owned())
            })
            .unwrap();
        let accept = accept_key(&key);
        let resp = format!(
            "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: {accept}\r\n\r\n"
        );
        sock.write_all(resp.as_bytes()).unwrap();
    }

    fn connect_mock(port: u16) -> (WsWriter, WsReader, WsShutdown) {
        connect(
            &format!("ws://127.0.0.1:{port}/v1/stream"),
            true,
            None,
            Duration::from_secs(1),
            Duration::from_millis(50),
            || false,
        )
        .unwrap()
    }

    #[test]
    fn rfc6455_example_accept_key_matches_spec() {
        assert_eq!(
            accept_key("dGhlIHNhbXBsZSBub25jZQ=="),
            "s3pPLMBiTxaQ9kYGzzhZRbK+xOo="
        );
    }

    #[test]
    fn rejects_unsupported_schemes_and_plaintext_without_opt_in() {
        let err = connect(
            "https://127.0.0.1:8096",
            true,
            None,
            Duration::from_millis(100),
            Duration::from_millis(100),
            || false,
        )
        .err()
        .unwrap();
        assert!(err.contains("unsupported WebSocket scheme"));

        let err = connect(
            "ws://127.0.0.1:8096",
            false,
            None,
            Duration::from_millis(100),
            Duration::from_millis(100),
            || false,
        )
        .err()
        .unwrap();
        assert!(err.contains("allow_plaintext"));

        // Non-tailscale/non-loopback IP rejected even when allow_plaintext=true
        let err = connect(
            "ws://8.8.8.8:8096",
            true,
            None,
            Duration::from_millis(100),
            Duration::from_millis(100),
            || false,
        )
        .err()
        .unwrap();
        assert!(err.contains("Tailscale"), "got: {err}");
    }

    #[test]
    fn handshake_verifies_exact_status_and_upgrade_and_connection_headers() {
        let key = "dGhlIHNhbXBsZSBub25jZQ==";
        let accept = accept_key(key);

        // Substring 101 in reason phrase must NOT pass!
        let fake_status = format!(
            "HTTP/1.1 200 OK 101 fake\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: {accept}\r\n\r\n"
        );
        let err = verify_handshake(&fake_status, key).unwrap_err();
        assert!(err.contains("HTTP 200"), "got: {err}");
        assert!(
            !err.contains("fake"),
            "must not leak peer status text: {err}"
        );

        // Missing Upgrade: websocket
        let no_upgrade = format!(
            "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: {accept}\r\n\r\n"
        );
        assert!(verify_handshake(&no_upgrade, key).is_err());

        // Missing Connection: Upgrade
        let no_conn = format!(
            "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nSec-WebSocket-Accept: {accept}\r\n\r\n"
        );
        assert!(verify_handshake(&no_conn, key).is_err());

        // Valid multi-token headers pass
        let ok = format!(
            "HTTP/1.1 101 Switching Protocols\r\nUpgrade: h2c, WebSocket\r\nConnection: keep-alive, Upgrade\r\nSec-WebSocket-Accept: {accept}\r\n\r\n"
        );
        assert!(verify_handshake(&ok, key).is_ok());
    }

    #[test]
    fn ping_between_fragments_preserves_fragmented_text_message() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = thread::spawn(move || {
            let (mut sock, _) = listener.accept().unwrap();
            handshake_accept(&mut sock);
            // Fragment 1: FIN=0, opcode=0x1, "Hel"
            sock.write_all(&[0x01, 0x03, b'H', b'e', b'l']).unwrap();
            // Interleaved Ping: FIN=1, opcode=0x9, "hi"
            sock.write_all(&[0x89, 0x02, b'h', b'i']).unwrap();
            // Fragment 2: FIN=1, opcode=0x0, "lo"
            sock.write_all(&[0x80, 0x02, b'l', b'o']).unwrap();
            // Close with status code 1000
            sock.write_all(&[0x88, 0x02, 0x03, 0xE8]).unwrap();
        });

        let (_writer, mut reader, _shutdown) = connect_mock(port);
        let stop = AtomicBool::new(false);
        assert_eq!(
            reader.read_message(&stop).unwrap(),
            Some(Message::Ping(b"hi".to_vec()))
        );
        assert_eq!(
            reader.read_message(&stop).unwrap(),
            Some(Message::Text("Hello".into()))
        );
        assert_eq!(
            reader.read_message(&stop).unwrap(),
            Some(Message::Close(Some(1000)))
        );
        server.join().unwrap();
    }

    #[test]
    fn rejects_rfc6455_framing_violations() {
        let bad_frames: &[(&str, &[u8])] = &[
            // Masked server frame
            ("masked", &[0x81, 0x82, 1, 2, 3, 4, 0, 0]),
            // Non-zero RSV1 bit
            ("rsv1", &[0xC1, 0x00]),
            // Fragmented control frame (Ping FIN=0)
            ("frag_ctrl", &[0x09, 0x00]),
            // Oversized control frame (Ping len_code=126)
            ("big_ctrl", &[0x89, 126, 0x00, 0x7E]),
            // Non-canonical 16-bit length (value 125 encoded with 126)
            ("noncanon_16", &[0x82, 126, 0x00, 0x7D]),
            // Non-canonical 64-bit length (value 1000 encoded with 127)
            ("noncanon_64", &[0x82, 127, 0, 0, 0, 0, 0, 0, 0x03, 0xE8]),
            // Close payload of length 1
            ("close_len_1", &[0x88, 0x01, 0x03]),
            // Invalid close status code 1005
            ("close_code_1005", &[0x88, 0x02, 0x03, 0xED]),
        ];

        for (label, frame) in bad_frames {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let port = listener.local_addr().unwrap().port();
            let payload = frame.to_vec();
            let server = thread::spawn(move || {
                let (mut sock, _) = listener.accept().unwrap();
                handshake_accept(&mut sock);
                let _ = sock.write_all(&payload);
            });
            let (_writer, mut reader, _shutdown) = connect_mock(port);
            let stop = AtomicBool::new(false);
            let err = reader.read_message(&stop).unwrap_err();
            assert!(!err.is_empty(), "expected error for {label}");
            server.join().unwrap();
        }
    }

    #[test]
    fn dns_stall_respects_absolute_deadline() {
        let started = Instant::now();
        let err = resolve_with_deadline(
            Instant::now() + Duration::from_millis(120),
            &|| false,
            || {
                thread::sleep(Duration::from_secs(2));
                Ok(Vec::new())
            },
        )
        .unwrap_err();
        let elapsed = started.elapsed();
        assert!(err.contains("DNS"), "got: {err}");
        assert!(
            elapsed < Duration::from_millis(400),
            "DNS stall was not bounded: {elapsed:?}"
        );
    }

    #[test]
    fn slow_trickle_handshake_and_partial_frame_respect_absolute_deadlines() {
        // 1. Slow-trickle handshake exceeds connect_timeout even with periodic bytes.
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = thread::spawn(move || {
            let (mut sock, _) = listener.accept().unwrap();
            for _ in 0..10 {
                if sock.write_all(b"H").is_err() {
                    break;
                }
                thread::sleep(Duration::from_millis(40));
            }
        });
        let started = Instant::now();
        let err = connect(
            &format!("ws://127.0.0.1:{port}/v1/stream"),
            true,
            None,
            Duration::from_millis(150),
            Duration::from_millis(50),
            || false,
        )
        .err()
        .unwrap();
        assert!(err.contains("timed out"), "got: {err}");
        assert!(started.elapsed() < Duration::from_millis(450));
        let _ = server.join();

        // 2. Partial frame stops mid-payload and MUST time out instead of looping forever.
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = thread::spawn(move || {
            let (mut sock, _) = listener.accept().unwrap();
            handshake_accept(&mut sock);
            // Claim 10-byte text frame, send only 2 payload bytes and stall.
            let _ = sock.write_all(&[0x81, 0x0A, b'h', b'i']);
            thread::sleep(Duration::from_millis(500));
        });
        let (_writer, mut reader, _shutdown) = connect_mock(port);
        let stop = AtomicBool::new(false);
        let started = Instant::now();
        let err = reader
            .read_message_with_timeout(&stop, Duration::from_millis(150))
            .unwrap_err();
        assert!(err.contains("timed out"), "got: {err}");
        assert!(started.elapsed() < Duration::from_millis(450));
        let _ = server.join();
    }
}
