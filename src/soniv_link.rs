//! Soniv Link: opt-in control of this player from another Soniv device on the same local
//! network. Off by default: while it's off, nothing listens, is advertised or runs.
//!
//! This computer listens and is found by mDNS; the other device connects. Only addresses on
//! the local network are answered, a few connections at a time. A pairing code derived from a
//! fresh Diffie-Hellman exchange is shown on *both* sides for the listener to compare; the
//! other side proves it saw the same code, and only then is it remembered. Everything after
//! pairing is sealed in authenticated, counted blocks, so nothing can be read, changed,
//! repeated or left out. Commands use the same JSON vocabulary as `remote.rs` (Stream Deck),
//! carried over this encrypted channel instead of `127.0.0.1`.
//!
//! Music hand-off and library sync are deliberately not part of v1. The log has ids, kinds
//! and counts, never a title, an address, a code or a key.

use std::collections::HashMap;
use std::io::ErrorKind;
use std::net::IpAddr;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use base64::Engine;
use base64::engine::general_purpose::STANDARD as BASE64;
use hmac::{Hmac, Mac};
use num_bigint::BigUint;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::Sha512;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Semaphore, oneshot, watch};
use tokio::time::{MissedTickBehavior, sleep, timeout};

use crate::airplay::pair::{self, Cipher};
use crate::remote::{self, Snapshot};

/// Where it listens, unless another program has the port: devices go by the port advertised.
const PORT: u16 = 26541;
const SERVICE: &str = "_soniv._tcp.local.";
/// What every connection opens with.
const PREAMBLE: [u8; 6] = *b"SONIV\x01";
const FILE: &str = "soniv_link.json";
const CODE_FOR: Duration = Duration::from_secs(120);
const TRIES: u8 = 5;
const HANDSHAKE: Duration = Duration::from_secs(10);
const SENDING: Duration = Duration::from_secs(5);
const QUIET: Duration = Duration::from_secs(20);
const GOODBYE: Duration = Duration::from_millis(500);
const CONNECTIONS: usize = 4;
/// Most bytes in one unsealed handshake line or one sealed message.
const MAX_PLAIN: usize = 4096;
const MAX_MESSAGE: usize = 64 * 1024;
/// How many lines a minute the log has at most about connections that were turned away.
const LINES: u32 = 6;

/// The code on show in the pairing dialog. `Waiting` until a device connects and the shared
/// secret (from which the code comes) exists.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CodeNow {
    Waiting { left: Duration },
    Good { digits: String, left: Duration },
    Out,
}

/// A remembered device, for the list in Settings.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PeerInfo {
    pub id: String,
    pub name: String,
    pub connected: bool,
    pub last_seen: u64,
}

/// What the UI needs to hear about.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Event {
    Paired { name: String },
    Connected { name: String },
    Disconnected { name: String },
}

#[derive(Clone, Serialize, Deserialize)]
struct Peer {
    id: String,
    name: String,
    /// The pairing's shared key (base64). Never leaves this computer.
    key: String,
    added: u64,
    last_seen: u64,
}

struct Pending {
    r: Vec<u8>,
    n: Vec<u8>,
    e: Vec<u8>,
    until: Instant,
    tries: u8,
    /// The six digits, once a device has offered its half of the exchange.
    code: Option<String>,
    /// The device this code is for, so another can't take it over.
    who: Option<String>,
}

impl Pending {
    fn new() -> Self {
        let (r, n) = (random(), random());
        let e = half(&r);
        Self { r, n, e, until: Instant::now() + CODE_FOR, tries: 0, code: None, who: None }
    }

    fn expired(&self) -> bool {
        self.tries >= TRIES || Instant::now() >= self.until
    }
}

/// Throttles refused-connection log lines: anyone on the network can cause them.
struct Lines {
    said: u32,
    since: Instant,
}

impl Default for Lines {
    fn default() -> Self {
        Self { said: 0, since: Instant::now() }
    }
}

impl Lines {
    fn allow(&mut self) -> bool {
        if self.since.elapsed() >= Duration::from_secs(60) {
            self.said = 0;
            self.since = Instant::now();
        }
        if self.said < LINES {
            self.said += 1;
            true
        } else {
            false
        }
    }
}

struct Shared {
    id: String,
    name: String,
    file: PathBuf,
    peers: Mutex<Vec<Peer>>,
    pending: Mutex<Option<Pending>>,
    events: crossbeam_channel::Sender<Event>,
    events_rx: crossbeam_channel::Receiver<Event>,
    cmds: crossbeam_channel::Sender<remote::Cmd>,
    cmds_rx: crossbeam_channel::Receiver<remote::Cmd>,
    state: watch::Sender<Option<Snapshot>>,
    stop: Mutex<Option<oneshot::Sender<()>>>,
    /// One way to tell a connected device's session to end (when it's forgotten).
    drop_peer: Mutex<HashMap<String, oneshot::Sender<()>>>,
    lines: Mutex<Lines>,
}

/// The connection, as held by the app. Cheap to clone; dropping the last one stops it.
#[derive(Clone)]
pub struct Link {
    shared: Arc<Shared>,
}

impl Link {
    pub fn new(data_dir: &Path) -> Self {
        let file = data_dir.join(FILE);
        let peers = match load(&file) {
            Ok(peers) => peers,
            Err(e) if e.kind() == ErrorKind::NotFound => Vec::new(),
            Err(e) => {
                log::warn!("soniv link: saved devices unreadable, starting with none: {e}");
                let _ = std::fs::rename(&file, file.with_extension("json.bad"));
                Vec::new()
            }
        };
        let (events, events_rx) = crossbeam_channel::unbounded();
        let (cmds, cmds_rx) = crossbeam_channel::unbounded();
        let (state, _rx) = watch::channel(None);
        Self {
            shared: Arc::new(Shared {
                id: random_id(),
                name: computer_name(),
                file,
                peers: Mutex::new(peers),
                pending: Mutex::new(None),
                events,
                events_rx,
                cmds,
                cmds_rx,
                state,
                stop: Mutex::new(None),
                drop_peer: Mutex::new(HashMap::new()),
                lines: Mutex::new(Lines::default()),
            }),
        }
    }

    pub fn is_running(&self) -> bool {
        self.shared.stop.lock().unwrap().is_some()
    }

    pub fn has_peers(&self) -> bool {
        !self.shared.peers.lock().unwrap().is_empty()
    }

    pub fn peers(&self) -> Vec<PeerInfo> {
        let connected = self.shared.drop_peer.lock().unwrap();
        self.shared
            .peers
            .lock()
            .unwrap()
            .iter()
            .map(|p| PeerInfo {
                id: p.id.clone(),
                name: p.name.clone(),
                connected: connected.contains_key(&p.id),
                last_seen: p.last_seen,
            })
            .collect()
    }

    /// Listen and advertise on the local network until [`Self::stop`].
    pub fn start(&self, wake: impl Fn() + Send + Sync + 'static) {
        let mut stop = self.shared.stop.lock().unwrap();
        if stop.is_some() {
            return;
        }
        let (stop_tx, stop_rx) = oneshot::channel();
        let shared = self.shared.clone();
        let wake: Arc<dyn Fn() + Send + Sync> = Arc::new(wake);
        let spawned = std::thread::Builder::new().name("soniv-link".into()).spawn(move || {
            let rt = match tokio::runtime::Builder::new_current_thread().enable_all().build() {
                Ok(rt) => rt,
                Err(e) => {
                    log::warn!("soniv link: {e}");
                    return;
                }
            };
            rt.block_on(run(shared, wake, stop_rx));
        });
        if let Err(e) = spawned {
            log::warn!("soniv link: {e}");
            return;
        }
        *stop = Some(stop_tx);
    }

    pub fn stop(&self) {
        if let Some(stop) = self.shared.stop.lock().unwrap().take() {
            let _ = stop.send(());
        }
        *self.shared.pending.lock().unwrap() = None;
    }

    /// Start a fresh two-minute pairing window. A new code is derived for each device that
    /// connects while it's open.
    pub fn new_code(&self) {
        if !self.is_running() {
            return;
        }
        *self.shared.pending.lock().unwrap() = Some(Pending::new());
    }

    pub fn drop_code(&self) {
        *self.shared.pending.lock().unwrap() = None;
    }

    pub fn code(&self) -> Option<CodeNow> {
        let pending = self.shared.pending.lock().unwrap();
        let p = pending.as_ref()?;
        let left = p.until.saturating_duration_since(Instant::now());
        if p.expired() {
            Some(CodeNow::Out)
        } else if let Some(digits) = &p.code {
            Some(CodeNow::Good { digits: digits.clone(), left })
        } else {
            Some(CodeNow::Waiting { left })
        }
    }

    pub fn forget(&self, id: &str) {
        let mut peers = self.shared.peers.lock().unwrap();
        peers.retain(|p| p.id != id);
        save(&self.shared.file, &peers);
        drop(peers);
        if let Some(drop) = self.shared.drop_peer.lock().unwrap().remove(id) {
            let _ = drop.send(());
        }
    }

    /// The player's state, sent to every connected device when it changes.
    pub fn publish(&self, snap: Snapshot) {
        let _ = self.shared.state.send_if_modified(|cur| {
            if cur.as_ref() == Some(&snap) {
                false
            } else {
                *cur = Some(snap);
                true
            }
        });
    }

    pub fn drain_events(&self) -> Vec<Event> {
        self.shared.events_rx.try_iter().collect()
    }

    pub fn drain_cmds(&self) -> Vec<remote::Cmd> {
        self.shared.cmds_rx.try_iter().collect()
    }
}

impl Drop for Link {
    fn drop(&mut self) {
        self.stop();
    }
}

fn load(file: &Path) -> std::io::Result<Vec<Peer>> {
    let bytes = std::fs::read(file)?;
    let peers: Vec<Peer> = serde_json::from_slice(&bytes).map_err(std::io::Error::from)?;
    Ok(peers.into_iter().filter(|p| valid_id(&p.id)).collect())
}

fn save(file: &Path, peers: &[Peer]) {
    if let Ok(json) = serde_json::to_vec(peers)
        && let Err(e) = crate::cache::write_atomic(file, &json)
    {
        log::warn!("soniv link: devices not saved: {e}");
    }
}

/// Only addresses on this computer or its own networks are answered.
fn lan(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v) => v.is_private() || v.is_loopback() || v.is_link_local(),
        IpAddr::V6(v) => v.is_loopback() || v.is_unique_local() || v.is_unicast_link_local(),
    }
}

fn valid_id(id: &str) -> bool {
    id.len() == 16 && id.bytes().all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

fn random_id() -> String {
    let mut bytes = [0u8; 8];
    let _ = getrandom::fill(&mut bytes);
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn random() -> Vec<u8> {
    let mut out = vec![0u8; 32];
    if let Err(e) = getrandom::fill(&mut out) {
        log::warn!("soniv link: no randomness: {e}");
    }
    out
}

fn wipe(secret: &mut [u8]) {
    secret.fill(0);
    std::hint::black_box(secret);
}

fn shown_name(name: &str) -> String {
    let name: String = name.chars().filter(|c| !c.is_control()).take(40).collect();
    name.trim().to_owned()
}

fn computer_name() -> String {
    #[cfg(windows)]
    let name = std::env::var("COMPUTERNAME").unwrap_or_default();
    #[cfg(not(windows))]
    let name = std::env::var("HOSTNAME").unwrap_or_default();
    let name = shown_name(&name);
    if name.is_empty() { "Computer".to_owned() } else { name }
}

/// Our half of the exchange: g^r.
fn half(r: &[u8]) -> Vec<u8> {
    let (n, g) = pair::group();
    pair::pad(&g.modpow(&BigUint::from_bytes_be(r), n), 384)
}

/// The shared point from our secret and the other side's half. `None` for a half that would
/// make it the same whatever our secret is.
fn meet(r: &[u8], theirs: &[u8]) -> Option<Vec<u8>> {
    let (n, _) = pair::group();
    let one = BigUint::from(1u32);
    let e = BigUint::from_bytes_be(theirs) % n;
    if e == BigUint::ZERO || e == one || e == n - &one {
        return None;
    }
    Some(pair::pad(&e.modpow(&BigUint::from_bytes_be(r), n), 384))
}

/// Two directional keys, so each side's blocks are counted separately. `phone` is the device
/// that opened the connection and `desktop` is the one that answered; both sides use that order.
fn session_keys(pair_key: &[u8], dh: &[u8], phone_n: &[u8], phone_e: &[u8], desktop_n: &[u8], desktop_e: &[u8]) -> ([u8; 32], [u8; 32]) {
    let mut ikm = [pair_key, dh].concat();
    let salt = [phone_n, desktop_n].concat();
    let info = [phone_e, desktop_e].concat();
    let key = |tag: &[u8]| pair::derive(&ikm, &salt, &[tag, &info].concat());
    let keys = (key(b"soniv-link p2d"), key(b"soniv-link d2p"));
    wipe(&mut ikm);
    keys
}

/// Six digits that both sides derive from the same pairing secret.
fn code_digits(pair_key: &[u8]) -> String {
    let hash = pair::derive(pair_key, b"soniv-link code", b"6 digits");
    let n = u32::from_be_bytes(hash[..4].try_into().unwrap()) % 1_000_000;
    format!("{n:06}")
}

/// Proof that both sides saw the same pairing secret and transcript, in the same phone/desktop
/// order as `session_keys`.
fn confirm_tag(pair_key: &[u8], phone_id: &str, desktop_id: &str, phone_n: &[u8], desktop_n: &[u8], phone_e: &[u8], desktop_e: &[u8]) -> Vec<u8> {
    let mut mac = Hmac::<Sha512>::new_from_slice(pair_key).expect("HMAC accepts any key length");
    mac.update(b"soniv-link confirm");
    for part in [phone_id.as_bytes(), desktop_id.as_bytes(), phone_n, desktop_n, phone_e, desktop_e] {
        mac.update(&(part.len() as u32).to_be_bytes());
        mac.update(part);
    }
    mac.finalize().into_bytes().to_vec()
}

/// Whether two secrets are the same, in a time that doesn't tell how much of them is.
fn same(a: &[u8], b: &[u8]) -> bool {
    use sha2::Digest;
    let (a, b) = (Sha512::digest(a), Sha512::digest(b));
    std::hint::black_box(a.iter().zip(&b).fold(0, |d, (x, y)| d | (x ^ y))) == 0
}

#[derive(Debug)]
enum End {
    Gone,
    Garbled,
    Unsealed,
    Timeout,
    Refused,
    Closed,
}

/// This computer in other devices' lists, for as long as the listener runs.
struct Advert(mdns_sd::ServiceDaemon);

impl Advert {
    fn new(shared: &Shared, port: u16) -> Option<Self> {
        let warn = |e: &mdns_sd::Error| log::warn!("soniv link: other devices won't find this computer by themselves: {e}");
        let advert = Self(mdns_sd::ServiceDaemon::new().inspect_err(warn).ok()?);
        let _ = advert.0.disable_interface(vec![mdns_sd::IfKind::IPv6, mdns_sd::IfKind::LoopbackV4]);
        let mut name = shared.name.clone();
        while name.len() > 60 {
            name.pop();
        }
        let txt = [("v", "1"), ("id", shared.id.as_str())];
        let info = mdns_sd::ServiceInfo::new(SERVICE, &name, &format!("soniv-{}.local.", shared.id), "", port, &txt[..])
            .inspect_err(warn)
            .ok()?;
        advert.0.register(info.enable_addr_auto()).inspect_err(warn).ok()?;
        Some(advert)
    }
}

impl Drop for Advert {
    fn drop(&mut self) {
        if let Ok(gone) = self.0.shutdown() {
            let _ = gone.recv_timeout(GOODBYE);
        }
    }
}

async fn run(shared: Arc<Shared>, wake: Arc<dyn Fn() + Send + Sync>, mut stop: oneshot::Receiver<()>) {
    let advert = Advert::new(&shared, PORT);
    let bound = loop {
        tokio::select! {
            _ = &mut stop => return,
            bound = TcpListener::bind(("0.0.0.0", PORT)) => match bound {
                Ok(bound) => break bound,
                Err(e) => {
                    if shared.lines.lock().unwrap().allow() {
                        log::warn!("soniv link: can't listen on {PORT}: {e}");
                    }
                    tokio::select! {
                        _ = &mut stop => return,
                        _ = sleep(Duration::from_secs(1)) => {}
                    }
                }
            }
        }
    };
    log::info!("soniv link: listening on {PORT}");
    let room = Arc::new(Semaphore::new(CONNECTIONS));
    loop {
        tokio::select! {
            _ = &mut stop => break,
            accepted = bound.accept() => match accepted {
                Ok((stream, addr)) => {
                    if !lan(addr.ip()) {
                        if shared.lines.lock().unwrap().allow() {
                            log::info!("soniv link: turned away a connection from outside the local network");
                        }
                        continue;
                    }
                    let Ok(permit) = room.clone().try_acquire_owned() else {
                        let _ = refuse_stream(stream, "busy").await;
                        continue;
                    };
                    let shared = shared.clone();
                    let wake = wake.clone();
                    tokio::spawn(async move {
                        let _permit = permit;
                        let _ = handle(shared, stream, wake).await;
                    });
                }
                Err(e) => {
                    if shared.lines.lock().unwrap().allow() {
                        log::debug!("soniv link: accept: {e}");
                    }
                    sleep(Duration::from_millis(100)).await;
                }
            }
        }
    }
    drop(bound);
    drop(advert);
    let mut drops = shared.drop_peer.lock().unwrap();
    for (_, drop) in drops.drain() {
        let _ = drop.send(());
    }
}

/// Refuse a connection before it has even spoken. `addr` is never logged.
async fn refuse_stream(mut stream: TcpStream, why: &'static str) -> Result<(), End> {
    let _ = timeout(SENDING, stream.write_all(PREAMBLE.as_slice())).await;
    let _ = timeout(SENDING, stream.write_all(format!("{{\"t\":\"refused\",\"why\":\"{why}\"}}\n").as_bytes())).await;
    let _ = stream.shutdown().await;
    Ok(())
}

#[derive(Clone, Debug)]
struct Started {
    id: String,
    name: String,
    n: Vec<u8>,
    e: Vec<u8>,
}

async fn say_plain(write: &mut OwnedWriteHalf, v: &Value) -> Result<(), End> {
    let mut line = serde_json::to_vec(v).map_err(|_| End::Garbled)?;
    if line.len() > MAX_PLAIN {
        return Err(End::Garbled);
    }
    line.push(b'\n');
    timeout(SENDING, write.write_all(&line)).await.map_err(|_| End::Timeout)?.map_err(|_| End::Gone)?;
    timeout(SENDING, write.flush()).await.map_err(|_| End::Timeout)?.map_err(|_| End::Gone)
}

async fn hear_plain(read: &mut OwnedReadHalf) -> Result<Value, End> {
    let mut line = Vec::new();
    loop {
        let byte = timeout(HANDSHAKE, read.read_u8()).await.map_err(|_| End::Timeout)?.map_err(|_| End::Gone)?;
        line.push(byte);
        if byte == b'\n' {
            break;
        }
        if line.len() > MAX_PLAIN {
            return Err(End::Garbled);
        }
    }
    serde_json::from_slice(&line).map_err(|_| End::Garbled)
}

async fn refuse(write: &mut OwnedWriteHalf, why: &'static str) -> Result<(), End> {
    let _ = say_plain(write, &json!({ "t": "refused", "why": why })).await;
    let _ = write.shutdown().await;
    Err(End::Refused)
}

fn bytes(v: &Value, key: &str, range: std::ops::RangeInclusive<usize>) -> Result<Vec<u8>, End> {
    let text = v.get(key).and_then(Value::as_str).ok_or(End::Garbled)?;
    let out = BASE64.decode(text).map_err(|_| End::Garbled)?;
    if !range.contains(&out.len()) {
        return Err(End::Garbled);
    }
    Ok(out)
}

fn parse_start(v: &Value) -> Result<Started, End> {
    if v.get("v").and_then(Value::as_u64) != Some(1) {
        return Err(End::Refused);
    }
    let id = v.get("id").and_then(Value::as_str).filter(|id| valid_id(id)).ok_or(End::Garbled)?;
    let name = shown_name(v.get("name").and_then(Value::as_str).unwrap_or_default());
    Ok(Started { id: id.to_owned(), name: if name.is_empty() { "Device".to_owned() } else { name }, n: bytes(v, "n", 32..=32)?, e: bytes(v, "e", 384..=384)? })
}

/// Sealed, counted messages once both sides have keys.
struct Ear {
    read: OwnedReadHalf,
    cipher: Cipher,
    raw: Vec<u8>,
    plain: Vec<u8>,
}

impl Ear {
    fn new(read: OwnedReadHalf, cipher: Cipher) -> Self {
        Self { read, cipher, raw: Vec::new(), plain: Vec::new() }
    }

    async fn hear(&mut self) -> Result<Value, End> {
        loop {
            if let Some(v) = self.next()? {
                return Ok(v);
            }
            self.raw.reserve(8192);
            let n = timeout(QUIET + Duration::from_secs(25), self.read.read_buf(&mut self.raw))
                .await
                .map_err(|_| End::Timeout)?
                .map_err(|_| End::Gone)?;
            if n == 0 {
                return Err(End::Gone);
            }
            self.cipher.open(&mut self.raw, &mut self.plain).map_err(|_| End::Unsealed)?;
        }
    }

    fn next(&mut self) -> Result<Option<Value>, End> {
        let Some(len) = self.plain.first_chunk::<4>() else { return Ok(None) };
        let len = u32::from_be_bytes(*len) as usize;
        if len == 0 || len > MAX_PLAIN {
            return Err(End::Garbled);
        }
        if self.plain.len() < 4 + len {
            return Ok(None);
        }
        let v = serde_json::from_slice(&self.plain[4..4 + len]).map_err(|_| End::Garbled)?;
        self.plain.drain(..4 + len);
        self.plain.shrink_to(16 * 1024);
        Ok(Some(v))
    }
}

struct Mouth {
    write: OwnedWriteHalf,
    cipher: Cipher,
}

impl Mouth {
    fn new(write: OwnedWriteHalf, cipher: Cipher) -> Self {
        Self { write, cipher }
    }

    async fn say(&mut self, v: &Value) -> Result<(), End> {
        let text = serde_json::to_vec(v).map_err(|_| End::Garbled)?;
        if text.len() > MAX_PLAIN {
            return Err(End::Garbled);
        }
        let mut frame = Vec::with_capacity(4 + text.len());
        frame.extend_from_slice(&(text.len() as u32).to_be_bytes());
        frame.extend_from_slice(&text);
        let sealed = self.cipher.seal(&frame);
        if sealed.len() > MAX_MESSAGE {
            return Err(End::Garbled);
        }
        timeout(SENDING, self.write.write_all(&sealed)).await.map_err(|_| End::Timeout)?.map_err(|_| End::Gone)
    }
}

async fn handle(shared: Arc<Shared>, stream: TcpStream, wake: Arc<dyn Fn() + Send + Sync>) -> Result<(), End> {
    let (mut read, mut write) = stream.into_split();
    let mut preamble = [0u8; PREAMBLE.len()];
    timeout(HANDSHAKE, read.read_exact(&mut preamble)).await.map_err(|_| End::Timeout)?.map_err(|_| End::Gone)?;
    if preamble != PREAMBLE {
        return Err(End::Refused);
    }
    let first = hear_plain(&mut read).await?;
    if first.get("t").and_then(Value::as_str) == Some("pair") {
        pair_device(&shared, &first, read, write, &wake).await
    } else if first.get("t").and_then(Value::as_str) == Some("hello") {
        open_session(&shared, &first, read, write, &wake).await
    } else {
        refuse(&mut write, "hello").await
    }
}

/// A new device asks for the code shown here and on its own screen. Its half of the exchange
/// and ours make the same secret, the same six digits, and the same confirmation proof.
async fn pair_device(
    shared: &Arc<Shared>,
    first: &Value,
    mut read: OwnedReadHalf,
    mut write: OwnedWriteHalf,
    wake: &Arc<dyn Fn() + Send + Sync>,
) -> Result<(), End> {
    let started = parse_start(first)?;
    struct Deal {
        dh: Vec<u8>,
        pair_key: Vec<u8>,
        digits: String,
        tag: Vec<u8>,
        our_n: Vec<u8>,
        our_e: Vec<u8>,
    }
    enum Start {
        Deal(Deal),
        Out(&'static str),
        Garbled,
    }
    let start = {
        let mut pending = shared.pending.lock().unwrap();
        match pending.as_mut() {
            None => Start::Out("no code"),
            Some(p) if p.expired() => {
                *pending = None;
                Start::Out("out")
            }
            Some(p) if p.who.as_ref().is_some_and(|who| who != &started.id) => Start::Out("busy"),
            Some(p) => match meet(&p.r, &started.e) {
                None => Start::Garbled,
                Some(dh) => {
                    let mut ikm = [&dh[..], &started.n[..], &p.n[..]].concat();
                    let pair_key = pair::derive(&ikm, b"soniv-link pair", b"v1").to_vec();
                    wipe(&mut ikm);
                    let digits = code_digits(&pair_key);
                    let tag = confirm_tag(&pair_key, &started.id, &shared.id, &started.n, &p.n, &started.e, &p.e);
                    let (our_n, our_e) = (p.n.clone(), p.e.clone());
                    p.who = Some(started.id.clone());
                    p.code = Some(digits.clone());
                    Start::Deal(Deal { dh, pair_key, digits, tag, our_n, our_e })
                }
            },
        }
    };
    let Deal { dh, mut pair_key, digits, tag, our_n, our_e } = match start {
        Start::Deal(deal) => deal,
        Start::Out(why) => return refuse(&mut write, why).await,
        Start::Garbled => return Err(End::Garbled),
    };
    wake();

    say_plain(
        &mut write,
        &json!({
            "t": "pair", "v": 1, "id": shared.id, "name": shared.name,
            "n": BASE64.encode(&our_n), "e": BASE64.encode(&our_e),
            "code": digits, "tag": BASE64.encode(&tag)
        }),
    )
    .await?;

    let answer = hear_plain(&mut read).await?;
    if answer.get("t").and_then(Value::as_str) != Some("confirm") {
        return Err(End::Garbled);
    }
    let proof = bytes(&answer, "tag", 64..=64)?;
    if !same(&proof, &tag) {
        {
            let mut pending = shared.pending.lock().unwrap();
            if let Some(p) = pending.as_mut() {
                p.tries += 1;
                if p.expired() {
                    *pending = None;
                }
            }
        }
        return refuse(&mut write, "code").await;
    }
    let used = {
        let mut pending = shared.pending.lock().unwrap();
        if pending.as_ref().is_none_or(|p| p.expired()) {
            false
        } else {
            *pending = None;
            true
        }
    };
    if !used {
        return refuse(&mut write, "out").await;
    }

    let peer = Peer {
        id: started.id.clone(),
        name: started.name.clone(),
        key: BASE64.encode(&pair_key),
        added: crate::unix_ms(),
        last_seen: crate::unix_secs(),
    };
    {
        let mut peers = shared.peers.lock().unwrap();
        peers.retain(|p| p.id != peer.id);
        peers.push(peer);
        save(&shared.file, &peers);
    }
    let _ = shared.events.send(Event::Paired { name: started.name.clone() });
    say_plain(&mut write, &json!({ "t": "paired", "v": 1, "ok": true })).await?;

    // Continue straight into an encrypted session with the same exchange, under fresh keys.
    let (p2d, d2p) = session_keys(&pair_key, &dh, &started.n, &started.e, &our_n, &our_e);
    wipe(&mut pair_key);
    let ear = Ear::new(read, Cipher::with(d2p, p2d));
    let mouth = Mouth::new(write, Cipher::with(d2p, p2d));
    talk(shared, started, ear, mouth, wake).await
}

/// A remembered device proves it knows the pairing key, then does a fresh exchange for this
/// session's keys (so a leaked session key opens nothing recorded before).
async fn open_session(
    shared: &Arc<Shared>,
    first: &Value,
    read: OwnedReadHalf,
    mut write: OwnedWriteHalf,
    wake: &Arc<dyn Fn() + Send + Sync>,
) -> Result<(), End> {
    let started = parse_start(first)?;
    let key = {
        let peers = shared.peers.lock().unwrap();
        peers.iter().find(|p| p.id == started.id).and_then(|p| BASE64.decode(&p.key).ok())
    };
    let Some(mut pair_key) = key.filter(|k| k.len() == 32) else {
        return refuse(&mut write, "unpaired").await;
    };
    let (mut r, n) = (random(), random());
    let e = half(&r);
    let mut dh = meet(&r, &started.e).ok_or(End::Garbled)?;
    let (p2d, d2p) = session_keys(&pair_key, &dh, &started.n, &started.e, &n, &e);
    wipe(&mut r);
    wipe(&mut dh);
    wipe(&mut pair_key);

    say_plain(
        &mut write,
        &json!({ "t": "open", "v": 1, "id": shared.id, "name": shared.name, "n": BASE64.encode(&n), "e": BASE64.encode(&e) }),
    )
    .await?;
    let mut ear = Ear::new(read, Cipher::with(d2p, p2d));
    let mut mouth = Mouth::new(write, Cipher::with(d2p, p2d));
    mouth.say(&json!({ "t": "hello", "app": "desktop", "name": shared.name, "now": crate::unix_ms() })).await?;
    let hello = ear.hear().await?;
    if hello.get("t").and_then(Value::as_str) != Some("hello") {
        return Err(End::Garbled);
    }
    talk(shared, started, ear, mouth, wake).await
}

async fn talk(shared: &Arc<Shared>, started: Started, mut ear: Ear, mut mouth: Mouth, wake: &Arc<dyn Fn() + Send + Sync>) -> Result<(), End> {
    let (drop_tx, mut drop_rx) = oneshot::channel();
    shared.drop_peer.lock().unwrap().insert(started.id.clone(), drop_tx);
    let mut state = shared.state.subscribe();
    let mut last_state: Option<String> = None;
    let mut quiet = tokio::time::interval(QUIET);
    quiet.set_missed_tick_behavior(MissedTickBehavior::Delay);
    let _ = shared.events.send(Event::Connected { name: started.name.clone() });
    wake();

    let end = loop {
        tokio::select! {
            said = ear.hear() => match said {
                Ok(v) => {
                    if v.get("t").and_then(Value::as_str) == Some("ping") {
                        continue;
                    }
                    if let Some(cmd) = remote::parse_cmd(&v.to_string()) {
                        let _ = shared.cmds.send(cmd);
                        wake();
                    }
                }
                Err(e) => break e,
            },
            _ = state.changed() => {
                let snap = state.borrow().clone();
                if let Some(snap) = snap {
                    let text = json!({ "t": "state", "snap": snap }).to_string();
                    if last_state.as_deref() != Some(&text) {
                        if mouth.say(&json!({ "t": "state", "snap": snap })).await.is_err() {
                            break End::Gone;
                        }
                        last_state = Some(text);
                    }
                }
            }
            _ = quiet.tick() => {
                if mouth.say(&json!({ "t": "ping" })).await.is_err() {
                    break End::Gone;
                }
            }
            _ = &mut drop_rx => break End::Closed,
        }
    };
    shared.drop_peer.lock().unwrap().remove(&started.id);
    {
        let mut peers = shared.peers.lock().unwrap();
        if let Some(peer) = peers.iter_mut().find(|p| p.id == started.id) {
            peer.last_seen = crate::unix_secs();
            save(&shared.file, &peers);
        }
    }
    let _ = shared.events.send(Event::Disconnected { name: started.name });
    wake();
    log::info!("soniv link: device {} left: {end:?}", started.id);
    Ok(())
}

/// A name for the settings list, from the last time the device was here.
pub fn last_seen_text(secs: u64) -> String {
    let ago = crate::unix_secs().saturating_sub(secs);
    if ago <= 60 {
        crate::tr!("settings-link-just-now").to_owned()
    } else {
        crate::tr!("settings-link-last-seen", ago = ago).to_owned()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::{Ipv4Addr, Ipv6Addr};

    fn folder(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("soniv-link-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn only_local_network_addresses_are_answered() {
        assert!(lan(IpAddr::V4(Ipv4Addr::new(192, 168, 1, 4))));
        assert!(lan(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 7))));
        assert!(lan(IpAddr::V4(Ipv4Addr::new(172, 16, 5, 1))));
        assert!(lan(IpAddr::V4(Ipv4Addr::LOCALHOST)));
        assert!(lan(IpAddr::V6(Ipv6Addr::LOCALHOST)));
        assert!(lan(IpAddr::V6("fd12:3456:789a::1".parse().unwrap())));
        assert!(!lan(IpAddr::V4(Ipv4Addr::new(8, 8, 8, 8))));
        assert!(!lan(IpAddr::V4(Ipv4Addr::UNSPECIFIED)));
        assert!(!lan(IpAddr::V6("2606:4700:4700::1111".parse().unwrap())));
    }

    #[test]
    fn both_sides_derive_the_same_code_and_proof() {
        let (ra, rb) = (random(), random());
        let (na, nb) = (random(), random());
        let (ea, eb) = (half(&ra), half(&rb));
        let (dha, dhb) = (meet(&ra, &eb).unwrap(), meet(&rb, &ea).unwrap());
        assert_eq!(dha, dhb);
        let mut ikm_a = [&dha[..], &nb[..], &na[..]].concat();
        let mut ikm_b = [&dhb[..], &nb[..], &na[..]].concat();
        let (ka, kb) = (pair::derive(&ikm_a, b"soniv-link pair", b"v1"), pair::derive(&ikm_b, b"soniv-link pair", b"v1"));
        wipe(&mut ikm_a);
        wipe(&mut ikm_b);
        assert_eq!(ka, kb);
        assert_eq!(code_digits(&ka), code_digits(&kb));
        assert_eq!(code_digits(&ka).len(), 6);
        assert!(code_digits(&ka).bytes().all(|b| b.is_ascii_digit()));
        // The phone is the one that opened the connection (`b`); the desktop answered (`a`).
        let tag_a = confirm_tag(&ka, "bbbbbbbbbbbbbbbb", "aaaaaaaaaaaaaaaa", &nb, &na, &eb, &ea);
        let tag_b = confirm_tag(&kb, "bbbbbbbbbbbbbbbb", "aaaaaaaaaaaaaaaa", &nb, &na, &eb, &ea);
        assert_eq!(tag_a, tag_b);
        assert_ne!(tag_a, confirm_tag(&kb, "cccccccccccccccc", "aaaaaaaaaaaaaaaa", &nb, &na, &eb, &ea));
    }

    #[test]
    fn session_keys_are_directional_and_repeatable() {
        let key = random();
        let (ra, rb) = (random(), random());
        let (na, nb) = (random(), random());
        let (ea, eb) = (half(&ra), half(&rb));
        let dh = meet(&ra, &eb).unwrap();
        let (p2d_a, d2p_a) = session_keys(&key, &dh, &nb, &eb, &na, &ea);
        let (p2d_b, d2p_b) = session_keys(&key, &dh, &nb, &eb, &na, &ea);
        assert_eq!(p2d_a, p2d_b);
        assert_eq!(d2p_a, d2p_b);
        assert_ne!(p2d_a, d2p_a);
        // Swapping who opened the connection must not silently give the same keys.
        let (p2d_swap, d2p_swap) = session_keys(&key, &dh, &na, &ea, &nb, &eb);
        assert_ne!(p2d_a, p2d_swap);
        assert_ne!(d2p_a, d2p_swap);
    }

    #[test]
    fn weak_exchange_halves_are_refused() {
        let r = random();
        let (n, _) = pair::group();
        assert!(meet(&r, &pair::pad(&BigUint::ZERO, 384)).is_none());
        assert!(meet(&r, &pair::pad(&BigUint::from(1u32), 384)).is_none());
        assert!(meet(&r, &pair::pad(&(n - BigUint::from(1u32)), 384)).is_none());
    }

    #[test]
    fn saved_devices_are_kept_and_damaged_files_are_set_aside() {
        let dir = folder("store");
        let file = dir.join(FILE);
        let link = Link::new(&dir);
        assert!(!link.has_peers());
        let peers = vec![Peer {
            id: "0123456789abcdef".into(),
            name: "Phone".into(),
            key: BASE64.encode(random()),
            added: 1,
            last_seen: 2,
        }];
        save(&file, &peers);
        let link = Link::new(&dir);
        assert_eq!(link.peers().len(), 1);
        assert_eq!(link.peers()[0].name, "Phone");
        link.forget("0123456789abcdef");
        assert!(!link.has_peers());
        std::fs::write(&file, b"not json").unwrap();
        let link = Link::new(&dir);
        assert!(!link.has_peers());
        assert!(file.with_extension("json.bad").exists());
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn commands_use_the_same_vocabulary_as_local_remote() {
        assert_eq!(remote::parse_cmd(r#"{"cmd":"toggle"}"#), Some(remote::Cmd::Toggle));
        assert_eq!(remote::parse_cmd(r#"{"cmd":"next"}"#), Some(remote::Cmd::Next));
        assert_eq!(remote::parse_cmd(r#"{"cmd":"seek","value":12.5}"#), Some(remote::Cmd::Seek(Duration::from_millis(12_500))));
        assert_eq!(remote::parse_cmd(r#"{"cmd":"jump","value":3,"id":"dQw4w9WgXcQ"}"#), Some(remote::Cmd::Jump { index: 3, id: Some("dQw4w9WgXcQ".into()) }));
    }
}
