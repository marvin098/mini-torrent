//! Protokół peer wire (BEP 3). Jedna sesja = jedno połączenie, które jednocześnie
//! pobiera od peera i wysyła mu dane (seedowanie).

use crate::bencode::{self, Value};
use crate::mse::{self, PeerStream};
use crate::storage::{self, Storage};
use crate::torrent::Torrent;
use crate::tracker;
use anyhow::{bail, Result};
use sha1::{Digest, Sha1};
use std::collections::{HashMap, VecDeque};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::io::{AsyncRead, ReadHalf, WriteHalf};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::{broadcast, mpsc};
use tokio::time::timeout;

const BLOCK_SIZE: u32 = 16 * 1024;
const PIPELINE: usize = 16; // ile żądań bloków naraz "w locie"
const MAX_MSG: usize = 2 * 1024 * 1024;
const MAX_REQUEST: u32 = 128 * 1024;
const CHOKE_PATIENCE: Duration = Duration::from_secs(60); // tyle czekamy na odblokowanie
const STALL_TIMEOUT: Duration = Duration::from_secs(60); // brak postępu w części
const IDLE_TIMEOUT: Duration = Duration::from_secs(180); // nikt od nikogo nic nie chce

const CHOKE: u8 = 0;
const UNCHOKE: u8 = 1;
const INTERESTED: u8 = 2;
const NOT_INTERESTED: u8 = 3;
const HAVE: u8 = 4;
const BITFIELD: u8 = 5;
const REQUEST: u8 = 6;
const PIECE: u8 = 7;
const EXTENDED: u8 = 20; // BEP 10

/// Nasze numery wiadomości rozszerzeń (ogłaszane w extended handshake).
pub(crate) const UT_PEX: u8 = 1;
pub(crate) const UT_METADATA: u8 = 2;
pub(crate) const METADATA_BLOCK: usize = 16 * 1024;
const PEX_EVERY: Duration = Duration::from_secs(60);

/// Statystyki jednego połączenia (do listy peerów w GUI).
#[derive(Default)]
pub struct PeerStat {
    pub downloaded: AtomicU64,
    pub uploaded: AtomicU64,
    /// Ile części ma peer.
    pub pieces: AtomicU32,
    pub incoming: AtomicBool,
    pub encrypted: AtomicBool,
    /// Peer nas dławi (nie wysyła).
    pub choking: AtomicBool,
    /// Pierwsze bajty peer_id, np. "-qB4650-" (nazwa klienta).
    pub client: Mutex<String>,
}

pub type PeerMap = Arc<Mutex<HashMap<SocketAddr, Arc<PeerStat>>>>;

/// Stan wspólny dla wszystkich połączeń jednego torrenta.
pub struct Shared {
    pub t: Arc<Torrent>,
    pub peer_id: [u8; 20],
    pub storage: Arc<Storage>,
    pub have: Vec<AtomicBool>,
    pub complete: AtomicBool,
    pub queue: Mutex<VecDeque<usize>>,
    /// Części potrzebne dla wybranych plików.
    pub wanted: Vec<bool>,
    /// Ilu połączonych peerów ma daną część (do wyboru najrzadszych części).
    pub availability: Vec<AtomicU32>,
    /// Ile sesji pobiera teraz daną część (w końcówce może być kilka naraz).
    pub in_flight: Mutex<HashMap<usize, usize>>,
    pub piece_tx: mpsc::Sender<(usize, Vec<u8>)>,
    pub have_tx: broadcast::Sender<usize>,
    pub uploaded: Arc<AtomicU64>,
    pub limits: Arc<Limits>,
    pub peer_map: PeerMap,
    /// Nowi peery z PEX trafiają do puli silnika.
    pub pex_tx: mpsc::UnboundedSender<Vec<SocketAddr>>,
}

impl Shared {
    /// Wybiera część do pobrania od peera: najpierw z kolejki (najrzadszą wśród peerów,
    /// przy remisie tę bliżej początku), a gdy kolejka pusta
    /// (końcówka pobierania) — część, którą ktoś inny już pobiera, żeby nie czekać na najwolniejszego.
    fn take_piece(&self, peer_has: &[bool], not: Option<usize>) -> Option<usize> {
        let picked = {
            let mut q = self.queue.lock().unwrap();
            q.retain(|&i| !self.have[i].load(Relaxed));
            q.iter()
                .enumerate()
                .filter(|&(_, &i)| peer_has[i])
                .min_by_key(|&(pos, &i)| (self.availability[i].load(Relaxed), pos))
                .map(|(pos, _)| pos)
                .and_then(|pos| q.remove(pos))
        };
        let mut fl = self.in_flight.lock().unwrap();
        let idx = picked.or_else(|| {
            if !self.queue.lock().unwrap().is_empty() {
                return None;
            }
            fl.keys()
                .copied()
                .filter(|&i| peer_has[i] && Some(i) != not && !self.have[i].load(Relaxed) && self.wanted[i])
                .min_by_key(|i| fl[i])
        })?;
        *fl.entry(idx).or_insert(0) += 1;
        Some(idx)
    }

    /// Zwalnia część; jeśli nikt jej już nie pobiera, a nie mamy jej — wraca do kolejki.
    fn release_piece(&self, idx: usize) {
        let mut fl = self.in_flight.lock().unwrap();
        let left = fl.get_mut(&idx).map(|c| {
            *c -= 1;
            *c
        });
        if left == Some(0) {
            fl.remove(&idx);
            if !self.have[idx].load(Relaxed) && self.wanted[idx] {
                self.queue.lock().unwrap().push_front(idx);
            }
        }
    }
}

/// Limity prędkości wspólne dla wszystkich torrentów.
pub struct Limits {
    pub up: RateLimiter,
    pub down: RateLimiter,
    /// Próbuj szyfrować połączenia wychodzące (MSE/PE).
    pub encryption: AtomicBool,
}

impl Default for Limits {
    fn default() -> Self {
        Limits {
            up: RateLimiter::new(),
            down: RateLimiter::new(),
            encryption: AtomicBool::new(true),
        }
    }
}

/// Prosty token bucket (0 bajtów/s = bez limitu).
pub struct RateLimiter {
    pub bytes_per_sec: AtomicU64, // 0 = bez limitu
    state: Mutex<(f64, Instant)>,
}

impl Default for RateLimiter {
    fn default() -> Self {
        Self::new()
    }
}

impl RateLimiter {
    pub fn new() -> Self {
        RateLimiter {
            bytes_per_sec: AtomicU64::new(0),
            state: Mutex::new((0.0, Instant::now())),
        }
    }
    async fn acquire(&self, n: usize) {
        loop {
            let rate = self.bytes_per_sec.load(Relaxed) as f64;
            if rate <= 0.0 {
                return;
            }
            let wait = {
                let mut s = self.state.lock().unwrap();
                let cap = rate.max(n as f64 * 2.0);
                s.0 = (s.0 + s.1.elapsed().as_secs_f64() * rate).min(cap);
                s.1 = Instant::now();
                if s.0 >= n as f64 {
                    s.0 -= n as f64;
                    None
                } else {
                    Some((n as f64 - s.0) / rate)
                }
            };
            match wait {
                None => return,
                Some(secs) => tokio::time::sleep(Duration::from_secs_f64(secs.min(1.0))).await,
            }
        }
    }
}

// ---------- nawiązywanie połączeń ----------

pub(crate) fn handshake_bytes(info_hash: &[u8; 20], peer_id: &[u8; 20]) -> Vec<u8> {
    let mut hs = Vec::with_capacity(68);
    hs.push(19);
    hs.extend_from_slice(b"BitTorrent protocol");
    hs.extend_from_slice(&[0, 0, 0, 0, 0, 0x10, 0, 0]); // 0x10 w bajcie 5 = BEP 10
    hs.extend_from_slice(info_hash);
    hs.extend_from_slice(peer_id);
    hs
}

/// Czyta handshake peera. Zwraca nazwę klienta i czy peer obsługuje rozszerzenia (BEP 10).
pub(crate) async fn read_handshake(
    stream: &mut (impl AsyncRead + Unpin),
    info_hash: &[u8; 20],
) -> Result<(String, bool)> {
    let mut resp = [0u8; 68];
    timeout(Duration::from_secs(10), stream.read_exact(&mut resp)).await??;
    if resp[0] != 19 || &resp[1..20] != b"BitTorrent protocol" {
        bail!("peer nie mówi protokołem BitTorrent");
    }
    if resp[28..48] != info_hash[..] {
        bail!("peer ma inny torrent");
    }
    Ok((client_name(&resp[48..68]), resp[25] & 0x10 != 0))
}

/// Połączenie wychodzące (my dzwonimy do peera).
pub async fn connect(addr: SocketAddr, sh: Arc<Shared>) -> Result<()> {
    let tcp = || async {
        let s = timeout(Duration::from_secs(5), TcpStream::connect(addr)).await??;
        s.set_nodelay(true)?;
        anyhow::Ok(s)
    };
    // Najpierw szyfrowanie (jeśli włączone); część klientów go nie zna — wtedy zwykłe połączenie.
    let mut stream = None;
    if sh.limits.encryption.load(Relaxed) {
        if let Ok(Ok(s)) = timeout(
            Duration::from_secs(10),
            mse::initiate(tcp().await?, &sh.t.info_hash),
        )
        .await
        {
            stream = Some(s);
        }
    }
    let mut stream = match stream {
        Some(s) => s,
        None => PeerStream::plain(tcp().await?),
    };
    stream
        .write_all(&handshake_bytes(&sh.t.info_hash, &sh.peer_id))
        .await?;
    stream.flush().await?;
    let (client, ext) = read_handshake(&mut stream, &sh.t.info_hash).await?;
    Session::new(stream, sh, addr, client, false, ext).run().await
}

/// Połączenie przychodzące (peer znalazł nas przez tracker).
pub async fn accept(stream: TcpStream, sh: Arc<Shared>) -> Result<()> {
    stream.set_nodelay(true)?;
    let addr = stream.peer_addr()?;
    // Przyjmujemy i zwykłe, i szyfrowane połączenia.
    let mut stream = timeout(Duration::from_secs(10), mse::accept(stream, &sh.t.info_hash)).await??;
    let (client, ext) = read_handshake(&mut stream, &sh.t.info_hash).await?;
    stream
        .write_all(&handshake_bytes(&sh.t.info_hash, &sh.peer_id))
        .await?;
    stream.flush().await?;
    Session::new(stream, sh, addr, client, true, ext).run().await
}

/// Nazwa klienta z peer_id w stylu Azureus ("-qB4650-…" → "qB 4650").
fn client_name(id: &[u8]) -> String {
    if id.len() >= 8 && id[0] == b'-' && id[7] == b'-' && id[1..7].iter().all(u8::is_ascii_alphanumeric) {
        let s = String::from_utf8_lossy(&id[1..7]);
        let name = match &s[..2] {
            "qB" => "qBittorrent",
            "UT" => "µTorrent",
            "TR" => "Transmission",
            "DE" => "Deluge",
            "lt" | "LT" => "libtorrent",
            "BI" => "BiglyBT",
            "AZ" => "Vuze",
            "BC" => "BitComet",
            "MT" => "mini-torrent",
            other => other,
        };
        format!("{name} {}", &s[2..])
    } else {
        "?".into()
    }
}

// ---------- sesja ----------

#[derive(Clone, Copy, PartialEq)]
enum Block {
    Missing,
    Requested,
    Done,
}

struct Job {
    index: usize,
    buf: Vec<u8>,
    blocks: Vec<Block>,
    received: usize,
    last_progress: Instant,
}

struct Session {
    sh: Arc<Shared>,
    wr: WriteHalf<PeerStream>,
    msgs: mpsc::Receiver<(u8, Vec<u8>)>,
    reader: tokio::task::JoinHandle<()>,
    peer_has: Vec<bool>,
    peer_choking: bool,
    peer_interested: bool,
    am_choking: bool,
    am_interested: bool,
    choked_since: Option<Instant>,
    last_useful: Instant,
    job: Option<Job>,
    out: Vec<u8>, // bufor wiadomości do wysłania
    addr: SocketAddr,
    stat: Arc<PeerStat>,
    /// Peer obsługuje BEP 10; jego numery wiadomości ut_pex / ut_metadata.
    ext: bool,
    peer_pex: Option<u8>,
    peer_metadata: Option<u8>,
    pex_sent: std::collections::HashSet<SocketAddr>,
    last_pex: Instant,
}

impl Session {
    fn new(
        stream: PeerStream,
        sh: Arc<Shared>,
        addr: SocketAddr,
        client: String,
        incoming: bool,
        ext: bool,
    ) -> Self {
        let encrypted = stream.is_encrypted();
        let stat = Arc::new(PeerStat::default());
        *stat.client.lock().unwrap() = client;
        stat.incoming.store(incoming, Relaxed);
        stat.encrypted.store(encrypted, Relaxed);
        stat.choking.store(true, Relaxed);
        sh.peer_map.lock().unwrap().insert(addr, stat.clone());
        let (rd, wr) = tokio::io::split(stream);
        let (tx, msgs) = mpsc::channel(64);
        let reader = tokio::spawn(read_loop(rd, tx, sh.limits.clone()));
        let n = sh.t.pieces.len();
        Session {
            sh,
            wr,
            msgs,
            reader,
            peer_has: vec![false; n],
            peer_choking: true,
            peer_interested: false,
            am_choking: true,
            am_interested: false,
            choked_since: Some(Instant::now()),
            last_useful: Instant::now(),
            job: None,
            out: Vec::new(),
            addr,
            stat,
            ext,
            peer_pex: None,
            peer_metadata: None,
            pex_sent: Default::default(),
            last_pex: Instant::now(),
        }
    }

    async fn run(mut self) -> Result<()> {
        let result = self.main_loop().await;
        if let Some(job) = self.job.take() {
            self.sh.release_piece(job.index);
        }
        for (i, _) in self.peer_has.iter().enumerate().filter(|(_, &h)| h) {
            self.sh.availability[i].fetch_sub(1, Relaxed);
        }
        let mut map = self.sh.peer_map.lock().unwrap();
        if map.get(&self.addr).is_some_and(|s| Arc::ptr_eq(s, &self.stat)) {
            map.remove(&self.addr);
        }
        drop(map);
        self.reader.abort();
        result
    }

    fn queue_msg(&mut self, id: u8, payload: &[u8]) {
        self.out.extend(((payload.len() + 1) as u32).to_be_bytes());
        self.out.push(id);
        self.out.extend_from_slice(payload);
    }

    async fn flush(&mut self) -> Result<()> {
        if !self.out.is_empty() {
            timeout(Duration::from_secs(30), async {
                self.wr.write_all(&self.out).await?;
                self.wr.flush().await
            })
            .await??;
            self.out.clear();
        }
        Ok(())
    }

    async fn main_loop(&mut self) -> Result<()> {
        // Mówimy peerowi, co już mamy (ważne przy wznawianiu i seedowaniu).
        let have: Vec<bool> = self.sh.have.iter().map(|h| h.load(Relaxed)).collect();
        if have.iter().any(|&h| h) {
            let bf = storage::bitfield(&have);
            self.queue_msg(BITFIELD, &bf);
        }
        if self.ext {
            self.send_ext_handshake();
        }
        let mut have_rx = self.sh.have_tx.subscribe();
        let mut tick = tokio::time::interval(Duration::from_secs(1));

        loop {
            self.fill_pipeline();
            self.flush().await?;

            tokio::select! {
                msg = self.msgs.recv() => {
                    let Some((id, payload)) = msg else { bail!("peer się rozłączył") };
                    self.handle(id, payload).await?;
                }
                res = have_rx.recv() => {
                    if let Ok(i) = res {
                        if !self.peer_has[i] {
                            self.queue_msg(HAVE, &(i as u32).to_be_bytes());
                        }
                    }
                }
                _ = tick.tick() => {
                    self.update_interest();
                    self.check_timeouts()?;
                    if self.peer_pex.is_some() && self.last_pex.elapsed() > PEX_EVERY {
                        self.send_pex();
                    }
                }
            }
        }
    }

    fn wants_from_peer(&self) -> bool {
        !self.sh.complete.load(Relaxed)
            && self
                .peer_has
                .iter()
                .enumerate()
                .any(|(i, &p)| p && self.sh.wanted[i] && !self.sh.have[i].load(Relaxed))
    }

    fn update_interest(&mut self) {
        let want = self.wants_from_peer();
        if want != self.am_interested {
            self.am_interested = want;
            self.queue_msg(if want { INTERESTED } else { NOT_INTERESTED }, &[]);
        }
    }

    fn fill_pipeline(&mut self) {
        if self.peer_choking || !self.am_interested {
            return;
        }
        if self.job.is_none() {
            if let Some(index) = self.sh.take_piece(&self.peer_has, None) {
                let len = self.sh.t.piece_len(index);
                self.job = Some(Job {
                    index,
                    buf: vec![0; len as usize],
                    blocks: vec![Block::Missing; len.div_ceil(BLOCK_SIZE) as usize],
                    received: 0,
                    last_progress: Instant::now(),
                });
            }
        }
        let Some(job) = &mut self.job else { return };
        let len = job.buf.len() as u32;
        let mut in_flight = job.blocks.iter().filter(|&&b| b == Block::Requested).count();
        let mut reqs = Vec::new();
        for (bi, b) in job.blocks.iter_mut().enumerate() {
            if in_flight >= PIPELINE {
                break;
            }
            if *b == Block::Missing {
                let begin = bi as u32 * BLOCK_SIZE;
                let size = BLOCK_SIZE.min(len - begin);
                let mut p = Vec::with_capacity(12);
                p.extend((job.index as u32).to_be_bytes());
                p.extend(begin.to_be_bytes());
                p.extend(size.to_be_bytes());
                reqs.push(p);
                *b = Block::Requested;
                in_flight += 1;
            }
        }
        for p in reqs {
            self.queue_msg(REQUEST, &p);
        }
    }

    async fn handle(&mut self, id: u8, payload: Vec<u8>) -> Result<()> {
        match id {
            CHOKE => {
                self.peer_choking = true;
                self.stat.choking.store(true, Relaxed);
                self.choked_since = Some(Instant::now());
                // Po choke peer zapomina nasze żądania — wyślemy je ponownie po unchoke.
                if let Some(job) = &mut self.job {
                    for b in job.blocks.iter_mut().filter(|b| **b == Block::Requested) {
                        *b = Block::Missing;
                    }
                }
            }
            UNCHOKE => {
                self.peer_choking = false;
                self.stat.choking.store(false, Relaxed);
                self.choked_since = None;
            }
            INTERESTED => {
                self.peer_interested = true;
                if self.am_choking {
                    self.am_choking = false;
                    self.queue_msg(UNCHOKE, &[]);
                }
            }
            NOT_INTERESTED => self.peer_interested = false,
            HAVE if payload.len() >= 4 => {
                let i = u32::from_be_bytes(payload[..4].try_into()?) as usize;
                if let Some(slot) = self.peer_has.get_mut(i) {
                    if !*slot {
                        self.sh.availability[i].fetch_add(1, Relaxed);
                        self.stat.pieces.fetch_add(1, Relaxed);
                    }
                    *slot = true;
                    if !self.am_interested
                        && !self.sh.complete.load(Relaxed)
                        && self.sh.wanted[i]
                        && !self.sh.have[i].load(Relaxed)
                    {
                        self.am_interested = true;
                        self.queue_msg(INTERESTED, &[]);
                    }
                }
            }
            BITFIELD => {
                for (i, slot) in self.peer_has.iter_mut().enumerate() {
                    let byte = payload.get(i / 8).copied().unwrap_or(0);
                    let has = byte & (0x80 >> (i % 8)) != 0;
                    match (*slot, has) {
                        (false, true) => self.sh.availability[i].fetch_add(1, Relaxed),
                        (true, false) => self.sh.availability[i].fetch_sub(1, Relaxed),
                        _ => 0,
                    };
                    *slot = has;
                }
                let count = self.peer_has.iter().filter(|&&h| h).count();
                self.stat.pieces.store(count as u32, Relaxed);
                self.update_interest();
            }
            REQUEST if payload.len() >= 12 => self.serve_request(&payload).await?,
            PIECE if payload.len() >= 8 => self.on_block(&payload).await?,
            EXTENDED if !payload.is_empty() => self.on_extended(payload[0], &payload[1..]),
            _ => {}
        }
        Ok(())
    }

    // ---------- rozszerzenia (BEP 10): PEX i metadane ----------

    fn send_ext_handshake(&mut self) {
        let mut m = vec![("ut_metadata", Value::Int(UT_METADATA as i64))];
        if !self.sh.t.private {
            m.push(("ut_pex", Value::Int(UT_PEX as i64)));
        }
        let hs = Value::dict([
            ("m", Value::dict(m)),
            (
                "v",
                Value::bytes(concat!("mini-torrent ", env!("CARGO_PKG_VERSION"))),
            ),
            ("metadata_size", Value::Int(self.sh.t.info_bytes.len() as i64)),
        ]);
        let mut payload = vec![0u8];
        payload.extend(hs.encode());
        self.queue_msg(EXTENDED, &payload);
    }

    fn on_extended(&mut self, id: u8, body: &[u8]) {
        match id {
            0 => {
                let Ok(v) = bencode::decode(body) else { return };
                let m = v.get("m");
                let id_of = |k: &str| {
                    m.and_then(|m| m.get(k))
                        .and_then(Value::as_int)
                        .filter(|&i| (1..=255).contains(&i))
                        .map(|i| i as u8)
                };
                self.peer_pex = id_of("ut_pex").filter(|_| !self.sh.t.private);
                self.peer_metadata = id_of("ut_metadata");
                if let Some(name) = v.get("v").and_then(Value::as_str) {
                    *self.stat.client.lock().unwrap() = name.chars().take(32).collect();
                }
                // Pierwszą listę peerów wysyłamy szybko, potem co minutę.
                self.last_pex = Instant::now() - PEX_EVERY + Duration::from_secs(5);
            }
            UT_PEX if !self.sh.t.private => {
                let Ok(v) = bencode::decode(body) else { return };
                let mut peers = Vec::new();
                if let Some(b) = v.get("added").and_then(Value::as_bytes) {
                    peers.extend(tracker::parse_compact_v4(b));
                }
                if let Some(b) = v.get("added6").and_then(Value::as_bytes) {
                    peers.extend(tracker::parse_compact_v6(b));
                }
                peers.truncate(200);
                if !peers.is_empty() {
                    let _ = self.sh.pex_tx.send(peers);
                }
            }
            UT_METADATA => self.on_metadata_request(body),
            _ => {}
        }
    }

    /// Ktoś (np. z linkiem magnet) prosi o fragment sekcji info.
    fn on_metadata_request(&mut self, body: &[u8]) {
        let (Some(peer_id), Ok(v)) = (self.peer_metadata, bencode::decode(body)) else {
            return;
        };
        if v.get("msg_type").and_then(Value::as_int) != Some(0) {
            return;
        }
        let Some(piece) = v.get("piece").and_then(Value::as_int) else {
            return;
        };
        let info = &self.sh.t.info_bytes;
        let start = piece as usize * METADATA_BLOCK;
        let mut payload = vec![peer_id];
        if piece < 0 || start >= info.len() {
            payload.extend(Value::dict([("msg_type", Value::Int(2)), ("piece", Value::Int(piece))]).encode());
        } else {
            let end = (start + METADATA_BLOCK).min(info.len());
            payload.extend(
                Value::dict([
                    ("msg_type", Value::Int(1)),
                    ("piece", Value::Int(piece)),
                    ("total_size", Value::Int(info.len() as i64)),
                ])
                .encode(),
            );
            payload.extend_from_slice(&info[start..end]);
        }
        self.queue_msg(EXTENDED, &payload);
    }

    /// PEX: mówimy peerowi o innych peerach, z którymi jesteśmy połączeni.
    fn send_pex(&mut self) {
        let Some(id) = self.peer_pex else { return };
        self.last_pex = Instant::now();
        let now: std::collections::HashSet<SocketAddr> = self
            .sh
            .peer_map
            .lock()
            .unwrap()
            .keys()
            .copied()
            .filter(|a| *a != self.addr && !a.ip().is_loopback())
            .collect();
        let added: Vec<_> = now.difference(&self.pex_sent).copied().take(50).collect();
        let dropped: Vec<_> = self.pex_sent.difference(&now).copied().take(50).collect();
        if added.is_empty() && dropped.is_empty() {
            return;
        }
        let compact = |list: &[SocketAddr], v6: bool| -> Vec<u8> {
            let mut out = Vec::new();
            for a in list {
                match (a, v6) {
                    (SocketAddr::V4(a), false) => {
                        out.extend(a.ip().octets());
                        out.extend(a.port().to_be_bytes());
                    }
                    (SocketAddr::V6(a), true) => {
                        out.extend(a.ip().octets());
                        out.extend(a.port().to_be_bytes());
                    }
                    _ => {}
                }
            }
            out
        };
        let msg = Value::dict([
            ("added", Value::Bytes(compact(&added, false))),
            (
                "added.f",
                Value::Bytes(vec![0; added.iter().filter(|a| a.is_ipv4()).count()]),
            ),
            ("added6", Value::Bytes(compact(&added, true))),
            (
                "added6.f",
                Value::Bytes(vec![0; added.iter().filter(|a| a.is_ipv6()).count()]),
            ),
            ("dropped", Value::Bytes(compact(&dropped, false))),
            ("dropped6", Value::Bytes(compact(&dropped, true))),
        ]);
        for a in &added {
            self.pex_sent.insert(*a);
        }
        for a in &dropped {
            self.pex_sent.remove(a);
        }
        let mut payload = vec![id];
        payload.extend(msg.encode());
        self.queue_msg(EXTENDED, &payload);
    }

    /// Seedowanie: wysyłamy peerowi blok, o który prosi.
    async fn serve_request(&mut self, p: &[u8]) -> Result<()> {
        if self.am_choking {
            return Ok(());
        }
        let index = u32::from_be_bytes(p[0..4].try_into()?) as usize;
        let begin = u32::from_be_bytes(p[4..8].try_into()?);
        let len = u32::from_be_bytes(p[8..12].try_into()?);
        if index >= self.sh.t.pieces.len()
            || !self.sh.have[index].load(Relaxed)
            || len == 0
            || len > MAX_REQUEST
            || begin
                .checked_add(len)
                .is_none_or(|end| end > self.sh.t.piece_len(index))
        {
            return Ok(()); // nieprawidłowe albo czegoś nie mamy — ignorujemy
        }
        self.flush().await?;
        self.sh.limits.up.acquire(len as usize).await;
        let mut msg = Vec::with_capacity(8 + len as usize);
        msg.extend((index as u32).to_be_bytes());
        msg.extend(begin.to_be_bytes());
        msg.resize(8 + len as usize, 0);
        let offset = index as u64 * self.sh.t.piece_length + begin as u64;
        self.sh.storage.read_at(offset, &mut msg[8..])?;
        self.queue_msg(PIECE, &msg);
        self.flush().await?;
        self.sh.uploaded.fetch_add(len as u64, Relaxed);
        self.stat.uploaded.fetch_add(len as u64, Relaxed);
        self.last_useful = Instant::now();
        Ok(())
    }

    async fn on_block(&mut self, p: &[u8]) -> Result<()> {
        let index = u32::from_be_bytes(p[0..4].try_into()?) as usize;
        let begin = u32::from_be_bytes(p[4..8].try_into()?) as usize;
        let data = &p[8..];
        let Some(job) = &mut self.job else { return Ok(()) };
        if job.index != index
            || !begin.is_multiple_of(BLOCK_SIZE as usize)
            || begin + data.len() > job.buf.len()
        {
            return Ok(());
        }
        let bi = begin / BLOCK_SIZE as usize;
        if job.blocks[bi] == Block::Done {
            return Ok(());
        }
        job.buf[begin..begin + data.len()].copy_from_slice(data);
        job.blocks[bi] = Block::Done;
        job.received += 1;
        self.stat.downloaded.fetch_add(data.len() as u64, Relaxed);
        job.last_progress = Instant::now();
        self.last_useful = Instant::now();

        if job.received == job.blocks.len() {
            let job = self.job.take().unwrap();
            let ok = Sha1::digest(&job.buf)[..] == self.sh.t.pieces[job.index];
            if ok {
                self.sh.piece_tx.send((job.index, job.buf)).await.ok();
            }
            self.sh.release_piece(job.index);
            if !ok {
                bail!("peer wysłał uszkodzoną część {}", job.index);
            }
        }
        Ok(())
    }

    fn check_timeouts(&mut self) -> Result<()> {
        // Zdławieni za długo — oddajemy część innym, ale nie zrywamy połączenia.
        if let (Some(since), Some(job)) = (self.choked_since, &self.job) {
            if since.elapsed() > CHOKE_PATIENCE {
                let idx = job.index;
                self.job = None;
                self.sh.release_piece(idx);
            }
        }
        if let Some(job) = &self.job {
            if !self.peer_choking && job.last_progress.elapsed() > STALL_TIMEOUT {
                bail!("peer przestał wysyłać dane");
            }
        }
        // Obaj mamy wszystko — nic tu po nas.
        if self.sh.complete.load(Relaxed) && self.peer_has.iter().all(|&h| h) {
            bail!("obaj jesteśmy seedami");
        }
        if !self.am_interested && !self.peer_interested && self.last_useful.elapsed() > IDLE_TIMEOUT {
            bail!("połączenie bezczynne");
        }
        Ok(())
    }
}

/// Osobne zadanie czytające wiadomości (czytanie nie jest „cancel-safe” w select!).
async fn read_loop(mut rd: ReadHalf<PeerStream>, tx: mpsc::Sender<(u8, Vec<u8>)>, limits: Arc<Limits>) {
    let _ = async {
        loop {
            let mut len_buf = [0u8; 4];
            // Peery wysyłają keep-alive co ~2 min; 4 min ciszy = martwe połączenie.
            timeout(Duration::from_secs(240), rd.read_exact(&mut len_buf)).await??;
            let len = u32::from_be_bytes(len_buf) as usize;
            if len == 0 {
                continue;
            }
            if len > MAX_MSG {
                bail!("za duża wiadomość");
            }
            // Limit pobierania: przed odebraniem bloku danych czekamy na „żetony”.
            // Gdy przestajemy czytać, TCP sam spowalnia peera.
            let mut id = [0u8; 1];
            timeout(Duration::from_secs(60), rd.read_exact(&mut id)).await??;
            if id[0] == PIECE {
                limits.down.acquire(len.saturating_sub(9)).await;
            }
            let mut buf = vec![0u8; len - 1];
            timeout(Duration::from_secs(60), rd.read_exact(&mut buf)).await??;
            if tx.send((id[0], buf)).await.is_err() {
                return Ok(());
            }
        }
        #[allow(unreachable_code)]
        Ok::<(), anyhow::Error>(())
    }
    .await;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn rate_limiter_caps_throughput() {
        let l = RateLimiter::new();
        l.bytes_per_sec.store(1_000_000, Relaxed);
        let start = Instant::now();
        for _ in 0..200 {
            l.acquire(16 * 1024).await; // ~3.3 MB łącznie
        }
        let secs = start.elapsed().as_secs_f64();
        assert!(secs > 2.0 && secs < 4.5, "{secs}");
    }
}
