//! Silnik pobierania — działa na osobnym wątku z własnym runtime'em tokio,
//! a stan wystawia przez `Stats` (atomiki), które GUI czyta co klatkę.

use crate::peer::Peer;
use crate::torrent::Torrent;
use crate::tracker;
use anyhow::{Context, Result};
use sha1::{Digest, Sha1};
use std::collections::{HashSet, VecDeque};
use std::fs::{self, File};
use std::io::{Seek, SeekFrom, Write};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::mpsc;

const MAX_PEERS: usize = 40;
const LISTEN_PORT: u16 = 6881;
const REANNOUNCE: Duration = Duration::from_secs(120);

#[derive(Clone, Debug, PartialEq)]
pub enum State {
    Connecting,
    Downloading,
    Done { secs: f64 },
    Cancelled,
    Error(String),
}

pub struct Stats {
    pub done_pieces: AtomicUsize,
    pub downloaded: AtomicU64,
    pub peers: AtomicUsize,
    pub known_peers: AtomicUsize,
    pub cancel: AtomicBool,
    pub state: Mutex<State>,
}

impl Stats {
    pub fn state(&self) -> State {
        self.state.lock().unwrap().clone()
    }
    fn set_state(&self, s: State) {
        *self.state.lock().unwrap() = s;
    }
}

/// Uruchamia pobieranie w tle. `on_update` jest wołane przy zmianach (np. by odświeżyć GUI).
pub fn start(t: Arc<Torrent>, out_dir: PathBuf, on_update: impl Fn() + Send + 'static) -> Arc<Stats> {
    let stats = Arc::new(Stats {
        done_pieces: AtomicUsize::new(0),
        downloaded: AtomicU64::new(0),
        peers: AtomicUsize::new(0),
        known_peers: AtomicUsize::new(0),
        cancel: AtomicBool::new(false),
        state: Mutex::new(State::Connecting),
    });
    let s = stats.clone();
    std::thread::spawn(move || {
        let started = Instant::now();
        let result = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .map_err(anyhow::Error::from)
            .and_then(|rt| {
                let r = rt.block_on(run(t, &out_dir, s.clone()));
                rt.shutdown_background(); // przerywa wszystkie połączenia z peerami
                r
            });
        s.peers.store(0, Relaxed);
        s.set_state(match result {
            Ok(true) => State::Done {
                secs: started.elapsed().as_secs_f64(),
            },
            Ok(false) => State::Cancelled,
            Err(e) => State::Error(format!("{e:#}")),
        });
        on_update();
    });
    stats
}

type Queue = Arc<Mutex<VecDeque<usize>>>;
type Active = Arc<Mutex<HashSet<SocketAddr>>>;

/// Zwraca Ok(true) po pobraniu całości, Ok(false) po anulowaniu.
async fn run(t: Arc<Torrent>, out_dir: &Path, stats: Arc<Stats>) -> Result<bool> {
    if t.trackers.is_empty() {
        anyhow::bail!("torrent nie ma trackerów (DHT nie jest obsługiwane)");
    }
    let mut storage = Storage::create(out_dir, &t)?;
    let peer_id = make_peer_id();
    let num_pieces = t.pieces.len();

    let queue: Queue = Arc::new(Mutex::new((0..num_pieces).collect()));
    let active: Active = Arc::new(Mutex::new(HashSet::new()));
    let (piece_tx, mut piece_rx) = mpsc::channel::<(usize, Vec<u8>)>(64);
    let (peers_tx, mut peers_rx) = mpsc::unbounded_channel::<Vec<SocketAddr>>();

    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(15))
        .user_agent("mini-torrent/0.2")
        .build()?;

    let mut pool: VecDeque<SocketAddr> = VecDeque::new();
    let mut known: HashSet<SocketAddr> = HashSet::new();
    let mut done = vec![false; num_pieces];
    let mut done_count = 0usize;
    let mut last_announce: Option<Instant> = None;
    let mut tick = tokio::time::interval(Duration::from_millis(500));

    loop {
        tokio::select! {
            Some((idx, data)) = piece_rx.recv() => {
                if !done[idx] {
                    storage.write_piece(idx, t.piece_length, &data)?;
                    done[idx] = true;
                    done_count += 1;
                    stats.done_pieces.store(done_count, Relaxed);
                    stats.downloaded.fetch_add(data.len() as u64, Relaxed);
                    if stats.state() == State::Connecting {
                        stats.set_state(State::Downloading);
                    }
                }
                if done_count == num_pieces {
                    storage.flush()?;
                    return Ok(true);
                }
            }
            Some(peers) = peers_rx.recv() => {
                for p in peers {
                    if known.insert(p) {
                        pool.push_back(p);
                    }
                }
                stats.known_peers.store(known.len(), Relaxed);
            }
            _ = tick.tick() => {
                if stats.cancel.load(Relaxed) {
                    storage.flush()?;
                    return Ok(false);
                }
                let mut n_active = active.lock().unwrap().len();

                let need_peers = pool.is_empty() && n_active < MAX_PEERS / 2;
                let since = last_announce.map(|i| i.elapsed());
                if since.is_none() || since > Some(REANNOUNCE) || (need_peers && since > Some(Duration::from_secs(20))) {
                    last_announce = Some(Instant::now());
                    if need_peers {
                        let act = active.lock().unwrap();
                        known.retain(|a| act.contains(a));
                    }
                    for url in t.trackers.clone() {
                        let (client, t, tx) = (client.clone(), t.clone(), peers_tx.clone());
                        tokio::spawn(async move {
                            if let Ok(peers) = tracker::announce(&client, &url, &t, &peer_id, LISTEN_PORT).await {
                                let _ = tx.send(peers);
                            }
                        });
                    }
                }

                while n_active < MAX_PEERS {
                    let Some(addr) = pool.pop_front() else { break };
                    if !active.lock().unwrap().insert(addr) {
                        continue;
                    }
                    n_active += 1;
                    let (t, q, a, tx) = (t.clone(), queue.clone(), active.clone(), piece_tx.clone());
                    tokio::spawn(async move {
                        let _ = run_peer(addr, t, peer_id, q, tx).await;
                        a.lock().unwrap().remove(&addr);
                    });
                }
                stats.peers.store(n_active, Relaxed);
            }
        }
    }
}

/// Obsługa jednego peera: bierze z kolejki części, które peer posiada, i je pobiera.
async fn run_peer(
    addr: SocketAddr,
    t: Arc<Torrent>,
    peer_id: [u8; 20],
    queue: Queue,
    tx: mpsc::Sender<(usize, Vec<u8>)>,
) -> Result<()> {
    let mut peer = Peer::connect(addr, &t.info_hash, &peer_id, t.pieces.len()).await?;
    loop {
        let idx = {
            let mut q = queue.lock().unwrap();
            match q.iter().position(|&i| peer.has[i]) {
                Some(pos) => q.remove(pos).unwrap(),
                None => return Ok(()),
            }
        };
        match peer.download_piece(idx, t.piece_len(idx)).await {
            Ok(data) if Sha1::digest(&data)[..] == t.pieces[idx] => {
                tx.send((idx, data)).await.ok();
            }
            Ok(_) => {
                queue.lock().unwrap().push_back(idx);
                anyhow::bail!("zły hash części {idx} od {addr}");
            }
            Err(e) => {
                queue.lock().unwrap().push_back(idx);
                return Err(e);
            }
        }
    }
}

/// Zapis części na dysk — część może zachodzić na kilka plików.
struct Storage {
    files: Vec<(Option<File>, u64, u64)>, // (plik, offset globalny, długość); None = wypełniacz
}

impl Storage {
    fn create(out_dir: &Path, t: &Torrent) -> Result<Self> {
        let mut files = Vec::new();
        let mut offset = 0;
        for f in &t.files {
            if f.pad {
                files.push((None, offset, f.length));
                offset += f.length;
                continue;
            }
            let path = out_dir.join(&f.path);
            if let Some(parent) = path.parent() {
                fs::create_dir_all(parent)?;
            }
            let file = File::options()
                .create(true)
                .write(true)
                .truncate(false)
                .open(&path)
                .with_context(|| format!("nie mogę utworzyć {}", path.display()))?;
            file.set_len(f.length)?;
            files.push((Some(file), offset, f.length));
            offset += f.length;
        }
        Ok(Storage { files })
    }

    fn write_piece(&mut self, index: usize, piece_length: u64, data: &[u8]) -> Result<()> {
        let mut pos = index as u64 * piece_length;
        let mut rest = data;
        for (file, start, len) in &mut self.files {
            if rest.is_empty() {
                break;
            }
            let end = *start + *len;
            if pos >= end {
                continue;
            }
            let n = rest.len().min((end - pos) as usize);
            if let Some(file) = file {
                file.seek(SeekFrom::Start(pos - *start))?;
                file.write_all(&rest[..n])?;
            }
            rest = &rest[n..];
            pos += n as u64;
        }
        Ok(())
    }

    fn flush(&mut self) -> Result<()> {
        for f in self.files.iter().filter_map(|(f, ..)| f.as_ref()) {
            f.sync_all()?;
        }
        Ok(())
    }
}

fn make_peer_id() -> [u8; 20] {
    use rand::Rng;
    let mut id = *b"-MT0002-000000000000";
    let mut rng = rand::thread_rng();
    for b in &mut id[8..] {
        *b = rng.sample(rand::distributions::Alphanumeric);
    }
    id
}
