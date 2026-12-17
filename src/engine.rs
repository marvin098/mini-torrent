//! Silnik torrenta — działa na osobnym wątku z własnym runtime'em tokio,
//! a stan wystawia przez `Stats` (atomiki), które GUI czyta co klatkę.

use crate::peer::{self, Limits, PeerMap, Shared};
use crate::storage::{self, Storage};
use crate::torrent::Torrent;
use crate::tracker::{self, Event};
use crate::{dht, nat};
use anyhow::Result;
use sha1::{Digest, Sha1};
use std::collections::{HashMap, HashSet, VecDeque};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::net::TcpListener;
use tokio::sync::{broadcast, mpsc};

const MAX_OUTGOING: usize = 80;
const MAX_INCOMING: usize = 50;
/// Ilu peerom naraz wysyłamy (najlepszym), plus jeden wybierany na próbę.
const UPLOAD_SLOTS: usize = 4;
const RECHOKE_EVERY: Duration = Duration::from_secs(10);
const OPTIMISTIC_EVERY: u32 = 3; // co tyle przeliczeń zmieniamy peera „na próbę”
const REANNOUNCE: Duration = Duration::from_secs(120);
const RESUME_EVERY: Duration = Duration::from_secs(15);

#[derive(Clone, Debug, PartialEq)]
pub enum State {
    Checking,
    Connecting,
    Downloading,
    Seeding,
    /// Zatrzymane przed końcem — można wznowić.
    Paused,
    /// Zatrzymane po pobraniu całości (koniec seedowania).
    Stopped,
    Error(String),
}

impl State {
    pub fn is_running(&self) -> bool {
        matches!(
            self,
            State::Checking | State::Connecting | State::Downloading | State::Seeding
        )
    }
}

pub struct Stats {
    /// Pobrane części spośród potrzebnych (wybrane pliki).
    pub done_pieces: AtomicUsize,
    /// Ile części potrzeba dla wybranych plików i ile to bajtów.
    pub wanted_pieces: AtomicUsize,
    pub wanted_bytes: AtomicU64,
    pub checked_pieces: AtomicUsize,
    /// Bajty pobrane w tej sesji (do liczenia prędkości).
    pub downloaded: Arc<AtomicU64>,
    pub uploaded: Arc<AtomicU64>,
    pub peers: AtomicUsize,
    pub known_peers: AtomicUsize,
    pub listen_port: AtomicUsize,
    pub stop: AtomicBool,
    pub download_secs: Mutex<Option<f64>>,
    /// Połączeni peery (do listy w GUI).
    pub peer_map: PeerMap,
    /// Które części mamy (do mapy części w GUI).
    pub have_map: Mutex<Vec<bool>>,
    /// Stan przekierowania portu na routerze (UPnP / NAT-PMP), do pokazania w GUI.
    pub port_status: Mutex<String>,
    /// Wynik pełnego sprawdzenia plików („Sprawdź pliki”), gdy było robione przy tym starcie.
    pub check_report: Mutex<Option<CheckReport>>,
    state: Mutex<State>,
}

/// Wynik sprawdzenia SHA-1 wszystkich części: które wybrane pliki mają brakujące lub złe części.
#[derive(Clone, Debug)]
pub struct CheckReport {
    /// Ile wybranych plików sprawdzono.
    pub files: usize,
    /// Pliki z błędami: ścieżka w torrencie i liczba złych/brakujących części.
    pub bad: Vec<(String, usize)>,
}

/// Jak uruchomić torrent.
#[derive(Clone, Copy, Default)]
pub struct StartOptions {
    /// Pomiń plik .resume i sprawdź SHA-1 każdej części na dysku.
    pub full_check: bool,
    /// Po sprawdzeniu, gdy wszystko jest w porządku, zatrzymaj (zamiast seedować).
    pub stop_if_complete: bool,
}

impl Stats {
    pub fn state(&self) -> State {
        self.state.lock().unwrap().clone()
    }
    fn set_state(&self, s: State) {
        *self.state.lock().unwrap() = s;
    }
}

enum Outcome {
    Paused,
    Stopped,
}

fn new_stats(state: State) -> Arc<Stats> {
    Arc::new(Stats {
        done_pieces: AtomicUsize::new(0),
        wanted_pieces: AtomicUsize::new(0),
        wanted_bytes: AtomicU64::new(0),
        checked_pieces: AtomicUsize::new(0),
        downloaded: Arc::new(AtomicU64::new(0)),
        uploaded: Arc::new(AtomicU64::new(0)),
        peers: AtomicUsize::new(0),
        known_peers: AtomicUsize::new(0),
        listen_port: AtomicUsize::new(0),
        stop: AtomicBool::new(false),
        download_secs: Mutex::new(None),
        peer_map: Arc::default(),
        have_map: Mutex::new(Vec::new()),
        port_status: Mutex::new(String::new()),
        check_report: Mutex::new(None),
        state: Mutex::new(state),
    })
}

/// Statystyki torrenta, który jest na liście, ale nie działa (postęp z pliku .resume).
pub fn idle(t: &Torrent, out_dir: &Path, wanted_files: &[bool]) -> Arc<Stats> {
    let n = t.pieces.len();
    let sel = t.select(wanted_files);
    let have = storage::load_resume(&t.info_hash, out_dir, n).unwrap_or_else(|| vec![false; n]);
    let done = (0..n)
        .filter(|&i| have[i] && sel.pieces[i] && sel.readable[i])
        .count();
    let target = sel.pieces.iter().filter(|&&w| w).count();
    let stats = new_stats(if done == target {
        State::Stopped
    } else {
        State::Paused
    });
    stats.done_pieces.store(done, Relaxed);
    store_wanted(&stats, t, &sel.pieces);
    *stats.have_map.lock().unwrap() = have;
    stats
}

fn store_wanted(stats: &Stats, t: &Torrent, wanted: &[bool]) {
    let (mut count, mut bytes) = (0, 0);
    for i in (0..wanted.len()).filter(|&i| wanted[i]) {
        count += 1;
        bytes += t.piece_len(i) as u64;
    }
    stats.wanted_pieces.store(count, Relaxed);
    stats.wanted_bytes.store(bytes, Relaxed);
}

#[cfg(test)]
pub fn start(
    t: Arc<Torrent>,
    out_dir: PathBuf,
    wanted_files: Vec<bool>,
    limits: Arc<Limits>,
    on_update: impl Fn() + Send + 'static,
) -> Arc<Stats> {
    start_with(
        t,
        out_dir,
        wanted_files,
        limits,
        StartOptions::default(),
        on_update,
    )
}

pub fn start_with(
    t: Arc<Torrent>,
    out_dir: PathBuf,
    wanted_files: Vec<bool>,
    limits: Arc<Limits>,
    opts: StartOptions,
    on_update: impl Fn() + Send + 'static,
) -> Arc<Stats> {
    let stats = new_stats(if opts.full_check {
        State::Checking
    } else {
        State::Connecting
    });
    let s = stats.clone();
    std::thread::spawn(move || {
        let result = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .map_err(anyhow::Error::from)
            .and_then(|rt| {
                let r = rt.block_on(run(t, &out_dir, &wanted_files, s.clone(), limits, opts));
                rt.shutdown_background(); // zrywa wszystkie połączenia
                r
            });
        s.peers.store(0, Relaxed);
        s.peer_map.lock().unwrap().clear();
        s.set_state(match result {
            Ok(Outcome::Paused) => State::Paused,
            Ok(Outcome::Stopped) => State::Stopped,
            Err(e) => State::Error(format!("{e:#}")),
        });
        on_update();
    });
    stats
}

async fn run(
    t: Arc<Torrent>,
    out_dir: &Path,
    wanted_files: &[bool],
    stats: Arc<Stats>,
    limits: Arc<Limits>,
    opts: StartOptions,
) -> Result<Outcome> {
    if t.trackers.is_empty() && t.private {
        anyhow::bail!("prywatny torrent bez trackerów — nie ma skąd wziąć peerów");
    }
    let n = t.pieces.len();
    let sel = t.select(wanted_files);
    let wanted = sel.pieces;
    store_wanted(&stats, &t, &wanted);
    let target = wanted.iter().filter(|&&w| w).count();
    let (storage, existed) = Storage::open(out_dir, &t, &sel.open_files)?;
    let storage = Arc::new(storage);

    // --- Wznawianie: plik .resume albo pełna weryfikacja tego, co jest na dysku ---
    let mut have = vec![false; n];
    if opts.full_check {
        storage::delete_resume(&t.info_hash);
    }
    if existed || opts.full_check {
        if let Some(bits) = storage::load_resume(&t.info_hash, out_dir, n) {
            have = bits;
        } else {
            stats.set_state(State::Checking);
            let (st, t2, s2) = (storage.clone(), t.clone(), stats.clone());
            match tokio::task::spawn_blocking(move || verify(&st, &t2, &s2)).await?? {
                Some(bits) => have = bits,
                None => return Ok(Outcome::Paused),
            }
            storage::save_resume(&t.info_hash, out_dir, &have)?;
        }
    }
    // Części leżące częściowo w pominiętych plikach nie są na dysku w całości.
    for (h, &r) in have.iter_mut().zip(&sel.readable) {
        *h &= r;
    }
    let mut done_count = (0..n).filter(|&i| have[i] && wanted[i]).count();
    if opts.full_check {
        *stats.check_report.lock().unwrap() = Some(check_report(&t, &sel.open_files, &have));
        if opts.stop_if_complete && done_count == target {
            stats.done_pieces.store(done_count, Relaxed);
            *stats.have_map.lock().unwrap() = have;
            return Ok(Outcome::Stopped);
        }
    }

    // --- Wolne miejsce: pliki rzadkie nie rezerwują miejsca, więc sprawdzamy sami ---
    let missing: u64 = (0..n)
        .filter(|&i| !have[i] && wanted[i])
        .map(|i| t.piece_len(i) as u64)
        .sum();
    if let Some(free) = storage::free_space(out_dir) {
        const MARGIN: u64 = 64 * 1024 * 1024;
        if free < missing + MARGIN {
            anyhow::bail!(
                "za mało miejsca na dysku: potrzeba {}, wolne {}",
                crate::human(missing + MARGIN),
                crate::human(free)
            );
        }
    }
    stats.done_pieces.store(done_count, Relaxed);
    *stats.have_map.lock().unwrap() = have.clone();
    let complete = done_count == target;
    stats.set_state(if complete {
        State::Seeding
    } else {
        State::Connecting
    });

    let (piece_tx, mut piece_rx) = mpsc::channel::<(usize, Vec<u8>)>(16);
    // Zapis na dysk w osobnym wątku, żeby wolny dysk (HDD) nie blokował obsługi sieci.
    let (write_tx, mut written_rx) = spawn_writer(storage.clone());
    let mut writing: HashSet<usize> = HashSet::new();
    let (peers_tx, mut peers_rx) = mpsc::unbounded_channel::<Vec<SocketAddr>>();
    let (have_tx, _) = broadcast::channel(1024);
    let sh = Arc::new(Shared {
        t: t.clone(),
        peer_id: make_peer_id(),
        storage: storage.clone(),
        have: have.iter().map(|&h| AtomicBool::new(h)).collect(),
        complete: AtomicBool::new(complete),
        queue: Mutex::new((0..n).filter(|&i| !have[i] && wanted[i]).collect()),
        wanted: wanted.clone(),
        availability: (0..n).map(|_| Default::default()).collect(),
        in_flight: Mutex::new(HashMap::new()),
        piece_tx,
        have_tx,
        uploaded: stats.uploaded.clone(),
        downloaded: stats.downloaded.clone(),
        limits,
        peer_map: stats.peer_map.clone(),
        pex_tx: peers_tx.clone(),
    });

    // --- Nasłuch połączeń przychodzących (seedowanie dla tych, którzy nas znajdą) ---
    let incoming = Arc::new(AtomicUsize::new(0));
    let mut port = 0u16;
    for p in 6881..=6999u16 {
        if let Ok(listener) = TcpListener::bind(("0.0.0.0", p)).await {
            port = p;
            let (sh, incoming) = (sh.clone(), incoming.clone());
            tokio::spawn(async move {
                while let Ok((stream, _)) = listener.accept().await {
                    if incoming.load(Relaxed) >= MAX_INCOMING {
                        continue; // drop = rozłączenie
                    }
                    incoming.fetch_add(1, Relaxed);
                    let (sh, inc) = (sh.clone(), incoming.clone());
                    tokio::spawn(async move {
                        let _ = peer::accept(stream, sh).await;
                        inc.fetch_sub(1, Relaxed);
                    });
                }
            });
            break;
        }
    }
    stats.listen_port.store(port as usize, Relaxed);

    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(15))
        .user_agent("mini-torrent/0.3")
        .build()?;

    // --- Otwarcie portu na routerze, odnawiane co 30 min ---
    let mapping: Arc<Mutex<Option<nat::Mapping>>> = Arc::default();
    if port != 0 {
        let (client, mapping, stats) = (client.clone(), mapping.clone(), stats.clone());
        tokio::spawn(async move {
            loop {
                let status = match nat::map_port(&client, port).await {
                    Ok(m) => {
                        let s = format!("port {port} otwarty ({})", m.label());
                        *mapping.lock().unwrap() = Some(m);
                        s
                    }
                    Err(_) => format!("port {port}: router nie pozwolił go otworzyć (UPnP/NAT-PMP)"),
                };
                *stats.port_status.lock().unwrap() = status;
                tokio::time::sleep(Duration::from_secs(30 * 60)).await;
            }
        });
    }

    // --- DHT: dodatkowe źródło peerów (nie dla torrentów prywatnych) ---
    if !t.private {
        let (tx, hash, stats) = (peers_tx.clone(), t.info_hash, stats.clone());
        tokio::spawn(async move {
            loop {
                let _ = dht::lookup(hash, tx.clone()).await;
                // Mało peerów = szukaj częściej.
                let wait = if stats.peers.load(Relaxed) < 10 { 60 } else { 300 };
                tokio::time::sleep(Duration::from_secs(wait)).await;
            }
        });
    }

    let active: Arc<Mutex<HashSet<SocketAddr>>> = Arc::default();
    let mut pool: VecDeque<SocketAddr> = VecDeque::new();
    let mut known: HashSet<SocketAddr> = HashSet::new();
    let mut last_announce: Option<Instant> = None;
    let mut next_event = Event::Started;
    let mut dirty = false;
    let mut last_resume_save = Instant::now();
    let started = Instant::now();
    let mut tick = tokio::time::interval(Duration::from_millis(500));
    let mut choker = Choker::default();

    let save = |have_snapshot: Vec<bool>| {
        let (st, hash, dir) = (storage.clone(), t.info_hash, out_dir.to_path_buf());
        // Kolejność ma znaczenie: najpierw dane na dysk, potem zapis, że je mamy.
        tokio::task::spawn_blocking(move || -> Result<()> {
            st.sync()?;
            storage::save_resume(&hash, &dir, &have_snapshot)
        })
    };
    let snapshot = |sh: &Shared| sh.have.iter().map(|h| h.load(Relaxed)).collect::<Vec<bool>>();

    loop {
        tokio::select! {
            Some((idx, data)) = piece_rx.recv() => {
                if sh.have[idx].load(Relaxed) || !writing.insert(idx) {
                    continue; // duplikat z końcówki
                }
                if stats.state() == State::Connecting {
                    stats.set_state(State::Downloading);
                }
                if write_tx.send((idx, data)).await.is_err() {
                    anyhow::bail!("wątek zapisu na dysk przestał działać");
                }
            }
            Some(res) = written_rx.recv() => {
                let idx = res?;
                writing.remove(&idx);
                sh.have[idx].store(true, Relaxed);
                stats.have_map.lock().unwrap()[idx] = true;
                let _ = sh.have_tx.send(idx);
                done_count += wanted[idx] as usize;
                dirty = true;
                stats.done_pieces.store(done_count, Relaxed);
                if done_count == target && !sh.complete.load(Relaxed) {
                    sh.complete.store(true, Relaxed);
                    *stats.download_secs.lock().unwrap() = Some(started.elapsed().as_secs_f64());
                    stats.set_state(State::Seeding);
                    save(snapshot(&sh)).await??;
                    dirty = false;
                    next_event = Event::Completed;
                    last_announce = None; // od razu powiedz trackerom, że jesteśmy seedem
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
                if stats.stop.load(Relaxed) {
                    save(snapshot(&sh)).await??;
                    let m = mapping.lock().unwrap().take();
                    if let Some(m) = m {
                        nat::unmap_port(&client, &m, port).await;
                    }
                    return Ok(if sh.complete.load(Relaxed) { Outcome::Stopped } else { Outcome::Paused });
                }
                if dirty && last_resume_save.elapsed() > RESUME_EVERY {
                    save(snapshot(&sh)); // w tle
                    dirty = false;
                    last_resume_save = Instant::now();
                }

                let mut n_active = active.lock().unwrap().len();
                let need_peers = pool.is_empty() && n_active < MAX_OUTGOING / 2;
                let since = last_announce.map(|i| i.elapsed());
                if since.is_none() || since > Some(REANNOUNCE) || (need_peers && since > Some(Duration::from_secs(if known.is_empty() { 10 } else { 30 }))) {
                    last_announce = Some(Instant::now());
                    if need_peers {
                        let act = active.lock().unwrap();
                        known.retain(|a| act.contains(a));
                    }
                    let left = (target - done_count) as u64 * t.piece_length;
                    let params = tracker::Params {
                        port,
                        downloaded: stats.downloaded.load(Relaxed),
                        uploaded: stats.uploaded.load(Relaxed),
                        left: left.min(t.total_length),
                        event: next_event,
                    };
                    next_event = Event::None;
                    for url in t.trackers.clone() {
                        let (client, t, tx, pid) = (client.clone(), t.clone(), peers_tx.clone(), sh.peer_id);
                        tokio::spawn(async move {
                            if let Ok(peers) = tracker::announce(&client, &url, &t.info_hash, &pid, params).await {
                                let _ = tx.send(peers);
                            }
                        });
                    }
                }

                while n_active < MAX_OUTGOING {
                    let Some(addr) = pool.pop_front() else { break };
                    if !active.lock().unwrap().insert(addr) {
                        continue;
                    }
                    n_active += 1;
                    let (sh, a) = (sh.clone(), active.clone());
                    tokio::spawn(async move {
                        let _ = peer::connect(addr, sh).await;
                        a.lock().unwrap().remove(&addr);
                    });
                }
                stats.peers.store(n_active + incoming.load(Relaxed), Relaxed);
                choker.tick(&stats.peer_map, sh.complete.load(Relaxed));
            }
        }
    }
}

/// Choker (BEP 3): wysyłamy tylko kilku peerom naraz, tym, od których najszybciej pobieramy
/// (po pobraniu: którym najszybciej wysyłamy), plus jednemu losowanemu „na próbę”, żeby
/// znaleźć lepszych. Wysyłanie do wszystkich naraz zapychało łącze w górę i dusiło pobieranie.
#[derive(Default)]
struct Choker {
    last: Option<Instant>,
    rounds: u32,
    optimistic: Option<SocketAddr>,
    /// Liczniki bajtów z poprzedniego przeliczenia: (pobrane, wysłane).
    prev: HashMap<SocketAddr, (u64, u64)>,
}

impl Choker {
    fn tick(&mut self, peers: &PeerMap, seeding: bool) {
        let peers: Vec<(SocketAddr, Arc<peer::PeerStat>)> = peers
            .lock()
            .unwrap()
            .iter()
            .map(|(a, s)| (*a, s.clone()))
            .collect();
        let due = self.last.is_none_or(|t| t.elapsed() >= RECHOKE_EVERY);
        if !due {
            // Między przeliczeniami: wolny slot od razu dla nowego chętnego.
            let used = peers
                .iter()
                .filter(|(_, s)| s.upload_slot.load(Relaxed) && s.interested.load(Relaxed))
                .count();
            let mut free = (UPLOAD_SLOTS + 1).saturating_sub(used);
            for (_, s) in &peers {
                if free == 0 {
                    break;
                }
                if s.interested.load(Relaxed) && !s.upload_slot.load(Relaxed) {
                    s.upload_slot.store(true, Relaxed);
                    free -= 1;
                }
            }
            return;
        }
        self.last = Some(Instant::now());
        self.rounds = self.rounds.wrapping_add(1);

        let mut prev = HashMap::new();
        let mut ranked: Vec<(u64, SocketAddr)> = Vec::new();
        for (addr, s) in &peers {
            let now = (s.downloaded.load(Relaxed), s.uploaded.load(Relaxed));
            let (pd, pu) = self.prev.get(addr).copied().unwrap_or(now);
            prev.insert(*addr, now);
            if s.interested.load(Relaxed) {
                let score = if seeding {
                    now.1.saturating_sub(pu)
                } else {
                    now.0.saturating_sub(pd)
                };
                ranked.push((score, *addr));
            }
        }
        self.prev = prev;
        ranked.sort_by_key(|&(score, _)| std::cmp::Reverse(score));
        let mut chosen: HashSet<SocketAddr> = ranked.iter().take(UPLOAD_SLOTS).map(|&(_, a)| a).collect();

        let rest: Vec<SocketAddr> = ranked.iter().skip(UPLOAD_SLOTS).map(|&(_, a)| a).collect();
        let keep = self.optimistic.filter(|a| rest.contains(a));
        self.optimistic = if keep.is_some() && !self.rounds.is_multiple_of(OPTIMISTIC_EVERY) {
            keep
        } else if rest.is_empty() {
            None
        } else {
            Some(rest[rand::random_range(0..rest.len())])
        };
        chosen.extend(self.optimistic);

        for (addr, s) in &peers {
            s.upload_slot.store(chosen.contains(addr), Relaxed);
        }
    }
}

/// Wątek zapisujący części na dysk. Odsyła numer zapisanej części albo błąd (np. pełny dysk).
#[allow(clippy::type_complexity)]
fn spawn_writer(
    storage: Arc<Storage>,
) -> (
    mpsc::Sender<(usize, Vec<u8>)>,
    mpsc::UnboundedReceiver<Result<usize>>,
) {
    let (tx, mut rx) = mpsc::channel::<(usize, Vec<u8>)>(8);
    let (done_tx, done_rx) = mpsc::unbounded_channel();
    std::thread::spawn(move || {
        while let Some((idx, data)) = rx.blocking_recv() {
            let res = storage.write_piece(idx, &data).map(|_| idx);
            let failed = res.is_err();
            if done_tx.send(res).is_err() || failed {
                return;
            }
        }
    });
    (tx, done_rx)
}

/// Które otwarte (wybrane) pliki mają części, których nie ma albo nie zgadza się ich SHA-1.
fn check_report(t: &Torrent, open_files: &[bool], have: &[bool]) -> CheckReport {
    let pl = t.piece_length;
    let (mut files, mut bad, mut off) = (0, Vec::new(), 0u64);
    for (i, f) in t.files.iter().enumerate() {
        let start = off;
        off += f.length;
        if f.pad || f.length == 0 || !open_files.get(i).copied().unwrap_or(true) {
            continue;
        }
        files += 1;
        let range = (start / pl) as usize..=((start + f.length - 1) / pl) as usize;
        let missing = have[range].iter().filter(|&&h| !h).count();
        if missing > 0 {
            // W torrencie wieloplikowym pierwsza część ścieżki to folder torrenta.
            let rel: PathBuf = f.path.components().skip(1).collect();
            let name = if rel.as_os_str().is_empty() { &f.path } else { &rel };
            bad.push((name.display().to_string(), missing));
        }
    }
    CheckReport { files, bad }
}

/// Sprawdza SHA-1 każdej części na dysku (kilka wątków naraz). `None` = przerwane.
fn verify(st: &Storage, t: &Torrent, stats: &Stats) -> Result<Option<Vec<bool>>> {
    let n = t.pieces.len();
    let threads = std::thread::available_parallelism()
        .map(|x| x.get())
        .unwrap_or(2)
        .clamp(1, 4);
    let have: Vec<AtomicBool> = (0..n).map(|_| AtomicBool::new(false)).collect();
    let next = AtomicUsize::new(0);
    std::thread::scope(|s| -> Result<()> {
        let handles: Vec<_> = (0..threads)
            .map(|_| {
                s.spawn(|| -> Result<()> {
                    let mut buf = vec![0u8; t.piece_length as usize];
                    loop {
                        if stats.stop.load(Relaxed) {
                            return Ok(());
                        }
                        let i = next.fetch_add(1, Relaxed);
                        if i >= n {
                            return Ok(());
                        }
                        let len = t.piece_len(i) as usize;
                        st.read_at(i as u64 * t.piece_length, &mut buf[..len])?;
                        if Sha1::digest(&buf[..len])[..] == t.pieces[i] {
                            have[i].store(true, Relaxed);
                        }
                        stats.checked_pieces.fetch_add(1, Relaxed);
                    }
                })
            })
            .collect();
        for h in handles {
            h.join()
                .map_err(|_| anyhow::anyhow!("wątek weryfikacji padł"))??;
        }
        Ok(())
    })?;
    if stats.stop.load(Relaxed) {
        return Ok(None);
    }
    Ok(Some(have.into_iter().map(|h| h.into_inner()).collect()))
}

pub(crate) fn make_peer_id() -> [u8; 20] {
    use rand::RngExt;
    let mut id = *b"-MT0003-000000000000";
    let mut rng = rand::rng();
    for b in &mut id[8..] {
        *b = rng.sample(rand::distr::Alphanumeric);
    }
    id
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    fn bstr(out: &mut Vec<u8>, s: &[u8]) {
        out.extend(format!("{}:", s.len()).bytes());
        out.extend_from_slice(s);
    }

    /// Buduje wieloplikowy .torrent z podanych plików (nazwa, zawartość).
    pub fn make_torrent(name: &str, tracker: &str, piece_len: usize, files: &[(&str, &[u8])]) -> Vec<u8> {
        let all: Vec<u8> = files.iter().flat_map(|(_, d)| d.iter().copied()).collect();
        let mut pieces = Vec::new();
        for chunk in all.chunks(piece_len) {
            pieces.extend_from_slice(&Sha1::digest(chunk));
        }
        let mut info = b"d5:filesl".to_vec();
        for (fname, data) in files {
            info.extend(format!("d6:lengthi{}e4:pathl", data.len()).bytes());
            bstr(&mut info, fname.as_bytes());
            info.extend(b"ee");
        }
        info.extend(b"e4:name");
        bstr(&mut info, name.as_bytes());
        info.extend(format!("12:piece lengthi{piece_len}e6:pieces").bytes());
        bstr(&mut info, &pieces);
        info.push(b'e');
        let mut out = b"d8:announce".to_vec();
        bstr(&mut out, tracker.as_bytes());
        out.extend(b"4:info");
        out.extend(info);
        out.push(b'e');
        out
    }

    /// Minimalny tracker HTTP: zapamiętuje porty i oddaje wszystkich jako 127.0.0.1.
    async fn tiny_tracker() -> String {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let ports: Arc<Mutex<Vec<u16>>> = Arc::default();
        tokio::spawn(async move {
            while let Ok((mut s, _)) = listener.accept().await {
                let ports = ports.clone();
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 4096];
                    let n = s.read(&mut buf).await.unwrap_or(0);
                    let req = String::from_utf8_lossy(&buf[..n]).to_string();
                    if let Some(p) = req.split("port=").nth(1) {
                        let p: String = p.chars().take_while(|c| c.is_ascii_digit()).collect();
                        if let Ok(p) = p.parse::<u16>() {
                            let mut v = ports.lock().unwrap();
                            if !v.contains(&p) {
                                v.push(p);
                            }
                        }
                    }
                    let mut compact = Vec::new();
                    for p in ports.lock().unwrap().iter() {
                        compact.extend([127, 0, 0, 1]);
                        compact.extend(p.to_be_bytes());
                    }
                    let mut body = b"d8:intervali60e5:peers".to_vec();
                    bstr(&mut body, &compact);
                    body.push(b'e');
                    let head = format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        body.len()
                    );
                    let _ = s.write_all(head.as_bytes()).await;
                    let _ = s.write_all(&body).await;
                });
            }
        });
        format!("http://{addr}/announce")
    }

    fn wait_until(stats: &Stats, secs: u64, cond: impl Fn(&Stats) -> bool) -> bool {
        let end = Instant::now() + Duration::from_secs(secs);
        while Instant::now() < end {
            if cond(stats) {
                return true;
            }
            std::thread::sleep(Duration::from_millis(100));
        }
        false
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn downloads_from_local_seeder() {
        swarm_test("all", vec![]).await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn downloads_only_selected_file() {
        swarm_test("sel", vec![false, true]).await;
    }

    async fn swarm_test(tag: &str, wanted: Vec<bool>) {
        let tracker = tiny_tracker().await;
        let rng_data =
            |n: usize, seed: u8| -> Vec<u8> { (0..n).map(|i| (i as u8).wrapping_mul(31) ^ seed).collect() };
        let a = rng_data(100_000, 7);
        let b = rng_data(250_123, 99);
        let name = format!("mt-test-{tag}-{}", std::process::id());
        let data = make_torrent(&name, &tracker, 32 * 1024, &[("a.bin", &a), ("sub_b.bin", &b)]);
        let t = Arc::new(Torrent::from_bytes(&data).unwrap());

        let root = std::env::temp_dir().join(&name);
        let (seed_dir, leech_dir) = (root.join("seed"), root.join("leech"));
        let _ = fs_remove(&root);
        std::fs::create_dir_all(seed_dir.join(&name)).unwrap();
        std::fs::write(seed_dir.join(&name).join("a.bin"), &a).unwrap();
        std::fs::write(seed_dir.join(&name).join("sub_b.bin"), &b).unwrap();
        std::fs::create_dir_all(&leech_dir).unwrap();
        storage::delete_resume(&t.info_hash);

        let limiter = Arc::new(Limits::default());
        let seeder = start(t.clone(), seed_dir.clone(), vec![], limiter.clone(), || {});
        let n = t.pieces.len();
        let s2 = seeder.clone();
        assert!(
            tokio::task::spawn_blocking(move || wait_until(&s2, 30, |s| s.state() == State::Seeding))
                .await
                .unwrap(),
            "seeder nie wystartował: {:?}",
            seeder.state()
        );
        // Metadane (BEP 9) od seedera — tak jak przy linku magnet.
        let seed_addr: SocketAddr = format!("127.0.0.1:{}", seeder.listen_port.load(Relaxed))
            .parse()
            .unwrap();
        let info = crate::magnet::from_peer(seed_addr, t.info_hash, make_peer_id())
            .await
            .unwrap();
        assert_eq!(info, t.info_bytes);
        storage::delete_resume(&t.info_hash); // leecher ma zacząć od zera
        let leecher = start(t.clone(), leech_dir.clone(), vec![], limiter, || {});
        let l2 = leecher.clone();
        let ok =
            tokio::task::spawn_blocking(move || wait_until(&l2, 60, |s| s.done_pieces.load(Relaxed) == n))
                .await
                .unwrap();
        assert!(
            ok,
            "pobrano {}/{n}, stan {:?}",
            leecher.done_pieces.load(Relaxed),
            leecher.state()
        );
        seeder.stop.store(true, Relaxed);
        leecher.stop.store(true, Relaxed);
        let l3 = leecher.clone();
        tokio::task::spawn_blocking(move || wait_until(&l3, 10, |s| !s.state().is_running()))
            .await
            .unwrap();

        if wanted.first().copied().unwrap_or(true) {
            assert_eq!(std::fs::read(leech_dir.join(&name).join("a.bin")).unwrap(), a);
        }
        assert_eq!(std::fs::read(leech_dir.join(&name).join("sub_b.bin")).unwrap(), b);
        storage::delete_resume(&t.info_hash);
        let _ = fs_remove(&root);
    }

    fn fs_remove(p: &Path) -> std::io::Result<()> {
        std::fs::remove_dir_all(p)
    }

    #[test]
    fn full_check_reports_damaged_file() {
        let name = format!("mt-check-{}", std::process::id());
        let a: Vec<u8> = (0..70_000u32).map(|i| (i * 7) as u8).collect();
        let b: Vec<u8> = (0..90_000u32).map(|i| (i * 13) as u8).collect();
        let data = make_torrent(
            &name,
            "http://127.0.0.1:1/announce",
            16 * 1024,
            &[("a.bin", &a), ("b.bin", &b)],
        );
        let t = Arc::new(Torrent::from_bytes(&data).unwrap());
        let root = std::env::temp_dir().join(&name);
        let _ = fs_remove(&root);
        std::fs::create_dir_all(root.join(&name)).unwrap();
        std::fs::write(root.join(&name).join("a.bin"), &a).unwrap();
        std::fs::write(root.join(&name).join("b.bin"), &b).unwrap();
        let opts = StartOptions {
            full_check: true,
            stop_if_complete: true,
        };
        let run = || {
            start_with(
                t.clone(),
                root.clone(),
                vec![],
                Arc::new(Limits::default()),
                opts,
                || {},
            )
        };

        // Wszystko na miejscu: raport bez błędów, torrent sam się zatrzymuje.
        let s = run();
        assert!(
            wait_until(&s, 30, |s| !s.state().is_running()),
            "stan {:?}",
            s.state()
        );
        assert_eq!(s.state(), State::Stopped);
        let r = s.check_report.lock().unwrap().clone().unwrap();
        assert_eq!((r.files, r.bad.len()), (2, 0));

        // Jeden bajt zmieniony w b.bin: raport wskazuje ten plik, a torrent próbuje go dociągnąć.
        let mut b2 = b.clone();
        b2[50_000] ^= 0xff;
        std::fs::write(root.join(&name).join("b.bin"), &b2).unwrap();
        let s = run();
        assert!(wait_until(&s, 30, |s| s.check_report.lock().unwrap().is_some()));
        let r = s.check_report.lock().unwrap().clone().unwrap();
        assert_eq!(r.bad, vec![("b.bin".to_string(), 1)]);
        assert_ne!(s.state(), State::Stopped);
        s.stop.store(true, Relaxed);
        assert!(wait_until(&s, 10, |s| !s.state().is_running()));
        storage::delete_resume(&t.info_hash);
        let _ = fs_remove(&root);
    }
}
