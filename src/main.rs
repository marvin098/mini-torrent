//! mini-torrent — lekki klient BitTorrent w Ruście z minimalistycznym GUI (egui).
//!
//! Przeciągnij plik .torrent do okna albo uruchom: mini-torrent <plik.torrent>

// W wersji release na Windowsie nie pokazuj czarnego okna konsoli.
#![cfg_attr(all(windows, not(debug_assertions)), windows_subsystem = "windows")]

mod bencode;
mod dht;
mod engine;
mod magnet;
mod mse;
mod nat;
mod peer;
mod storage;
mod torrent;
mod tracker;

use eframe::egui::{self, Color32, RichText, Stroke};
use engine::{State, Stats};
use peer::Limits;
use std::collections::{HashMap, VecDeque};
use std::fs;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering::Relaxed;
use std::sync::Arc;
use std::time::{Duration, Instant};
use torrent::Torrent;

const HISTORY: usize = 60; // sekund historii prędkości na wykresie
const ACCENT: Color32 = Color32::from_rgb(222, 165, 132); // pobieranie — rdzawy, w klimacie Rusta
const UPLOAD: Color32 = Color32::from_rgb(120, 170, 230); // wysyłanie — niebieski
const DONE: Color32 = Color32::from_rgb(90, 180, 110);

/// Port lokalny, na którym działająca kopia programu przyjmuje pliki od kolejnych uruchomień
/// (dwuklik na .torrent przy otwartym oknie nie startuje drugiego programu).
const INSTANCE_PORT: u16 = 47613;

fn main() -> eframe::Result {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let listener = match std::net::TcpListener::bind(("127.0.0.1", INSTANCE_PORT)) {
        Ok(l) => Some(l),
        Err(_) => {
            // Program już działa: przekaż mu pliki i zakończ.
            if let Ok(mut s) = std::net::TcpStream::connect(("127.0.0.1", INSTANCE_PORT)) {
                use std::io::Write;
                let _ = s.write_all(format!("{}\n", args.join("\n")).as_bytes());
                return Ok(());
            }
            None // port zajęty przez coś innego, działamy bez tego
        }
    };
    let options = eframe::NativeOptions {
        viewport: egui::ViewportBuilder::default()
            .with_title("mini-torrent")
            .with_inner_size([640.0, 540.0])
            .with_min_inner_size([480.0, 320.0])
            .with_drag_and_drop(true),
        ..Default::default()
    };
    eframe::run_native(
        "mini-torrent",
        options,
        Box::new(|cc| {
            let mut app = App::new(cc.egui_ctx.clone());
            app.restore_session();
            // Plik podany jako argument ("Otwórz za pomocą…" albo upuszczony na ikonę .exe)
            for arg in &args {
                app.open_arg(arg);
            }
            if let Some(l) = listener {
                app.inbox = Some(listen_for_instances(l, cc.egui_ctx.clone()));
            }
            Ok(Box::new(app))
        }),
    )
}

struct Download {
    torrent: Arc<Torrent>,
    out_dir: PathBuf,
    /// Które pliki pobierać (pusta lista = wszystkie).
    wanted: Vec<bool>,
    stats: Arc<Stats>,
    down_history: VecDeque<f64>, // B/s, próbka co sekundę
    up_history: VecDeque<f64>,
    last_sample: (Instant, u64, u64),
    /// Czeka w kolejce na wolne miejsce (limit aktywnych pobierań).
    queued: bool,
    /// Prędkości peerów: adres → (pobrane, wysłane, ⬇ B/s, ⬆ B/s).
    peer_rates: HashMap<SocketAddr, (u64, u64, f64, f64)>,
}

impl Download {
    fn new(torrent: Arc<Torrent>, out_dir: PathBuf, wanted: Vec<bool>, stats: Arc<Stats>) -> Self {
        Download {
            torrent,
            out_dir,
            wanted,
            stats,
            down_history: VecDeque::new(),
            up_history: VecDeque::new(),
            last_sample: (Instant::now(), 0, 0),
            queued: false,
            peer_rates: HashMap::new(),
        }
    }
}

/// Średnia z ostatnich 3 sekund — mniej skacze niż wartość chwilowa.
fn avg(h: &VecDeque<f64>) -> f64 {
    let n = h.len().min(3);
    if n == 0 {
        0.0
    } else {
        h.iter().rev().take(n).sum::<f64>() / n as f64
    }
}

struct App {
    ctx: egui::Context,
    out_dir: PathBuf,
    downloads: Vec<Download>,
    error: Option<String>,
    limits: Arc<Limits>,
    upload_limit_mb: f64,
    download_limit_mb: f64,
    /// Ile torrentów może pobierać naraz (0 = bez limitu); seedowanie się nie liczy.
    max_active: usize,
    encryption: bool,
    saved_settings: String,
    steady_refresh: bool,
    closing: Option<Instant>,
    awake: bool,
    picker: Option<FilePicker>,
    /// Pliki przekazane przez kolejne uruchomienia programu.
    inbox: Option<std::sync::mpsc::Receiver<String>>,
    /// Torrenty, które właśnie się pobrały (do mignięcia paska zadań).
    announced_done: std::collections::HashSet<[u8; 20]>,
    info: Option<String>,
    magnets: Vec<MagnetJob>,
    /// Okno „Dodaj link magnet” (treść pola).
    magnet_input: Option<String>,
}

enum Action {
    Remove(usize),
    Resume(usize),
    PickFiles(usize),
    Unqueue(usize),
}

/// Link magnet, dla którego szukamy metadanych.
struct MagnetJob {
    magnet: magnet::Magnet,
    out_dir: PathBuf,
    status: Arc<std::sync::Mutex<String>>,
    stop: Arc<std::sync::atomic::AtomicBool>,
    result: std::sync::mpsc::Receiver<Result<Vec<u8>, String>>,
}

/// Okno wyboru plików: dla nowego torrenta (przed startem) albo dla istniejącego.
struct FilePicker {
    torrent: Arc<Torrent>,
    wanted: Vec<bool>,
    target: PickTarget,
}

enum PickTarget {
    New { data: Vec<u8>, out_dir: PathBuf },
    Existing([u8; 20]),
}

impl App {
    fn new(ctx: egui::Context) -> Self {
        let out_dir = dirs::download_dir()
            .or_else(dirs::home_dir)
            .unwrap_or_else(|| PathBuf::from("."));
        let mut app = App {
            ctx,
            out_dir,
            downloads: Vec::new(),
            error: None,
            limits: Arc::new(Limits::default()),
            upload_limit_mb: 0.0,
            download_limit_mb: 0.0,
            max_active: 3,
            encryption: true,
            saved_settings: String::new(),
            steady_refresh: true,
            closing: None,
            awake: false,
            picker: None,
            inbox: None,
            announced_done: Default::default(),
            info: None,
            magnets: Vec::new(),
            magnet_input: None,
        };
        app.load_settings();
        app
    }

    // --- ustawienia zapamiętane między uruchomieniami ---

    fn settings_text(&self) -> String {
        format!(
            "out_dir={}\nupload_limit_mb={}\ndownload_limit_mb={}\nmax_active={}\nencryption={}\nsteady_refresh={}\n",
            self.out_dir.display(),
            self.upload_limit_mb,
            self.download_limit_mb,
            self.max_active,
            self.encryption,
            self.steady_refresh
        )
    }

    fn load_settings(&mut self) {
        if let Ok(text) = fs::read_to_string(app_dir().join("settings.txt")) {
            for line in text.lines() {
                let Some((k, v)) = line.split_once('=') else {
                    continue;
                };
                match k {
                    "out_dir" if Path::new(v).is_dir() => self.out_dir = PathBuf::from(v),
                    "upload_limit_mb" => self.upload_limit_mb = v.parse().unwrap_or(0.0),
                    "download_limit_mb" => self.download_limit_mb = v.parse().unwrap_or(0.0),
                    "max_active" => self.max_active = v.parse().unwrap_or(3),
                    "encryption" => self.encryption = v != "false",
                    "steady_refresh" => self.steady_refresh = v != "false",
                    _ => {}
                }
            }
        }
        self.saved_settings = self.settings_text();
    }

    /// Zapisuje ustawienia, jeśli coś się zmieniło (wołane co klatkę, więc tylko porównanie tekstu).
    fn save_settings_if_changed(&mut self) {
        let now = self.settings_text();
        if now != self.saved_settings {
            let _ =
                fs::create_dir_all(app_dir()).and_then(|_| fs::write(app_dir().join("settings.txt"), &now));
            self.saved_settings = now;
        }
    }

    fn add_torrent_file(&mut self, path: &Path) {
        match fs::read(path) {
            Ok(data) => self.open_torrent_bytes(data),
            Err(e) => self.error = Some(format!("Nie udało się otworzyć {}: {e}", file_name(path))),
        }
    }

    /// Dodaje link magnet: w tle szuka peerów i pobiera metadane, potem dodaje jak zwykły torrent.
    fn add_magnet(&mut self, link: &str) {
        self.error = None;
        let m = match magnet::Magnet::parse(link) {
            Ok(m) => m,
            Err(e) => {
                self.error = Some(format!("Zły link magnet: {e:#}"));
                return;
            }
        };
        if let Some(d) = self.downloads.iter().find(|d| d.torrent.info_hash == m.info_hash) {
            self.error = Some(format!("„{}” już jest na liście.", d.torrent.name));
            return;
        }
        if self.magnets.iter().any(|j| j.magnet.info_hash == m.info_hash) {
            return;
        }
        let status = Arc::new(std::sync::Mutex::new(String::new()));
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let (tx, rx) = std::sync::mpsc::channel();
        let (m2, st, sp, ctx) = (m.clone(), status.clone(), stop.clone(), self.ctx.clone());
        std::thread::spawn(move || {
            let res = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(1)
                .enable_all()
                .build()
                .map_err(anyhow::Error::from)
                .and_then(|rt| {
                    let r = rt.block_on(magnet::fetch(m2, sp, st));
                    rt.shutdown_background();
                    r
                });
            let _ = tx.send(res.map_err(|e| format!("{e:#}")));
            ctx.request_repaint();
        });
        self.magnets.insert(
            0,
            MagnetJob {
                magnet: m,
                out_dir: self.out_dir.clone(),
                status,
                stop,
                result: rx,
            },
        );
    }

    fn poll_magnets(&mut self) {
        let mut finished = Vec::new();
        self.magnets.retain(|j| match j.result.try_recv() {
            Ok(r) => {
                finished.push((r, j.out_dir.clone(), j.magnet.display_name()));
                false
            }
            Err(std::sync::mpsc::TryRecvError::Empty) => true,
            Err(_) => false,
        });
        for (r, out_dir, name) in finished {
            match r {
                Ok(data) => {
                    let saved = std::mem::replace(&mut self.out_dir, out_dir);
                    self.open_torrent_bytes(data);
                    self.out_dir = saved;
                }
                Err(e) if e == "anulowano" => {}
                Err(e) => self.error = Some(format!("Magnet „{name}”: {e}")),
            }
        }
    }

    /// Nowy torrent z bajtów pliku .torrent; dla wielu plików najpierw okno wyboru.
    fn open_torrent_bytes(&mut self, data: Vec<u8>) {
        {
            {
                // Torrent z wieloma plikami: najpierw okno wyboru plików.
                match Torrent::from_bytes(&data) {
                    Ok(t) if t.files.iter().filter(|f| !f.pad).count() > 1 && !self.is_listed(&t) => {
                        let wanted = vec![true; t.files.len()];
                        self.picker = Some(FilePicker {
                            torrent: Arc::new(t),
                            wanted,
                            target: PickTarget::New {
                                data,
                                out_dir: self.out_dir.clone(),
                            },
                        });
                    }
                    _ => self.add_torrent(&data, self.out_dir.clone(), true, Vec::new()),
                }
            }
        }
    }

    /// Argument z linii poleceń albo od drugiego uruchomienia: plik .torrent (lub link magnet).
    fn open_arg(&mut self, arg: &str) {
        let arg = arg.trim();
        if arg.is_empty() {
            return;
        }
        if arg.starts_with("magnet:") {
            self.add_magnet(arg);
        } else {
            self.add_torrent_file(Path::new(arg));
        }
        self.ctx.send_viewport_cmd(egui::ViewportCommand::Focus);
    }

    /// Mignięcie paska zadań, gdy któryś torrent skończył się pobierać.
    fn notify_finished(&mut self) {
        for d in &self.downloads {
            let finished = d.stats.download_secs.lock().unwrap().is_some();
            if finished && self.announced_done.insert(d.torrent.info_hash) {
                self.ctx
                    .send_viewport_cmd(egui::ViewportCommand::RequestUserAttention(
                        egui::UserAttentionType::Informational,
                    ));
                self.info = Some(format!("✔ Pobrano „{}”.", d.torrent.name));
            }
        }
    }

    fn is_listed(&self, t: &Torrent) -> bool {
        self.downloads.iter().any(|d| d.torrent.info_hash == t.info_hash)
    }

    fn add_torrent(&mut self, data: &[u8], out_dir: PathBuf, start: bool, wanted: Vec<bool>) {
        self.error = None;
        self.info = None;
        let t = match Torrent::from_bytes(data) {
            Ok(t) => Arc::new(t),
            Err(e) => {
                self.error = Some(format!("To nie jest poprawny plik .torrent: {e:#}"));
                return;
            }
        };
        if let Some(i) = self
            .downloads
            .iter()
            .position(|d| d.torrent.info_hash == t.info_hash)
        {
            if self.downloads[i].stats.state().is_running() {
                self.error = Some(format!("„{}” już jest na liście.", t.name));
            } else {
                self.resume(i);
            }
            return;
        }
        // Kopia .torrent w danych aplikacji — żeby po restarcie wszystko wróciło samo.
        let _ = fs::create_dir_all(torrents_dir()).and_then(|_| fs::write(saved_torrent(&t.info_hash), data));
        let idle = engine::idle(&t, &out_dir, &wanted);
        let finished = idle.state() == State::Stopped; // seedowanie nie czeka w kolejce
        let queue = start && !finished && self.queue_full();
        let stats = if start && !queue {
            self.spawn(&t, &out_dir, &wanted)
        } else {
            idle
        };
        let mut d = Download::new(t, out_dir, wanted, stats);
        d.queued = queue;
        self.downloads.insert(0, d);
        self.save_session();
    }

    fn spawn(&self, t: &Arc<Torrent>, out_dir: &Path, wanted: &[bool]) -> Arc<Stats> {
        let ctx = self.ctx.clone();
        engine::start(
            t.clone(),
            out_dir.to_path_buf(),
            wanted.to_vec(),
            self.limits.clone(),
            move || ctx.request_repaint(),
        )
    }

    fn active_count(&self) -> usize {
        self.downloads
            .iter()
            .filter(|d| {
                !d.stats.stop.load(Relaxed)
                    && matches!(
                        d.stats.state(),
                        State::Checking | State::Connecting | State::Downloading
                    )
            })
            .count()
    }

    fn queue_full(&self) -> bool {
        self.max_active > 0 && self.active_count() >= self.max_active
    }

    /// Uruchamia torrenty z kolejki, gdy zwolni się miejsce (najstarsze najpierw).
    fn run_queue(&mut self) {
        if self.closing.is_some() {
            return;
        }
        while !self.queue_full() {
            let Some(i) = self.downloads.iter().rposition(|d| d.queued) else {
                break;
            };
            self.resume(i);
        }
    }

    fn resume(&mut self, i: usize) {
        let d = &self.downloads[i];
        let (t, dir, wanted) = (d.torrent.clone(), d.out_dir.clone(), d.wanted.clone());
        let stats = self.spawn(&t, &dir, &wanted);
        self.downloads[i] = Download::new(t, dir, wanted, stats);
        self.save_session();
    }

    fn magnet_window(&mut self, ctx: &egui::Context) {
        let Some(text) = &mut self.magnet_input else {
            return;
        };
        let mut open = true;
        let mut add = false;
        egui::Window::new("Dodaj link magnet")
            .collapsible(false)
            .resizable(false)
            .anchor(egui::Align2::CENTER_CENTER, [0.0, 0.0])
            .open(&mut open)
            .show(ctx, |ui| {
                let r = ui.add(
                    egui::TextEdit::singleline(text)
                        .hint_text("magnet:?xt=urn:btih:…")
                        .desired_width(420.0),
                );
                r.request_focus();
                let enter = r.lost_focus() && ui.input(|i| i.key_pressed(egui::Key::Enter));
                ui.horizontal(|ui| {
                    ui.weak("Metadane pobiorą się od peerów (trackery z linku + DHT).");
                    ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                        add = ui.button("Dodaj").clicked() || enter;
                    });
                });
            });
        if add {
            let link = self.magnet_input.take().unwrap_or_default();
            self.add_magnet(&link);
        } else if !open {
            self.magnet_input = None;
        }
    }

    /// Okno wyboru plików (jeśli otwarte).
    fn file_picker(&mut self, ctx: &egui::Context) {
        let Some(p) = &mut self.picker else { return };
        let mut open = true;
        let mut confirmed = false;
        let t = p.torrent.clone();
        egui::Window::new(format!("Pliki: {}", t.name))
            .collapsible(false)
            .resizable(true)
            .default_width(460.0)
            .anchor(egui::Align2::CENTER_CENTER, [0.0, 0.0])
            .open(&mut open)
            .show(ctx, |ui| {
                ui.horizontal(|ui| {
                    if ui.small_button("Zaznacz wszystkie").clicked() {
                        p.wanted.fill(true);
                    }
                    if ui.small_button("Odznacz wszystkie").clicked() {
                        p.wanted.fill(false);
                    }
                });
                egui::ScrollArea::vertical().max_height(320.0).show(ui, |ui| {
                    for (i, f) in t.files.iter().enumerate().filter(|(_, f)| !f.pad) {
                        let name = f.path.components().skip(1).collect::<PathBuf>();
                        ui.checkbox(
                            &mut p.wanted[i],
                            format!("{}  ({})", name.display(), human(f.length)),
                        );
                    }
                });
                let size: u64 = t
                    .files
                    .iter()
                    .zip(&p.wanted)
                    .filter(|(f, &w)| w && !f.pad)
                    .map(|(f, _)| f.length)
                    .sum();
                ui.separator();
                ui.horizontal(|ui| {
                    ui.label(format!("Wybrano: {}", human(size)));
                    ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                        let label = match p.target {
                            PickTarget::New { .. } => "⬇ Pobierz",
                            PickTarget::Existing(_) => "Zapisz",
                        };
                        if ui.button(label).clicked() {
                            confirmed = true;
                        }
                    });
                });
            });
        if confirmed {
            let p = self.picker.take().unwrap();
            match p.target {
                PickTarget::New { data, out_dir } => self.add_torrent(&data, out_dir, true, p.wanted),
                PickTarget::Existing(hash) => {
                    if let Some(d) = self.downloads.iter_mut().find(|d| d.torrent.info_hash == hash) {
                        d.wanted = p.wanted;
                        d.stats = engine::idle(&d.torrent, &d.out_dir, &d.wanted);
                    }
                    self.save_session();
                }
            }
        } else if !open {
            self.picker = None;
        }
    }

    fn remove(&mut self, i: usize) {
        let d = self.downloads.remove(i);
        let _ = fs::remove_file(saved_torrent(&d.torrent.info_hash));
        storage::delete_resume(&d.torrent.info_hash);
        self.save_session();
    }

    // --- sesja: lista torrentów zapamiętana między uruchomieniami ---

    fn save_session(&self) {
        let mut out = String::new();
        for d in self.downloads.iter().rev() {
            let running = d.queued || (d.stats.state().is_running() && !d.stats.stop.load(Relaxed));
            let wanted: String = d.wanted.iter().map(|&w| if w { '1' } else { '0' }).collect();
            out += &format!(
                "{}\t{}\t{}\t{}\n",
                hex(&d.torrent.info_hash),
                running as u8,
                d.out_dir.display(),
                wanted
            );
        }
        let _ = fs::create_dir_all(app_dir()).and_then(|_| fs::write(app_dir().join("session.tsv"), out));
    }

    fn restore_session(&mut self) {
        let Ok(text) = fs::read_to_string(app_dir().join("session.tsv")) else {
            return;
        };
        for line in text.lines() {
            // hash \t działa \t folder [\t wybrane pliki jako 0/1]; folder nie zawiera tabulatorów
            let mut parts = line.split('\t');
            let (Some(hash), Some(running), Some(dir)) = (parts.next(), parts.next(), parts.next()) else {
                continue;
            };
            let wanted = parts.next().unwrap_or("").chars().map(|c| c == '1').collect();
            if let Ok(data) = fs::read(torrents_dir().join(format!("{hash}.torrent"))) {
                self.add_torrent(&data, PathBuf::from(dir), running == "1", wanted);
            }
        }
        self.error = None;
    }

    fn sample_speeds(&mut self) {
        for d in &mut self.downloads {
            let elapsed = d.last_sample.0.elapsed();
            if elapsed < Duration::from_secs(1) {
                continue;
            }
            let (down, up) = (d.stats.downloaded.load(Relaxed), d.stats.uploaded.load(Relaxed));
            if d.stats.state().is_running() {
                let secs = elapsed.as_secs_f64();
                for (h, v) in [
                    (
                        &mut d.down_history,
                        (down.saturating_sub(d.last_sample.1)) as f64 / secs,
                    ),
                    (
                        &mut d.up_history,
                        (up.saturating_sub(d.last_sample.2)) as f64 / secs,
                    ),
                ] {
                    h.push_back(v);
                    if h.len() > HISTORY {
                        h.pop_front();
                    }
                }
            }
            let secs = elapsed.as_secs_f64();
            let peers = d.stats.peer_map.lock().unwrap();
            let old = std::mem::take(&mut d.peer_rates);
            for (addr, st) in peers.iter() {
                let (pd, pu) = (st.downloaded.load(Relaxed), st.uploaded.load(Relaxed));
                let (od, ou) = old.get(addr).map_or((pd, pu), |o| (o.0, o.1));
                d.peer_rates.insert(
                    *addr,
                    (
                        pd,
                        pu,
                        pd.saturating_sub(od) as f64 / secs,
                        pu.saturating_sub(ou) as f64 / secs,
                    ),
                );
            }
            drop(peers);
            d.last_sample = (Instant::now(), down, up);
        }
    }

    /// Przy zamykaniu okna: zatrzymaj silniki, żeby zapisały stan wznowienia.
    fn handle_close(&mut self, ctx: &egui::Context) {
        if ctx.input(|i| i.viewport().close_requested()) && self.closing.is_none() {
            self.save_session(); // zapamiętaj, co działało, zanim zatrzymamy
            for d in &self.downloads {
                d.stats.stop.store(true, Relaxed);
            }
            self.closing = Some(Instant::now());
        }
        if let Some(since) = self.closing {
            let any_running = self.downloads.iter().any(|d| d.stats.state().is_running());
            if any_running && since.elapsed() < Duration::from_secs(5) {
                ctx.send_viewport_cmd(egui::ViewportCommand::CancelClose);
                ctx.request_repaint_after(Duration::from_millis(50));
            } else {
                ctx.send_viewport_cmd(egui::ViewportCommand::Close);
            }
        }
    }

    /// Nie pozwól Windowsowi uśpić komputera w trakcie pobierania.
    fn update_keep_awake(&mut self) {
        let downloading = self.downloads.iter().any(|d| {
            matches!(
                d.stats.state(),
                State::Checking | State::Connecting | State::Downloading
            )
        });
        if downloading != self.awake {
            self.awake = downloading;
            keep_awake(downloading);
        }
    }
}

impl eframe::App for App {
    fn ui(&mut self, ui: &mut egui::Ui, _frame: &mut eframe::Frame) {
        let ctx = ui.ctx().clone();
        self.handle_close(&ctx);

        let dropped: Vec<PathBuf> = ctx.input(|i| {
            i.raw
                .dropped_files
                .iter()
                .map(|f| f.path().to_path_buf())
                .collect()
        });
        for p in dropped {
            self.add_torrent_file(&p);
        }
        let hovering = ctx.input(|i| !i.raw.hovered_files.is_empty());

        let incoming: Vec<String> = self
            .inbox
            .as_ref()
            .map(|rx| rx.try_iter().collect())
            .unwrap_or_default();
        for arg in incoming {
            self.open_arg(&arg);
        }
        // Ctrl+V z linkiem magnet w dowolnym miejscu okna.
        let pasted: Vec<String> = ctx.input(|i| {
            i.events
                .iter()
                .filter_map(|e| match e {
                    egui::Event::Paste(t) if t.trim_start().starts_with("magnet:") => Some(t.clone()),
                    _ => None,
                })
                .collect()
        });
        if self.magnet_input.is_none() {
            for t in pasted {
                self.add_magnet(&t);
            }
        }
        self.poll_magnets();
        self.sample_speeds();
        self.notify_finished();
        self.run_queue();
        self.update_keep_awake();
        self.limits
            .up
            .bytes_per_sec
            .store((self.upload_limit_mb * 1024.0 * 1024.0) as u64, Relaxed);
        self.limits
            .down
            .bytes_per_sec
            .store((self.download_limit_mb * 1024.0 * 1024.0) as u64, Relaxed);
        self.limits.encryption.store(self.encryption, Relaxed);
        self.save_settings_if_changed();

        // Stałe tempo klatek: monitory z VRR (G-Sync/FreeSync), zwłaszcza OLED, migoczą,
        // gdy aplikacja rysuje nieregularnie (dużo klatek przy ruchu myszy, potem cisza).
        if self.steady_refresh {
            ctx.request_repaint_after(Duration::from_secs_f64(1.0 / 60.0));
        } else {
            ctx.request_repaint_after(Duration::from_millis(250));
        }

        egui::Panel::top("top").show(ui, |ui| {
            ui.add_space(6.0);
            ui.horizontal(|ui| {
                ui.heading(RichText::new("mini-torrent").color(ACCENT).strong());
                ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                    #[cfg(windows)]
                    if ui
                        .button("🔗")
                        .on_hover_text("Otwieraj pliki .torrent i linki magnet w mini-torrent")
                        .clicked()
                    {
                        match register_file_types() {
                            Ok(()) => {
                                self.info = Some(
                                    "Gotowe. Jeśli Windows dalej otwiera .torrent czymś innym: \
                                     PPM na pliku → Otwórz za pomocą → mini-torrent → Zawsze."
                                        .into(),
                                )
                            }
                            Err(e) => self.error = Some(format!("Nie udało się ustawić skojarzeń: {e}")),
                        }
                    }
                    if ui
                        .button("🧲 Magnet…")
                        .on_hover_text("Dodaj link magnet (albo po prostu wciśnij Ctrl+V w oknie)")
                        .clicked()
                    {
                        self.magnet_input = Some(String::new());
                    }
                    if ui.button("➕ Dodaj .torrent…").clicked() {
                        if let Some(p) = rfd::FileDialog::new()
                            .add_filter("Torrent", &["torrent"])
                            .pick_file()
                        {
                            self.add_torrent_file(&p);
                        }
                    }
                });
            });
            ui.horizontal(|ui| {
                ui.label("Zapisuj do:");
                ui.monospace(self.out_dir.display().to_string());
                if ui.small_button("Zmień…").clicked() {
                    if let Some(p) = rfd::FileDialog::new().set_directory(&self.out_dir).pick_folder() {
                        self.out_dir = p;
                    }
                }
            });
            ui.horizontal_wrapped(|ui| {
                ui.label("Limit pobierania:");
                limit_field(ui, &mut self.download_limit_mb)
                    .on_hover_text("0 = bez limitu. Przydaje się, gdy pobieranie zabiera całe łącze innym.");
                ui.label("wysyłania:");
                limit_field(ui, &mut self.upload_limit_mb).on_hover_text(
                    "0 = bez limitu. Jeśli wysyłanie zapycha łącze, ustaw ok. 80% przepustowości uploadu.",
                );
                ui.separator();
                ui.label("Naraz:");
                ui.add(
                    egui::DragValue::new(&mut self.max_active)
                        .range(0..=50)
                        .custom_formatter(|v, _| if v < 1.0 { "∞".into() } else { format!("{v:.0}") }),
                )
                .on_hover_text("Ile torrentów pobiera jednocześnie; reszta czeka w kolejce. 0 = bez limitu.");
                ui.separator();
                ui.checkbox(&mut self.encryption, "Szyfrowanie").on_hover_text(
                    "Szyfruje połączenia z peerami (MSE/PE), gdy druga strona to obsługuje. \
                     Pomaga, gdy dostawca internetu spowalnia torrenty.",
                );
                ui.separator();
                ui.checkbox(&mut self.steady_refresh, "Stałe odświeżanie")
                    .on_hover_text(
                        "Usuwa migotanie na monitorach OLED z G-Sync/FreeSync (stałe 60 klatek/s).",
                    );
            });
            if let Some(err) = &self.error {
                ui.colored_label(Color32::from_rgb(230, 90, 90), err);
            } else if let Some(info) = &self.info {
                ui.colored_label(DONE, info);
            }
            ui.add_space(6.0);
        });

        let mut action = None;
        egui::CentralPanel::default().show(ui, |ui| {
            if (self.downloads.is_empty() && self.magnets.is_empty()) || hovering {
                drop_zone(ui, hovering);
                return;
            }
            egui::ScrollArea::vertical().show(ui, |ui| {
                for j in &self.magnets {
                    magnet_card(ui, j);
                    ui.add_space(8.0);
                }
                for (i, d) in self.downloads.iter().enumerate() {
                    if let Some(a) = download_card(ui, i, d) {
                        action = Some(a);
                    }
                    ui.add_space(8.0);
                }
            });
        });
        match action {
            Some(Action::Remove(i)) => self.remove(i),
            Some(Action::Resume(i)) => self.resume(i),
            Some(Action::Unqueue(i)) => {
                self.downloads[i].queued = false;
                self.save_session();
            }
            Some(Action::PickFiles(i)) => {
                let d = &self.downloads[i];
                let mut wanted = d.wanted.clone();
                wanted.resize(d.torrent.files.len(), true);
                self.picker = Some(FilePicker {
                    torrent: d.torrent.clone(),
                    wanted,
                    target: PickTarget::Existing(d.torrent.info_hash),
                });
            }
            None => {}
        }
        self.file_picker(&ctx);
        self.magnet_window(&ctx);
    }
}

/// Pole limitu prędkości w MB/s (0 = bez limitu).
fn limit_field(ui: &mut egui::Ui, value: &mut f64) -> egui::Response {
    ui.add(
        egui::DragValue::new(value)
            .range(0.0..=1000.0)
            .speed(0.1)
            .custom_formatter(|v, _| {
                if v <= 0.0 {
                    "bez limitu".into()
                } else {
                    format!("{v:.1} MB/s")
                }
            })
            .custom_parser(|s| {
                let num: String = s
                    .chars()
                    .filter(|c| c.is_ascii_digit() || *c == '.' || *c == ',')
                    .collect();
                Some(num.replace(',', ".").parse().unwrap_or(0.0))
            }),
    )
}

fn drop_zone(ui: &mut egui::Ui, hovering: bool) {
    let rect = ui.available_rect_before_wrap().shrink(12.0);
    let (col, fill) = if hovering {
        (ACCENT, ACCENT.gamma_multiply(0.12))
    } else {
        (ui.visuals().weak_text_color(), Color32::TRANSPARENT)
    };
    let p = ui.painter();
    p.rect(rect, 12.0, fill, Stroke::new(2.0, col), egui::StrokeKind::Inside);
    let text = if hovering {
        "Upuść, żeby zacząć pobieranie"
    } else {
        "Przeciągnij tutaj plik .torrent"
    };
    p.text(
        rect.center() - egui::vec2(0.0, 10.0),
        egui::Align2::CENTER_CENTER,
        "⬇",
        egui::FontId::proportional(42.0),
        col,
    );
    p.text(
        rect.center() + egui::vec2(0.0, 32.0),
        egui::Align2::CENTER_CENTER,
        text,
        egui::FontId::proportional(18.0),
        col,
    );
}

fn download_card(ui: &mut egui::Ui, i: usize, d: &Download) -> Option<Action> {
    let mut action = None;
    let state = d.stats.state();
    let stopping = d.stats.stop.load(Relaxed) && state.is_running();
    let t = &d.torrent;
    let total = d.stats.wanted_pieces.load(Relaxed).max(1);
    let total_bytes = d.stats.wanted_bytes.load(Relaxed);
    let done = d.stats.done_pieces.load(Relaxed);
    let have_bytes = (done as u64 * t.piece_length).min(total_bytes);
    let multi = t.files.iter().filter(|f| !f.pad).count() > 1;
    let (down, up) = (avg(&d.down_history), avg(&d.up_history));
    let uploaded = d.stats.uploaded.load(Relaxed);

    egui::Frame::group(ui.style())
        .corner_radius(8.0)
        .inner_margin(10.0)
        .show(ui, |ui| {
            ui.set_width(ui.available_width());
            ui.horizontal(|ui| {
                ui.label(RichText::new(&t.name).strong().size(15.0));
                ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                    if stopping {
                        ui.add_enabled(false, egui::Button::new("Zatrzymywanie…"));
                    } else if state.is_running() {
                        let label = if state == State::Seeding {
                            "⏹ Zakończ seedowanie"
                        } else {
                            "■ Zatrzymaj"
                        };
                        if ui.button(label).clicked() {
                            d.stats.stop.store(true, Relaxed);
                        }
                    } else {
                        if ui
                            .button("🗑 Usuń")
                            .on_hover_text("Usuwa z listy. Pobrane pliki zostają na dysku.")
                            .clicked()
                        {
                            action = Some(Action::Remove(i));
                        }
                        let label = if d.queued {
                            "▶ Start teraz"
                        } else if state == State::Stopped {
                            "▶ Seeduj"
                        } else {
                            "▶ Wznów"
                        };
                        if ui.button(label).clicked() {
                            action = Some(Action::Resume(i));
                        }
                        if d.queued && ui.button("✕ Z kolejki").clicked() {
                            action = Some(Action::Unqueue(i));
                        }
                    }
                    if multi
                        && ui
                            .add_enabled(!state.is_running(), egui::Button::new("📄 Pliki"))
                            .on_hover_text("Wybór plików do pobrania (zatrzymaj torrent, żeby zmienić).")
                            .on_disabled_hover_text("Zatrzymaj torrent, żeby zmienić wybór plików.")
                            .clicked()
                    {
                        action = Some(Action::PickFiles(i));
                    }
                    if ui.button("📂").on_hover_text("Otwórz folder").clicked() {
                        open_folder(&d.out_dir.join(t.files[0].path.components().next().unwrap()));
                    }
                });
            });

            let (fraction, bar_color, bar_text) = if state == State::Checking {
                let c = d.stats.checked_pieces.load(Relaxed);
                let f = c as f32 / t.pieces.len() as f32;
                (
                    f,
                    Color32::from_gray(140),
                    format!("Sprawdzanie danych na dysku… {:.0}%", f * 100.0),
                )
            } else {
                let f = done as f32 / total as f32;
                let col = match state {
                    State::Seeding | State::Stopped => DONE,
                    State::Paused | State::Error(_) => Color32::from_gray(120),
                    _ => ACCENT,
                };
                (
                    f,
                    col,
                    format!(
                        "{:.1}%  ·  {} / {}",
                        f * 100.0,
                        human(have_bytes),
                        human(total_bytes)
                    ),
                )
            };
            ui.add(egui::ProgressBar::new(fraction).fill(bar_color).text(bar_text));

            let peers = d.stats.peers.load(Relaxed);
            let up_part = format!("⬆ {}/s · wysłano {}", human(up as u64), human(uploaded));
            let status = match &state {
                _ if d.queued => "⏳ W kolejce: ruszy, gdy skończy się któreś z pobierań.".into(),
                State::Checking => {
                    "Sprawdzam, co już jest pobrane (pierwsze wznowienie trwa chwilę)…".to_string()
                }
                State::Connecting => {
                    let known = d.stats.known_peers.load(Relaxed);
                    if known == 0 {
                        if t.private {
                            format!("Łączenie z trackerami ({})…", t.trackers.len())
                        } else {
                            format!("Szukanie peerów (trackery: {}, DHT)…", t.trackers.len())
                        }
                    } else {
                        format!("Łączenie z peerami (znanych: {known})…")
                    }
                }
                State::Downloading => {
                    let eta = if down > 1.0 {
                        format_duration(total_bytes.saturating_sub(have_bytes) as f64 / down)
                    } else {
                        "—".into()
                    };
                    format!(
                        "⬇ {}/s   ·   {up_part}   ·   peery: {peers}   ·   zostało: {eta}",
                        human(down as u64)
                    )
                }
                State::Seeding => {
                    let took = d
                        .stats
                        .download_secs
                        .lock()
                        .unwrap()
                        .map(|s| format!("pobrano w {} · ", format_duration(s)));
                    format!(
                        "✔ {}Seedowanie   ·   {up_part}   ·   peery: {peers}",
                        took.unwrap_or_default()
                    )
                }
                State::Paused => "Wstrzymane — „Wznów” zacznie od miejsca, w którym skończyło.".into(),
                State::Stopped => "✔ Pobrane".into(),
                State::Error(e) => format!("Błąd: {e}"),
            };
            ui.label(status);

            if !d.down_history.is_empty() && state.is_running() {
                speed_chart(ui, &d.down_history, &d.up_history);
            }
            egui::CollapsingHeader::new("Szczegóły")
                .id_salt(t.info_hash)
                .show(ui, |ui| details(ui, d, state.is_running()));
        });
    action
}

fn magnet_card(ui: &mut egui::Ui, j: &MagnetJob) {
    egui::Frame::group(ui.style())
        .corner_radius(8.0)
        .inner_margin(10.0)
        .show(ui, |ui| {
            ui.set_width(ui.available_width());
            ui.horizontal(|ui| {
                ui.label(
                    RichText::new(format!("🧲 {}", j.magnet.display_name()))
                        .strong()
                        .size(15.0),
                );
                ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                    let stopping = j.stop.load(Relaxed);
                    if ui.add_enabled(!stopping, egui::Button::new("✕ Anuluj")).clicked() {
                        j.stop.store(true, Relaxed);
                    }
                });
            });
            ui.horizontal(|ui| {
                ui.spinner();
                ui.label(j.status.lock().unwrap().as_str());
            });
        });
}

/// Mapa części i lista peerów.
fn details(ui: &mut egui::Ui, d: &Download, running: bool) {
    let t = &d.torrent;
    ui.label(format!(
        "{} części po {} · plików: {} · trackerów: {}",
        t.pieces.len(),
        human(t.piece_length),
        t.files.iter().filter(|f| !f.pad).count(),
        t.trackers.len()
    ));
    let port = d.stats.port_status.lock().unwrap().clone();
    if running && !port.is_empty() {
        ui.weak(port);
    }
    piece_map(ui, &d.stats.have_map.lock().unwrap());
    if !running {
        return;
    }
    let peers = d.stats.peer_map.lock().unwrap();
    if peers.is_empty() {
        ui.weak("Brak połączonych peerów.");
        return;
    }
    let mut rows: Vec<_> = peers.iter().collect();
    let rate = |a: &SocketAddr| d.peer_rates.get(a).map_or((0.0, 0.0), |r| (r.2, r.3));
    rows.sort_by(|a, b| {
        let (ra, rb) = (rate(a.0), rate(b.0));
        (rb.0 + rb.1).total_cmp(&(ra.0 + ra.1))
    });
    let n = t.pieces.len().max(1) as f32;
    egui::ScrollArea::vertical()
        .id_salt(("peers", t.info_hash))
        .max_height(180.0)
        .show(ui, |ui| {
            egui::Grid::new(("peer_grid", t.info_hash))
                .striped(true)
                .num_columns(6)
                .show(ui, |ui| {
                    for h in ["Adres", "Klient", "Ma", "⬇", "⬆", ""] {
                        ui.strong(h);
                    }
                    ui.end_row();
                    for (addr, st) in rows {
                        let (dr, ur) = rate(addr);
                        ui.monospace(addr.to_string());
                        ui.label(st.client.lock().unwrap().as_str());
                        ui.label(format!("{:.0}%", st.pieces.load(Relaxed) as f32 / n * 100.0));
                        ui.label(format!("{}/s", human(dr as u64)));
                        ui.label(format!("{}/s", human(ur as u64)));
                        let mut flags = Vec::new();
                        if st.incoming.load(Relaxed) {
                            flags.push("przych.");
                        }
                        if st.choking.load(Relaxed) {
                            flags.push("dławi");
                        }
                        if st.encrypted.load(Relaxed) {
                            flags.push("🔒");
                        }
                        ui.weak(flags.join(", "));
                        ui.end_row();
                    }
                });
        });
}

/// Pasek z kolorem każdego fragmentu: im więcej pobranych części w fragmencie, tym jaśniej.
fn piece_map(ui: &mut egui::Ui, have: &[bool]) {
    let (rect, _) = ui.allocate_exact_size(egui::vec2(ui.available_width(), 14.0), egui::Sense::hover());
    let painter = ui.painter_at(rect);
    painter.rect_filled(rect, 2.0, ui.visuals().extreme_bg_color);
    if have.is_empty() {
        return;
    }
    let cols = (rect.width() as usize).clamp(1, have.len());
    let w = rect.width() / cols as f32;
    for c in 0..cols {
        let (a, b) = (
            c * have.len() / cols,
            ((c + 1) * have.len() / cols).max(c * have.len() / cols + 1),
        );
        let got = have[a..b].iter().filter(|&&h| h).count();
        if got == 0 {
            continue;
        }
        let f = got as f32 / (b - a) as f32;
        let x = rect.left() + c as f32 * w;
        painter.rect_filled(
            egui::Rect::from_min_max(egui::pos2(x, rect.top()), egui::pos2(x + w + 0.5, rect.bottom())),
            0.0,
            ACCENT.gamma_multiply(0.35 + 0.65 * f),
        );
    }
}

/// Wykres prędkości z ostatniej minuty: pobieranie (rdzawy) i wysyłanie (niebieski).
fn speed_chart(ui: &mut egui::Ui, down: &VecDeque<f64>, up: &VecDeque<f64>) {
    let (rect, _) = ui.allocate_exact_size(egui::vec2(ui.available_width(), 56.0), egui::Sense::hover());
    let painter = ui.painter_at(rect);
    painter.rect_filled(rect, 4.0, ui.visuals().extreme_bg_color);
    let max = down.iter().chain(up.iter()).cloned().fold(1.0, f64::max);
    let step = rect.width() / (HISTORY - 1) as f32;

    for (history, color, fill) in [(down, ACCENT, true), (up, UPLOAD, false)] {
        let offset = (HISTORY - history.len()) as f32 * step;
        let points: Vec<egui::Pos2> = history
            .iter()
            .enumerate()
            .map(|(i, &v)| {
                let x = rect.left() + offset + i as f32 * step;
                let y = rect.bottom() - 4.0 - (v / max) as f32 * (rect.height() - 8.0);
                egui::pos2(x, y)
            })
            .collect();
        if points.len() < 2 {
            continue;
        }
        if fill {
            // Każdy odcinek to wypukły trapez (egui wypełnia tylko wielokąty wypukłe).
            for w in points.windows(2) {
                let quad = vec![
                    w[0],
                    w[1],
                    egui::pos2(w[1].x, rect.bottom()),
                    egui::pos2(w[0].x, rect.bottom()),
                ];
                painter.add(egui::Shape::convex_polygon(
                    quad,
                    color.gamma_multiply(0.15),
                    Stroke::NONE,
                ));
            }
        }
        painter.add(egui::Shape::line(points, Stroke::new(1.8, color)));
    }
    painter.text(
        rect.left_top() + egui::vec2(6.0, 4.0),
        egui::Align2::LEFT_TOP,
        format!("max {}/s", human(max as u64)),
        egui::FontId::proportional(11.0),
        ui.visuals().weak_text_color(),
    );
}

// ---------- pomocnicze ----------

/// Odbiera ścieżki od kolejnych uruchomień programu (po jednej w linii).
fn listen_for_instances(l: std::net::TcpListener, ctx: egui::Context) -> std::sync::mpsc::Receiver<String> {
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        use std::io::Read;
        for s in l.incoming().flatten() {
            let _ = s.set_read_timeout(Some(Duration::from_secs(2)));
            let mut text = String::new();
            let _ = s.take(64 * 1024).read_to_string(&mut text);
            for line in text.lines() {
                let _ = tx.send(line.to_string());
            }
            ctx.request_repaint();
        }
    });
    rx
}

/// Rejestruje program jako domyślny dla plików .torrent i linków magnet (tylko dla
/// bieżącego użytkownika, bez uprawnień administratora).
#[cfg(windows)]
fn register_file_types() -> Result<(), String> {
    let exe = std::env::current_exe().map_err(|e| e.to_string())?;
    let cmd = format!("\"{}\" \"%1\"", exe.display());
    let icon = format!("\"{}\",0", exe.display());
    let c = r"HKCU\Software\Classes";
    let entries: [(String, &str, &str); 7] = [
        (format!(r"{c}\.torrent"), "", "mini-torrent.torrent"),
        (format!(r"{c}\mini-torrent.torrent"), "", "Plik torrent"),
        (format!(r"{c}\mini-torrent.torrent\DefaultIcon"), "", &icon),
        (format!(r"{c}\mini-torrent.torrent\shell\open\command"), "", &cmd),
        (format!(r"{c}\magnet"), "", "URL:Magnet link"),
        (format!(r"{c}\magnet"), "URL Protocol", ""),
        (format!(r"{c}\magnet\shell\open\command"), "", &cmd),
    ];
    for (key, name, value) in entries {
        use std::os::windows::process::CommandExt;
        let mut c = std::process::Command::new("reg");
        c.args(["add", &key, "/f", "/t", "REG_SZ", "/d", value]);
        if name.is_empty() {
            c.arg("/ve");
        } else {
            c.args(["/v", name]);
        }
        let out = c
            .creation_flags(0x0800_0000)
            .output()
            .map_err(|e| e.to_string())?; // bez okna konsoli
        if !out.status.success() {
            return Err(String::from_utf8_lossy(&out.stderr).trim().to_string());
        }
    }
    // Powiadom Eksplorator o zmianie skojarzeń.
    unsafe {
        windows_sys::Win32::UI::Shell::SHChangeNotify(
            windows_sys::Win32::UI::Shell::SHCNE_ASSOCCHANGED as i32,
            windows_sys::Win32::UI::Shell::SHCNF_IDLIST,
            std::ptr::null(),
            std::ptr::null(),
        );
    }
    Ok(())
}

fn app_dir() -> PathBuf {
    dirs::data_local_dir()
        .unwrap_or_else(std::env::temp_dir)
        .join("mini-torrent")
}

fn torrents_dir() -> PathBuf {
    app_dir().join("torrents")
}

fn saved_torrent(hash: &[u8; 20]) -> PathBuf {
    torrents_dir().join(format!("{}.torrent", hex(hash)))
}

#[cfg(windows)]
fn keep_awake(on: bool) {
    use windows_sys::Win32::System::Power::{SetThreadExecutionState, ES_CONTINUOUS, ES_SYSTEM_REQUIRED};
    // Wołane zawsze z wątku GUI, który żyje przez cały czas działania programu.
    unsafe {
        SetThreadExecutionState(if on {
            ES_CONTINUOUS | ES_SYSTEM_REQUIRED
        } else {
            ES_CONTINUOUS
        });
    }
}

#[cfg(not(windows))]
fn keep_awake(_on: bool) {}

fn open_folder(path: &Path) {
    let target = if path.is_dir() {
        path
    } else {
        path.parent().unwrap_or(path)
    };
    #[cfg(windows)]
    let cmd = "explorer";
    #[cfg(target_os = "macos")]
    let cmd = "open";
    #[cfg(all(unix, not(target_os = "macos")))]
    let cmd = "xdg-open";
    let _ = std::process::Command::new(cmd).arg(target).spawn();
}

fn file_name(p: &Path) -> String {
    p.file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_default()
}

fn hex(b: &[u8]) -> String {
    b.iter().map(|x| format!("{x:02x}")).collect()
}

pub(crate) fn human(bytes: u64) -> String {
    let units = ["B", "KB", "MB", "GB", "TB"];
    let mut v = bytes as f64;
    let mut u = 0;
    while v >= 1024.0 && u < units.len() - 1 {
        v /= 1024.0;
        u += 1;
    }
    format!("{v:.1} {}", units[u])
}

fn format_duration(secs: f64) -> String {
    let s = secs.round() as u64;
    match s {
        0..=59 => format!("{s} s"),
        60..=3599 => format!("{} min {} s", s / 60, s % 60),
        _ => format!("{} h {} min", s / 3600, (s % 3600) / 60),
    }
}
