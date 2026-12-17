//! mini-torrent — lekki klient BitTorrent w Ruście z minimalistycznym GUI (egui).
//!
//! Przeciągnij plik .torrent do okna albo uruchom: mini-torrent <plik.torrent>

// W wersji release na Windowsie nie pokazuj czarnego okna konsoli.
#![cfg_attr(all(windows, not(debug_assertions)), windows_subsystem = "windows")]

mod bencode;
mod dht;
mod engine;
mod health;
mod magnet;
mod mse;
mod nat;
mod peer;
mod storage;
mod theme;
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
use theme::{
    Icon, ACCENT, BAR, BG, BORDER, BORDER_SOFT, BORDER_STRONG, CARD, CARD_DIM, DONE, ERROR, HOVER, INPUT,
    LABEL, MUTED, PAUSED, QUEUED, TEXT, TEXT2, TRACK, UPLOAD,
};
use torrent::Torrent;

const HISTORY: usize = 60; // sekund historii prędkości na wykresie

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
            .with_inner_size([960.0, 640.0])
            .with_min_inner_size([520.0, 360.0])
            .with_drag_and_drop(true),
        ..Default::default()
    };
    eframe::run_native(
        "mini-torrent",
        options,
        Box::new(|cc| {
            theme::apply(&cc.egui_ctx);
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
    /// „Sprawdź pliki” czeka, aż seedowanie się zatrzyma.
    check_after_stop: bool,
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
            check_after_stop: false,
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
    /// Całkowity zakaz wysyłania.
    no_upload: bool,
    saved_settings: String,
    steady_refresh: bool,
    /// Kopia `steady_refresh` dla wątku, który budzi okno 60 razy na sekundę.
    steady_flag: Arc<std::sync::atomic::AtomicBool>,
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
    filter: Filter,
    /// Torrenty z rozwiniętymi szczegółami.
    expanded: std::collections::HashSet<[u8; 20]>,
    show_settings: bool,
    /// Okno „Seedy i leechy”.
    health: Option<HealthWindow>,
}

enum Action {
    Remove(usize),
    Resume(usize),
    PickFiles(usize),
    Unqueue(usize),
    Toggle(usize),
    Health(usize),
    Check(usize),
}

/// Filtr listy w pasku górnym.
#[derive(Clone, Copy, PartialEq)]
enum Filter {
    All,
    Active,
    Done,
}

impl Filter {
    fn matches(self, d: &Download) -> bool {
        let finished = matches!(d.stats.state(), State::Seeding | State::Stopped);
        match self {
            Filter::All => true,
            Filter::Active => !finished && (d.queued || d.stats.state().is_running()),
            Filter::Done => finished,
        }
    }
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

/// Okno „Seedy i leechy”: stan roju torrenta albo linku magnet, bez pobierania.
struct HealthWindow {
    /// Okno otwarte z paska: pokazujemy pole na link i wybór pliku.
    free: bool,
    input: String,
    check: Option<health::Check>,
    /// To, co można dodać do listy po sprawdzeniu.
    source: Option<HealthSource>,
    error: Option<String>,
}

enum HealthSource {
    Magnet(String),
    File(Vec<u8>),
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
            no_upload: false,
            saved_settings: String::new(),
            steady_refresh: true,
            steady_flag: Default::default(),
            closing: None,
            awake: false,
            picker: None,
            inbox: None,
            announced_done: Default::default(),
            info: None,
            magnets: Vec::new(),
            magnet_input: None,
            filter: Filter::All,
            expanded: Default::default(),
            show_settings: false,
            health: None,
        };
        app.load_settings();
        app.steady_flag.store(app.steady_refresh, Relaxed);
        start_steady_ticker(app.ctx.clone(), app.steady_flag.clone());
        app
    }

    // --- ustawienia zapamiętane między uruchomieniami ---

    fn settings_text(&self) -> String {
        format!(
            "out_dir={}\nupload_limit_mb={}\ndownload_limit_mb={}\nmax_active={}\nencryption={}\nsteady_refresh={}\nno_upload={}\n",
            self.out_dir.display(),
            self.upload_limit_mb,
            self.download_limit_mb,
            self.max_active,
            self.encryption,
            self.steady_refresh,
            self.no_upload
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
                    "no_upload" => self.no_upload = v == "true",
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
        self.spawn_with(t, out_dir, wanted, engine::StartOptions::default())
    }

    fn spawn_with(
        &self,
        t: &Arc<Torrent>,
        out_dir: &Path,
        wanted: &[bool],
        opts: engine::StartOptions,
    ) -> Arc<Stats> {
        let ctx = self.ctx.clone();
        engine::start_with(
            t.clone(),
            out_dir.to_path_buf(),
            wanted.to_vec(),
            self.limits.clone(),
            opts,
            move || ctx.request_repaint(),
        )
    }

    /// „Sprawdź pliki”: pełne sprawdzenie SHA-1 z dysku. Seedujący torrent najpierw się zatrzymuje,
    /// a po sprawdzeniu seeduje dalej; zatrzymany po sprawdzeniu znów stoi (chyba że czegoś brakuje,
    /// wtedy dociąga brakujące części).
    fn check_files(&mut self, i: usize) {
        let d = &mut self.downloads[i];
        let state = d.stats.state();
        if state.is_running() {
            d.check_after_stop = true;
            d.stats.stop.store(true, Relaxed);
            return;
        }
        let stop_if_complete = !d.check_after_stop;
        let (t, dir, wanted) = (d.torrent.clone(), d.out_dir.clone(), d.wanted.clone());
        let opts = engine::StartOptions {
            full_check: true,
            stop_if_complete,
        };
        let stats = self.spawn_with(&t, &dir, &wanted, opts);
        self.downloads[i] = Download::new(t, dir, wanted, stats);
        self.save_session();
    }

    /// Uruchamia sprawdzenia, które czekały na zatrzymanie seedowania.
    fn run_pending_checks(&mut self) {
        if self.closing.is_some() {
            return;
        }
        let ready: Vec<usize> = (0..self.downloads.len())
            .filter(|&i| {
                let d = &self.downloads[i];
                d.check_after_stop && !d.stats.state().is_running()
            })
            .collect();
        for i in ready {
            self.check_files(i);
        }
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
        let mut check = false;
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
                        check = ui
                            .button("Sprawdź seedy")
                            .on_hover_text("Ile seedów i leechów ma ten link, zanim go dodasz")
                            .clicked();
                    });
                });
            });
        if add {
            let link = self.magnet_input.take().unwrap_or_default();
            self.add_magnet(&link);
        } else if check {
            let link = self.magnet_input.take().unwrap_or_default();
            self.check_magnet(&link, false);
        } else if !open {
            self.magnet_input = None;
        }
    }

    /// Okno wyboru plików (jeśli otwarte).
    fn file_picker(&mut self, ctx: &egui::Context) {
        let Some(p) = &mut self.picker else { return };
        let mut open = true;
        let mut confirmed = false;
        let mut check = false;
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
                    if matches!(p.target, PickTarget::New { .. })
                        && ui
                            .small_button("Sprawdź seedy")
                            .on_hover_text("Ile seedów i leechów ma ten torrent")
                            .clicked()
                    {
                        check = true;
                    }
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
        if check {
            self.check_torrent(&t, None, false);
        }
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

    // --- okno „Seedy i leechy” ---

    fn open_health(&mut self) {
        if self.health.as_ref().is_some_and(|h| h.free) {
            self.health = None; // drugi klik zamyka
            return;
        }
        self.health = Some(HealthWindow {
            free: true,
            input: String::new(),
            check: None,
            source: None,
            error: None,
        });
    }

    fn health_window_mut(&mut self, free: bool) -> &mut HealthWindow {
        let w = self.health.get_or_insert_with(|| HealthWindow {
            free,
            input: String::new(),
            check: None,
            source: None,
            error: None,
        });
        w.error = None;
        w
    }

    fn check_magnet(&mut self, link: &str, free: bool) {
        let ctx = self.ctx.clone();
        let w = self.health_window_mut(free);
        match magnet::Magnet::parse(link) {
            Ok(m) => {
                w.check = Some(health::Check::start(
                    m.display_name(),
                    m.info_hash,
                    &m.trackers,
                    ctx,
                ));
                w.source = Some(HealthSource::Magnet(link.trim().to_owned()));
            }
            Err(e) => w.error = Some(format!("Zły link magnet: {e:#}")),
        }
    }

    /// `source` = bajty pliku, gdy torrent można potem dodać prosto z okna.
    fn check_torrent(&mut self, t: &Torrent, data: Option<Vec<u8>>, free: bool) {
        let ctx = self.ctx.clone();
        let w = self.health_window_mut(free);
        w.check = Some(health::Check::start(
            t.name.clone(),
            t.info_hash,
            &t.trackers,
            ctx,
        ));
        w.source = data.map(HealthSource::File);
    }

    fn health_window(&mut self, ctx: &egui::Context) {
        let Some(w) = &mut self.health else { return };
        let mut open = true;
        let (mut run_input, mut pick_file, mut refresh, mut add) = (false, false, false, false);
        let listed = w.check.as_ref().is_some_and(|c| {
            self.downloads.iter().any(|d| d.torrent.info_hash == c.info_hash)
                || self.magnets.iter().any(|j| j.magnet.info_hash == c.info_hash)
        });
        egui::Window::new("Seedy i leechy")
            .collapsible(false)
            .resizable(false)
            .default_width(540.0)
            .pivot(egui::Align2::CENTER_CENTER)
            .default_pos(ctx.content_rect().center())
            .open(&mut open)
            .show(ctx, |ui| {
                ui.set_width(540.0);
                ui.spacing_mut().item_spacing.y = 8.0;
                if w.free {
                    ui.horizontal(|ui| {
                        let r = ui.add(
                            egui::TextEdit::singleline(&mut w.input)
                                .hint_text("Wklej link magnet…")
                                .desired_width(ui.available_width() - 190.0),
                        );
                        if w.check.is_none() && w.input.is_empty() {
                            r.request_focus();
                        }
                        let enter = r.lost_focus() && ui.input(|i| i.key_pressed(egui::Key::Enter));
                        pick_file = theme::button(ui, Some(Icon::Files), "Plik…", false)
                            .on_hover_text("Wybierz plik .torrent (nie zostanie dodany)")
                            .clicked();
                        run_input = theme::button(ui, None, "Sprawdź", true).clicked() || enter;
                    });
                }
                if let Some(e) = &w.error {
                    ui.label(RichText::new(e).size(12.0).color(ERROR));
                }
                if let Some(c) = &w.check {
                    if w.free {
                        theme::hline(ui);
                    }
                    health_report(ui, c);
                    ui.label(
                        RichText::new(
                            "Trackery dzielą ten sam rój, więc u góry jest największa liczba z jednego źródła.",
                        )
                        .size(11.5)
                        .color(LABEL),
                    );
                    ui.horizontal(|ui| {
                        ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                            if w.source.is_some() && !listed {
                                add = theme::button(ui, Some(Icon::Download), "Dodaj", true).clicked();
                            }
                            if !c.running() {
                                refresh = theme::button(ui, None, "Odśwież", false).clicked();
                            }
                        });
                    });
                } else if w.free && w.error.is_none() {
                    ui.label(
                        RichText::new(
                            "Sprawdzisz tu, ile seedów i leechów ma torrent, zanim go dodasz: \
                             pytamy każdy tracker (scrape HTTP/UDP) i sieć DHT.",
                        )
                        .size(12.0)
                        .color(MUTED),
                    );
                }
            });
        if !open {
            self.health = None;
            return;
        }
        if refresh {
            if let Some(c) = &mut w.check {
                let trackers: Vec<String> = c.trackers.iter().map(|(u, _)| u.clone()).collect();
                *c = health::Check::start(c.name.clone(), c.info_hash, &trackers, self.ctx.clone());
            }
        }
        let link = w.input.trim().to_owned();
        let mut err = None;
        if run_input {
            if link.starts_with("magnet:") {
                self.check_magnet(&link, true);
            } else if !link.is_empty() {
                err = Some("To nie wygląda na link magnet (powinien zaczynać się od magnet:).".to_owned());
            }
        }
        if pick_file {
            if let Some(p) = rfd::FileDialog::new()
                .add_filter("Torrent", &["torrent"])
                .pick_file()
            {
                match fs::read(&p).map_err(|e| e.to_string()).and_then(|data| {
                    Torrent::from_bytes(&data)
                        .map(|t| (t, data))
                        .map_err(|e| format!("{e:#}"))
                }) {
                    Ok((t, data)) => self.check_torrent(&t, Some(data), true),
                    Err(e) => err = Some(format!("Nie udało się otworzyć {}: {e}", file_name(&p))),
                }
            }
        }
        if let (Some(e), Some(w)) = (err, &mut self.health) {
            w.error = Some(e);
        }
        if add {
            match self.health.take().and_then(|w| w.source) {
                Some(HealthSource::Magnet(link)) => self.add_magnet(&link),
                Some(HealthSource::File(data)) => self.open_torrent_bytes(data),
                None => {}
            }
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
        if self.magnet_input.is_none() && self.health.as_ref().is_none_or(|h| !h.free) {
            for t in pasted {
                self.add_magnet(&t);
            }
        }
        self.poll_magnets();
        self.sample_speeds();
        self.notify_finished();
        self.run_queue();
        self.run_pending_checks();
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
        self.limits.no_upload.store(self.no_upload, Relaxed);
        self.save_settings_if_changed();

        // Stałe tempo klatek: monitory z VRR (G-Sync/FreeSync), zwłaszcza OLED, migoczą,
        // gdy aplikacja rysuje nieregularnie (dużo klatek przy ruchu myszy, potem cisza).
        // Klatki co 1/60 s wyzwala osobny wątek (start_steady_ticker): prośba o kolejną klatkę
        // zgłaszana tylko z wnętrza klatki potrafiła na Windowsie przepaść (np. po oknie wyboru
        // pliku), a wtedy okno rysowało się już tylko przy ruchu myszy i wracało migotanie.
        self.steady_flag.store(self.steady_refresh, Relaxed);
        if !self.steady_refresh {
            ctx.request_repaint_after(Duration::from_millis(250));
        }

        let narrow = ctx.content_rect().width() < 760.0;
        egui::Panel::top("top")
            .frame(
                egui::Frame::new()
                    .fill(BG)
                    .inner_margin(egui::Margin::symmetric(20, 12)),
            )
            .show(ui, |ui| {
                ui.horizontal(|ui| {
                    theme::logo(ui);
                    ui.label(theme::strong("mini-torrent").size(15.0).color(TEXT));
                    if !narrow && !self.downloads.is_empty() {
                        ui.add_space(12.0);
                        let counts = self.filter_counts();
                        theme::segmented(
                            ui,
                            &mut self.filter,
                            &[
                                (Filter::All, format!("Wszystkie {}", counts.0)),
                                (Filter::Active, format!("Aktywne {}", counts.1)),
                                (Filter::Done, format!("Gotowe {}", counts.2)),
                            ],
                        );
                    }
                    ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                        if theme::icon_button(ui, Icon::Gear, "Ustawienia", true, self.show_settings)
                            .clicked()
                        {
                            self.show_settings = !self.show_settings;
                        }
                        if theme::icon_button(
                            ui,
                            Icon::Pulse,
                            "Seedy i leechy: sprawdź torrent albo magnet przed dodaniem",
                            true,
                            self.health.as_ref().is_some_and(|h| h.free),
                        )
                        .clicked()
                        {
                            self.open_health();
                        }
                        if theme::button(ui, Some(Icon::Plus), "Dodaj torrent", true)
                            .on_hover_text("Wybierz plik .torrent (albo przeciągnij go do okna)")
                            .clicked()
                        {
                            if let Some(p) = rfd::FileDialog::new()
                                .add_filter("Torrent", &["torrent"])
                                .pick_file()
                            {
                                self.add_torrent_file(&p);
                            }
                        }
                        if theme::button(ui, Some(Icon::Magnet), "Magnet", false)
                            .on_hover_text("Dodaj link magnet (albo po prostu wciśnij Ctrl+V w oknie)")
                            .clicked()
                        {
                            self.magnet_input = Some(String::new());
                        }
                    });
                });
            });

        self.status_bar(ui);
        if self.show_settings {
            self.settings_panel(ui);
        }

        let mut action = None;
        egui::CentralPanel::default()
            .frame(egui::Frame::new().fill(BG).inner_margin(egui::Margin {
                left: 20,
                right: 10,
                top: 12,
                bottom: 12,
            }))
            .show(ui, |ui| {
                self.banner(ui);
                if (self.downloads.is_empty() && self.magnets.is_empty()) || hovering {
                    ui.set_max_width(ui.available_width() - 10.0);
                    drop_zone(ui, hovering);
                    return;
                }
                egui::ScrollArea::vertical().auto_shrink(false).show(ui, |ui| {
                    ui.spacing_mut().item_spacing.y = 8.0;
                    if self.filter != Filter::Done {
                        for j in &self.magnets {
                            magnet_card(ui, j);
                        }
                    }
                    // 10 px z prawej zostaje na pasek przewijania (reszta marginesu jest w panelu).
                    let width = ui.available_width() - 10.0;
                    let mut shown = 0;
                    for (i, d) in self.downloads.iter().enumerate() {
                        if !self.filter.matches(d) {
                            continue;
                        }
                        shown += 1;
                        let open = self.expanded.contains(&d.torrent.info_hash);
                        let card = ui.allocate_ui(egui::vec2(width, 0.0), |ui| {
                            ui.set_max_width(width);
                            download_card(ui, i, d, open)
                        });
                        if let Some(a) = card.inner {
                            action = Some(a);
                        }
                    }
                    if shown == 0 && (self.filter == Filter::Done || self.magnets.is_empty()) {
                        ui.add_space(24.0);
                        ui.vertical_centered(|ui| {
                            ui.weak(match self.filter {
                                Filter::Done => "Nic jeszcze się nie pobrało do końca.",
                                _ => "Nic się teraz nie pobiera.",
                            });
                        });
                    }
                });
            });
        match action {
            Some(Action::Remove(i)) => self.remove(i),
            Some(Action::Resume(i)) => self.resume(i),
            Some(Action::Check(i)) => self.check_files(i),
            Some(Action::Unqueue(i)) => {
                self.downloads[i].queued = false;
                self.save_session();
            }
            Some(Action::Toggle(i)) => {
                let h = self.downloads[i].torrent.info_hash;
                if !self.expanded.remove(&h) {
                    self.expanded.insert(h);
                }
            }
            Some(Action::Health(i)) => {
                let t = self.downloads[i].torrent.clone();
                self.check_torrent(&t, None, false);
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
        self.health_window(&ctx);
    }
}

impl App {
    /// (wszystkie, aktywne, gotowe) — liczby do filtra.
    fn filter_counts(&self) -> (usize, usize, usize) {
        let active = self
            .downloads
            .iter()
            .filter(|d| Filter::Active.matches(d))
            .count();
        let done = self.downloads.iter().filter(|d| Filter::Done.matches(d)).count();
        (self.downloads.len(), active + self.magnets.len(), done)
    }

    /// Komunikat o błędzie albo informacja, z przyciskiem zamknięcia.
    fn banner(&mut self, ui: &mut egui::Ui) {
        let (text, color, is_err) = match (&self.error, &self.info) {
            (Some(e), _) => (e.clone(), ERROR, true),
            (None, Some(i)) => (i.clone(), DONE, false),
            _ => return,
        };
        let mut close = false;
        egui::Frame::new()
            .fill(color.gamma_multiply(0.10))
            .stroke(Stroke::new(1.0, color.gamma_multiply(0.35)))
            .corner_radius(8.0)
            .inner_margin(egui::Margin {
                left: 12,
                right: 4,
                top: 4,
                bottom: 4,
            })
            .show(ui, |ui| {
                ui.set_width(ui.available_width());
                ui.horizontal(|ui| {
                    ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                        close = theme::icon_button(ui, Icon::Close, "Zamknij", true, false).clicked();
                        ui.with_layout(egui::Layout::left_to_right(egui::Align::Center), |ui| {
                            ui.add(egui::Label::new(RichText::new(text).color(color)).wrap());
                        });
                    });
                });
            });
        ui.add_space(8.0);
        if close {
            if is_err {
                self.error = None;
            } else {
                self.info = None;
            }
        }
    }

    /// Pasek stanu na dole okna: łączne prędkości, kolejka, folder zapisu.
    fn status_bar(&self, ui: &mut egui::Ui) {
        let (down, up) = self
            .downloads
            .iter()
            .filter(|d| d.stats.state().is_running())
            .fold((0.0, 0.0), |(a, b), d| {
                (a + avg(&d.down_history), b + avg(&d.up_history))
            });
        let queued = self.downloads.iter().filter(|d| d.queued).count();
        egui::Panel::bottom("status")
            .exact_size(34.0)
            .frame(
                egui::Frame::new()
                    .fill(BAR)
                    .stroke(Stroke::new(1.0, BORDER_SOFT))
                    .inner_margin(egui::Margin::symmetric(20, 0)),
            )
            .show(ui, |ui| {
                ui.horizontal_centered(|ui| {
                    ui.spacing_mut().item_spacing.x = 18.0;
                    ui.label(theme::mono(format!("↓ {}/s", human(down as u64)), 12.0, ACCENT));
                    if self.no_upload {
                        ui.label(theme::mono("↑ wyłączone", 12.0, ERROR))
                            .on_hover_text("Wysyłanie jest wyłączone w ustawieniach.");
                    } else {
                        ui.label(theme::mono(format!("↑ {}/s", human(up as u64)), 12.0, UPLOAD));
                    }
                    let mut parts = vec![format!("aktywne: {}", self.active_count())];
                    if queued > 0 {
                        parts.push(format!("w kolejce: {queued}"));
                    }
                    ui.label(RichText::new(parts.join(" · ")).size(12.0).color(MUTED));
                    ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                        let enc = if self.encryption {
                            "Szyfrowanie wł."
                        } else {
                            "Szyfrowanie wył."
                        };
                        ui.label(RichText::new(enc).size(12.0).color(MUTED));
                        ui.with_layout(egui::Layout::left_to_right(egui::Align::Center), |ui| {
                            ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                                ui.spacing_mut().item_spacing.x = 6.0;
                                ui.add(
                                    egui::Label::new(theme::mono(
                                        self.out_dir.display().to_string(),
                                        12.0,
                                        TEXT2,
                                    ))
                                    .truncate(),
                                );
                                ui.label(RichText::new("Zapis:").size(12.0).color(MUTED));
                            });
                        });
                    });
                });
            });
    }

    /// Panel ustawień po prawej (zębatka w pasku górnym).
    fn settings_panel(&mut self, ui: &mut egui::Ui) {
        egui::Panel::right("settings")
            .exact_size(310.0)
            .resizable(false)
            .frame(
                egui::Frame::new()
                    .fill(CARD_DIM)
                    .stroke(Stroke::new(1.0, BORDER))
                    .inner_margin(egui::Margin::symmetric(20, 16)),
            )
            .show(ui, |ui| {
                ui.horizontal(|ui| {
                    ui.label(theme::strong("Ustawienia").size(16.0).color(TEXT));
                    ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                        if theme::icon_button(ui, Icon::Close, "Zamknij", true, false).clicked() {
                            self.show_settings = false;
                        }
                    });
                });
                ui.add_space(10.0);
                egui::ScrollArea::vertical().auto_shrink(false).show(ui, |ui| {
                    // Miejsce na pasek przewijania, żeby nie nachodził na przełączniki.
                    ui.set_max_width(ui.available_width() - 10.0);
                    theme::section(ui, "Pobieranie");
                    ui.add_space(2.0);
                    ui.label(RichText::new("Zapisuj do").size(12.0).color(MUTED));
                    ui.horizontal(|ui| {
                        let change = ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                            let r = theme::button(ui, None, "Zmień…", false);
                            ui.with_layout(egui::Layout::left_to_right(egui::Align::Center), |ui| {
                                egui::Frame::new()
                                    .fill(INPUT)
                                    .stroke(Stroke::new(1.0, BORDER_STRONG))
                                    .corner_radius(8.0)
                                    .inner_margin(egui::Margin::symmetric(10, 7))
                                    .show(ui, |ui| {
                                        ui.set_width(ui.available_width());
                                        ui.add(
                                            egui::Label::new(theme::mono(
                                                self.out_dir.display().to_string(),
                                                12.0,
                                                TEXT,
                                            ))
                                            .truncate(),
                                        );
                                    });
                            });
                            r
                        });
                        if change.inner.clicked() {
                            if let Some(p) = rfd::FileDialog::new().set_directory(&self.out_dir).pick_folder() {
                                self.out_dir = p;
                            }
                        }
                    });
                    setting_row(ui, "Naraz pobieraj", |ui| {
                        ui.add(
                            egui::DragValue::new(&mut self.max_active)
                                .range(0..=50)
                                .custom_formatter(|v, _| if v < 1.0 { "∞".into() } else { format!("{v:.0}") }),
                        )
                        .on_hover_text("Ile torrentów pobiera jednocześnie; reszta czeka w kolejce. 0 = bez limitu.");
                    });

                    ui.add_space(12.0);
                    theme::section(ui, "Limity prędkości");
                    setting_row(ui, "Pobieranie", |ui| {
                        limit_field(ui, &mut self.download_limit_mb)
                            .on_hover_text("0 = bez limitu. Przydaje się, gdy pobieranie zabiera całe łącze innym.");
                    });
                    let no_upload = self.no_upload;
                    ui.add_enabled_ui(!no_upload, |ui| {
                        setting_row(ui, "Wysyłanie", |ui| {
                            limit_field(ui, &mut self.upload_limit_mb).on_hover_text(
                                "0 = bez limitu. Jeśli wysyłanie zapycha łącze, ustaw ok. 80% przepustowości uploadu.",
                            );
                        });
                    });
                    no_upload_row(ui, &mut self.no_upload);

                    ui.add_space(12.0);
                    theme::section(ui, "Połączenia i ekran");
                    toggle_row(
                        ui,
                        "Szyfrowanie",
                        "MSE/PE, gdy peer je obsługuje. Pomaga, gdy dostawca spowalnia torrenty.",
                        &mut self.encryption,
                    );
                    toggle_row(
                        ui,
                        "Stałe odświeżanie",
                        "Stałe 60 klatek/s: bez migotania na OLED z G-Sync/FreeSync.",
                        &mut self.steady_refresh,
                    );

                    #[cfg(windows)]
                    {
                        ui.add_space(12.0);
                        theme::section(ui, "System");
                        ui.add_space(2.0);
                        if theme::button(ui, None, "Otwieraj .torrent i magnet w mini-torrent", false).clicked() {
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
                    }
                    ui.add_space(14.0);
                    ui.label(RichText::new("Zmiany zapisują się od razu.").size(12.0).color(LABEL));
                });
            });
    }
}

/// Wiersz ustawień: opis z lewej, kontrolka z prawej.
fn setting_row(ui: &mut egui::Ui, label: &str, add: impl FnOnce(&mut egui::Ui)) {
    ui.horizontal(|ui| {
        ui.set_min_height(34.0);
        ui.label(label);
        ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), add);
    });
}

/// Czerwony przełącznik „Nie wysyłaj” z ostrzeżeniem.
fn no_upload_row(ui: &mut egui::Ui, value: &mut bool) {
    const TIP: &str = "Peery chętniej wysyłają tym, którzy też wysyłają. Z wyłączonym wysyłaniem \
                       pobieranie zwykle zwalnia, czasem mocno. Lepiej ustaw niski limit, np. 0,1 MB/s.";
    let r = egui::Frame::new()
        .fill(ERROR.gamma_multiply(if *value { 0.10 } else { 0.05 }))
        .stroke(Stroke::new(
            1.0,
            ERROR.gamma_multiply(if *value { 0.40 } else { 0.22 }),
        ))
        .corner_radius(10.0)
        .inner_margin(egui::Margin::symmetric(12, 8))
        .show(ui, |ui| {
            ui.set_width(ui.available_width());
            ui.horizontal(|ui| {
                ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                    theme::toggle_colored(ui, value, ERROR).on_hover_text(TIP);
                    ui.add_space(8.0);
                    ui.with_layout(egui::Layout::top_down(egui::Align::Min), |ui| {
                        ui.spacing_mut().item_spacing.y = 2.0;
                        ui.label(theme::strong("Nie wysyłaj").color(ERROR));
                        ui.label(
                            RichText::new("Tylko pobieranie. Może mocno je spowolnić.")
                                .size(12.0)
                                .color(Color32::from_rgb(201, 143, 143)),
                        );
                    });
                });
            });
        });
    r.response.on_hover_text(TIP);
    ui.add_space(4.0);
}

fn toggle_row(ui: &mut egui::Ui, label: &str, desc: &str, value: &mut bool) {
    ui.add_space(4.0);
    ui.horizontal(|ui| {
        ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
            theme::toggle(ui, value);
            ui.add_space(8.0);
            ui.with_layout(egui::Layout::top_down(egui::Align::Min), |ui| {
                ui.spacing_mut().item_spacing.y = 2.0;
                ui.label(label);
                ui.add(egui::Label::new(RichText::new(desc).size(12.0).color(LABEL)).wrap());
            });
        });
    });
    ui.add_space(4.0);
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
    let rect = ui.available_rect_before_wrap().shrink2(egui::vec2(0.0, 4.0));
    let (col, fill, stroke) = if hovering {
        (ACCENT, ACCENT.gamma_multiply(0.08), ACCENT)
    } else {
        (MUTED, CARD_DIM, BORDER)
    };
    let p = ui.painter();
    p.rect(
        rect,
        12.0,
        fill,
        Stroke::new(1.5, stroke),
        egui::StrokeKind::Inside,
    );
    let c = rect.center();
    let badge = egui::Rect::from_center_size(theme::offset(c, 0.0, -34.0), egui::Vec2::splat(52.0));
    p.rect_filled(
        badge,
        14.0,
        if hovering {
            ACCENT.gamma_multiply(0.2)
        } else {
            HOVER
        },
    );
    theme::paint_icon(
        p,
        egui::Rect::from_center_size(badge.center(), egui::Vec2::splat(26.0)),
        Icon::Download,
        if hovering { ACCENT } else { TEXT2 },
    );
    let (title, hint) = if hovering {
        ("Upuść, żeby zacząć pobieranie", "")
    } else {
        (
            "Przeciągnij tutaj plik .torrent",
            "albo kliknij „Dodaj torrent”, albo wklej link magnet (Ctrl+V)",
        )
    };
    p.text(
        theme::offset(c, 0.0, 14.0),
        egui::Align2::CENTER_CENTER,
        title,
        egui::FontId::new(16.0, egui::FontFamily::Name("semibold".into())),
        if hovering { ACCENT } else { TEXT },
    );
    p.text(
        theme::offset(c, 0.0, 38.0),
        egui::Align2::CENTER_CENTER,
        hint,
        egui::FontId::proportional(12.5),
        col,
    );
}

/// Etykieta i kolor stanu torrenta.
fn state_look(d: &Download, state: &State, stopping: bool) -> (&'static str, Color32) {
    if stopping {
        return ("Zatrzymywanie…", MUTED);
    }
    if d.queued {
        return ("W kolejce", QUEUED);
    }
    match state {
        State::Checking => ("Sprawdzanie", MUTED),
        State::Connecting => ("Łączenie", ACCENT),
        State::Downloading => ("Pobieranie", ACCENT),
        State::Seeding => ("Seedowanie", DONE),
        State::Stopped => ("Pobrane", DONE),
        State::Paused => ("Wstrzymane", PAUSED),
        State::Error(_) => ("Błąd", ERROR),
    }
}

fn card_frame(open: bool) -> egui::Frame {
    egui::Frame::new()
        .fill(if open { CARD } else { CARD_DIM })
        .stroke(Stroke::new(1.0, if open { BORDER } else { BORDER_SOFT }))
        .corner_radius(10.0)
        .inner_margin(egui::Margin {
            left: 16,
            right: 10,
            top: 8,
            bottom: 12,
        })
}

fn download_card(ui: &mut egui::Ui, i: usize, d: &Download, open: bool) -> Option<Action> {
    let mut action = None;
    let state = d.stats.state();
    let stopping = d.stats.stop.load(Relaxed) && state.is_running();
    let running = state.is_running();
    let t = &d.torrent;
    let total = d.stats.wanted_pieces.load(Relaxed).max(1);
    let total_bytes = d.stats.wanted_bytes.load(Relaxed);
    let done = d.stats.done_pieces.load(Relaxed);
    let have_bytes = (done as u64 * t.piece_length).min(total_bytes);
    let multi = t.files.iter().filter(|f| !f.pad).count() > 1;
    let (down, up) = (avg(&d.down_history), avg(&d.up_history));
    let uploaded = d.stats.uploaded.load(Relaxed);
    let (label, color) = state_look(d, &state, stopping);

    card_frame(open).show(ui, |ui| {
        ui.set_width(ui.available_width());
        ui.spacing_mut().item_spacing.y = 6.0;
        ui.horizontal(|ui| {
            theme::dot(ui, color);
            ui.add_space(2.0);
            ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                ui.spacing_mut().item_spacing.x = 4.0;
                let chevron = if open {
                    Icon::ChevronDown
                } else {
                    Icon::ChevronRight
                };
                let tip = if open {
                    "Zwiń szczegóły"
                } else {
                    "Szczegóły: części, prędkość, peery"
                };
                if theme::icon_button(ui, chevron, tip, true, open).clicked() {
                    action = Some(Action::Toggle(i));
                }
                if theme::icon_button(
                    ui,
                    Icon::Pulse,
                    "Seedy i leechy według trackerów i DHT",
                    true,
                    false,
                )
                .clicked()
                {
                    action = Some(Action::Health(i));
                }
                let complete = done >= total && total_bytes > 0;
                if complete && !stopping && state != State::Checking && !d.check_after_stop {
                    let tip = "Sprawdź pliki: przelicza SHA-1 każdej części na dysku i pokazuje, \
                               czy wszystkie pliki są kompletne. Uszkodzone części pobierze ponownie.";
                    if theme::icon_button(ui, Icon::Check, tip, true, false).clicked() {
                        action = Some(Action::Check(i));
                    }
                }
                if theme::icon_button(ui, Icon::Folder, "Otwórz folder", true, false).clicked() {
                    open_folder(&d.out_dir.join(t.files[0].path.components().next().unwrap()));
                }
                if multi {
                    let tip = if running {
                        "Zatrzymaj torrent, żeby zmienić wybór plików."
                    } else {
                        "Wybór plików do pobrania"
                    };
                    if theme::icon_button(ui, Icon::Files, tip, !running, false).clicked() {
                        action = Some(Action::PickFiles(i));
                    }
                }
                if !running {
                    if theme::icon_button(
                        ui,
                        Icon::Trash,
                        "Usuń z listy (pobrane pliki zostają na dysku)",
                        true,
                        false,
                    )
                    .clicked()
                    {
                        action = Some(Action::Remove(i));
                    }
                    if d.queued
                        && theme::icon_button(ui, Icon::Close, "Wyjmij z kolejki", true, false).clicked()
                    {
                        action = Some(Action::Unqueue(i));
                    }
                    let tip = if d.queued {
                        "Start teraz (z pominięciem kolejki)"
                    } else if state == State::Stopped {
                        "Seeduj"
                    } else {
                        "Wznów"
                    };
                    if theme::icon_button(ui, Icon::Play, tip, true, false).clicked() {
                        action = Some(Action::Resume(i));
                    }
                } else if !stopping {
                    let (icon, tip) = if state == State::Seeding {
                        (Icon::Stop, "Zakończ seedowanie")
                    } else {
                        (Icon::Pause, "Wstrzymaj")
                    };
                    if theme::icon_button(ui, icon, tip, true, false).clicked() {
                        d.stats.stop.store(true, Relaxed);
                    }
                }
                ui.add_space(8.0);
                if running && !stopping {
                    ui.spacing_mut().item_spacing.x = 12.0;
                    ui.label(theme::mono(format!("↑ {}/s", human(up as u64)), 12.0, UPLOAD));
                    if state != State::Seeding {
                        ui.label(theme::mono(format!("↓ {}/s", human(down as u64)), 12.0, ACCENT));
                    }
                    ui.spacing_mut().item_spacing.x = 4.0;
                    ui.add_space(4.0);
                }
                theme::pill(ui, label, color);
                ui.add_space(6.0);
                ui.with_layout(egui::Layout::left_to_right(egui::Align::Center), |ui| {
                    let name = egui::Label::new(theme::strong(&t.name).size(14.0).color(TEXT))
                        .truncate()
                        .sense(egui::Sense::click());
                    if ui
                        .add(name)
                        .on_hover_cursor(egui::CursorIcon::PointingHand)
                        .clicked()
                    {
                        action = Some(Action::Toggle(i));
                    }
                });
            });
        });

        let ui_right = ui.max_rect().right() - 6.0;
        ui.scope(|ui| {
            ui.set_max_width(ui_right - ui.min_rect().left());
            let fraction = if state == State::Checking {
                d.stats.checked_pieces.load(Relaxed) as f32 / t.pieces.len().max(1) as f32
            } else {
                done as f32 / total as f32
            };
            theme::progress(ui, fraction, color);

            let pct = format!("{:.0}%", fraction * 100.0);
            let sizes = format!("{} z {}", human(have_bytes), human(total_bytes));
            let peers = d.stats.peers.load(Relaxed);
            let mut parts: Vec<String> = Vec::new();
            let mut lead = Some(pct.clone());
            let mut tail_color = MUTED;
            match &state {
                _ if d.queued => {
                    lead = None;
                    parts.push(human(total_bytes));
                    parts.push("ruszy, gdy skończy się któreś z pobierań".into());
                }
                State::Checking => {
                    parts.push("sprawdzam, co już jest pobrane (pierwsze wznowienie trwa chwilę)".into());
                }
                State::Connecting => {
                    parts.push(sizes);
                    let known = d.stats.known_peers.load(Relaxed);
                    parts.push(if known > 0 {
                        format!("łączenie z peerami (znanych: {known})…")
                    } else if t.private {
                        format!("łączenie z trackerami ({})…", t.trackers.len())
                    } else {
                        format!("szukanie peerów (trackery: {}, DHT)…", t.trackers.len())
                    });
                }
                State::Downloading => {
                    parts.push(sizes);
                    parts.push(format!("peery: {peers}"));
                    let eta = if down > 1.0 {
                        format_duration(total_bytes.saturating_sub(have_bytes) as f64 / down)
                    } else {
                        "—".into()
                    };
                    parts.push(format!("zostało: {eta}"));
                }
                State::Seeding => {
                    lead = None;
                    parts.push(human(total_bytes));
                    if let Some(s) = *d.stats.download_secs.lock().unwrap() {
                        parts.push(format!("pobrano w {}", format_duration(s)));
                    }
                    parts.push(format!("wysłano {}", human(uploaded)));
                    parts.push(format!("peery: {peers}"));
                }
                State::Paused => {
                    parts.push(sizes);
                    parts.push("„Wznów” zacznie od miejsca, w którym skończyło".into());
                }
                State::Stopped => {
                    lead = None;
                    parts.push(human(total_bytes));
                    parts.push(format!("wysłano {}", human(uploaded)));
                }
                State::Error(e) => {
                    parts.push(e.clone());
                    tail_color = ERROR;
                }
            }
            ui.horizontal_wrapped(|ui| {
                ui.spacing_mut().item_spacing.x = 14.0;
                if let Some(l) = lead {
                    ui.label(RichText::new(l).size(12.0).color(TEXT2));
                }
                for p in parts {
                    ui.label(RichText::new(p).size(12.0).color(tail_color));
                }
            });
            if state != State::Checking {
                if let Some(r) = d.stats.check_report.lock().unwrap().as_ref() {
                    check_report_line(ui, r, &state);
                }
            }

            if open {
                ui.add_space(2.0);
                theme::hline(ui);
                ui.add_space(2.0);
                details(ui, d, running);
            }
        });
    });
    action
}

/// Wynik „Sprawdź pliki”: wszystko w porządku albo lista plików z brakującymi częściami.
fn check_report_line(ui: &mut egui::Ui, r: &engine::CheckReport, state: &State) {
    if r.bad.is_empty() {
        let files = match r.files {
            1 => "plik jest kompletny".to_string(),
            n => format!("wszystkie pliki ({n}) są kompletne"),
        };
        ui.label(
            RichText::new(format!("✔ Sprawdzono: {files}, sumy SHA-1 się zgadzają."))
                .size(12.0)
                .color(DONE),
        );
        return;
    }
    let missing: usize = r.bad.iter().map(|b| b.1).sum();
    let what = if matches!(state, State::Downloading | State::Connecting) {
        "pobieram je ponownie"
    } else {
        "wznów torrent, żeby je dociągnąć"
    };
    ui.label(
        RichText::new(format!(
            "Sprawdzono: {} z {} plików ma brakujące lub uszkodzone części ({missing}), {what}:",
            r.bad.len(),
            r.files
        ))
        .size(12.0)
        .color(ERROR),
    );
    const SHOW: usize = 8;
    for (name, n) in r.bad.iter().take(SHOW) {
        ui.horizontal(|ui| {
            ui.add_space(10.0);
            ui.add(
                egui::Label::new(
                    RichText::new(format!("{name}  ·  części: {n}"))
                        .size(12.0)
                        .color(TEXT2),
                )
                .truncate(),
            );
        });
    }
    if r.bad.len() > SHOW {
        ui.label(
            RichText::new(format!("…i {} więcej", r.bad.len() - SHOW))
                .size(12.0)
                .color(MUTED),
        );
    }
}

fn magnet_card(ui: &mut egui::Ui, j: &MagnetJob) {
    card_frame(false).show(ui, |ui| {
        ui.set_width(ui.available_width());
        ui.horizontal(|ui| {
            theme::dot(ui, ACCENT);
            ui.add_space(2.0);
            ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                let stopping = j.stop.load(Relaxed);
                if theme::icon_button(ui, Icon::Close, "Anuluj", !stopping, false).clicked() {
                    j.stop.store(true, Relaxed);
                }
                ui.add_space(8.0);
                theme::pill(ui, "Magnet", ACCENT);
                ui.add_space(6.0);
                ui.with_layout(egui::Layout::left_to_right(egui::Align::Center), |ui| {
                    ui.add(
                        egui::Label::new(theme::strong(j.magnet.display_name()).size(14.0).color(TEXT))
                            .truncate(),
                    );
                });
            });
        });
        ui.horizontal(|ui| {
            ui.add(egui::Spinner::new().size(12.0).color(MUTED));
            ui.label(
                RichText::new(j.status.lock().unwrap().as_str())
                    .size(12.0)
                    .color(MUTED),
            );
        });
    });
}

/// Treść okna „Seedy i leechy”: nazwa, trzy duże liczby, tabela trackerów i wiersz DHT.
fn health_report(ui: &mut egui::Ui, c: &health::Check) {
    let sum = c.summary();
    let running = c.running();
    ui.add(egui::Label::new(theme::strong(&c.name).size(14.0).color(TEXT)).truncate());
    ui.add_space(-4.0);
    ui.label(theme::mono(hex(&c.info_hash), 11.0, LABEL));

    ui.horizontal(|ui| {
        ui.spacing_mut().item_spacing.x = 8.0;
        let w = (ui.available_width() - 16.0) / 3.0;
        stat_tile(ui, w, "Seedy", sum.seeds, DONE, running);
        stat_tile(ui, w, "Leechy", sum.leechers, ACCENT, running);
        stat_tile(ui, w, "Pobrań", sum.completed, TEXT2, running);
    });

    let total = c.trackers.len() + 1;
    let answered = c
        .trackers
        .iter()
        .filter(|(_, r)| r.lock().unwrap().as_ref().is_some_and(|r| r.is_ok()))
        .count()
        + usize::from(c.dht.lock().unwrap().seeds().is_some());
    ui.horizontal(|ui| {
        if running {
            ui.add(egui::Spinner::new().size(12.0).color(MUTED));
        } else {
            theme::dot(ui, if answered > 0 { DONE } else { ERROR });
        }
        let text = if running {
            format!("Pytam trackery i DHT… odpowiedziało {answered} z {total}")
        } else {
            format!("Gotowe · odpowiedziało {answered} z {total} źródeł")
        };
        ui.label(RichText::new(text).size(12.0).color(MUTED));
    });

    ui.add_space(2.0);
    theme::section(ui, &format!("Trackery · {}", c.trackers.len()));
    if c.trackers.is_empty() {
        ui.label(
            RichText::new("Brak trackerów — zostaje tylko DHT.")
                .size(12.0)
                .color(MUTED),
        );
    } else {
        trackers_table(ui, c);
    }

    ui.add_space(2.0);
    theme::section(ui, "DHT");
    let d = c.dht.lock().unwrap().clone();
    ui.horizontal(|ui| {
        if d.running {
            ui.add(egui::Spinner::new().size(12.0).color(MUTED));
        } else {
            theme::dot(ui, if d.nodes > 0 { DONE } else { ERROR });
        }
        let mut parts = vec![
            format!("węzłów: {}", d.nodes),
            format!("znalezionych peerów: {}", d.peers),
        ];
        match (d.seeds(), d.leechers()) {
            (Some(s), Some(l)) => parts.push(format!("szacunek: ~{s} seedów, ~{l} leechów")),
            _ if !d.running => parts.push("węzły nie podały liczników (BEP 33)".into()),
            _ => {}
        }
        ui.label(RichText::new(parts.join(" · ")).size(12.0).color(TEXT2))
            .on_hover_text(
                "Peery znalezione w DHT to adresy, które ogłosiły ten torrent.\n\
                 Szacunek seedów i leechów pochodzi z filtrów Blooma (DHT scrape, BEP 33).",
            );
    });
}

fn stat_tile(ui: &mut egui::Ui, width: f32, label: &str, value: Option<u32>, color: Color32, running: bool) {
    egui::Frame::new()
        .fill(INPUT)
        .stroke(Stroke::new(1.0, BORDER_SOFT))
        .corner_radius(10.0)
        .inner_margin(egui::Margin::symmetric(14, 10))
        .show(ui, |ui| {
            ui.set_width(width - 30.0);
            ui.vertical(|ui| {
                ui.spacing_mut().item_spacing.y = 2.0;
                theme::section(ui, label);
                let (text, c) = match value {
                    Some(v) => (v.to_string(), color),
                    None if running => ("…".into(), LABEL),
                    None => ("—".into(), LABEL),
                };
                ui.label(theme::mono(text, 26.0, c));
            });
        });
}

fn trackers_table(ui: &mut egui::Ui, c: &health::Check) {
    use egui_extras::{Column, TableBuilder};
    const ROW: f32 = 22.0;
    let row_h = ROW + ui.spacing().item_spacing.y;
    let height = (c.trackers.len() as f32 * row_h).min(row_h * 8.0);
    let right = egui::Layout::right_to_left(egui::Align::Center);
    let num = |ui: &mut egui::Ui, v: Option<u32>, col: Color32| {
        ui.with_layout(right, |ui| {
            let s = v.map_or("—".to_string(), |v| v.to_string());
            ui.label(theme::mono(s, 12.0, if v.is_some() { col } else { LABEL }));
        });
    };
    ui.push_id(("health", c.info_hash), |ui| {
        ui.spacing_mut().item_spacing.x = 8.0;
        TableBuilder::new(ui)
            .striped(true)
            .cell_layout(egui::Layout::left_to_right(egui::Align::Center))
            .column(Column::remainder().at_least(160.0).clip(true))
            .column(Column::exact(52.0))
            .column(Column::exact(52.0))
            .column(Column::exact(60.0))
            .min_scrolled_height(height)
            .max_scroll_height(height)
            .header(20.0, |mut h| {
                let head = |ui: &mut egui::Ui, s: &str| {
                    ui.label(RichText::new(s).size(11.5).color(LABEL));
                };
                h.col(|ui| head(ui, "Tracker"));
                for s in ["Seedy", "Leechy", "Pobrań"] {
                    h.col(|ui| {
                        ui.with_layout(right, |ui| head(ui, s));
                    });
                }
            })
            .body(|body| {
                body.rows(ROW, c.trackers.len(), |mut row| {
                    let (url, res) = &c.trackers[row.index()];
                    let res = res.lock().unwrap().clone();
                    let host = url::Url::parse(url)
                        .ok()
                        .and_then(|u| {
                            let h = u.host_str()?.to_owned();
                            Some(match u.port() {
                                Some(p) => format!("{}://{h}:{p}", u.scheme()),
                                None => format!("{}://{h}", u.scheme()),
                            })
                        })
                        .unwrap_or_else(|| url.clone());
                    row.col(|ui| {
                        match &res {
                            None => {
                                ui.add(egui::Spinner::new().size(10.0).color(MUTED));
                            }
                            Some(Ok(_)) => theme::dot(ui, DONE),
                            Some(Err(_)) => theme::dot(ui, ERROR),
                        }
                        ui.add(egui::Label::new(theme::mono(&host, 11.5, TEXT2)).truncate())
                            .on_hover_text(url);
                        if let Some(Err(e)) = &res {
                            ui.add(egui::Label::new(RichText::new(e).size(11.5).color(ERROR)).truncate())
                                .on_hover_text(e);
                        }
                    });
                    let ok = res.and_then(Result::ok);
                    row.col(|ui| num(ui, ok.map(|w| w.seeds), DONE));
                    row.col(|ui| num(ui, ok.map(|w| w.leechers), ACCENT));
                    row.col(|ui| num(ui, ok.and_then(|w| w.completed), TEXT2));
                });
            });
    });
}

/// Szczegóły torrenta: mapa części, wykres prędkości i lista peerów (dwie kolumny, gdy jest miejsce).
fn details(ui: &mut egui::Ui, d: &Download, running: bool) {
    let w = ui.available_width();
    if w >= 640.0 && running {
        let gap = 24.0;
        let col = (w - gap) / 2.0;
        ui.horizontal_top(|ui| {
            ui.spacing_mut().item_spacing.x = gap;
            ui.allocate_ui_with_layout(
                egui::vec2(col, 1000.0),
                egui::Layout::top_down(egui::Align::Min),
                |ui| {
                    ui.set_width(col);
                    details_overview(ui, d, running);
                },
            );
            ui.allocate_ui_with_layout(
                egui::vec2(col, 1000.0),
                egui::Layout::top_down(egui::Align::Min),
                |ui| {
                    ui.set_width(col);
                    peers_table(ui, d);
                },
            );
        });
    } else {
        details_overview(ui, d, running);
        if running {
            ui.add_space(6.0);
            peers_table(ui, d);
        }
    }
}

fn details_overview(ui: &mut egui::Ui, d: &Download, running: bool) {
    let t = &d.torrent;
    ui.spacing_mut().item_spacing.y = 6.0;
    theme::section(ui, "Części");
    piece_map(ui, &d.stats.have_map.lock().unwrap());
    let small = |s: String| RichText::new(s).size(12.0).color(MUTED);
    ui.label(small(format!(
        "{} części po {} · plików: {} · trackerów: {}",
        t.pieces.len(),
        human(t.piece_length),
        t.files.iter().filter(|f| !f.pad).count(),
        t.trackers.len()
    )));
    let port = d.stats.port_status.lock().unwrap().clone();
    if running && !port.is_empty() {
        ui.add(egui::Label::new(small(port)).wrap());
    }
    if running && !d.down_history.is_empty() {
        ui.add_space(6.0);
        theme::section(ui, "Prędkość, ostatnia minuta");
        speed_chart(ui, &d.down_history, &d.up_history);
    }
}

fn peers_table(ui: &mut egui::Ui, d: &Download) {
    use egui_extras::{Column, TableBuilder};
    let t = &d.torrent;
    let peers = d.stats.peer_map.lock().unwrap();
    let rate = |a: &SocketAddr| d.peer_rates.get(a).map_or((0.0, 0.0), |r| (r.2, r.3));
    let mut rows: Vec<_> = peers.iter().map(|(a, st)| (a, st, rate(a))).collect();
    // Najszybsi u góry: pobieranie, potem wysyłanie; adres trzyma stałą kolejność przy remisie.
    rows.sort_by(|a, b| {
        (b.2)
            .0
            .total_cmp(&(a.2).0)
            .then((b.2).1.total_cmp(&(a.2).1))
            .then(a.0.cmp(b.0))
    });
    ui.horizontal(|ui| {
        theme::section(ui, "Peery");
        if !rows.is_empty() {
            let sending = rows.iter().filter(|r| (r.2).0 > 1.0).count();
            ui.label(
                RichText::new(format!("{} połączonych · {sending} wysyła do nas", rows.len()))
                    .size(11.5)
                    .color(LABEL),
            );
        }
    });
    if rows.is_empty() {
        ui.label(RichText::new("Brak połączonych peerów.").size(12.0).color(MUTED));
        return;
    }
    let n = t.pieces.len().max(1) as f32;
    let cell = |ui: &mut egui::Ui, s: String, c: Color32| {
        ui.add(egui::Label::new(RichText::new(s).size(12.0).color(c)).truncate());
    };
    let right = egui::Layout::right_to_left(egui::Align::Center);
    const ROW: f32 = 22.0;
    // Ok. 11 wierszy widocznych naraz; reszta przewija się pod stałym nagłówkiem.
    let height = (rows.len() as f32 * ROW).min(ROW * 11.0);
    ui.push_id(("peers", t.info_hash), |ui| {
        ui.spacing_mut().item_spacing.x = 6.0;
        TableBuilder::new(ui)
            .striped(true)
            .cell_layout(egui::Layout::left_to_right(egui::Align::Center))
            .column(Column::initial(130.0).at_least(100.0).clip(true))
            .column(Column::remainder().at_least(60.0).clip(true))
            .column(Column::exact(38.0))
            .column(Column::exact(70.0))
            .column(Column::exact(62.0))
            .column(Column::exact(22.0))
            .min_scrolled_height(height)
            .max_scroll_height(height)
            .animate_scrolling(true)
            .header(20.0, |mut h| {
                let head = |ui: &mut egui::Ui, s: &str| {
                    ui.label(RichText::new(s).size(11.5).color(LABEL));
                };
                h.col(|ui| head(ui, "Adres"));
                h.col(|ui| head(ui, "Klient"));
                h.col(|ui| {
                    ui.with_layout(right, |ui| head(ui, "Ma"));
                });
                h.col(|ui| {
                    ui.with_layout(right, |ui| head(ui, "↓"));
                });
                h.col(|ui| {
                    ui.with_layout(right, |ui| head(ui, "↑"));
                });
                h.col(|_| {});
            })
            .body(|body| {
                body.rows(ROW, rows.len(), |mut row| {
                    let (addr, st, (dr, ur)) = rows[row.index()];
                    row.col(|ui| {
                        ui.add(egui::Label::new(theme::mono(addr.to_string(), 11.5, TEXT2)).truncate());
                    });
                    row.col(|ui| cell(ui, st.client.lock().unwrap().clone(), MUTED));
                    row.col(|ui| {
                        ui.with_layout(right, |ui| {
                            let have = st.pieces.load(Relaxed) as f32 / n * 100.0;
                            cell(ui, format!("{have:.0}%"), MUTED)
                        });
                    });
                    row.col(|ui| {
                        ui.with_layout(right, |ui| {
                            let c = if dr > 1.0 { ACCENT } else { MUTED };
                            cell(ui, format!("{}/s", human(dr as u64)), c)
                        });
                    });
                    row.col(|ui| {
                        ui.with_layout(right, |ui| {
                            let c = if ur > 1.0 { UPLOAD } else { MUTED };
                            cell(ui, format!("{}/s", human(ur as u64)), c)
                        });
                    });
                    let enc = st.encrypted.load(Relaxed);
                    let mut tips = Vec::new();
                    if enc {
                        tips.push("połączenie szyfrowane");
                    }
                    if st.incoming.load(Relaxed) {
                        tips.push("połączył się do nas");
                    }
                    if st.choking.load(Relaxed) {
                        tips.push("na razie nam nie wysyła (dławi)");
                    }
                    row.col(|ui| {
                        if enc {
                            let (r, _) = ui.allocate_exact_size(egui::vec2(12.0, 12.0), egui::Sense::hover());
                            theme::paint_icon(ui.painter(), r, Icon::Lock, LABEL);
                        }
                        if st.incoming.load(Relaxed) {
                            ui.label(RichText::new("←").size(11.5).color(LABEL));
                        }
                    });
                    if !tips.is_empty() {
                        row.response().on_hover_text(tips.join("\n"));
                    }
                });
            });
    });
}

/// Pasek z kolorem każdego fragmentu: im więcej pobranych części w fragmencie, tym jaśniej.
fn piece_map(ui: &mut egui::Ui, have: &[bool]) {
    let (rect, _) = ui.allocate_exact_size(egui::vec2(ui.available_width(), 10.0), egui::Sense::hover());
    let painter = ui.painter_at(rect);
    painter.rect_filled(rect, 3.0, TRACK);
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
    let (rect, _) = ui.allocate_exact_size(egui::vec2(ui.available_width(), 72.0), egui::Sense::hover());
    let painter = ui.painter_at(rect);
    painter.rect_filled(rect, 6.0, INPUT);
    let max = down.iter().chain(up.iter()).cloned().fold(1.0, f64::max);
    let step = rect.width() / (HISTORY - 1) as f32;

    for (history, color, fill) in [(down, ACCENT, true), (up, UPLOAD, false)] {
        let offset = (HISTORY - history.len()) as f32 * step;
        let points: Vec<egui::Pos2> = history
            .iter()
            .enumerate()
            .map(|(i, &v)| {
                let x = rect.left() + offset + i as f32 * step;
                let y = rect.bottom() - 4.0 - (v / max) as f32 * (rect.height() - 18.0);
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
                    color.gamma_multiply(0.12),
                    Stroke::NONE,
                ));
            }
        }
        painter.add(egui::Shape::line(points, Stroke::new(1.6, color)));
    }
    painter.text(
        rect.left_top() + egui::vec2(8.0, 5.0),
        egui::Align2::LEFT_TOP,
        format!("max {}/s", human(max as u64)),
        egui::FontId::monospace(10.5),
        LABEL,
    );
}

// ---------- pomocnicze ----------

/// Wątek, który przy włączonym „Stałym odświeżaniu” prosi o klatkę równo co 1/60 s,
/// niezależnie od tego, co dzieje się w GUI.
fn start_steady_ticker(ctx: egui::Context, on: Arc<std::sync::atomic::AtomicBool>) {
    std::thread::spawn(move || {
        let period = Duration::from_secs_f64(1.0 / 60.0);
        let mut next = Instant::now();
        loop {
            if on.load(Relaxed) {
                next += period;
                let now = Instant::now();
                if next > now {
                    std::thread::sleep(next - now);
                } else {
                    next = now; // spóźnienie (np. uśpiony komputer): nie nadrabiamy klatek
                }
                // Nie request_repaint(): ono zawsze zamawia dwie klatki pod rząd, co rozjeżdża tempo.
                ctx.request_repaint_after(Duration::from_nanos(1));
            } else {
                std::thread::sleep(Duration::from_millis(100));
                next = Instant::now();
            }
        }
    });
}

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
    let c = r"Software\Classes";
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
        set_user_reg_string(&key, name, value).map_err(|e| format!("{key}: {e}"))?;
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

/// Zapisuje wartość tekstową (REG_SZ) w HKEY_CURRENT_USER bezpośrednio przez API rejestru,
/// bez uruchamiania `reg.exe`. Pusta nazwa oznacza wartość domyślną klucza.
#[cfg(windows)]
fn set_user_reg_string(key: &str, name: &str, value: &str) -> Result<(), String> {
    use windows_sys::Win32::Foundation::ERROR_SUCCESS;
    use windows_sys::Win32::System::Registry::{RegSetKeyValueW, HKEY_CURRENT_USER, REG_SZ};
    fn wide(s: &str) -> Vec<u16> {
        s.encode_utf16().chain(std::iter::once(0)).collect()
    }
    let key_w = wide(key);
    let name_w = wide(name);
    let value_w = wide(value);
    // SAFETY: wszystkie wskaźniki wskazują na poprawne, zakończone zerem bufory UTF-16,
    // które żyją do końca wywołania. RegSetKeyValueW sam tworzy brakujący klucz.
    let rc = unsafe {
        RegSetKeyValueW(
            HKEY_CURRENT_USER,
            key_w.as_ptr(),
            if name.is_empty() {
                std::ptr::null()
            } else {
                name_w.as_ptr()
            },
            REG_SZ,
            value_w.as_ptr().cast(),
            (value_w.len() * 2) as u32,
        )
    };
    if rc != ERROR_SUCCESS {
        return Err(std::io::Error::from_raw_os_error(rc as i32).to_string());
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
