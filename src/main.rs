//! mini-torrent — prosty klient BitTorrent w Ruście z GUI (egui).
//!
//! Przeciągnij plik .torrent do okna albo uruchom: mini-torrent <plik.torrent>

// W wersji release na Windowsie nie pokazuj czarnego okna konsoli.
#![cfg_attr(all(windows, not(debug_assertions)), windows_subsystem = "windows")]

mod bencode;
mod engine;
mod peer;
mod torrent;
mod tracker;

use eframe::egui::{self, Color32, RichText, Stroke};
use engine::{State, Stats};
use std::collections::VecDeque;
use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering::Relaxed;
use std::sync::Arc;
use std::time::{Duration, Instant};
use torrent::Torrent;

const HISTORY: usize = 60; // sekund historii prędkości na wykresie
const ACCENT: Color32 = Color32::from_rgb(222, 165, 132); // rdzawy, w klimacie Rusta

fn main() -> eframe::Result {
    let options = eframe::NativeOptions {
        viewport: egui::ViewportBuilder::default()
            .with_title("mini-torrent")
            .with_inner_size([620.0, 520.0])
            .with_min_inner_size([460.0, 320.0])
            .with_drag_and_drop(true),
        ..Default::default()
    };
    eframe::run_native(
        "mini-torrent",
        options,
        Box::new(|cc| {
            let mut app = App::new(cc.egui_ctx.clone());
            // Plik podany jako argument (np. "Otwórz za pomocą…" albo upuszczony na ikonę .exe)
            for arg in std::env::args().skip(1) {
                app.add_torrent(Path::new(&arg));
            }
            Ok(Box::new(app))
        }),
    )
}

struct Download {
    torrent: Arc<Torrent>,
    out_dir: PathBuf,
    stats: Arc<Stats>,
    speed_history: VecDeque<f64>, // B/s, próbka co sekundę
    last_sample: (Instant, u64),
}

impl Download {
    /// Średnia z ostatnich 3 sekund — mniej skacze niż chwilowa.
    fn speed(&self) -> f64 {
        let n = self.speed_history.len().min(3);
        if n == 0 {
            return 0.0;
        }
        self.speed_history.iter().rev().take(n).sum::<f64>() / n as f64
    }
}

struct App {
    ctx: egui::Context,
    out_dir: PathBuf,
    downloads: Vec<Download>,
    error: Option<String>,
}

impl App {
    fn new(ctx: egui::Context) -> Self {
        let out_dir = dirs::download_dir()
            .or_else(dirs::home_dir)
            .unwrap_or_else(|| PathBuf::from("."));
        App {
            ctx,
            out_dir,
            downloads: Vec::new(),
            error: None,
        }
    }

    fn add_torrent(&mut self, path: &Path) {
        self.error = None;
        let result = std::fs::read(path)
            .map_err(anyhow::Error::from)
            .and_then(|data| Torrent::from_bytes(&data));
        let t = match result {
            Ok(t) => Arc::new(t),
            Err(e) => {
                self.error = Some(format!("Nie udało się otworzyć {}: {e:#}", file_name(path)));
                return;
            }
        };
        if self
            .downloads
            .iter()
            .any(|d| d.torrent.info_hash == t.info_hash && is_running(&d.stats.state()))
        {
            self.error = Some(format!("„{}” już się pobiera.", t.name));
            return;
        }
        let ctx = self.ctx.clone();
        let stats = engine::start(t.clone(), self.out_dir.clone(), move || ctx.request_repaint());
        self.downloads.insert(
            0,
            Download {
                torrent: t,
                out_dir: self.out_dir.clone(),
                stats,
                speed_history: VecDeque::new(),
                last_sample: (Instant::now(), 0),
            },
        );
    }

    fn sample_speeds(&mut self) {
        for d in &mut self.downloads {
            let elapsed = d.last_sample.0.elapsed();
            if elapsed >= Duration::from_secs(1) {
                let bytes = d.stats.downloaded.load(Relaxed);
                let speed = (bytes - d.last_sample.1) as f64 / elapsed.as_secs_f64();
                if is_running(&d.stats.state()) {
                    d.speed_history.push_back(speed);
                    if d.speed_history.len() > HISTORY {
                        d.speed_history.pop_front();
                    }
                }
                d.last_sample = (Instant::now(), bytes);
            }
        }
    }
}

impl eframe::App for App {
    fn ui(&mut self, ui: &mut egui::Ui, _frame: &mut eframe::Frame) {
        let ctx = ui.ctx().clone();

        // Pliki upuszczone na okno
        let dropped: Vec<PathBuf> = ctx.input(|i| {
            i.raw
                .dropped_files
                .iter()
                .map(|f| f.path().to_path_buf())
                .collect()
        });
        for p in dropped {
            self.add_torrent(&p);
        }
        let hovering = ctx.input(|i| !i.raw.hovered_files.is_empty());

        self.sample_speeds();
        ctx.request_repaint_after(Duration::from_millis(250));

        egui::Panel::top("top").show(ui, |ui| {
            ui.add_space(6.0);
            ui.horizontal(|ui| {
                ui.heading(RichText::new("mini-torrent").color(ACCENT).strong());
                ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                    if ui.button("➕ Dodaj .torrent…").clicked() {
                        if let Some(p) = rfd::FileDialog::new()
                            .add_filter("Torrent", &["torrent"])
                            .pick_file()
                        {
                            self.add_torrent(&p);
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
            if let Some(err) = &self.error {
                ui.colored_label(Color32::from_rgb(230, 90, 90), err);
            }
            ui.add_space(6.0);
        });

        egui::CentralPanel::default().show(ui, |ui| {
            if self.downloads.is_empty() || hovering {
                drop_zone(ui, hovering);
                return;
            }
            let mut remove = None;
            egui::ScrollArea::vertical().show(ui, |ui| {
                for (i, d) in self.downloads.iter().enumerate() {
                    if download_card(ui, d) {
                        remove = Some(i);
                    }
                    ui.add_space(8.0);
                }
            });
            if let Some(i) = remove {
                self.downloads.remove(i);
            }
        });
    }
}

fn drop_zone(ui: &mut egui::Ui, hovering: bool) {
    let rect = ui.available_rect_before_wrap().shrink(12.0);
    let (stroke_col, fill) = if hovering {
        (ACCENT, ACCENT.gamma_multiply(0.12))
    } else {
        (ui.visuals().weak_text_color(), Color32::TRANSPARENT)
    };
    ui.painter().rect(
        rect,
        12.0,
        fill,
        Stroke::new(2.0, stroke_col),
        egui::StrokeKind::Inside,
    );
    let text = if hovering {
        "Upuść, żeby zacząć pobieranie"
    } else {
        "Przeciągnij tutaj plik .torrent"
    };
    ui.painter().text(
        rect.center() - egui::vec2(0.0, 10.0),
        egui::Align2::CENTER_CENTER,
        "⬇",
        egui::FontId::proportional(42.0),
        stroke_col,
    );
    ui.painter().text(
        rect.center() + egui::vec2(0.0, 32.0),
        egui::Align2::CENTER_CENTER,
        text,
        egui::FontId::proportional(18.0),
        stroke_col,
    );
}

/// Rysuje kartę pobierania. Zwraca true, jeśli użytkownik chce ją usunąć z listy.
fn download_card(ui: &mut egui::Ui, d: &Download) -> bool {
    let mut remove = false;
    let state = d.stats.state();
    let t = &d.torrent;
    let done = d.stats.done_pieces.load(Relaxed);
    let total = t.pieces.len();
    let fraction = done as f32 / total as f32;
    let downloaded = d.stats.downloaded.load(Relaxed).min(t.total_length);
    let speed = d.speed();

    egui::Frame::group(ui.style())
        .corner_radius(8.0)
        .inner_margin(10.0)
        .show(ui, |ui| {
            ui.set_width(ui.available_width());
            ui.horizontal(|ui| {
                ui.label(RichText::new(&t.name).strong().size(15.0));
                ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                    if is_running(&state) {
                        if ui.button("✖ Anuluj").clicked() {
                            d.stats.cancel.store(true, Relaxed);
                        }
                    } else if ui.button("🗑 Usuń z listy").clicked() {
                        remove = true;
                    }
                    if ui.button("📂 Otwórz folder").clicked() {
                        open_folder(&d.out_dir.join(t.files[0].path.components().next().unwrap()));
                    }
                });
            });

            let bar_color = match state {
                State::Done { .. } => Color32::from_rgb(90, 180, 110),
                State::Error(_) | State::Cancelled => Color32::from_gray(120),
                _ => ACCENT,
            };
            ui.add(egui::ProgressBar::new(fraction).fill(bar_color).text(format!(
                "{:.1}%  ·  {} / {}",
                fraction * 100.0,
                human(downloaded),
                human(t.total_length)
            )));

            let status = match &state {
                State::Connecting => {
                    let known = d.stats.known_peers.load(Relaxed);
                    if known == 0 {
                        format!("Łączenie z trackerami ({})…", t.trackers.len())
                    } else {
                        format!("Łączenie z peerami (znanych: {known})…")
                    }
                }
                State::Downloading => {
                    let eta = if speed > 1.0 {
                        format_duration((t.total_length - downloaded) as f64 / speed)
                    } else {
                        "—".into()
                    };
                    format!(
                        "⬇ {}/s   ·   peery: {}   ·   zostało: {}   ·   części {done}/{total}",
                        human(speed as u64),
                        d.stats.peers.load(Relaxed),
                        eta
                    )
                }
                State::Done { secs } => format!(
                    "✔ Ukończono w {} (średnio {}/s)",
                    format_duration(*secs),
                    human((t.total_length as f64 / secs.max(0.001)) as u64)
                ),
                State::Cancelled => "Anulowano".into(),
                State::Error(e) => format!("Błąd: {e}"),
            };
            ui.label(status);

            if !d.speed_history.is_empty() && !matches!(state, State::Error(_)) {
                speed_chart(ui, &d.speed_history);
            }
        });
    remove
}

/// Mały wykres prędkości z ostatniej minuty.
fn speed_chart(ui: &mut egui::Ui, history: &VecDeque<f64>) {
    let (rect, _) = ui.allocate_exact_size(egui::vec2(ui.available_width(), 56.0), egui::Sense::hover());
    let painter = ui.painter_at(rect);
    painter.rect_filled(rect, 4.0, ui.visuals().extreme_bg_color);
    let max = history.iter().cloned().fold(1.0, f64::max);
    let step = rect.width() / (HISTORY - 1) as f32;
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
    if points.len() >= 2 {
        // Wypełnienie pod wykresem: każdy odcinek to wypukły trapez (egui wypełnia tylko wielokąty wypukłe)
        for w in points.windows(2) {
            let quad = vec![
                w[0],
                w[1],
                egui::pos2(w[1].x, rect.bottom()),
                egui::pos2(w[0].x, rect.bottom()),
            ];
            painter.add(egui::Shape::convex_polygon(
                quad,
                ACCENT.gamma_multiply(0.15),
                Stroke::NONE,
            ));
        }
        painter.add(egui::Shape::line(points, Stroke::new(1.8, ACCENT)));
    }
    painter.text(
        rect.left_top() + egui::vec2(6.0, 4.0),
        egui::Align2::LEFT_TOP,
        format!("max {}/s", human(max as u64)),
        egui::FontId::proportional(11.0),
        ui.visuals().weak_text_color(),
    );
}

fn is_running(s: &State) -> bool {
    matches!(s, State::Connecting | State::Downloading)
}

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

fn human(bytes: u64) -> String {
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
