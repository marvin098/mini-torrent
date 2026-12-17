//! Wygląd aplikacji: kolory, czcionki, styl egui i kilka małych, rysowanych ręcznie kontrolek
//! (przyciski z ikonami, cienki pasek postępu, etykieta stanu, przełącznik).

use eframe::egui::{
    self, pos2, vec2, Color32, CornerRadius, CursorIcon, FontData, FontFamily, FontId, Margin, Painter, Pos2,
    Rect, Response, RichText, Sense, Shadow, Stroke, StrokeKind, TextStyle, Ui, Vec2,
};
use std::sync::Arc;

// --- paleta ---
pub const BG: Color32 = Color32::from_rgb(17, 19, 24);
pub const BAR: Color32 = Color32::from_rgb(14, 16, 20);
pub const CARD: Color32 = Color32::from_rgb(23, 26, 33);
pub const CARD_DIM: Color32 = Color32::from_rgb(21, 24, 30);
pub const INPUT: Color32 = Color32::from_rgb(15, 17, 21);
pub const TRACK: Color32 = Color32::from_rgb(38, 42, 53);
pub const HOVER: Color32 = Color32::from_rgb(36, 40, 51);
pub const PRESSED: Color32 = Color32::from_rgb(46, 51, 64);
pub const BORDER: Color32 = Color32::from_rgb(38, 43, 54);
pub const BORDER_SOFT: Color32 = Color32::from_rgb(31, 35, 44);
pub const BORDER_STRONG: Color32 = Color32::from_rgb(42, 47, 58);
pub const TEXT: Color32 = Color32::from_rgb(231, 233, 238);
pub const TEXT2: Color32 = Color32::from_rgb(213, 217, 224);
pub const MUTED: Color32 = Color32::from_rgb(154, 163, 178);
pub const LABEL: Color32 = Color32::from_rgb(139, 147, 163);

/// Pobieranie — rdzawy, w klimacie Rusta.
pub const ACCENT: Color32 = Color32::from_rgb(232, 137, 92);
const ACCENT_HOVER: Color32 = Color32::from_rgb(240, 160, 122);
const ON_ACCENT: Color32 = Color32::from_rgb(22, 17, 13);
/// Wysyłanie — niebieski.
pub const UPLOAD: Color32 = Color32::from_rgb(127, 178, 240);
pub const DONE: Color32 = Color32::from_rgb(92, 196, 154);
pub const QUEUED: Color32 = Color32::from_rgb(217, 180, 90);
pub const PAUSED: Color32 = LABEL;
pub const ERROR: Color32 = Color32::from_rgb(229, 107, 107);

fn semibold() -> FontFamily {
    FontFamily::Name("semibold".into())
}

/// Czcionka półgruba (Inter SemiBold) do nagłówków i nazw.
pub fn strong(text: impl Into<String>) -> RichText {
    RichText::new(text).family(semibold())
}

/// Mały nagłówek sekcji, wersalikami.
pub fn section(ui: &mut Ui, text: &str) {
    ui.label(
        RichText::new(text.to_uppercase())
            .family(semibold())
            .size(11.0)
            .extra_letter_spacing(0.6)
            .color(LABEL),
    );
}

pub fn mono(text: impl Into<String>, size: f32, color: Color32) -> RichText {
    RichText::new(text).monospace().size(size).color(color)
}

/// Ustawia czcionki i styl. Wołane raz, przy starcie.
pub fn apply(ctx: &egui::Context) {
    let mut fonts = egui::FontDefinitions::default();
    let mut add = |name: &str, bytes: &'static [u8]| {
        fonts
            .font_data
            .insert(name.to_owned(), Arc::new(FontData::from_static(bytes)));
    };
    add("Inter", include_bytes!("../assets/fonts/Inter-Regular.ttf"));
    add(
        "Inter-SemiBold",
        include_bytes!("../assets/fonts/Inter-SemiBold.ttf"),
    );
    add(
        "JetBrainsMono",
        include_bytes!("../assets/fonts/JetBrainsMono-Regular.ttf"),
    );
    let prop = fonts.families.entry(FontFamily::Proportional).or_default();
    prop.insert(0, "Inter".into());
    let mut semi = vec!["Inter-SemiBold".to_owned()];
    semi.extend(prop.iter().cloned());
    fonts
        .families
        .entry(FontFamily::Monospace)
        .or_default()
        .insert(0, "JetBrainsMono".into());
    fonts.families.insert(semibold(), semi);
    ctx.set_fonts(fonts);

    ctx.set_theme(egui::ThemePreference::Dark);
    ctx.style_mut_of(egui::Theme::Dark, |s| {
        s.text_styles = [
            (TextStyle::Heading, FontId::new(17.0, semibold())),
            (TextStyle::Body, FontId::proportional(13.5)),
            (TextStyle::Button, FontId::proportional(13.0)),
            (TextStyle::Small, FontId::proportional(11.5)),
            (TextStyle::Monospace, FontId::monospace(12.5)),
        ]
        .into();
        s.spacing.item_spacing = vec2(8.0, 6.0);
        s.spacing.button_padding = vec2(10.0, 5.0);
        s.spacing.interact_size = vec2(40.0, 26.0);
        s.spacing.window_margin = Margin::same(18);
        s.spacing.menu_margin = Margin::same(8);

        let v = &mut s.visuals;
        v.dark_mode = true;
        v.panel_fill = BG;
        v.window_fill = CARD;
        v.window_stroke = Stroke::new(1.0, BORDER);
        v.window_corner_radius = CornerRadius::same(12);
        v.menu_corner_radius = CornerRadius::same(8);
        v.window_shadow = Shadow {
            offset: [0, 10],
            blur: 30,
            spread: 0,
            color: Color32::from_black_alpha(140),
        };
        v.popup_shadow = Shadow {
            offset: [0, 4],
            blur: 12,
            spread: 0,
            color: Color32::from_black_alpha(110),
        };
        v.extreme_bg_color = INPUT;
        v.faint_bg_color = Color32::from_rgb(25, 28, 35);
        v.weak_text_color = Some(MUTED);
        v.hyperlink_color = ACCENT;
        v.warn_fg_color = QUEUED;
        v.error_fg_color = ERROR;
        v.selection.bg_fill = ACCENT.gamma_multiply(0.35);
        v.selection.stroke = Stroke::new(1.0, ACCENT);

        let w = &mut v.widgets;
        let r = CornerRadius::same(8);
        w.noninteractive.bg_fill = CARD;
        w.noninteractive.weak_bg_fill = CARD;
        w.noninteractive.bg_stroke = Stroke::new(1.0, BORDER);
        w.noninteractive.fg_stroke = Stroke::new(1.0, TEXT);
        w.noninteractive.corner_radius = r;
        for (wv, fill, stroke, fg) in [
            (
                &mut w.inactive,
                Color32::from_rgb(31, 35, 44),
                BORDER_STRONG,
                TEXT2,
            ),
            (&mut w.hovered, HOVER, Color32::from_rgb(58, 65, 80), TEXT),
            (&mut w.active, PRESSED, Color32::from_rgb(70, 78, 95), TEXT),
            (&mut w.open, HOVER, BORDER_STRONG, TEXT),
        ] {
            wv.bg_fill = fill;
            wv.weak_bg_fill = fill;
            wv.bg_stroke = Stroke::new(1.0, stroke);
            wv.fg_stroke = Stroke::new(1.5, fg);
            wv.corner_radius = r;
            wv.expansion = 0.0;
        }
    });
}

// --- ikony (rysowane wektorowo, żeby nie zależeć od emoji w czcionkach) ---

#[derive(Clone, Copy)]
pub enum Icon {
    Plus,
    Magnet,
    Gear,
    Pause,
    Play,
    Stop,
    Folder,
    Files,
    Trash,
    Close,
    ChevronDown,
    ChevronRight,
    Download,
    Lock,
    Check,
    /// Linia „tętna” — stan roju (seedy i leechy).
    Pulse,
}

pub fn paint_icon(p: &Painter, rect: Rect, icon: Icon, color: Color32) {
    let c = rect.center();
    let s = rect.width().min(rect.height()) / 14.0; // ikony projektowane na siatce 14×14
    let at = |x: f32, y: f32| pos2(c.x + (x - 7.0) * s, c.y + (y - 7.0) * s);
    let line = Stroke::new(1.5 * s.max(1.0), color);
    let poly = |pts: &[(f32, f32)]| egui::Shape::line(pts.iter().map(|&(x, y)| at(x, y)).collect(), line);
    match icon {
        Icon::Plus => {
            p.line_segment([at(7.0, 2.5), at(7.0, 11.5)], Stroke::new(1.8 * s, color));
            p.line_segment([at(2.5, 7.0), at(11.5, 7.0)], Stroke::new(1.8 * s, color));
        }
        Icon::Download => {
            p.add(poly(&[(7.0, 2.0), (7.0, 10.0)]));
            p.add(poly(&[(3.5, 6.5), (7.0, 10.0), (10.5, 6.5)]));
        }
        Icon::Magnet => {
            p.add(poly(&[
                (3.0, 2.0),
                (3.0, 7.0),
                (3.3, 8.8),
                (4.3, 10.3),
                (5.6, 11.2),
                (7.0, 11.5),
                (8.4, 11.2),
                (9.7, 10.3),
                (10.7, 8.8),
                (11.0, 7.0),
                (11.0, 2.0),
            ]));
            p.line_segment([at(2.0, 4.8), at(5.0, 4.8)], line);
            p.line_segment([at(9.0, 4.8), at(12.0, 4.8)], line);
        }
        Icon::Gear => {
            for i in 0..8 {
                let a = i as f32 * std::f32::consts::TAU / 8.0;
                let d = vec2(a.cos(), a.sin());
                p.line_segment([c + d * 4.2 * s, c + d * 6.2 * s], Stroke::new(2.2 * s, color));
            }
            p.circle_stroke(c, 4.0 * s, line);
            p.circle_stroke(c, 1.6 * s, line);
        }
        Icon::Pause => {
            for x in [3.5, 8.5] {
                p.rect_filled(
                    Rect::from_min_max(at(x, 3.0), at(x + 2.6, 11.0)),
                    CornerRadius::same(1),
                    color,
                );
            }
        }
        Icon::Play => {
            p.add(egui::Shape::convex_polygon(
                vec![at(4.0, 2.5), at(11.5, 7.0), at(4.0, 11.5)],
                color,
                Stroke::NONE,
            ));
        }
        Icon::Stop => {
            p.rect_filled(
                Rect::from_min_max(at(3.5, 3.5), at(10.5, 10.5)),
                CornerRadius::same(2),
                color,
            );
        }
        Icon::Folder => {
            p.add(poly(&[
                (1.5, 3.5),
                (5.5, 3.5),
                (6.8, 5.0),
                (12.5, 5.0),
                (12.5, 11.5),
                (1.5, 11.5),
                (1.5, 3.5),
            ]));
        }
        Icon::Files => {
            p.add(poly(&[
                (3.0, 1.5),
                (8.5, 1.5),
                (11.0, 4.0),
                (11.0, 12.5),
                (3.0, 12.5),
                (3.0, 1.5),
            ]));
            p.line_segment([at(5.0, 7.0), at(9.0, 7.0)], line);
            p.line_segment([at(5.0, 9.5), at(9.0, 9.5)], line);
        }
        Icon::Trash => {
            p.line_segment([at(2.0, 3.5), at(12.0, 3.5)], line);
            p.add(poly(&[(5.0, 3.5), (5.5, 1.8), (8.5, 1.8), (9.0, 3.5)]));
            p.add(poly(&[(3.5, 3.5), (4.3, 12.2), (9.7, 12.2), (10.5, 3.5)]));
        }
        Icon::Close => {
            p.line_segment([at(3.0, 3.0), at(11.0, 11.0)], line);
            p.line_segment([at(11.0, 3.0), at(3.0, 11.0)], line);
        }
        Icon::ChevronDown => {
            p.add(poly(&[(3.0, 5.0), (7.0, 9.0), (11.0, 5.0)]));
        }
        Icon::Check => {
            p.circle_stroke(c, 5.8 * s, line);
            p.add(poly(&[(4.3, 7.2), (6.2, 9.0), (9.8, 5.2)]));
        }
        Icon::Lock => {
            p.rect_stroke(
                Rect::from_min_max(at(3.0, 6.5), at(11.0, 12.5)),
                CornerRadius::same(2),
                line,
                StrokeKind::Middle,
            );
            p.add(poly(&[
                (5.0, 6.5),
                (5.0, 4.5),
                (5.6, 3.0),
                (7.0, 2.3),
                (8.4, 3.0),
                (9.0, 4.5),
                (9.0, 6.5),
            ]));
        }
        Icon::Pulse => {
            p.add(poly(&[
                (1.0, 7.5),
                (4.0, 7.5),
                (5.5, 3.5),
                (8.2, 11.0),
                (9.8, 7.5),
                (13.0, 7.5),
            ]));
        }
        Icon::ChevronRight => {
            p.add(poly(&[(5.0, 3.0), (9.0, 7.0), (5.0, 11.0)]));
        }
    }
}

/// Kwadratowy przycisk z samą ikoną. `active` = podświetlony na stałe (np. otwarty panel).
pub fn icon_button(ui: &mut Ui, icon: Icon, tooltip: &str, enabled: bool, active: bool) -> Response {
    let sense = if enabled { Sense::click() } else { Sense::hover() };
    let (rect, resp) = ui.allocate_exact_size(Vec2::splat(28.0), sense);
    if ui.is_rect_visible(rect) {
        let fill = if !enabled {
            Color32::TRANSPARENT
        } else if resp.is_pointer_button_down_on() {
            PRESSED
        } else if resp.hovered() || active {
            HOVER
        } else {
            Color32::TRANSPARENT
        };
        let fg = if !enabled {
            LABEL.gamma_multiply(0.5)
        } else if resp.hovered() || active {
            TEXT
        } else {
            MUTED
        };
        ui.painter().rect_filled(rect, 7.0, fill);
        let size = if matches!(icon, Icon::Gear) { 17.0 } else { 14.0 };
        paint_icon(
            ui.painter(),
            Rect::from_center_size(rect.center(), Vec2::splat(size)),
            icon,
            fg,
        );
    }
    let resp = if enabled {
        resp.on_hover_cursor(CursorIcon::PointingHand)
    } else {
        resp
    };
    resp.on_hover_text(tooltip)
}

/// Przycisk z tekstem (i opcjonalną ikoną): `primary` = wypełniony kolorem akcentu.
pub fn button(ui: &mut Ui, icon: Option<Icon>, text: &str, primary: bool) -> Response {
    let font = if primary {
        FontId::new(13.0, semibold())
    } else {
        FontId::proportional(13.0)
    };
    let fg = if primary { ON_ACCENT } else { TEXT2 };
    let galley = ui.painter().layout_no_wrap(text.to_owned(), font, fg);
    let icon_w = if icon.is_some() { 20.0 } else { 0.0 };
    let size = vec2(galley.size().x + icon_w + 26.0, 32.0);
    let (rect, resp) = ui.allocate_exact_size(size, Sense::click());
    if ui.is_rect_visible(rect) {
        let down = resp.is_pointer_button_down_on();
        let (fill, stroke) = if primary {
            (if resp.hovered() { ACCENT_HOVER } else { ACCENT }, Stroke::NONE)
        } else {
            let fill = if down {
                PRESSED
            } else if resp.hovered() {
                HOVER
            } else {
                Color32::TRANSPARENT
            };
            (fill, Stroke::new(1.0, BORDER_STRONG))
        };
        let p = ui.painter();
        p.rect(rect, 8.0, fill, stroke, StrokeKind::Inside);
        let mut x = rect.left() + 13.0;
        if let Some(i) = icon {
            paint_icon(
                p,
                Rect::from_center_size(pos2(x + 7.0, rect.center().y), Vec2::splat(14.0)),
                i,
                fg,
            );
            x += icon_w;
        }
        let y = rect.center().y - galley.size().y / 2.0;
        p.galley(pos2(x, y), galley, fg);
    }
    resp.on_hover_cursor(CursorIcon::PointingHand)
}

/// Przełącznik segmentowy (filtr listy). Zwraca true, gdy wybór się zmienił.
pub fn segmented<T: PartialEq + Copy>(ui: &mut Ui, value: &mut T, options: &[(T, String)]) -> bool {
    let mut changed = false;
    egui::Frame::new()
        .fill(CARD)
        .corner_radius(8.0)
        .inner_margin(3.0)
        .show(ui, |ui| {
            ui.spacing_mut().item_spacing.x = 2.0;
            ui.horizontal(|ui| {
                for (opt, label) in options {
                    let selected = *value == *opt;
                    let fg = if selected { TEXT } else { MUTED };
                    let galley = ui
                        .painter()
                        .layout_no_wrap(label.clone(), FontId::proportional(12.5), fg);
                    let size = vec2(galley.size().x + 22.0, 24.0);
                    let (rect, resp) = ui.allocate_exact_size(size, Sense::click());
                    let fill = if selected {
                        HOVER
                    } else if resp.hovered() {
                        Color32::from_rgb(29, 33, 42)
                    } else {
                        Color32::TRANSPARENT
                    };
                    ui.painter().rect_filled(rect, 6.0, fill);
                    let fg = if resp.hovered() { TEXT } else { fg };
                    ui.painter()
                        .galley(rect.center() - galley.size() / 2.0, galley, fg);
                    if resp.on_hover_cursor(CursorIcon::PointingHand).clicked() && !selected {
                        *value = *opt;
                        changed = true;
                    }
                }
            });
        });
    changed
}

/// Cienki, zaokrąglony pasek postępu.
pub fn progress(ui: &mut Ui, fraction: f32, color: Color32) {
    let (rect, _) = ui.allocate_exact_size(vec2(ui.available_width(), 4.0), Sense::hover());
    let p = ui.painter();
    p.rect_filled(rect, 2.0, TRACK);
    let f = fraction.clamp(0.0, 1.0);
    if f > 0.0 {
        let w = (rect.width() * f).max(4.0);
        p.rect_filled(Rect::from_min_size(rect.min, vec2(w, rect.height())), 2.0, color);
    }
}

/// Mała etykieta stanu w kształcie pigułki.
pub fn pill(ui: &mut Ui, text: &str, color: Color32) {
    let galley = ui
        .painter()
        .layout_no_wrap(text.to_owned(), FontId::new(11.5, semibold()), color);
    let size = vec2(galley.size().x + 16.0, 20.0);
    let (rect, _) = ui.allocate_exact_size(size, Sense::hover());
    ui.painter().rect_filled(rect, 10.0, color.gamma_multiply(0.14));
    ui.painter()
        .galley(rect.center() - galley.size() / 2.0, galley, color);
}

/// Kropka w kolorze stanu.
pub fn dot(ui: &mut Ui, color: Color32) {
    let (rect, _) = ui.allocate_exact_size(vec2(8.0, 8.0), Sense::hover());
    ui.painter().circle_filled(rect.center(), 4.0, color);
}

/// Przełącznik wł./wył.
pub fn toggle(ui: &mut Ui, on: &mut bool) -> Response {
    toggle_colored(ui, on, ACCENT)
}

/// Przełącznik w podanym kolorze (np. czerwony dla ustawień, które mogą zaszkodzić).
pub fn toggle_colored(ui: &mut Ui, on: &mut bool, color: Color32) -> Response {
    let (rect, mut resp) = ui.allocate_exact_size(vec2(36.0, 20.0), Sense::click());
    if resp.clicked() {
        *on = !*on;
        resp.mark_changed();
    }
    let t = ui.ctx().animate_bool_responsive(resp.id, *on);
    let bg = if *on {
        color
    } else if resp.hovered() {
        Color32::from_rgb(58, 64, 78)
    } else {
        Color32::from_rgb(47, 52, 64)
    };
    let p = ui.painter();
    p.rect_filled(rect, 10.0, bg);
    let x = egui::lerp(rect.left() + 10.0..=rect.right() - 10.0, t);
    p.circle_filled(pos2(x, rect.center().y), 7.0, Color32::from_rgb(242, 243, 245));
    resp.on_hover_cursor(CursorIcon::PointingHand)
}

/// Linia oddzielająca, rysowana na całą szerokość.
pub fn hline(ui: &mut Ui) {
    let (rect, _) = ui.allocate_exact_size(vec2(ui.available_width(), 1.0), Sense::hover());
    ui.painter()
        .hline(rect.x_range(), rect.center().y, Stroke::new(1.0, BORDER));
}

/// Logo: zaokrąglony kwadrat w kolorze akcentu ze strzałką w dół.
pub fn logo(ui: &mut Ui) {
    let (rect, _) = ui.allocate_exact_size(Vec2::splat(22.0), Sense::hover());
    ui.painter().rect_filled(rect, 6.0, ACCENT);
    paint_icon(
        ui.painter(),
        Rect::from_center_size(rect.center(), Vec2::splat(13.0)),
        Icon::Download,
        BG,
    );
}

/// Środek prostokąta przesunięty o wektor (pomocnicze do rysowania tekstu).
pub fn offset(p: Pos2, dx: f32, dy: f32) -> Pos2 {
    pos2(p.x + dx, p.y + dy)
}
