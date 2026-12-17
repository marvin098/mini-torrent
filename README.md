# mini-torrent

[![CI](https://github.com/OWNER/mini-torrent/actions/workflows/ci.yml/badge.svg)](https://github.com/OWNER/mini-torrent/actions/workflows/ci.yml)
[![Licencja: MIT OR Apache-2.0](https://img.shields.io/badge/licencja-MIT%20OR%20Apache--2.0-blue.svg)](#licencja)

Lekki klient BitTorrent napisany w Ruście, z minimalistycznym, czytelnym GUI (egui).
Przeciągasz plik `.torrent` do okna i widzisz postęp, prędkość, liczbę peerów i czas do końca.
Jeden plik `.exe`, bez instalatora i bez runtime'u.

![Zrzut ekranu mini-torrent](docs/screenshot.png)

## Funkcje

- Drag & drop pliku `.torrent` do okna, na ikonę `.exe` lub „Otwórz za pomocą…”.
- Kilka torrentów naraz, każdy na osobnej karcie z paskiem postępu i wykresem prędkości.
- Trackery HTTP(S) i UDP (BEP 15), torrenty jedno- i wieloplikowe.
- Weryfikacja części skrótem SHA-1 przed zapisem na dysk.
- Wybór folderu docelowego (domyślnie **Pobrane**), przycisk „Otwórz folder”.
- Natywna aplikacja: niskie zużycie RAM i natychmiastowy start.

## Ograniczenia

Ta wersja jest celowo prosta:

- Brak linków magnet i DHT, więc torrent musi mieć trackery (HTTP lub UDP).
- Brak wznawiania: po ponownym uruchomieniu torrent pobiera się od zera.
- Tylko pobiera, nie seeduje.

Seedowanie i wznawianie pobierania są w trakcie prac.

## Instalacja

### Gotowy plik (Windows, Linux, macOS)

Gotowe binarki są dołączane do każdego wydania w zakładce **Releases**
(np. `mini-torrent-windows-x64.exe`). Wystarczy pobrać i uruchomić.

### Budowanie na Windowsie

1. Pobierz `rustup-init.exe` ze strony <https://rustup.rs> i uruchom.
   Jeśli instalator zgłosi brak **Visual Studio C++ Build Tools**, wybierz opcję ich
   instalacji (zwykle „1”). Potem zostaw domyślną instalację (Enter).
2. Zamknij i otwórz ponownie terminal, sprawdź `cargo --version`.
3. W folderze projektu kliknij dwa razy **`build.bat`** albo wpisz:

   ```
   cargo build --release
   ```

Gotowy program: `target\release\mini-torrent.exe`. Można go skopiować w dowolne miejsce.
Pierwszy build trwa kilka minut, kolejne idą szybko.

Przy pierwszym uruchomieniu Zapora Windows może zapytać o dostęp do sieci. Zezwól,
inaczej program nie połączy się z peerami.

### Budowanie na Linuksie i macOS

Zainstaluj Rusta przez <https://rustup.rs>, następnie:

```sh
cargo build --release
./target/release/mini-torrent
```

Na Linuksie (Debian/Ubuntu) potrzebne są biblioteki systemowe dla okna (winit/wgpu):

```sh
sudo apt install build-essential pkg-config libxkbcommon-dev libwayland-dev \
  libxcb-render0-dev libxcb-shape0-dev libxcb-xfixes0-dev libgl1-mesa-dev
```

Do działania okna wyboru folderu potrzebny jest portal XDG (`xdg-desktop-portal`), który
większość środowisk graficznych ma domyślnie.

## Rozwój

```sh
cargo fmt
cargo clippy --all-targets -- -D warnings
cargo test
```

CI (GitHub Actions) sprawdza formatowanie, clippy oraz build i testy na Windows, Linuksie
i macOS. Wypchnięcie taga `v*` (np. `v0.1.0`) buduje wersje release i publikuje je
w zakładce Releases.

## Struktura kodu

| Plik | Co robi |
|---|---|
| `src/bencode.rs` | parser formatu bencode (.torrent, odpowiedzi trackerów) |
| `src/torrent.rs` | metadane torrenta, lista plików, info hash |
| `src/tracker.rs` | trackery HTTP(S) i UDP (BEP 15) |
| `src/peer.rs` | protokół peer wire: handshake, wiadomości, pobieranie części |
| `src/engine.rs` | silnik pobierania na osobnym wątku (tokio), zapis na dysk, statystyki |
| `src/main.rs` | GUI (egui): drag & drop, karty pobierania, wykres prędkości |

## Licencja

Do wyboru jedna z licencji:

- Apache License 2.0 ([LICENSE-APACHE](LICENSE-APACHE))
- MIT ([LICENSE-MIT](LICENSE-MIT))

Jeśli nie zaznaczysz inaczej, każdy wkład celowo zgłoszony do włączenia w projekt
jest objęty powyższą podwójną licencją, bez dodatkowych warunków.
