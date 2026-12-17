# mini-torrent

[![CI](https://github.com/marvin098/mini-torrent/actions/workflows/ci.yml/badge.svg)](https://github.com/marvin098/mini-torrent/actions/workflows/ci.yml)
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
- **Seedowanie**: po pobraniu (i w trakcie) wysyła części innym peerom, z opcjonalnym limitem wysyłania.
- **Wznawianie**: stan zapisuje się co 15 s; po zamknięciu programu, awarii czy restarcie komputera
  pobieranie rusza od miejsca, w którym stanęło. Lista torrentów wraca sama po ponownym uruchomieniu.
  Bez pliku stanu program sprawdza dane na dysku i dociąga tylko brakujące lub uszkodzone części.
- Końcówka pobierania (endgame): ostatnie części pobierane równolegle od kilku peerów.
- Na Windowsie: pliki rzadkie (sparse) — bez wielominutowych przestojów NTFS przy dużych torrentach —
  oraz blokada usypiania komputera w trakcie pobierania.
- Wybór folderu docelowego (domyślnie **Pobrane**), przycisk „Otwórz folder”.
- Natywna aplikacja: natychmiastowy start, mały apetyt na pamięć.

## Ograniczenia

Projekt jest celowo prosty:

- Brak linków magnet i DHT, więc torrent musi mieć trackery (HTTP lub UDP).
- Brak UPnP: żeby inni mogli łączyć się z Tobą z internetu, przekieruj na routerze port TCP
  z zakresu 6881–6999 (program bierze pierwszy wolny, zwykle 6881). Bez tego seedowanie
  i tak działa na połączeniach, które nawiązujesz sam.

## Monitory OLED z G-Sync / FreeSync

Opcja **„Stałe odświeżanie”** (domyślnie włączona) rysuje okno w stałym tempie 60 klatek/s.
Monitory z VRR — zwłaszcza OLED — migoczą, gdy aplikacja rysuje nieregularnie, bo zmienia się
częstotliwość odświeżania panelu. Jeśli mimo to coś migocze, w Panelu sterowania NVIDIA
(Zarządzaj ustawieniami 3D → Ustawienia programu → `mini-torrent.exe`) ustaw
„Technologia monitora” na **Stała częstotliwość odświeżania**. Renderer to wgpu (Vulkan lub DX12);
wymuszenie konkretnego: zmienna środowiskowa `WGPU_BACKEND=dx12` lub `vulkan`.

## Instalacja

### Gotowy plik (Windows)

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

### Budowanie na Linuksie i macOS (bez oficjalnego wsparcia)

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

CI (GitHub Actions) sprawdza formatowanie, clippy oraz build i testy na Windows.
Wypchnięcie taga `v*` (np. `v0.2.0`) buduje wersję release dla Windows i publikuje ją
w zakładce Releases, z opisem z odpowiedniej sekcji `CHANGELOG.md`.

## Struktura kodu

| Plik | Co robi |
|---|---|
| `src/bencode.rs` | parser formatu bencode (.torrent, odpowiedzi trackerów) |
| `src/torrent.rs` | metadane torrenta, lista plików, info hash |
| `src/tracker.rs` | trackery HTTP(S) i UDP (BEP 15) |
| `src/peer.rs` | protokół peer wire: sesja pobierająca i wysyłająca naraz, endgame, limit wysyłania |
| `src/storage.rs` | zapis/odczyt pozycyjny, pliki rzadkie na Windowsie, plik wznawiania |
| `src/engine.rs` | silnik na osobnym wątku (tokio): trackery, peery, nasłuch portu, weryfikacja danych |
| `src/main.rs` | GUI (egui): drag & drop, karty torrentów, wykres prędkości, sesja między uruchomieniami |

## Licencja

Do wyboru jedna z licencji:

- Apache License 2.0 ([LICENSE-APACHE](LICENSE-APACHE))
- MIT ([LICENSE-MIT](LICENSE-MIT))

Jeśli nie zaznaczysz inaczej, każdy wkład celowo zgłoszony do włączenia w projekt
jest objęty powyższą podwójną licencją, bez dodatkowych warunków.
