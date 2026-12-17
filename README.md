# mini-torrent

[![CI](https://github.com/marvin098/mini-torrent/actions/workflows/ci.yml/badge.svg)](https://github.com/marvin098/mini-torrent/actions/workflows/ci.yml)
[![Licencja: MIT OR Apache-2.0](https://img.shields.io/badge/licencja-MIT%20OR%20Apache--2.0-blue.svg)](#licencja)

Lekki klient BitTorrent napisany w Ruście, z minimalistycznym, czytelnym GUI (egui).
Przeciągasz plik `.torrent` do okna i widzisz postęp, prędkość, liczbę peerów i czas do końca.
Jeden plik `.exe`, bez instalatora i bez runtime'u.

![Zrzut ekranu mini-torrent](docs/screenshot.png)

## Funkcje

- Drag & drop pliku `.torrent` do okna, na ikonę `.exe` lub „Otwórz za pomocą…”.
- **Linki magnet**: przycisk „Magnet…” albo po prostu Ctrl+V w oknie. Metadane pobierają się od peerów.
- **Seedy i leechy**: ikona tętna w pasku sprawdza torrent albo magnet bez dodawania — każdy tracker osobno i DHT (BEP 33).
- **DHT** i **PEX**: peery także bez trackerów (poza torrentami prywatnymi).
- Trackery HTTP(S) i UDP (BEP 15), torrenty jedno- i wieloplikowe.
- **Wybór plików** w torrentach wieloplikowych (okno przy dodawaniu i przycisk „Pliki”).
- Kilka torrentów naraz z **kolejką** (ustawienie „Naraz”), każdy na karcie z paskiem postępu,
  wykresem prędkości, mapą części i listą peerów („Szczegóły”).
- Weryfikacja części skrótem SHA-1 przed zapisem na dysk; najpierw pobierane najrzadsze części.
- **Seedowanie** w trakcie i po pobraniu, **limity prędkości** pobierania i wysyłania.
- **Szyfrowanie połączeń** (MSE/PE) z powrotem do zwykłego połączenia, gdy peer go nie zna.
- **UPnP / NAT-PMP**: port otwiera się sam na routerze (status w „Szczegółach”).
- **Wznawianie**: stan zapisuje się co 15 s; po zamknięciu programu, awarii czy restarcie komputera
  pobieranie rusza od miejsca, w którym stanęło. Bez pliku stanu program sprawdza dane na dysku.
- Sprawdzanie wolnego miejsca przed startem i czytelny komunikat, gdy dysk się zapełni.
- Na Windowsie: pliki rzadkie (sparse), blokada usypiania w trakcie pobierania, jedna kopia
  programu (dwuklik na `.torrent` dodaje go do otwartego okna), przycisk 🔗 do skojarzenia
  plików `.torrent` i linków magnet, mignięcie paska zadań po zakończeniu pobierania.
- Ustawienia zapamiętywane między uruchomieniami.

## Gdzie program trzyma dane

Wszystko w `%LOCALAPPDATA%\mini-torrent\`:

- `session.tsv` — lista torrentów (skrót, czy działał, folder, wybrane pliki),
- `torrents\<hash>.torrent` — kopie dodanych torrentów,
- `resume\<hash>.resume` — które części są już pobrane,
- `settings.txt` — ustawienia (`klucz=wartość`).

Usunięcie tego folderu czyści listę i ustawienia; pobrane pliki zostają.

## Ograniczenia

- Tylko torrenty v1 (BitTorrent v2 / hybrydy w trybie v2 nie są obsługiwane).
- DHT działa tylko jako klient (pyta o peery, nie przechowuje danych dla innych).
- Szyfrowanie MSE to zaciemnianie ruchu, a nie ochrona prywatności.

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
Nowa wersja: na GitHubie **Releases → Draft a new release**, wpisz nowy tag (np. `0.4.0`)
i opublikuj. Workflow sam ustawi tę wersję w `Cargo.toml`, zbuduje `.exe` i dołączy go
do wydania. Opis wydania: ten wpisany ręcznie, inaczej sekcja z `CHANGELOG.md`, inaczej
automatyczna lista zmian od GitHuba. Najnowszy `.exe` jest zawsze pod adresem
<https://github.com/marvin098/mini-torrent/releases/latest/download/mini-torrent-windows-x64.exe>.

## Struktura kodu

| Plik | Co robi |
|---|---|
| `src/bencode.rs` | parser formatu bencode (.torrent, odpowiedzi trackerów) |
| `src/torrent.rs` | metadane torrenta, lista plików, info hash |
| `src/tracker.rs` | trackery HTTP(S) i UDP (BEP 15) |
| `src/peer.rs` | protokół peer wire: sesja pobierająca i wysyłająca naraz, endgame, limit wysyłania |
| `src/storage.rs` | zapis/odczyt pozycyjny, pliki rzadkie na Windowsie, plik wznawiania |
| `src/engine.rs` | silnik na osobnym wątku (tokio): trackery, peery, nasłuch portu, weryfikacja danych |
| `src/main.rs` | GUI (egui): drag & drop, lista torrentów, szczegóły, panel ustawień, sesja między uruchomieniami |
| `src/theme.rs` | wygląd: kolory, czcionki, rysowane ikony i małe kontrolki (pasek postępu, przełącznik) |

## Licencja

Do wyboru jedna z licencji:

- Apache License 2.0 ([LICENSE-APACHE](LICENSE-APACHE))
- MIT ([LICENSE-MIT](LICENSE-MIT))

Jeśli nie zaznaczysz inaczej, każdy wkład celowo zgłoszony do włączenia w projekt
jest objęty powyższą podwójną licencją, bez dodatkowych warunków.

Wbudowane czcionki [Inter](https://rsms.me/inter/) i [JetBrains Mono](https://www.jetbrains.com/lp/mono/)
są na licencji SIL Open Font License 1.1 (pliki `OFL-*.txt` w `assets/fonts`).
