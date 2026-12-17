# Changelog

Wszystkie istotne zmiany w projekcie. Format oparty na [Keep a Changelog](https://keepachangelog.com/pl/1.1.0/).

## [0.2.0] - 2026-12-17

Zmiany od pierwszego commita (wersja 0.1.0).

### Dodane

- **Seedowanie**: dwukierunkowe sesje z peerami, czyli wysyłanie części innym peerom,
  nasłuchiwanie połączeń przychodzących na pierwszym wolnym porcie z zakresu 6881–6999,
  wysyłanie wiadomości HAVE i BITFIELD oraz opcjonalny limit prędkości wysyłania.
- **Wznawianie pobierania**: stan zapisywany co 15 s do pliku `.resume`. Bez tego pliku
  program sprawdza dane na dysku skrótem SHA-1 i dociąga tylko brakujące lub uszkodzone części.
  Lista torrentów wraca sama po ponownym uruchomieniu.
- Tryb końcówki (endgame): ostatnie części pobierane równolegle od kilku peerów.
- Windows: pliki rzadkie (sparse), które usuwają wielominutowe przestoje NTFS przy dużych
  torrentach, oraz blokada usypiania komputera w trakcie pobierania.
- GUI: przyciski pauzy, wznowienia i seedowania, prędkość wysyłania na wykresie, pole limitu
  wysyłania i opcja „Stałe odświeżanie” (60 fps), która usuwa migotanie na monitorach OLED z VRR.
- Trackery dostają prawdziwe wartości `downloaded`, `uploaded`, `left` oraz zdarzenia
  (`started`, `completed`, `stopped`).
- README, licencje MIT i Apache-2.0 oraz zrzut ekranu.
- CI w GitHub Actions (rustfmt, clippy, build i testy), workflow wydań uruchamiany tagiem `v*`
  oraz Dependabot dla zależności Cargo i GitHub Actions.

### Zmienione

- Peery, które nas dławią (choke), są zachowywane zamiast rozłączane.
- CI i wydania działają tylko na Windows. Buildy dla Linuksa i macOS zostały usunięte.
- Opis wydania na GitHubie pochodzi z tego pliku.

### Naprawione

- Build CI na clippy 1.100: stałe porcje `chunks_exact(N)` zamienione na `as_chunks::<N>()`
  (lint `chunks_exact_to_as_chunks`).

## [0.1.0]

Pierwsza wersja: lekki klient BitTorrent z GUI w egui. Parser bencode, trackery HTTP(S) i UDP,
torrenty jedno- i wieloplikowe, weryfikacja części SHA-1, kilka torrentów naraz z paskiem postępu
i wykresem prędkości, drag & drop pliku `.torrent`.

[0.2.0]: https://github.com/marvin098/mini-torrent/compare/29aea94...v0.2.0
