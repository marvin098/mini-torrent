# Changelog

Wszystkie istotne zmiany w projekcie. Format oparty na [Keep a Changelog](https://keepachangelog.com/pl/1.1.0/).

## [Unreleased]

### Dodane

- Przycisk „Sprawdź pliki” przy pobranym w 100% torrencie: przelicza SHA-1 każdej części na
  dysku i pokazuje, czy wszystkie pliki są kompletne albo które mają brakujące lub uszkodzone
  części; te części pobiera ponownie.
- Okno „Seedy i leechy” (ikona tętna w górnym pasku, przy każdym torrencie, w okienku magnet
  i w wyborze plików): liczba seedów, leechów i ukończonych pobrań przed dodaniem torrenta.
  Scrape każdego trackera osobno (HTTP przez `/scrape` z zapasowym announce, UDP wg BEP 15)
  oraz DHT scrape (BEP 33) z liczbą znalezionych peerów. Po sprawdzeniu można od razu „Dodaj”.
- Przełącznik „Nie wysyłaj” w ustawieniach (czerwony, z ostrzeżeniem, że może spowolnić
  pobieranie); gdy włączony, wszyscy peery są dławieni, a pasek stanu pokazuje „↑ wyłączone”.

### Zmienione

- Skojarzenia `.torrent` i `magnet:` zapisywane bezpośrednio przez API rejestru Windows zamiast
  ukrytego `reg.exe` (mniej fałszywych alarmów antywirusa).
- Lista peerów w szczegółach: ok. 11 widocznych wierszy, stały nagłówek, płynne przewijanie,
  sortowanie po prędkości pobierania i licznik „połączonych / wysyła do nas”.

- Szybsze pobieranie: kolejka żądań u peera rośnie z jego prędkością (16–256 bloków), a jedna
  sesja pobiera do 4 części naraz, więc nie czeka na koniec bieżącej. Do 80 połączeń wychodzących
  i 50 przychodzących.
- Wysyłanie tylko do 4 najlepszych peerów plus jednego „na próbę” (choker) zamiast do wszystkich
  chętnych; dane do wysłania czytane z dysku w tle, więc wysyłanie nie wstrzymuje pobierania.
- Końcówka pobierania: gdy inny peer skończy tę samą część, żądania są anulowane (CANCEL).
- Prędkość pobierania liczona z każdego odebranego bloku, a nie dopiero po całej sprawdzonej
  części (koniec z „0 B/s” i szpilkami na wykresie przy dużych częściach).

- Nowy wygląd GUI, dalej minimalistyczny: ciemny motyw z jednym kolorem akcentu, czcionki Inter
  i JetBrains Mono wbudowane w program, cienkie paski postępu i etykiety stanu.
- Lista torrentów z filtrem (Wszystkie / Aktywne / Gotowe); szczegóły (mapa części, wykres
  prędkości, peery) rozwijają się po kliknięciu nazwy.
- Ustawienia (folder, limity, „Naraz”, szyfrowanie, odświeżanie, skojarzenia plików) przeniesione
  do panelu pod zębatką; na dole pasek stanu z łączną prędkością.
- Komunikaty o błędach i informacje można zamknąć.

### Naprawione

- „Stałe odświeżanie” przestawało działać po niektórych akcjach w GUI (okno znów rysowało się
  nieregularnie i trzeba było wyłączyć i włączyć opcję). Klatki co 1/60 s wyzwala teraz osobny
  wątek, a nie prośba z wnętrza poprzedniej klatki.


## [0.3.0] - 2026-12-17

### Dodane

- Linki magnet (Ctrl+V lub przycisk „Magnet…”), pobieranie metadanych od peerów (BEP 9).
- DHT (BEP 5, tryb tylko-klient) i PEX (BEP 11) jako dodatkowe źródła peerów; torrenty bez
  trackerów działają. Torrenty prywatne (BEP 27) używają wyłącznie trackerów.
- Szyfrowanie połączeń MSE/PE z powrotem do zwykłego połączenia.
- UPnP IGD i NAT-PMP: automatyczne otwieranie portu na routerze.
- Wybór plików do pobrania w torrentach wieloplikowych.
- Kolejka pobierań (ustawienie „Naraz”), panel „Szczegóły” z mapą części i listą peerów.
- Limit prędkości pobierania; ustawienia zapamiętywane w `settings.txt`.
- Sprawdzanie wolnego miejsca przed startem i czytelny komunikat przy pełnym dysku.
- Windows: jedna kopia programu, skojarzenie `.torrent` i `magnet:`, mignięcie paska zadań
  po zakończeniu pobierania.
- Test end-to-end: lokalny tracker, seeder i leecher (także szyfrowanie i metadane).

### Zmienione

- Wybór części: najpierw najrzadsze wśród peerów (rarest-first).
- Zapis na dysk w osobnym wątku, żeby wolny dysk nie hamował sieci.

### Naprawione

- Przepełnienie `begin + len` przy złośliwym żądaniu od peera.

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

[0.3.0]: https://github.com/marvin098/mini-torrent/compare/0.2.0...0.3.0
[0.2.0]: https://github.com/marvin098/mini-torrent/compare/29aea94...0.2.0
