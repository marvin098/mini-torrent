//! Wczytywanie metadanych z pliku .torrent.

use crate::bencode::{self, Value};
use anyhow::{bail, Context, Result};
use sha1::{Digest, Sha1};
use std::path::PathBuf;

pub struct FileEntry {
    pub path: PathBuf,
    pub length: u64,
    /// Plik-wypełniacz (BEP 47) — liczy się do offsetów, ale nie zapisujemy go na dysk.
    pub pad: bool,
}

pub struct Torrent {
    pub name: String,
    pub trackers: Vec<String>,
    pub info_hash: [u8; 20],
    pub piece_length: u64,
    pub pieces: Vec<[u8; 20]>,
    pub files: Vec<FileEntry>,
    pub total_length: u64,
    /// Surowe bajty sekcji "info" (wysyłamy je innym przez ut_metadata, BEP 9).
    pub info_bytes: Vec<u8>,
    /// Torrent prywatny (BEP 27): tylko trackery, bez DHT i PEX.
    pub private: bool,
}

impl Torrent {
    pub fn from_bytes(data: &[u8]) -> Result<Self> {
        let root = bencode::decode(data).context("niepoprawny plik .torrent")?;
        let info_raw = bencode::raw_value_of(data, "info")?.context("brak sekcji 'info'")?;
        let info_hash: [u8; 20] = Sha1::digest(info_raw).into();
        let info = root.get("info").context("brak sekcji 'info'")?;

        let name = info.get("name").and_then(Value::as_str).context("brak 'name'")?;
        let piece_length = info
            .get("piece length")
            .and_then(Value::as_int)
            .context("brak 'piece length'")? as u64;
        let pieces_raw = info
            .get("pieces")
            .and_then(Value::as_bytes)
            .context("brak 'pieces'")?;
        if pieces_raw.len() % 20 != 0 {
            bail!("pole 'pieces' ma złą długość");
        }
        let pieces: Vec<[u8; 20]> = pieces_raw.as_chunks::<20>().0.to_vec();

        let root_dir = sanitize(&name);
        let files = if let Some(len) = info.get("length").and_then(Value::as_int) {
            // Torrent jednoplikowy
            vec![FileEntry {
                path: PathBuf::from(root_dir),
                length: len as u64,
                pad: false,
            }]
        } else {
            // Torrent wieloplikowy
            let list = info
                .get("files")
                .and_then(Value::as_list)
                .context("brak 'length' i 'files'")?;
            list.iter()
                .map(|f| {
                    let length = f
                        .get("length")
                        .and_then(Value::as_int)
                        .context("plik bez 'length'")? as u64;
                    let parts = f
                        .get("path")
                        .and_then(Value::as_list)
                        .context("plik bez 'path'")?;
                    let mut path = PathBuf::from(&root_dir);
                    for part in parts {
                        path.push(sanitize(&part.as_str().context("zła ścieżka")?));
                    }
                    let pad = f
                        .get("attr")
                        .and_then(Value::as_str)
                        .is_some_and(|a| a.contains('p'));
                    Ok(FileEntry { path, length, pad })
                })
                .collect::<Result<Vec<_>>>()?
        };
        let total_length: u64 = files.iter().map(|f| f.length).sum();

        let expected_pieces = total_length.div_ceil(piece_length) as usize;
        if expected_pieces != pieces.len() {
            bail!(
                "liczba części ({}) nie zgadza się z rozmiarem ({expected_pieces})",
                pieces.len()
            );
        }

        // announce-list (BEP 12) + announce, bez duplikatów
        let mut trackers = Vec::new();
        if let Some(tiers) = root.get("announce-list").and_then(Value::as_list) {
            for tier in tiers {
                for url in tier.as_list().unwrap_or_default() {
                    if let Some(u) = url.as_str() {
                        trackers.push(u);
                    }
                }
            }
        }
        if let Some(u) = root.get("announce").and_then(Value::as_str) {
            trackers.push(u);
        }
        let mut seen = std::collections::HashSet::new();
        trackers.retain(|t| seen.insert(t.clone()));

        let private = info.get("private").and_then(Value::as_int) == Some(1);
        Ok(Torrent {
            info_bytes: info_raw.to_vec(),
            private,
            name,
            trackers,
            info_hash,
            piece_length,
            pieces,
            files,
            total_length,
        })
    }

    /// Wylicza, które części są potrzebne dla wybranych plików (`wanted[i]` dla pliku `i`,
    /// brak wpisu = pobieraj) i które pliki trzeba mieć na dysku.
    pub fn select(&self, wanted: &[bool]) -> Selection {
        let n = self.pieces.len();
        let pl = self.piece_length;
        let want = |i: usize| wanted.get(i).copied().unwrap_or(true);
        let mut ranges = Vec::with_capacity(self.files.len()); // zakres części każdego pliku
        let mut off = 0u64;
        for f in &self.files {
            ranges.push((f.length > 0).then(|| (off / pl) as usize..=((off + f.length - 1) / pl) as usize));
            off += f.length;
        }
        let mut pieces = vec![false; n];
        for (i, f) in self.files.iter().enumerate() {
            if let (false, true, Some(r)) = (f.pad, want(i), ranges[i].clone()) {
                pieces[r].fill(true);
            }
        }
        // Plik otwieramy, gdy jest wybrany albo dzieli część z wybranym (granica plików).
        let open_files: Vec<bool> = self
            .files
            .iter()
            .enumerate()
            .map(|(i, f)| !f.pad && (want(i) || ranges[i].clone().is_some_and(|r| pieces[r].contains(&true))))
            .collect();
        let mut readable = vec![true; n];
        for (i, f) in self.files.iter().enumerate() {
            if let (false, false, Some(r)) = (f.pad, open_files[i], ranges[i].clone()) {
                readable[r].fill(false);
            }
        }
        Selection {
            pieces,
            open_files,
            readable,
        }
    }

    /// Rozmiar danej części (ostatnia zwykle jest krótsza).
    pub fn piece_len(&self, index: usize) -> u32 {
        let start = index as u64 * self.piece_length;
        (self.total_length - start).min(self.piece_length) as u32
    }
}

/// Wynik `Torrent::select`.
pub struct Selection {
    /// Części do pobrania.
    pub pieces: Vec<bool>,
    /// Pliki, które tworzymy na dysku.
    pub open_files: Vec<bool>,
    /// Części, które w całości leżą w otwartych plikach (tylko takie możemy wysyłać innym).
    pub readable: Vec<bool>,
}

/// Zabezpieczenie przed path traversal ("../../etc/passwd" w złośliwym torrencie).
fn sanitize(s: &str) -> String {
    let cleaned = s.replace(['/', '\\', ':'], "_");
    if cleaned.is_empty() || cleaned == "." || cleaned == ".." {
        "_".into()
    } else {
        cleaned
    }
}
