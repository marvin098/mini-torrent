//! Dostęp do danych torrenta na dysku: zapis/odczyt pozycyjny (bezpieczny z wielu wątków naraz),
//! pliki rzadkie (sparse) na Windowsie, plik wznawiania (.resume).

use crate::torrent::Torrent;
use anyhow::{bail, Context, Result};
use std::fs::{self, File};
use std::path::{Path, PathBuf};

pub struct Storage {
    files: Vec<(Option<File>, u64, u64)>, // (plik, offset globalny, długość); None = wypełniacz BEP 47
    pub piece_length: u64,
    pub total_length: u64,
}

impl Storage {
    /// Otwiera/tworzy pliki. Zwraca też, czy jakieś dane już były na dysku (wtedy warto wznowić).
    /// `open_files[i] == false` = plik pominięty (nie tworzymy go, odczyt daje zera).
    pub fn open(out_dir: &Path, t: &Torrent, open_files: &[bool]) -> Result<(Self, bool)> {
        let mut files = Vec::new();
        let mut offset = 0;
        let mut existed = false;
        for (i, f) in t.files.iter().enumerate() {
            if f.pad || !open_files.get(i).copied().unwrap_or(true) {
                files.push((None, offset, f.length));
                offset += f.length;
                continue;
            }
            let path = out_dir.join(&f.path);
            if let Some(parent) = path.parent() {
                fs::create_dir_all(parent)?;
            }
            let old_len = fs::metadata(&path).map(|m| m.len()).unwrap_or(0);
            existed |= old_len > 0;
            let file = File::options()
                .create(true)
                .read(true)
                .write(true)
                .truncate(false)
                .open(&path)
                .with_context(|| format!("nie mogę otworzyć {}", path.display()))?;
            if old_len == 0 {
                platform::make_sparse(&file);
            }
            if old_len != f.length {
                file.set_len(f.length)?;
            }
            files.push((Some(file), offset, f.length));
            offset += f.length;
        }
        Ok((
            Storage {
                files,
                piece_length: t.piece_length,
                total_length: offset,
            },
            existed,
        ))
    }

    pub fn write_piece(&self, index: usize, data: &[u8]) -> Result<()> {
        let mut pos = index as u64 * self.piece_length;
        let mut rest = data;
        for (file, start, len) in &self.files {
            if rest.is_empty() {
                break;
            }
            let end = start + len;
            if pos >= end {
                continue;
            }
            let n = rest.len().min((end - pos) as usize);
            if let Some(f) = file {
                platform::write_all_at(f, &rest[..n], pos - start).map_err(disk_error)?;
            }
            rest = &rest[n..];
            pos += n as u64;
        }
        Ok(())
    }

    /// Czyta `buf.len()` bajtów od globalnego offsetu (np. blok dla innego peera).
    pub fn read_at(&self, mut pos: u64, buf: &mut [u8]) -> Result<()> {
        if pos + buf.len() as u64 > self.total_length {
            bail!("odczyt poza końcem danych");
        }
        let mut rest = buf;
        for (file, start, len) in &self.files {
            if rest.is_empty() {
                break;
            }
            let end = start + len;
            if pos >= end {
                continue;
            }
            let n = rest.len().min((end - pos) as usize);
            let (now, later) = rest.split_at_mut(n);
            match file {
                Some(f) => platform::read_exact_at(f, now, pos - start)?,
                None => now.fill(0),
            }
            rest = later;
            pos += n as u64;
        }
        Ok(())
    }

    /// Wymusza zapis danych z cache systemu na dysk.
    pub fn sync(&self) -> Result<()> {
        for f in self.files.iter().filter_map(|(f, ..)| f.as_ref()) {
            f.sync_data()?;
        }
        Ok(())
    }
}

/// Zamienia błąd zapisu na czytelny komunikat, gdy skończyło się miejsce na dysku.
fn disk_error(e: std::io::Error) -> anyhow::Error {
    // 112 = ERROR_DISK_FULL, 39 = ERROR_HANDLE_DISK_FULL (Windows), 28 = ENOSPC (Unix)
    let full = e.kind() == std::io::ErrorKind::StorageFull
        || matches!(e.raw_os_error(), Some(112 | 39) if cfg!(windows))
        || matches!(e.raw_os_error(), Some(28) if cfg!(unix));
    if full {
        anyhow::anyhow!("dysk jest pełny — zwolnij miejsce i kliknij „Wznów”")
    } else {
        anyhow::Error::new(e).context("błąd zapisu na dysk")
    }
}

/// Wolne miejsce (w bajtach) na dysku, na którym leży `path`. `None` = nie wiadomo.
pub fn free_space(path: &Path) -> Option<u64> {
    platform::free_space(path)
}

// ---------- plik wznawiania ----------
// Format: "MTR1" | info_hash[20] | len(out_dir) u32 | out_dir | num_pieces u32 | bitfield

pub fn resume_path(info_hash: &[u8; 20]) -> PathBuf {
    let hex: String = info_hash.iter().map(|b| format!("{b:02x}")).collect();
    dirs::data_local_dir()
        .unwrap_or_else(std::env::temp_dir)
        .join("mini-torrent")
        .join("resume")
        .join(format!("{hex}.resume"))
}

pub fn save_resume(info_hash: &[u8; 20], out_dir: &Path, have: &[bool]) -> Result<()> {
    let path = resume_path(info_hash);
    fs::create_dir_all(path.parent().unwrap())?;
    let dir = out_dir.to_string_lossy();
    let mut buf = Vec::with_capacity(32 + dir.len() + have.len() / 8);
    buf.extend_from_slice(b"MTR1");
    buf.extend_from_slice(info_hash);
    buf.extend((dir.len() as u32).to_be_bytes());
    buf.extend_from_slice(dir.as_bytes());
    buf.extend((have.len() as u32).to_be_bytes());
    buf.extend(bitfield(have));
    // Zapis atomowy: najpierw plik tymczasowy, potem zamiana nazwy.
    let tmp = path.with_extension("tmp");
    fs::write(&tmp, &buf)?;
    fs::rename(&tmp, &path)?;
    Ok(())
}

pub fn load_resume(info_hash: &[u8; 20], out_dir: &Path, num_pieces: usize) -> Option<Vec<bool>> {
    let data = fs::read(resume_path(info_hash)).ok()?;
    let mut p = 0;
    let mut take = |n: usize| -> Option<&[u8]> {
        let s = data.get(p..p + n)?;
        p += n;
        Some(s)
    };
    if take(4)? != b"MTR1" || take(20)? != info_hash {
        return None;
    }
    let dlen = u32::from_be_bytes(take(4)?.try_into().ok()?) as usize;
    if take(dlen)? != out_dir.to_string_lossy().as_bytes() {
        return None; // dane są w innym folderze
    }
    if u32::from_be_bytes(take(4)?.try_into().ok()?) as usize != num_pieces {
        return None;
    }
    let bits = take(num_pieces.div_ceil(8))?;
    Some(
        (0..num_pieces)
            .map(|i| bits[i / 8] & (0x80 >> (i % 8)) != 0)
            .collect(),
    )
}

pub fn delete_resume(info_hash: &[u8; 20]) {
    let _ = fs::remove_file(resume_path(info_hash));
}

pub fn bitfield(have: &[bool]) -> Vec<u8> {
    let mut out = vec![0u8; have.len().div_ceil(8)];
    for (i, _) in have.iter().enumerate().filter(|(_, &h)| h) {
        out[i / 8] |= 0x80 >> (i % 8);
    }
    out
}

// ---------- kod zależny od systemu ----------

#[cfg(unix)]
mod platform {
    use std::fs::File;
    use std::io;
    use std::os::unix::fs::FileExt;

    pub fn write_all_at(f: &File, buf: &[u8], off: u64) -> io::Result<()> {
        f.write_all_at(buf, off)
    }
    pub fn read_exact_at(f: &File, buf: &mut [u8], off: u64) -> io::Result<()> {
        f.read_exact_at(buf, off)
    }
    pub fn make_sparse(_f: &File) {} // na Linuksie/macOS pliki są rzadkie domyślnie
    pub fn free_space(_path: &std::path::Path) -> Option<u64> {
        None // poza Windowsem nie sprawdzamy (brak oficjalnego wsparcia)
    }
}

#[cfg(windows)]
mod platform {
    use std::fs::File;
    use std::io;
    use std::os::windows::fs::FileExt;

    pub fn write_all_at(f: &File, mut buf: &[u8], mut off: u64) -> io::Result<()> {
        while !buf.is_empty() {
            let n = f.seek_write(buf, off)?;
            if n == 0 {
                return Err(io::ErrorKind::WriteZero.into());
            }
            buf = &buf[n..];
            off += n as u64;
        }
        Ok(())
    }

    pub fn read_exact_at(f: &File, mut buf: &mut [u8], mut off: u64) -> io::Result<()> {
        while !buf.is_empty() {
            let n = f.seek_read(buf, off)?;
            if n == 0 {
                return Err(io::ErrorKind::UnexpectedEof.into());
            }
            buf = &mut buf[n..];
            off += n as u64;
        }
        Ok(())
    }

    pub fn free_space(path: &std::path::Path) -> Option<u64> {
        use std::os::windows::ffi::OsStrExt;
        use windows_sys::Win32::Storage::FileSystem::GetDiskFreeSpaceExW;
        let wide: Vec<u16> = path.as_os_str().encode_wide().chain(Some(0)).collect();
        let mut free = 0u64;
        let ok = unsafe {
            GetDiskFreeSpaceExW(
                wide.as_ptr(),
                &mut free,
                std::ptr::null_mut(),
                std::ptr::null_mut(),
            )
        };
        (ok != 0).then_some(free)
    }

    /// Plik rzadki: NTFS nie musi zerować wszystkiego przed miejscem zapisu,
    /// więc zapis części z końca 130-GB pliku nie blokuje programu na minuty.
    pub fn make_sparse(f: &File) {
        use std::os::windows::io::AsRawHandle;
        use windows_sys::Win32::System::{Ioctl::FSCTL_SET_SPARSE, IO::DeviceIoControl};
        let mut returned = 0u32;
        unsafe {
            DeviceIoControl(
                f.as_raw_handle() as _,
                FSCTL_SET_SPARSE,
                std::ptr::null(),
                0,
                std::ptr::null_mut(),
                0,
                &mut returned,
                std::ptr::null_mut(),
            );
        }
    }
}
