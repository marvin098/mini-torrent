//! Linki magnet: odczyt linku i pobranie sekcji „info” od peerów (BEP 9 ut_metadata),
//! z peerami znalezionymi przez trackery z linku i DHT. Wynik to zwykły plik .torrent.

use crate::bencode::{self, Value};
use crate::peer::{handshake_bytes, read_handshake, METADATA_BLOCK, UT_METADATA};
use crate::{dht, tracker};
use anyhow::{bail, Context, Result};
use sha1::{Digest, Sha1};
use std::collections::HashSet;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::mpsc;
use tokio::time::timeout;

const MAX_METADATA: usize = 16 * 1024 * 1024;
const PARALLEL: usize = 24;

#[derive(Clone, Debug)]
pub struct Magnet {
    pub info_hash: [u8; 20],
    pub name: Option<String>,
    pub trackers: Vec<String>,
    pub peers: Vec<SocketAddr>,
}

impl Magnet {
    pub fn parse(link: &str) -> Result<Magnet> {
        let u = url::Url::parse(link.trim()).context("to nie jest poprawny link")?;
        if u.scheme() != "magnet" {
            bail!("link nie zaczyna się od magnet:");
        }
        let (mut info_hash, mut name, mut trackers, mut peers) = (None, None, Vec::new(), Vec::new());
        for (k, v) in u.query_pairs() {
            match k.as_ref() {
                "xt" => {
                    if let Some(h) = v.strip_prefix("urn:btih:") {
                        info_hash = Some(parse_hash(h)?);
                    }
                }
                "dn" => name = Some(v.into_owned()),
                "tr" => trackers.push(v.into_owned()),
                "x.pe" => peers.extend(v.parse::<SocketAddr>().ok()),
                _ => {}
            }
        }
        Ok(Magnet {
            info_hash: info_hash
                .context("w linku brakuje xt=urn:btih:… (obsługiwane są tylko torrenty v1)")?,
            name,
            trackers,
            peers,
        })
    }

    pub fn display_name(&self) -> String {
        self.name
            .clone()
            .unwrap_or_else(|| self.info_hash.iter().map(|b| format!("{b:02x}")).collect())
    }
}

/// Skrót w postaci 40 znaków hex albo 32 znaków base32.
fn parse_hash(s: &str) -> Result<[u8; 20]> {
    let mut out = [0u8; 20];
    match s.len() {
        40 => {
            for (i, o) in out.iter_mut().enumerate() {
                *o = u8::from_str_radix(&s[i * 2..i * 2 + 2], 16).context("zły skrót hex")?;
            }
        }
        32 => {
            let mut bits: u64 = 0;
            let (mut nbits, mut pos) = (0, 0);
            for c in s.bytes() {
                let v = match c.to_ascii_uppercase() {
                    c @ b'A'..=b'Z' => c - b'A',
                    c @ b'2'..=b'7' => c - b'2' + 26,
                    _ => bail!("zły skrót base32"),
                };
                bits = (bits << 5) | v as u64;
                nbits += 5;
                if nbits >= 8 {
                    nbits -= 8;
                    out[pos] = (bits >> nbits) as u8;
                    pos += 1;
                }
            }
        }
        _ => bail!("skrót w linku ma złą długość"),
    }
    Ok(out)
}

/// Szuka peerów i pobiera od pierwszego, który ma metadane. Zwraca bajty pliku .torrent.
pub async fn fetch(m: Magnet, stop: Arc<AtomicBool>, status: Arc<Mutex<String>>) -> Result<Vec<u8>> {
    let set = |s: String| *status.lock().unwrap() = s;
    set("Szukanie peerów (trackery i DHT)…".into());
    let peer_id = crate::engine::make_peer_id();
    let (peers_tx, mut peers_rx) = mpsc::unbounded_channel::<Vec<SocketAddr>>();
    let _ = peers_tx.send(m.peers.clone());

    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(15))
        .build()?;
    for url in m.trackers.clone() {
        let (client, tx, hash) = (client.clone(), peers_tx.clone(), m.info_hash);
        tokio::spawn(async move {
            let params = tracker::Params {
                port: 6881,
                downloaded: 0,
                uploaded: 0,
                left: 1,
                event: tracker::Event::Started,
            };
            if let Ok(p) = tracker::announce(&client, &url, &hash, &peer_id, params).await {
                let _ = tx.send(p);
            }
        });
    }
    {
        let (tx, hash) = (peers_tx.clone(), m.info_hash);
        tokio::spawn(async move {
            loop {
                let _ = dht::lookup(hash, tx.clone()).await;
                tokio::time::sleep(Duration::from_secs(20)).await;
            }
        });
    }
    drop(peers_tx);

    let (done_tx, mut done_rx) = mpsc::unbounded_channel::<Result<Vec<u8>>>();
    let mut known: HashSet<SocketAddr> = HashSet::new();
    let mut queue: Vec<SocketAddr> = Vec::new();
    let mut running = 0usize;
    let mut tried = 0usize;
    let mut tick = tokio::time::interval(Duration::from_millis(300));
    loop {
        tokio::select! {
            Some(list) = peers_rx.recv() => {
                queue.extend(list.into_iter().filter(|a| known.insert(*a)));
            }
            Some(res) = done_rx.recv() => {
                running -= 1;
                if let Ok(info) = res {
                    return Ok(build_torrent(&m, &info));
                }
            }
            _ = tick.tick() => {
                if stop.load(Relaxed) {
                    bail!("anulowano");
                }
                while running < PARALLEL {
                    let Some(addr) = queue.pop() else { break };
                    running += 1;
                    tried += 1;
                    let (tx, hash) = (done_tx.clone(), m.info_hash);
                    tokio::spawn(async move {
                        let r = timeout(Duration::from_secs(30), from_peer(addr, hash, peer_id)).await;
                        let _ = tx.send(r.unwrap_or_else(|_| Err(anyhow::anyhow!("timeout"))));
                    });
                }
                set(format!(
                    "Pobieranie metadanych… znanych peerów: {}, sprawdzonych: {}",
                    known.len(),
                    tried - running
                ));
            }
        }
    }
}

/// Plik .torrent: trackery z linku + oryginalne bajty sekcji info (żeby info_hash się zgadzał).
fn build_torrent(m: &Magnet, info: &[u8]) -> Vec<u8> {
    let mut out = b"d".to_vec();
    if let Some(first) = m.trackers.first() {
        out.extend(Value::bytes("announce").encode());
        out.extend(Value::bytes(first).encode());
        out.extend(Value::bytes("announce-list").encode());
        let tiers = m
            .trackers
            .iter()
            .map(|t| Value::List(vec![Value::bytes(t)]))
            .collect();
        out.extend(Value::List(tiers).encode());
    }
    out.extend(Value::bytes("info").encode());
    out.extend_from_slice(info);
    out.push(b'e');
    out
}

async fn read_msg(s: &mut TcpStream) -> Result<(u8, Vec<u8>)> {
    loop {
        let mut len = [0u8; 4];
        s.read_exact(&mut len).await?;
        let len = u32::from_be_bytes(len) as usize;
        if len == 0 {
            continue;
        }
        if len > 2 * 1024 * 1024 {
            bail!("za duża wiadomość");
        }
        let mut buf = vec![0u8; len];
        s.read_exact(&mut buf).await?;
        let id = buf.remove(0);
        return Ok((id, buf));
    }
}

async fn send_ext(s: &mut TcpStream, ext_id: u8, v: &Value) -> Result<()> {
    let body = v.encode();
    let mut msg = ((body.len() + 2) as u32).to_be_bytes().to_vec();
    msg.extend([20, ext_id]);
    msg.extend(body);
    s.write_all(&msg).await?;
    Ok(())
}

/// Pobiera sekcję info od jednego peera i sprawdza jej skrót.
pub(crate) async fn from_peer(addr: SocketAddr, info_hash: [u8; 20], peer_id: [u8; 20]) -> Result<Vec<u8>> {
    let mut s = timeout(Duration::from_secs(5), TcpStream::connect(addr)).await??;
    s.write_all(&handshake_bytes(&info_hash, &peer_id)).await?;
    let (_, ext) = read_handshake(&mut s, &info_hash).await?;
    if !ext {
        bail!("peer nie obsługuje rozszerzeń");
    }
    let hs = Value::dict([(
        "m",
        Value::dict([("ut_metadata", Value::Int(UT_METADATA as i64))]),
    )]);
    send_ext(&mut s, 0, &hs).await?;

    let mut info: Vec<u8> = Vec::new();
    let mut got: Vec<bool> = Vec::new();
    loop {
        let (id, p) = read_msg(&mut s).await?;
        if id != 20 || p.is_empty() {
            continue;
        }
        if p[0] == 0 && info.is_empty() {
            let v = bencode::decode(&p[1..])?;
            let their = v
                .get("m")
                .and_then(|m| m.get("ut_metadata"))
                .and_then(Value::as_int)
                .filter(|&i| (1..=255).contains(&i))
                .context("peer nie wysyła metadanych")? as u8;
            let size = v
                .get("metadata_size")
                .and_then(Value::as_int)
                .context("brak metadata_size")? as usize;
            if size == 0 || size > MAX_METADATA {
                bail!("dziwny rozmiar metadanych");
            }
            info = vec![0; size];
            got = vec![false; size.div_ceil(METADATA_BLOCK)];
            for i in 0..got.len() {
                let req = Value::dict([("msg_type", Value::Int(0)), ("piece", Value::Int(i as i64))]);
                send_ext(&mut s, their, &req).await?;
            }
        } else if p[0] == UT_METADATA && !info.is_empty() {
            let (v, used) = bencode::decode_prefix(&p[1..])?;
            if v.get("msg_type").and_then(Value::as_int) != Some(1) {
                bail!("peer odmówił metadanych");
            }
            let piece = v.get("piece").and_then(Value::as_int).context("brak numeru")? as usize;
            let data = &p[1 + used..];
            let start = piece * METADATA_BLOCK;
            if piece >= got.len() || start + data.len() > info.len() {
                bail!("zły fragment metadanych");
            }
            info[start..start + data.len()].copy_from_slice(data);
            got[piece] = true;
            if got.iter().all(|&g| g) {
                if Sha1::digest(&info)[..] != info_hash {
                    bail!("metadane nie pasują do linku");
                }
                return Ok(info);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_magnet_links() {
        let m = Magnet::parse(
            "magnet:?xt=urn:btih:c12fe1c06bba254a9dc9f519b335aa7c1367a88a&dn=Ubuntu%20ISO\
             &tr=udp%3A%2F%2Ftracker.example.org%3A1337&tr=http%3A%2F%2Fa.b%2Fannounce",
        )
        .unwrap();
        assert_eq!(m.info_hash[0], 0xc1);
        assert_eq!(m.info_hash[19], 0x8a);
        assert_eq!(m.name.as_deref(), Some("Ubuntu ISO"));
        assert_eq!(
            m.trackers,
            ["udp://tracker.example.org:1337", "http://a.b/announce"]
        );
        // ten sam skrót w base32
        let b32 = Magnet::parse("magnet:?xt=urn:btih:YEX6DQDLXISUVHOJ6UM3GNNKPQJWPKEK").unwrap();
        assert_eq!(b32.info_hash, m.info_hash);
        assert!(Magnet::parse("http://example.com").is_err());
    }
}
