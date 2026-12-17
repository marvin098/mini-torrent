//! Komunikacja z trackerami: HTTP(S) oraz UDP (BEP 15).

use crate::bencode::{self, Value};
use anyhow::{bail, Context, Result};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::time::Duration;
use tokio::net::UdpSocket;
use tokio::time::timeout;

#[derive(Clone, Copy)]
pub enum Event {
    None,
    Started,
    Completed,
}

#[derive(Clone, Copy)]
pub struct Params {
    pub port: u16,
    pub downloaded: u64,
    pub uploaded: u64,
    pub left: u64,
    pub event: Event,
}

pub async fn announce(
    client: &reqwest::Client,
    url: &str,
    info_hash: &[u8; 20],
    peer_id: &[u8; 20],
    p: Params,
) -> Result<Vec<SocketAddr>> {
    if url.starts_with("http://") || url.starts_with("https://") {
        http_announce(client, url, info_hash, peer_id, p).await
    } else if url.starts_with("udp://") {
        udp_announce(url, info_hash, peer_id, p).await
    } else {
        bail!("nieobsługiwany typ trackera: {url}")
    }
}

async fn http_announce(
    client: &reqwest::Client,
    url: &str,
    info_hash: &[u8; 20],
    peer_id: &[u8; 20],
    p: Params,
) -> Result<Vec<SocketAddr>> {
    let sep = if url.contains('?') { '&' } else { '?' };
    let event = match p.event {
        Event::None => "",
        Event::Started => "&event=started",
        Event::Completed => "&event=completed",
    };
    let full = format!(
        "{url}{sep}info_hash={}&peer_id={}&port={}&uploaded={}&downloaded={}&left={}&compact=1&numwant=80{event}",
        percent_encode(info_hash),
        percent_encode(peer_id),
        p.port,
        p.uploaded,
        p.downloaded,
        p.left
    );
    let body = client.get(full).send().await?.bytes().await?;
    let v = bencode::decode(&body).context("tracker zwrócił niepoprawny bencode")?;
    if let Some(reason) = v.get("failure reason").and_then(Value::as_str) {
        bail!("tracker odmówił: {reason}");
    }

    let mut peers = match v.get("peers") {
        Some(Value::Bytes(b)) => parse_compact_v4(b),
        Some(Value::List(list)) => list
            .iter()
            .filter_map(|p| {
                let ip: IpAddr = p.get("ip")?.as_str()?.parse().ok()?;
                let port = p.get("port")?.as_int()? as u16;
                Some(SocketAddr::new(ip, port))
            })
            .collect(),
        _ => Vec::new(),
    };
    if let Some(b) = v.get("peers6").and_then(Value::as_bytes) {
        peers.extend(parse_compact_v6(b));
    }
    Ok(peers)
}

async fn udp_announce(
    url: &str,
    info_hash: &[u8; 20],
    peer_id: &[u8; 20],
    p: Params,
) -> Result<Vec<SocketAddr>> {
    let (sock, conn_id) = udp_connect(url).await?;
    let addr = sock.peer_addr()?;

    // 2) announce
    let tid: u32 = rand::random();
    let mut req = Vec::with_capacity(98);
    req.extend(conn_id.to_be_bytes());
    req.extend(1u32.to_be_bytes()); // action = announce
    req.extend(tid.to_be_bytes());
    req.extend(info_hash);
    req.extend(peer_id);
    req.extend(p.downloaded.to_be_bytes());
    req.extend(p.left.to_be_bytes());
    req.extend(p.uploaded.to_be_bytes());
    let event: u32 = match p.event {
        Event::None => 0,
        Event::Completed => 1,
        Event::Started => 2,
    };
    req.extend(event.to_be_bytes());
    req.extend(0u32.to_be_bytes()); // ip (domyślny)
    req.extend(rand::random::<u32>().to_be_bytes()); // key
    req.extend((-1i32).to_be_bytes()); // num_want = domyślnie
    req.extend(p.port.to_be_bytes());
    let resp = udp_roundtrip(&sock, &req, tid).await?;
    if resp.len() < 20 {
        bail!("za krótka odpowiedź announce");
    }
    Ok(if addr.is_ipv4() {
        parse_compact_v4(&resp[20..])
    } else {
        parse_compact_v6(&resp[20..])
    })
}

async fn udp_roundtrip(sock: &UdpSocket, req: &[u8], tid: u32) -> Result<Vec<u8>> {
    let mut buf = vec![0u8; 8192];
    for attempt in 0..3 {
        sock.send(req).await?;
        let wait = Duration::from_secs(3 << attempt);
        if let Ok(Ok(n)) = timeout(wait, sock.recv(&mut buf)).await {
            if n < 8 || u32::from_be_bytes(buf[4..8].try_into()?) != tid {
                continue;
            }
            if u32::from_be_bytes(buf[0..4].try_into()?) == 3 {
                bail!(
                    "tracker UDP zwrócił błąd: {}",
                    String::from_utf8_lossy(&buf[8..n])
                );
            }
            return Ok(buf[..n].to_vec());
        }
    }
    bail!("tracker UDP nie odpowiada")
}

/// Stan roju według jednego trackera.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct Swarm {
    pub seeds: u32,
    pub leechers: u32,
    /// Ile razy torrent pobrano do końca (nie każdy tracker to podaje).
    pub completed: Option<u32>,
}

/// Pyta tracker o liczbę seedów i leechów (scrape) — bez dołączania do roju.
/// HTTP: adres „…/announce” zamieniamy na „…/scrape”; gdy się nie da albo tracker scrape
/// nie obsługuje, liczby bierzemy z odpowiedzi announce (numwant=0, bez zdarzenia).
pub async fn scrape(client: &reqwest::Client, url: &str, info_hash: &[u8; 20]) -> Result<Swarm> {
    if url.starts_with("http://") || url.starts_with("https://") {
        if let Some(s_url) = scrape_url(url) {
            if let Ok(s) = http_scrape(client, &s_url, info_hash).await {
                return Ok(s);
            }
        }
        http_announce_counts(client, url, info_hash).await
    } else if url.starts_with("udp://") {
        udp_scrape(url, info_hash).await
    } else {
        bail!("nieobsługiwany typ trackera")
    }
}

/// Konwencja z BEP 48: ostatni segment ścieżki „announce…” → „scrape…”.
pub(crate) fn scrape_url(url: &str) -> Option<String> {
    let (base, query) = match url.split_once('?') {
        Some((b, q)) => (b, Some(q)),
        None => (url, None),
    };
    let slash = base.rfind('/')?;
    let last = &base[slash + 1..];
    let rest = last.strip_prefix("announce")?;
    let mut out = format!("{}scrape{rest}", &base[..=slash]);
    if let Some(q) = query {
        out.push('?');
        out.push_str(q);
    }
    Some(out)
}

async fn http_scrape(client: &reqwest::Client, url: &str, info_hash: &[u8; 20]) -> Result<Swarm> {
    let sep = if url.contains('?') { '&' } else { '?' };
    let full = format!("{url}{sep}info_hash={}", percent_encode(info_hash));
    let body = client.get(full).send().await?.error_for_status()?.bytes().await?;
    let v = bencode::decode(&body).context("tracker zwrócił niepoprawny bencode")?;
    if let Some(reason) = v.get("failure reason").and_then(Value::as_str) {
        bail!("tracker odmówił: {reason}");
    }
    let Some(Value::Dict(files)) = v.get("files") else {
        bail!("brak „files” w odpowiedzi scrape");
    };
    let f = files
        .get(info_hash.as_slice())
        .context("tracker nie zna tego torrenta")?;
    let n = |k: &str| f.get(k).and_then(Value::as_int).map(|i| i.max(0) as u32);
    Ok(Swarm {
        seeds: n("complete").unwrap_or(0),
        leechers: n("incomplete").unwrap_or(0),
        completed: n("downloaded"),
    })
}

async fn http_announce_counts(client: &reqwest::Client, url: &str, info_hash: &[u8; 20]) -> Result<Swarm> {
    let sep = if url.contains('?') { '&' } else { '?' };
    let peer_id = crate::engine::make_peer_id();
    let full = format!(
        "{url}{sep}info_hash={}&peer_id={}&port=6881&uploaded=0&downloaded=0&left=1&compact=1&numwant=0",
        percent_encode(info_hash),
        percent_encode(&peer_id),
    );
    let body = client.get(full).send().await?.bytes().await?;
    let v = bencode::decode(&body).context("tracker zwrócił niepoprawny bencode")?;
    if let Some(reason) = v.get("failure reason").and_then(Value::as_str) {
        bail!("tracker odmówił: {reason}");
    }
    let n = |k: &str| v.get(k).and_then(Value::as_int).map(|i| i.max(0) as u32);
    match (n("complete"), n("incomplete")) {
        (None, None) => bail!("tracker nie podaje liczby seedów i leechów"),
        (s, l) => Ok(Swarm {
            seeds: s.unwrap_or(0),
            leechers: l.unwrap_or(0),
            completed: n("downloaded"),
        }),
    }
}

async fn udp_scrape(url: &str, info_hash: &[u8; 20]) -> Result<Swarm> {
    let (sock, conn_id) = udp_connect(url).await?;
    let tid: u32 = rand::random();
    let mut req = Vec::with_capacity(36);
    req.extend(conn_id.to_be_bytes());
    req.extend(2u32.to_be_bytes()); // action = scrape
    req.extend(tid.to_be_bytes());
    req.extend(info_hash);
    let resp = udp_roundtrip(&sock, &req, tid).await?;
    if resp.len() < 20 {
        bail!("za krótka odpowiedź scrape");
    }
    let n = |i: usize| u32::from_be_bytes(resp[i..i + 4].try_into().unwrap());
    Ok(Swarm {
        seeds: n(8),
        completed: Some(n(12)),
        leechers: n(16),
    })
}

/// Połączenie z trackerem UDP (BEP 15, krok „connect”): gniazdo i connection_id.
async fn udp_connect(url: &str) -> Result<(UdpSocket, u64)> {
    let u = url::Url::parse(url)?;
    let host = u.host_str().context("brak hosta")?;
    let tport = u.port().context("brak portu trackera UDP")?;
    let addr = tokio::net::lookup_host((host, tport))
        .await?
        .next()
        .context("nie można rozwiązać hosta")?;

    let sock = UdpSocket::bind(if addr.is_ipv4() { "0.0.0.0:0" } else { "[::]:0" }).await?;
    sock.connect(addr).await?;
    let tid: u32 = rand::random();
    let mut req = Vec::with_capacity(16);
    req.extend(0x41727101980u64.to_be_bytes()); // magiczny protocol_id
    req.extend(0u32.to_be_bytes()); // action = connect
    req.extend(tid.to_be_bytes());
    let resp = udp_roundtrip(&sock, &req, tid).await?;
    if resp.len() < 16 {
        bail!("za krótka odpowiedź connect");
    }
    Ok((sock, u64::from_be_bytes(resp[8..16].try_into()?)))
}

pub(crate) fn parse_compact_v4(b: &[u8]) -> Vec<SocketAddr> {
    b.as_chunks::<6>()
        .0
        .iter()
        .map(|c| {
            let ip = Ipv4Addr::new(c[0], c[1], c[2], c[3]);
            SocketAddr::new(ip.into(), u16::from_be_bytes([c[4], c[5]]))
        })
        .filter(|a| a.port() != 0)
        .collect()
}

pub(crate) fn parse_compact_v6(b: &[u8]) -> Vec<SocketAddr> {
    b.as_chunks::<18>()
        .0
        .iter()
        .map(|c| {
            let ip: [u8; 16] = c[..16].try_into().unwrap();
            SocketAddr::new(Ipv6Addr::from(ip).into(), u16::from_be_bytes([c[16], c[17]]))
        })
        .filter(|a| a.port() != 0)
        .collect()
}

fn percent_encode(bytes: &[u8]) -> String {
    let mut s = String::with_capacity(bytes.len() * 3);
    for &b in bytes {
        if b.is_ascii_alphanumeric() || b"-_.~".contains(&b) {
            s.push(b as char);
        } else {
            s.push_str(&format!("%{b:02X}"));
        }
    }
    s
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scrape_urls() {
        assert_eq!(
            scrape_url("http://t.example/announce").as_deref(),
            Some("http://t.example/scrape")
        );
        assert_eq!(
            scrape_url("http://t.example/x/announce.php?passkey=1").as_deref(),
            Some("http://t.example/x/scrape.php?passkey=1")
        );
        assert_eq!(scrape_url("http://t.example/a"), None);
    }

    #[tokio::test]
    async fn http_scrape_reads_counts() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = l.local_addr().unwrap();
        let hash = [0xabu8; 20];
        tokio::spawn(async move {
            let (mut s, _) = l.accept().await.unwrap();
            let mut buf = vec![0u8; 4096];
            let n = s.read(&mut buf).await.unwrap();
            let req = String::from_utf8_lossy(&buf[..n]);
            assert!(req.starts_with("GET /scrape?info_hash=%AB%AB"), "{req}");
            let files = Value::Dict(
                [(
                    hash.to_vec(),
                    Value::dict([
                        ("complete", Value::Int(40)),
                        ("incomplete", Value::Int(3)),
                        ("downloaded", Value::Int(900)),
                    ]),
                )]
                .into(),
            );
            let body = Value::dict([("files", files)]).encode();
            let head = format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                body.len()
            );
            s.write_all(head.as_bytes()).await.unwrap();
            s.write_all(&body).await.unwrap();
        });
        let client = reqwest::Client::new();
        let s = scrape(&client, &format!("http://{addr}/announce"), &hash)
            .await
            .unwrap();
        assert_eq!(
            s,
            Swarm {
                seeds: 40,
                leechers: 3,
                completed: Some(900)
            }
        );
    }

    #[tokio::test]
    async fn udp_scrape_reads_counts() {
        let srv = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let addr = srv.local_addr().unwrap();
        tokio::spawn(async move {
            let mut buf = [0u8; 1500];
            loop {
                let (n, from) = srv.recv_from(&mut buf).await.unwrap();
                let action = u32::from_be_bytes(buf[8..12].try_into().unwrap());
                let tid = &buf[12..16];
                let mut r = Vec::new();
                r.extend(action.to_be_bytes());
                r.extend(tid);
                if action == 0 {
                    r.extend(77u64.to_be_bytes());
                } else {
                    assert_eq!(action, 2);
                    assert_eq!(n, 36);
                    for v in [12u32, 345, 6] {
                        r.extend(v.to_be_bytes());
                    }
                }
                srv.send_to(&r, from).await.unwrap();
            }
        });
        let s = udp_scrape(&format!("udp://{addr}"), &[1; 20]).await.unwrap();
        assert_eq!(
            s,
            Swarm {
                seeds: 12,
                leechers: 6,
                completed: Some(345)
            }
        );
    }
}
