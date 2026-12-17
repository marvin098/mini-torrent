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
    let u = url::Url::parse(url)?;
    let host = u.host_str().context("brak hosta")?;
    let tport = u.port().context("brak portu trackera UDP")?;
    let addr = tokio::net::lookup_host((host, tport))
        .await?
        .next()
        .context("nie można rozwiązać hosta")?;

    let sock = UdpSocket::bind(if addr.is_ipv4() { "0.0.0.0:0" } else { "[::]:0" }).await?;
    sock.connect(addr).await?;

    // 1) connect
    let tid: u32 = rand::random();
    let mut req = Vec::with_capacity(16);
    req.extend(0x41727101980u64.to_be_bytes()); // magiczny protocol_id
    req.extend(0u32.to_be_bytes()); // action = connect
    req.extend(tid.to_be_bytes());
    let resp = udp_roundtrip(&sock, &req, tid).await?;
    if resp.len() < 16 {
        bail!("za krótka odpowiedź connect");
    }
    let conn_id = u64::from_be_bytes(resp[8..16].try_into()?);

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
