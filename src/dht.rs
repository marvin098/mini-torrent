//! Wyszukiwanie peerów w sieci DHT (BEP 5) — tylko jako klient (tryb read-only, BEP 43):
//! pytamy węzły o peery dla info_hash, nie przechowujemy niczego dla innych.

use crate::bencode::{self, Value};
use anyhow::Result;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4};
use std::time::Duration;
use tokio::net::UdpSocket;
use tokio::sync::mpsc;
use tokio::time::Instant;

const BOOTSTRAP: [&str; 4] = [
    "router.bittorrent.com:6881",
    "dht.transmissionbt.com:6881",
    "router.utorrent.com:6881",
    "dht.libtorrent.org:25401",
];
/// Ile zapytań naraz (alfa z Kademlii) i ile najbliższych węzłów śledzimy.
const ALPHA: usize = 8;
const K: usize = 16;
const LOOKUP_TIME: Duration = Duration::from_secs(25);

type NodeId = [u8; 20];

fn distance(a: &NodeId, b: &NodeId) -> NodeId {
    std::array::from_fn(|i| a[i] ^ b[i])
}

/// Jedno wyszukiwanie: wysyła znalezionych peerów do `out` partiami, kończy się po
/// kilkunastu sekundach albo gdy najbliższe węzły nie mają już nic nowego.
pub async fn lookup(info_hash: [u8; 20], out: mpsc::UnboundedSender<Vec<SocketAddr>>) -> Result<usize> {
    let mut start = Vec::new();
    for host in BOOTSTRAP {
        if let Ok(Ok(addrs)) =
            tokio::time::timeout(Duration::from_secs(3), tokio::net::lookup_host(host)).await
        {
            start.extend(addrs.filter(SocketAddr::is_ipv4));
        }
    }
    lookup_from(info_hash, start, out).await
}

async fn lookup_from(
    info_hash: [u8; 20],
    bootstrap: Vec<SocketAddr>,
    out: mpsc::UnboundedSender<Vec<SocketAddr>>,
) -> Result<usize> {
    let sock = UdpSocket::bind("0.0.0.0:0").await?;
    let my_id: NodeId = rand::random();

    // Kandydaci posortowani po odległości od info_hash. Węzły startowe nie mają znanego id,
    // więc dostają sztuczną, największą odległość.
    let mut candidates: BTreeMap<(NodeId, SocketAddr), ()> = BTreeMap::new();
    for a in bootstrap {
        candidates.insert(([0xff; 20], a), ());
    }
    let mut queried: HashSet<SocketAddr> = HashSet::new();
    let mut pending: HashMap<[u8; 2], (SocketAddr, Instant)> = HashMap::new();
    let mut seen_peers: HashSet<SocketAddr> = HashSet::new();
    let mut next_tid: u16 = 0;
    let deadline = Instant::now() + LOOKUP_TIME;
    let mut buf = vec![0u8; 2048];

    while Instant::now() < deadline {
        // Wyślij zapytania do najbliższych, jeszcze nie pytanych węzłów.
        pending.retain(|_, (_, at)| at.elapsed() < Duration::from_secs(2));
        let to_ask: Vec<SocketAddr> = candidates
            .keys()
            .take(K)
            .map(|(_, a)| *a)
            .filter(|a| !queried.contains(a))
            .take(ALPHA.saturating_sub(pending.len()))
            .collect();
        if to_ask.is_empty() && pending.is_empty() {
            break; // nic więcej do zrobienia
        }
        for addr in to_ask {
            queried.insert(addr);
            next_tid = next_tid.wrapping_add(1);
            let tid = next_tid.to_be_bytes();
            let q = Value::dict([
                ("t", Value::bytes(tid)),
                ("y", Value::bytes("q")),
                ("q", Value::bytes("get_peers")),
                ("ro", Value::Int(1)),
                (
                    "a",
                    Value::dict([
                        ("id", Value::bytes(my_id)),
                        ("info_hash", Value::bytes(info_hash)),
                    ]),
                ),
            ]);
            if sock.send_to(&q.encode(), addr).await.is_ok() {
                pending.insert(tid, (addr, Instant::now()));
            }
        }

        // Odbierz odpowiedzi (krótko, potem znowu wysyłamy).
        let Ok(Ok((n, from))) =
            tokio::time::timeout(Duration::from_millis(300), sock.recv_from(&mut buf)).await
        else {
            continue;
        };
        let Ok(msg) = bencode::decode(&buf[..n]) else {
            continue;
        };
        let Some(tid) = msg
            .get("t")
            .and_then(Value::as_bytes)
            .and_then(|t| <[u8; 2]>::try_from(t).ok())
        else {
            continue;
        };
        if pending.get(&tid).map(|p| p.0) != Some(from) {
            continue;
        }
        pending.remove(&tid);
        let Some(r) = msg.get("r") else { continue };

        // Węzeł odpowiedział: zapisz go z prawdziwym id, żeby sortowanie miało sens.
        if let Some(id) = r
            .get("id")
            .and_then(Value::as_bytes)
            .and_then(|b| NodeId::try_from(b).ok())
        {
            candidates.retain(|(_, a), _| *a != from);
            candidates.insert((distance(&id, &info_hash), from), ());
        }
        if let Some(nodes) = r.get("nodes").and_then(Value::as_bytes) {
            for c in nodes.as_chunks::<26>().0 {
                let id: NodeId = c[..20].try_into().unwrap();
                let ip = Ipv4Addr::new(c[20], c[21], c[22], c[23]);
                let port = u16::from_be_bytes([c[24], c[25]]);
                if port == 0 || ip.is_unspecified() || ip.is_private() || ip.is_loopback() {
                    continue;
                }
                let addr = SocketAddr::V4(SocketAddrV4::new(ip, port));
                if !queried.contains(&addr) {
                    candidates.insert((distance(&id, &info_hash), addr), ());
                }
            }
            // Trzymamy tylko kilkadziesiąt najbliższych.
            while candidates.len() > 64 {
                candidates.pop_last();
            }
        }
        if let Some(values) = r.get("values").and_then(Value::as_list) {
            let fresh: Vec<SocketAddr> = values
                .iter()
                .filter_map(Value::as_bytes)
                .filter(|b| b.len() == 6)
                .map(|b| {
                    SocketAddr::V4(SocketAddrV4::new(
                        Ipv4Addr::new(b[0], b[1], b[2], b[3]),
                        u16::from_be_bytes([b[4], b[5]]),
                    ))
                })
                .filter(|a| a.port() != 0 && seen_peers.insert(*a))
                .collect();
            if !fresh.is_empty() && out.send(fresh).is_err() {
                break; // torrent zatrzymany
            }
        }
    }
    Ok(seen_peers.len())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn xor_distance() {
        let a = [0u8; 20];
        let mut b = [0u8; 20];
        b[19] = 5;
        assert_eq!(distance(&a, &b)[19], 5);
        assert_eq!(distance(&b, &b), [0; 20]);
    }

    /// Udawany węzeł DHT na 127.0.0.1 odpowiada listą peerów.
    #[tokio::test]
    async fn lookup_collects_peers() {
        let node = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let node_addr = node.local_addr().unwrap();
        tokio::spawn(async move {
            let mut buf = [0u8; 1500];
            while let Ok((n, from)) = node.recv_from(&mut buf).await {
                let q = bencode::decode(&buf[..n]).unwrap();
                assert_eq!(q.get("q").and_then(Value::as_str).as_deref(), Some("get_peers"));
                let r = Value::dict([
                    ("t", q.get("t").unwrap().clone()),
                    ("y", Value::bytes("r")),
                    (
                        "r",
                        Value::dict([
                            ("id", Value::bytes([7u8; 20])),
                            ("token", Value::bytes("tk")),
                            (
                                "values",
                                Value::List(vec![Value::bytes([1, 2, 3, 4, 0x1a, 0xe1])]),
                            ),
                        ]),
                    ),
                ]);
                node.send_to(&r.encode(), from).await.unwrap();
            }
        });
        let (tx, mut rx) = mpsc::unbounded_channel();
        let found = lookup_from([9; 20], vec![node_addr], tx).await.unwrap();
        assert_eq!(found, 1);
        assert_eq!(rx.recv().await.unwrap(), vec!["1.2.3.4:6881".parse().unwrap()]);
    }
}
