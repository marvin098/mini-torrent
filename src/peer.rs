//! Protokół peer wire (BEP 3): handshake, wiadomości, pobieranie części.

use anyhow::{bail, Result};
use std::net::SocketAddr;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::time::timeout;

const BLOCK_SIZE: u32 = 16 * 1024;
const PIPELINE: usize = 10; // ile żądań bloków naraz "w locie"
const IO_TIMEOUT: Duration = Duration::from_secs(30);
const MAX_MSG: usize = 2 * 1024 * 1024;

const CHOKE: u8 = 0;
const UNCHOKE: u8 = 1;
const INTERESTED: u8 = 2;
const HAVE: u8 = 4;
const BITFIELD: u8 = 5;
const REQUEST: u8 = 6;
const PIECE: u8 = 7;

pub struct Peer {
    stream: TcpStream,
    /// Które części ma ten peer.
    pub has: Vec<bool>,
    choked: bool,
}

impl Peer {
    pub async fn connect(
        addr: SocketAddr,
        info_hash: &[u8; 20],
        peer_id: &[u8; 20],
        num_pieces: usize,
    ) -> Result<Peer> {
        let mut stream = timeout(Duration::from_secs(5), TcpStream::connect(addr)).await??;
        stream.set_nodelay(true)?;

        let mut hs = Vec::with_capacity(68);
        hs.push(19);
        hs.extend_from_slice(b"BitTorrent protocol");
        hs.extend_from_slice(&[0u8; 8]);
        hs.extend_from_slice(info_hash);
        hs.extend_from_slice(peer_id);
        stream.write_all(&hs).await?;

        let mut resp = [0u8; 68];
        timeout(Duration::from_secs(10), stream.read_exact(&mut resp)).await??;
        if resp[0] != 19 || &resp[1..20] != b"BitTorrent protocol" {
            bail!("peer nie mówi protokołem BitTorrent");
        }
        if resp[28..48] != info_hash[..] {
            bail!("peer ma inny torrent (info_hash się nie zgadza)");
        }

        let mut peer = Peer {
            stream,
            has: vec![false; num_pieces],
            choked: true,
        };
        peer.send(INTERESTED, &[]).await?;
        while peer.choked {
            if let Some((id, payload)) = peer.recv().await? {
                peer.handle_control(id, &payload);
            }
        }
        Ok(peer)
    }

    async fn send(&mut self, id: u8, payload: &[u8]) -> Result<()> {
        let mut buf = Vec::with_capacity(5 + payload.len());
        buf.extend(((payload.len() + 1) as u32).to_be_bytes());
        buf.push(id);
        buf.extend_from_slice(payload);
        self.stream.write_all(&buf).await?;
        Ok(())
    }

    /// Zwraca `None` dla keep-alive.
    async fn recv(&mut self) -> Result<Option<(u8, Vec<u8>)>> {
        let mut len_buf = [0u8; 4];
        timeout(IO_TIMEOUT, self.stream.read_exact(&mut len_buf)).await??;
        let len = u32::from_be_bytes(len_buf) as usize;
        if len == 0 {
            return Ok(None);
        }
        if len > MAX_MSG {
            bail!("za duża wiadomość od peera ({len} B)");
        }
        let mut buf = vec![0u8; len];
        timeout(IO_TIMEOUT, self.stream.read_exact(&mut buf)).await??;
        let id = buf[0];
        buf.remove(0);
        Ok(Some((id, buf)))
    }

    fn handle_control(&mut self, id: u8, payload: &[u8]) {
        match id {
            CHOKE => self.choked = true,
            UNCHOKE => self.choked = false,
            HAVE if payload.len() >= 4 => {
                let i = u32::from_be_bytes(payload[..4].try_into().unwrap()) as usize;
                if let Some(slot) = self.has.get_mut(i) {
                    *slot = true;
                }
            }
            BITFIELD => {
                for (i, slot) in self.has.iter_mut().enumerate() {
                    let byte = payload.get(i / 8).copied().unwrap_or(0);
                    *slot = byte & (0x80 >> (i % 8)) != 0;
                }
            }
            _ => {} // inne wiadomości (np. request od peera) ignorujemy — nie seedujemy
        }
    }

    /// Pobiera całą część, wysyłając wiele żądań bloków naraz (pipelining).
    pub async fn download_piece(&mut self, index: usize, len: u32) -> Result<Vec<u8>> {
        let mut buf = vec![0u8; len as usize];
        let (mut requested, mut received, mut in_flight) = (0u32, 0u32, 0usize);

        while received < len {
            while !self.choked && in_flight < PIPELINE && requested < len {
                let size = BLOCK_SIZE.min(len - requested);
                let mut p = Vec::with_capacity(12);
                p.extend((index as u32).to_be_bytes());
                p.extend(requested.to_be_bytes());
                p.extend(size.to_be_bytes());
                self.send(REQUEST, &p).await?;
                requested += size;
                in_flight += 1;
            }

            let Some((id, payload)) = self.recv().await? else {
                continue;
            };
            if id == PIECE {
                if payload.len() < 8 {
                    bail!("uszkodzona wiadomość piece");
                }
                let pi = u32::from_be_bytes(payload[0..4].try_into()?) as usize;
                let begin = u32::from_be_bytes(payload[4..8].try_into()?) as usize;
                let data = &payload[8..];
                if pi != index {
                    continue;
                }
                let end = begin + data.len();
                if end > buf.len() {
                    bail!("blok poza zakresem części");
                }
                buf[begin..end].copy_from_slice(data);
                received += data.len() as u32;
                in_flight = in_flight.saturating_sub(1);
            } else {
                self.handle_control(id, &payload);
                if self.choked {
                    bail!("peer nas zdławił (choke) w trakcie pobierania");
                }
            }
        }
        Ok(buf)
    }
}
