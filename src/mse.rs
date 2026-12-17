//! Szyfrowanie protokołu (Message Stream Encryption / Protocol Encryption, „MSE/PE”):
//! wymiana kluczy Diffiego-Hellmana i strumień RC4. Utrudnia operatorom rozpoznawanie
//! i spowalnianie ruchu BitTorrent. To zaciemnianie, nie prawdziwe bezpieczeństwo.

use anyhow::{bail, Context, Result};
use num_bigint::BigUint;
use rand::Rng;
use sha1::{Digest, Sha1};
use std::io;
use std::pin::Pin;
use std::task::{ready, Context as TaskCx, Poll};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf};
use tokio::net::TcpStream;

/// 768-bitowa liczba pierwsza z opisu MSE; generator G = 2.
const P_HEX: &[u8] = b"FFFFFFFFFFFFFFFFC90FDAA22168C234C4C6628B80DC1CD129024E088A67CC74020BBEA63B139B22514A08798E3404DDEF9519B3CD3A431B302B0A6DF25F14374FE1356D6D51C245E485B576625E7EC6F44C42E9A63A36210000000000090563";
const VC: [u8; 8] = [0; 8];
const CRYPTO_PLAIN: u32 = 1;
const CRYPTO_RC4: u32 = 2;
const MAX_PAD: usize = 512;

fn prime() -> BigUint {
    BigUint::parse_bytes(P_HEX, 16).unwrap()
}

fn to_96(n: &BigUint) -> [u8; 96] {
    let b = n.to_bytes_be();
    let mut out = [0u8; 96];
    out[96 - b.len()..].copy_from_slice(&b);
    out
}

fn hash(parts: &[&[u8]]) -> [u8; 20] {
    let mut h = Sha1::new();
    for p in parts {
        h.update(p);
    }
    h.finalize().into()
}

// ---------- RC4 ----------

#[derive(Clone)]
pub struct Rc4 {
    s: [u8; 256],
    i: u8,
    j: u8,
}

impl Rc4 {
    /// RC4 z odrzuconymi pierwszymi 1024 bajtami strumienia (tak wymaga MSE).
    fn new(key: &[u8]) -> Self {
        let mut s: [u8; 256] = std::array::from_fn(|i| i as u8);
        let mut j = 0u8;
        for i in 0..256 {
            j = j.wrapping_add(s[i]).wrapping_add(key[i % key.len()]);
            s.swap(i, j as usize);
        }
        let mut r = Rc4 { s, i: 0, j: 0 };
        r.apply(&mut [0u8; 1024]);
        r
    }

    fn apply(&mut self, data: &mut [u8]) {
        for b in data {
            self.i = self.i.wrapping_add(1);
            self.j = self.j.wrapping_add(self.s[self.i as usize]);
            self.s.swap(self.i as usize, self.j as usize);
            let k = self.s[(self.s[self.i as usize].wrapping_add(self.s[self.j as usize])) as usize];
            *b ^= k;
        }
    }
}

// ---------- strumień ----------

/// Połączenie z peerem: zwykłe albo szyfrowane RC4. `prefix` to bajty już odebrane
/// (i odszyfrowane) podczas negocjacji, które trzeba oddać jako pierwsze.
pub struct PeerStream {
    inner: TcpStream,
    dec: Option<Rc4>,
    enc: Option<Rc4>,
    prefix: Vec<u8>,
    pending: Vec<u8>, // zaszyfrowane bajty czekające na wysłanie
}

impl PeerStream {
    pub fn plain(inner: TcpStream) -> Self {
        PeerStream {
            inner,
            dec: None,
            enc: None,
            prefix: Vec::new(),
            pending: Vec::new(),
        }
    }

    pub fn is_encrypted(&self) -> bool {
        self.enc.is_some()
    }

    fn poll_drain(&mut self, cx: &mut TaskCx<'_>) -> Poll<io::Result<()>> {
        while !self.pending.is_empty() {
            let n = ready!(Pin::new(&mut self.inner).poll_write(cx, &self.pending))?;
            if n == 0 {
                return Poll::Ready(Err(io::ErrorKind::WriteZero.into()));
            }
            self.pending.drain(..n);
        }
        Poll::Ready(Ok(()))
    }
}

impl AsyncRead for PeerStream {
    fn poll_read(self: Pin<&mut Self>, cx: &mut TaskCx<'_>, buf: &mut ReadBuf<'_>) -> Poll<io::Result<()>> {
        let me = self.get_mut();
        if !me.prefix.is_empty() {
            let n = me.prefix.len().min(buf.remaining());
            buf.put_slice(&me.prefix[..n]);
            me.prefix.drain(..n);
            return Poll::Ready(Ok(()));
        }
        let before = buf.filled().len();
        ready!(Pin::new(&mut me.inner).poll_read(cx, buf))?;
        if let Some(dec) = &mut me.dec {
            dec.apply(&mut buf.filled_mut()[before..]);
        }
        Poll::Ready(Ok(()))
    }
}

impl AsyncWrite for PeerStream {
    fn poll_write(self: Pin<&mut Self>, cx: &mut TaskCx<'_>, data: &[u8]) -> Poll<io::Result<usize>> {
        let me = self.get_mut();
        if me.enc.is_none() {
            return Pin::new(&mut me.inner).poll_write(cx, data);
        }
        // Szyfr ma stan, więc bajtów raz zaszyfrowanych nie można „cofnąć”: trzymamy je
        // w `pending`, aż TCP je przyjmie.
        if me.pending.len() >= 64 * 1024 {
            ready!(me.poll_drain(cx))?;
        }
        let mut chunk = data.to_vec();
        me.enc.as_mut().unwrap().apply(&mut chunk);
        me.pending.extend(chunk);
        let _ = me.poll_drain(cx)?; // spróbuj wysłać od razu; reszta przy flush
        Poll::Ready(Ok(data.len()))
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut TaskCx<'_>) -> Poll<io::Result<()>> {
        let me = self.get_mut();
        ready!(me.poll_drain(cx))?;
        Pin::new(&mut me.inner).poll_flush(cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut TaskCx<'_>) -> Poll<io::Result<()>> {
        let me = self.get_mut();
        ready!(me.poll_drain(cx))?;
        Pin::new(&mut me.inner).poll_shutdown(cx)
    }
}

// ---------- negocjacja ----------

fn keypair() -> (BigUint, [u8; 96]) {
    let x = BigUint::from_bytes_be(&rand::thread_rng().gen::<[u8; 20]>());
    let y = BigUint::from(2u8).modpow(&x, &prime());
    (x, to_96(&y))
}

fn random_pad() -> Vec<u8> {
    let mut rng = rand::thread_rng();
    let n = rng.gen_range(0..=MAX_PAD);
    (0..n).map(|_| rng.gen()).collect()
}

/// Czyta bajty, aż w strumieniu pojawi się `pattern` (szukamy najwyżej `limit` bajtów).
async fn sync_on(s: &mut TcpStream, pattern: &[u8], limit: usize) -> Result<()> {
    let mut window: Vec<u8> = Vec::with_capacity(limit + pattern.len());
    let mut b = [0u8; 1];
    while window.len() < limit + pattern.len() {
        s.read_exact(&mut b).await?;
        window.push(b[0]);
        if window.ends_with(pattern) {
            return Ok(());
        }
    }
    bail!("nie udało się zsynchronizować szyfrowanego połączenia")
}

/// Strona wychodząca (A). `skey` = info_hash torrenta.
pub async fn initiate(mut s: TcpStream, skey: &[u8; 20]) -> Result<PeerStream> {
    let (xa, ya) = keypair();
    s.write_all(&[ya.as_slice(), &random_pad()].concat()).await?;
    let mut yb = [0u8; 96];
    s.read_exact(&mut yb).await?;
    let secret = to_96(&BigUint::from_bytes_be(&yb).modpow(&xa, &prime()));

    let mut enc = Rc4::new(&hash(&[b"keyA", &secret, skey]));
    let mut dec = Rc4::new(&hash(&[b"keyB", &secret, skey]));
    let req2 = hash(&[b"req2", skey]);
    let req3 = hash(&[b"req3", &secret]);
    let mut msg = hash(&[b"req1", &secret]).to_vec();
    msg.extend(req2.iter().zip(req3).map(|(a, b)| a ^ b));
    let mut plain = VC.to_vec();
    plain.extend((CRYPTO_RC4 | CRYPTO_PLAIN).to_be_bytes());
    plain.extend(0u16.to_be_bytes()); // len(PadC)
    plain.extend(0u16.to_be_bytes()); // len(IA): handshake BitTorrent wyślemy już w strumieniu
    enc.apply(&mut plain);
    msg.extend(plain);
    s.write_all(&msg).await?;

    // Odpowiedź B: PadB (dowolne bajty), potem zaszyfrowane VC.
    let mut vc_enc = VC;
    dec.clone().apply(&mut vc_enc);
    sync_on(&mut s, &vc_enc, MAX_PAD).await?;
    dec.apply(&mut [0u8; 8]); // VC już przeczytane — przesuń szyfr
    let mut head = [0u8; 6];
    s.read_exact(&mut head).await?;
    dec.apply(&mut head);
    let select = u32::from_be_bytes(head[..4].try_into().unwrap());
    let pad_d = u16::from_be_bytes([head[4], head[5]]) as usize;
    if pad_d > MAX_PAD {
        bail!("zły padding");
    }
    let mut pad = vec![0u8; pad_d];
    s.read_exact(&mut pad).await?;
    dec.apply(&mut pad);
    match select {
        CRYPTO_RC4 => Ok(PeerStream {
            inner: s,
            dec: Some(dec),
            enc: Some(enc),
            prefix: Vec::new(),
            pending: Vec::new(),
        }),
        CRYPTO_PLAIN => Ok(PeerStream::plain(s)),
        _ => bail!("peer wybrał nieznany szyfr"),
    }
}

/// Strona przychodząca (B). Rozpoznaje, czy peer zaczyna zwykłym handshake'iem,
/// czy szyfrowaniem; `skey` = info_hash naszego torrenta.
pub async fn accept(mut s: TcpStream, skey: &[u8; 20]) -> Result<PeerStream> {
    let mut first = [0u8; 20];
    s.read_exact(&mut first).await?;
    if first[0] == 19 && &first[1..20] == b"BitTorrent protocol" {
        let mut ps = PeerStream::plain(s);
        ps.prefix = first.to_vec();
        return Ok(ps);
    }
    let mut ya = [0u8; 96];
    ya[..20].copy_from_slice(&first);
    s.read_exact(&mut ya[20..]).await?;
    let (xb, yb) = keypair();
    s.write_all(&[yb.as_slice(), &random_pad()].concat()).await?;
    let secret = to_96(&BigUint::from_bytes_be(&ya).modpow(&xb, &prime()));

    sync_on(&mut s, &hash(&[b"req1", &secret]), MAX_PAD).await?;
    let mut x = [0u8; 20];
    s.read_exact(&mut x).await?;
    let req3 = hash(&[b"req3", &secret]);
    let req2: Vec<u8> = x.iter().zip(req3).map(|(a, b)| a ^ b).collect();
    if req2 != hash(&[b"req2", skey]) {
        bail!("peer chce innego torrenta");
    }
    let mut dec = Rc4::new(&hash(&[b"keyA", &secret, skey]));
    let mut enc = Rc4::new(&hash(&[b"keyB", &secret, skey]));
    let mut head = [0u8; 14];
    s.read_exact(&mut head).await?;
    dec.apply(&mut head);
    if head[..8] != VC {
        bail!("zły weryfikator szyfrowania");
    }
    let provide = u32::from_be_bytes(head[8..12].try_into().unwrap());
    let pad_c = u16::from_be_bytes([head[12], head[13]]) as usize;
    if pad_c > MAX_PAD {
        bail!("zły padding");
    }
    let mut rest = vec![0u8; pad_c + 2];
    s.read_exact(&mut rest).await?;
    dec.apply(&mut rest);
    let ia_len = u16::from_be_bytes([rest[pad_c], rest[pad_c + 1]]) as usize;
    let mut ia = vec![0u8; ia_len];
    s.read_exact(&mut ia).await.context("brak IA")?;
    dec.apply(&mut ia);

    let select = if provide & CRYPTO_RC4 != 0 {
        CRYPTO_RC4
    } else if provide & CRYPTO_PLAIN != 0 {
        CRYPTO_PLAIN
    } else {
        bail!("peer nie oferuje znanego szyfru");
    };
    let mut reply = VC.to_vec();
    reply.extend(select.to_be_bytes());
    reply.extend(0u16.to_be_bytes());
    enc.apply(&mut reply);
    s.write_all(&reply).await?;

    let mut ps = if select == CRYPTO_RC4 {
        PeerStream {
            inner: s,
            dec: Some(dec),
            enc: Some(enc),
            prefix: Vec::new(),
            pending: Vec::new(),
        }
    } else {
        PeerStream::plain(s)
    };
    ps.prefix = ia;
    Ok(ps)
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::net::TcpListener;

    #[test]
    fn rc4_known_vector() {
        // Wektor testowy RC4 (bez odrzucania): klucz "Key", tekst "Plaintext".
        let mut r = Rc4 {
            s: std::array::from_fn(|i| i as u8),
            i: 0,
            j: 0,
        };
        let key = b"Key";
        let mut j = 0u8;
        for i in 0..256 {
            j = j.wrapping_add(r.s[i]).wrapping_add(key[i % 3]);
            r.s.swap(i, j as usize);
        }
        let mut data = *b"Plaintext";
        r.apply(&mut data);
        assert_eq!(data, [0xBB, 0xF3, 0x16, 0xE8, 0xD9, 0x40, 0xAF, 0x0A, 0xD3]);
    }

    #[tokio::test]
    async fn encrypted_roundtrip() {
        let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = l.local_addr().unwrap();
        let skey = [42u8; 20];
        let server = tokio::spawn(async move {
            let (s, _) = l.accept().await.unwrap();
            let mut ps = accept(s, &skey).await.unwrap();
            assert!(ps.is_encrypted());
            let mut buf = vec![0u8; 100_000];
            ps.read_exact(&mut buf).await.unwrap();
            ps.write_all(&buf).await.unwrap();
            ps.flush().await.unwrap();
        });
        let s = TcpStream::connect(addr).await.unwrap();
        let mut ps = initiate(s, &skey).await.unwrap();
        let data: Vec<u8> = (0..100_000).map(|i| (i % 251) as u8).collect();
        ps.write_all(&data).await.unwrap();
        ps.flush().await.unwrap();
        let mut back = vec![0u8; data.len()];
        ps.read_exact(&mut back).await.unwrap();
        assert_eq!(back, data);
        server.await.unwrap();
    }

    #[tokio::test]
    async fn plaintext_is_still_accepted() {
        let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = l.local_addr().unwrap();
        tokio::spawn(async move {
            let mut s = TcpStream::connect(addr).await.unwrap();
            s.write_all(b"\x13BitTorrent protocol-rest").await.unwrap();
        });
        let (s, _) = l.accept().await.unwrap();
        let mut ps = accept(s, &[0; 20]).await.unwrap();
        assert!(!ps.is_encrypted());
        let mut buf = [0u8; 25];
        ps.read_exact(&mut buf).await.unwrap();
        assert_eq!(&buf, b"\x13BitTorrent protocol-rest");
    }
}
