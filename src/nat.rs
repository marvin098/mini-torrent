//! Automatyczne otwieranie portu na routerze: UPnP IGD, a gdy go brak, NAT-PMP.
//! Wszystko „best effort” — bez przekierowania program dalej działa, tylko trudniej
//! się do nas połączyć z zewnątrz.

use anyhow::{bail, Context, Result};
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::time::Duration;
use tokio::net::UdpSocket;
use tokio::time::timeout;

/// Jak udało się otworzyć port.
#[derive(Clone, Debug)]
pub enum Mapping {
    Upnp { control_url: String, service: String },
    NatPmp,
}

impl Mapping {
    pub fn label(&self) -> &'static str {
        match self {
            Mapping::Upnp { .. } => "UPnP",
            Mapping::NatPmp => "NAT-PMP",
        }
    }
}

const LEASE_SECS: u32 = 3600;

/// Otwiera port TCP `port` na routerze. Wołaj co ~30 min, żeby odnowić dzierżawę.
pub async fn map_port(client: &reqwest::Client, port: u16) -> Result<Mapping> {
    match upnp_map(client, port).await {
        Ok(m) => Ok(m),
        Err(upnp_err) => natpmp_map(port, LEASE_SECS)
            .await
            .map_err(|e| anyhow::anyhow!("UPnP: {upnp_err:#}; NAT-PMP: {e:#}")),
    }
}

/// Zamyka przekierowanie (przy zatrzymaniu torrenta).
pub async fn unmap_port(client: &reqwest::Client, m: &Mapping, port: u16) {
    let _ = timeout(Duration::from_secs(3), async {
        match m {
            Mapping::Upnp { control_url, service } => {
                let body = format!(
                    "<NewRemoteHost></NewRemoteHost><NewExternalPort>{port}</NewExternalPort>\
                     <NewProtocol>TCP</NewProtocol>"
                );
                let _ = soap(client, control_url, service, "DeletePortMapping", &body).await;
            }
            Mapping::NatPmp => {
                let _ = natpmp_map(port, 0).await; // dzierżawa 0 = usuń
            }
        }
    })
    .await;
}

// ---------- UPnP ----------

async fn upnp_map(client: &reqwest::Client, port: u16) -> Result<Mapping> {
    let (location, router) = ssdp_discover().await?;
    let xml = client.get(&location).send().await?.text().await?;
    let (service, control) = find_service(&xml).context("router nie ma usługi WANIPConnection")?;
    let control_url = absolute_url(&location, &control)?;
    let local = local_ip_towards(router).await?;
    let body = format!(
        "<NewRemoteHost></NewRemoteHost><NewExternalPort>{port}</NewExternalPort>\
         <NewProtocol>TCP</NewProtocol><NewInternalPort>{port}</NewInternalPort>\
         <NewInternalClient>{local}</NewInternalClient><NewEnabled>1</NewEnabled>\
         <NewPortMappingDescription>mini-torrent</NewPortMappingDescription>\
         <NewLeaseDuration>{LEASE_SECS}</NewLeaseDuration>"
    );
    soap(client, &control_url, &service, "AddPortMapping", &body).await?;
    Ok(Mapping::Upnp { control_url, service })
}

/// Szuka routera przez SSDP. Zwraca adres opisu urządzenia (LOCATION) i IP routera.
async fn ssdp_discover() -> Result<(String, IpAddr)> {
    let sock = UdpSocket::bind("0.0.0.0:0").await?;
    let msg = "M-SEARCH * HTTP/1.1\r\nHOST: 239.255.255.250:1900\r\nMAN: \"ssdp:discover\"\r\n\
               MX: 2\r\nST: urn:schemas-upnp-org:device:InternetGatewayDevice:1\r\n\r\n";
    sock.send_to(msg.as_bytes(), "239.255.255.250:1900").await?;
    let mut buf = [0u8; 2048];
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    loop {
        let (n, from) = tokio::time::timeout_at(deadline, sock.recv_from(&mut buf))
            .await
            .context("brak odpowiedzi UPnP od routera")??;
        let text = String::from_utf8_lossy(&buf[..n]);
        if let Some(loc) = header(&text, "location") {
            return Ok((loc.to_string(), from.ip()));
        }
    }
}

fn header<'a>(response: &'a str, name: &str) -> Option<&'a str> {
    response.lines().find_map(|l| {
        let (k, v) = l.split_once(':')?;
        k.trim().eq_ignore_ascii_case(name).then(|| v.trim())
    })
}

/// Z opisu XML routera wyciąga typ usługi WAN*Connection i jej controlURL.
fn find_service(xml: &str) -> Option<(String, String)> {
    for chunk in xml.split("<service>").skip(1) {
        let chunk = chunk.split("</service>").next()?;
        let st = tag(chunk, "serviceType")?;
        if st.contains("WANIPConnection") || st.contains("WANPPPConnection") {
            return Some((st.to_string(), tag(chunk, "controlURL")?.to_string()));
        }
    }
    None
}

fn tag<'a>(s: &'a str, name: &str) -> Option<&'a str> {
    let start = s.find(&format!("<{name}>"))? + name.len() + 2;
    let end = s[start..].find(&format!("</{name}>"))? + start;
    Some(s[start..end].trim())
}

fn absolute_url(base: &str, path: &str) -> Result<String> {
    Ok(url::Url::parse(base)?.join(path)?.to_string())
}

/// Lokalny adres IP, z którego wychodzimy w stronę routera.
async fn local_ip_towards(router: IpAddr) -> Result<IpAddr> {
    let s = UdpSocket::bind("0.0.0.0:0").await?;
    s.connect(SocketAddr::new(router, 1900)).await?;
    Ok(s.local_addr()?.ip())
}

async fn soap(client: &reqwest::Client, url: &str, service: &str, action: &str, args: &str) -> Result<()> {
    let body = format!(
        "<?xml version=\"1.0\"?>\
         <s:Envelope xmlns:s=\"http://schemas.xmlsoap.org/soap/envelope/\" \
         s:encodingStyle=\"http://schemas.xmlsoap.org/soap/encoding/\"><s:Body>\
         <u:{action} xmlns:u=\"{service}\">{args}</u:{action}></s:Body></s:Envelope>"
    );
    let resp = client
        .post(url)
        .header("Content-Type", "text/xml; charset=\"utf-8\"")
        .header("SOAPAction", format!("\"{service}#{action}\""))
        .body(body)
        .send()
        .await?;
    if !resp.status().is_success() {
        let status = resp.status();
        let text = resp.text().await.unwrap_or_default();
        bail!(
            "router odrzucił {action} ({status}): {}",
            tag(&text, "errorDescription").unwrap_or("")
        );
    }
    Ok(())
}

// ---------- NAT-PMP (RFC 6886) ----------

async fn natpmp_map(port: u16, lifetime: u32) -> Result<Mapping> {
    // Bramę zgadujemy jako x.y.z.1 w sieci lokalnej — tak jest w prawie każdym domu.
    let local = local_ip_towards(IpAddr::V4(Ipv4Addr::new(8, 8, 8, 8))).await?;
    let IpAddr::V4(v4) = local else { bail!("brak IPv4") };
    let o = v4.octets();
    let gateway = Ipv4Addr::new(o[0], o[1], o[2], 1);
    let sock = UdpSocket::bind("0.0.0.0:0").await?;
    sock.connect((gateway, 5351)).await?;
    let mut req = vec![0u8, 2, 0, 0]; // wersja 0, opcode 2 = TCP
    req.extend(port.to_be_bytes());
    req.extend(port.to_be_bytes());
    req.extend(lifetime.to_be_bytes());
    let mut buf = [0u8; 16];
    for attempt in 0..3 {
        sock.send(&req).await?;
        if let Ok(Ok(n)) = timeout(Duration::from_millis(250 << attempt), sock.recv(&mut buf)).await {
            if n >= 16 && buf[1] == 130 {
                let code = u16::from_be_bytes([buf[2], buf[3]]);
                if code != 0 {
                    bail!("router odmówił (kod {code})");
                }
                return Ok(Mapping::NatPmp);
            }
        }
    }
    bail!("brak odpowiedzi od {gateway}")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_router_description() {
        let xml = r#"<root><device><serviceList>
            <service><serviceType>urn:schemas-upnp-org:service:Layer3Forwarding:1</serviceType>
            <controlURL>/l3f</controlURL></service>
            <service><serviceType>urn:schemas-upnp-org:service:WANIPConnection:1</serviceType>
            <controlURL>/ctl/IPConn</controlURL></service>
        </serviceList></device></root>"#;
        let (st, ctl) = find_service(xml).unwrap();
        assert_eq!(st, "urn:schemas-upnp-org:service:WANIPConnection:1");
        assert_eq!(
            absolute_url("http://192.168.1.1:5000/rootDesc.xml", &ctl).unwrap(),
            "http://192.168.1.1:5000/ctl/IPConn"
        );
        let resp = "HTTP/1.1 200 OK\r\nLOCATION: http://192.168.1.1:5000/rootDesc.xml\r\n\r\n";
        assert_eq!(
            header(resp, "location"),
            Some("http://192.168.1.1:5000/rootDesc.xml")
        );
    }
}
