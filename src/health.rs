//! „Seedy i leechy”: sprawdzenie stanu roju bez pobierania — scrape każdego trackera
//! (HTTP/UDP) i DHT scrape (BEP 33). Działa w osobnym wątku z własnym runtime tokio.

use crate::dht::{self, DhtScrape};
use crate::tracker::{self, Swarm};
use std::sync::{Arc, Mutex};
use std::time::Duration;

/// Wynik jednego trackera: None = jeszcze czekamy.
pub type TrackerResult = Arc<Mutex<Option<Result<Swarm, String>>>>;

pub struct Check {
    pub info_hash: [u8; 20],
    pub name: String,
    pub trackers: Vec<(String, TrackerResult)>,
    pub dht: Arc<Mutex<DhtScrape>>,
}

/// Najwięcej seedów/leechów z jednego źródła — rój z różnych trackerów się pokrywa,
/// więc sumowanie zawyżałoby wynik.
#[derive(Default, Clone, Copy, PartialEq, Debug)]
pub struct Summary {
    pub seeds: Option<u32>,
    pub leechers: Option<u32>,
    pub completed: Option<u32>,
    /// Ile źródeł odpowiedziało (trackery + DHT z filtrami).
    pub answered: usize,
}

impl Check {
    pub fn start(
        name: String,
        info_hash: [u8; 20],
        trackers: &[String],
        ctx: eframe::egui::Context,
    ) -> Check {
        let mut seen = std::collections::HashSet::new();
        let trackers: Vec<(String, TrackerResult)> = trackers
            .iter()
            .filter(|u| seen.insert(u.as_str()))
            .map(|u| (u.clone(), Arc::new(Mutex::new(None))))
            .collect();
        let dht = Arc::new(Mutex::new(DhtScrape::default()));
        let (jobs, dht2) = (trackers.clone(), dht.clone());
        std::thread::spawn(move || {
            let Ok(rt) = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .enable_all()
                .build()
            else {
                dht2.lock().unwrap().running = false;
                return;
            };
            rt.block_on(async move {
                let client = reqwest::Client::builder()
                    .timeout(Duration::from_secs(12))
                    .build()
                    .unwrap_or_default();
                let mut tasks = Vec::new();
                for (url, slot) in jobs {
                    let (client, ctx) = (client.clone(), ctx.clone());
                    tasks.push(tokio::spawn(async move {
                        let r = tokio::time::timeout(
                            Duration::from_secs(20),
                            tracker::scrape(&client, &url, &info_hash),
                        )
                        .await;
                        let r = match r {
                            Ok(Ok(s)) => Ok(s),
                            Ok(Err(e)) => Err(short_error(&format!("{e:#}"))),
                            Err(_) => Err("nie odpowiada".into()),
                        };
                        *slot.lock().unwrap() = Some(r);
                        ctx.request_repaint();
                    }));
                }
                let ctx2 = ctx.clone();
                tasks.push(tokio::spawn(async move {
                    let _ = dht::scrape(info_hash, dht2.clone()).await;
                    dht2.lock().unwrap().running = false;
                    ctx2.request_repaint();
                }));
                for t in tasks {
                    let _ = t.await;
                }
            });
            rt.shutdown_background();
        });
        Check {
            info_hash,
            name,
            trackers,
            dht,
        }
    }

    pub fn running(&self) -> bool {
        self.dht.lock().unwrap().running || self.trackers.iter().any(|(_, r)| r.lock().unwrap().is_none())
    }

    pub fn summary(&self) -> Summary {
        let mut s = Summary::default();
        let mut add = |seeds: u32, leechers: u32, completed: Option<u32>| {
            s.answered += 1;
            s.seeds = Some(s.seeds.unwrap_or(0).max(seeds));
            s.leechers = Some(s.leechers.unwrap_or(0).max(leechers));
            if let Some(c) = completed {
                s.completed = Some(s.completed.unwrap_or(0).max(c));
            }
        };
        for (_, r) in &self.trackers {
            if let Some(Ok(w)) = *r.lock().unwrap() {
                add(w.seeds, w.leechers, w.completed);
            }
        }
        let d = self.dht.lock().unwrap();
        if let (Some(sd), Some(le)) = (d.seeds(), d.leechers()) {
            add(sd, le, None);
        }
        s
    }
}

/// Komunikat błędu do jednej linijki tabeli.
fn short_error(e: &str) -> String {
    let e = e.lines().next().unwrap_or(e);
    let low = e.to_lowercase();
    if low.contains("dns") || low.contains("rozwiązać") || low.contains("resolve") || low.contains("lookup")
    {
        "nie można znaleźć serwera".into()
    } else if low.contains("timed out") || low.contains("nie odpowiada") || low.contains("timeout") {
        "nie odpowiada".into()
    } else if low.contains("connection refused") {
        "odrzuca połączenie".into()
    } else {
        e.chars().take(90).collect()
    }
}
