//! Hot keys at volume, over HTTP, against the conformance Worker (`worker/`): many tills selling
//! into one key, unsplit and split, and many watchers of one key through its relays. Ignored by
//! default. Serve the Worker with `--var GESTA_ROW_LOG:1` to count rows from its log.
//!
//! ```text
//! GESTA_URL=http://127.0.0.1:8787 cargo test --release -p gesta-conformance --test hot \
//!     fan_in -- --ignored --nocapture
//! ```
//!
//! `HOT_TILLS` (default 1,000), `HOT_SALES` (each till's sales, 10), `HOT_SENDERS` (commands in
//! flight at once, 64) and `HOT_WATCHERS` (2,000) size the runs. A watcher picks its relay at
//! random, so `GESTA_WATCH_MAX_SOCKETS` needs room over `HOT_WATCHERS` / 4: 600 for 2,000.

use std::{
    sync::Arc,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use futures_util::{StreamExt, stream};
use gesta_client::{
    Cursor, Domain, DomainExt, Frame, Http, HttpWatcher, Mode, Sent, Watch, Watcher,
};
use gesta_conformance::fixture::till::{Desk, Sales, Sell, Shop, Takings, Till};
use gesta_core::{Address, Aggregate, View};

fn env(name: &str, default: usize) -> usize {
    std::env::var(name).ok().and_then(|v| v.parse().ok()).unwrap_or(default)
}

fn http() -> Arc<Http> {
    let base = std::env::var("GESTA_URL").unwrap_or_else(|_| "http://127.0.0.1:8787".into());
    Arc::new(Http::new(base).timeout(Duration::from_secs(60)))
}

fn run() -> String {
    format!("hot{}", SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis())
}

/// Ring up a sale of 1, again until it is accepted.
async fn sell(http: &Http, till: &str, n: usize) {
    let sale = Sell { amount: 1, buyer: "ann".into() };
    loop {
        match http.send::<Till, Sell>(till, &sale, format!("{till}-{n}")).await {
            Ok(Sent::Accepted { .. }) => return,
            Ok(other) => panic!("{till} refused sale {n}: {other:?}"),
            Err(_) => tokio::time::sleep(Duration::from_millis(200)).await,
        }
    }
}

/// Every till's sales into `view`'s key `key`, then until the key shows them all.
async fn fan_in_to(http: &Arc<Http>, view: &str, key: &str) {
    let (tills, sales) = (env("HOT_TILLS", 1_000), env("HOT_SALES", 10));
    let all = (tills * sales) as u64;
    let started = Instant::now();
    // Each till's sales one after another; the tills side by side.
    stream::iter(0..tills)
        .for_each_concurrent(env("HOT_SENDERS", 64), |till| async move {
            let till = format!("{key}:t{till}");
            for n in 0..sales {
                sell(http, &till, n).await;
            }
        })
        .await;
    let sent = started.elapsed();
    let target = Address::view(view, key);
    let mut reads = 0;
    let shown = loop {
        let shown = http.read(&target).await.unwrap();
        let state: Sales = serde_json::from_value(shown.state).unwrap();
        reads += 1;
        assert!(state.taken.sales <= all, "a sale was applied twice: {state:?}");
        if state.taken.sales == all {
            break state;
        }
        let waited = started.elapsed();
        assert!(waited < Duration::from_secs(600), "{view} holds {state:?} after {waited:?}");
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    let applied = started.elapsed();
    assert_eq!(shown.taken.total, all);
    println!(
        "{view}: {all} sales of {tills} tills sent in {:.1}s, applied after {:.1}s ({:.0} a second), \
         {reads} reads",
        sent.as_secs_f64(),
        applied.as_secs_f64(),
        all as f64 / applied.as_secs_f64()
    );
    let mut dead = 0;
    for till in 0..tills.min(50) {
        let till = Address::aggregate(Till::NAME, format!("{key}:t{till}"));
        dead += http.dead_letters(&till).await.unwrap().len();
    }
    assert_eq!(dead, 0, "dead letters at the first tills");
    println!("{view}: {:?}", http.hot_status(&target).await.unwrap());
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs the conformance Worker; sends 20,000 commands"]
async fn fan_in() {
    let (http, run) = (http(), run());
    fan_in_to(&http, Desk::NAME, &format!("{run}~desk")).await;
    fan_in_to(&http, Shop::NAME, &run).await;
}

/// The next frame that shows `sales` sales.
async fn shows(watcher: &mut HttpWatcher, sales: u64) {
    loop {
        let frame = watcher.next().await.expect("a watch does not end").unwrap();
        let Frame::State { state, .. } = frame else { panic!("{frame:?}") };
        let state: Sales = serde_json::from_value(state).unwrap();
        if state.taken.sales == sales {
            return;
        }
    }
}

fn spread(mut times: Vec<Duration>) -> String {
    times.sort();
    let at = |q: usize| times[(times.len() - 1) * q / 100].as_millis();
    format!("p50 {} ms, p99 {} ms, last {} ms", at(50), at(99), at(100))
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs the conformance Worker; opens 2,000 WebSockets"]
async fn fan_out() {
    let (http, run) = (http(), run());
    let count = env("HOT_WATCHERS", 2_000);
    for view in [Takings::NAME, Shop::NAME] {
        let till = format!("{run}-{}:t", view.to_lowercase());
        let key = if view == Shop::NAME { till.trim_end_matches(":t") } else { &till };
        let target = Address::view(view, key);
        let started = Instant::now();
        let mut watchers: Vec<HttpWatcher> = stream::iter(0..count)
            .map(|_| async {
                loop {
                    // A relay at its cap answers 503: another try picks another.
                    match http.watch(&target, Mode::State, None, None).await {
                        Ok(mut watcher) => {
                            shows(&mut watcher, 0).await;
                            return watcher;
                        }
                        Err(_) => tokio::time::sleep(Duration::from_millis(100)).await,
                    }
                }
            })
            .buffer_unordered(100)
            .collect()
            .await;
        println!("{view}: {count} watchers open after {:.1}s", started.elapsed().as_secs_f64());
        println!("{view}: {:?}", http.hot_status(&target).await.unwrap());
        for sale in 1..=5 {
            let sent = Instant::now();
            let arrivals = watchers.iter_mut().map(|watcher| async move {
                tokio::time::timeout(Duration::from_secs(60), shows(watcher, sale))
                    .await
                    .expect("a frame within a minute");
                sent.elapsed()
            });
            let http = &http;
            let till = till.as_str();
            let (times, ()) = tokio::join!(
                futures_util::future::join_all(arrivals),
                sell(http, till, sale as usize)
            );
            println!("{view}: sale {sale} reached {count} watchers: {}", spread(times));
        }
        let cursors: Vec<Option<Cursor>> = watchers.iter().map(Watcher::cursor).collect();
        assert!(cursors.windows(2).all(|pair| pair[0] == pair[1]), "every cursor is the last's");
    }
}
