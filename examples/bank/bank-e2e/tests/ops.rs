//! `bank-ops` end to end: its Worker reaches the bank with the url and access key it was given
//! through stack references. Ignored by default; needs both deployed:
//!
//! ```text
//! cargo run -p bank-infra -- deploy --stage S --yes
//! cargo run -p bank-ops -- deploy --stage S --yes
//! OPS_URL=<ops url> cargo test -p bank-e2e --test ops -- --ignored
//! ```

use std::time::{Duration, Instant};

use serde_json::{Value, json};

#[test]
#[ignore = "needs OPS_URL: bank-ops deployed beside a deployed bank"]
fn ops_reaches_the_bank_with_the_key_its_reference_gave_it() {
    let url = std::env::var("OPS_URL").expect("OPS_URL");
    let agent: ureq::Agent = ureq::Agent::config_builder()
        .http_status_as_error(false)
        .timeout_global(Some(Duration::from_secs(30)))
        .build()
        .into();
    let check = format!("{}/check", url.trim_end_matches('/'));
    // A first deploy's workers.dev route can answer 404 for a few seconds.
    let started = Instant::now();
    let body = loop {
        let mut response = agent.get(&check).call().expect("ops answers");
        if response.status() == 200 {
            break response.body_mut().read_json::<Value>().expect("JSON");
        }
        assert!(started.elapsed() < Duration::from_secs(60), "ops answered {}", response.status());
        std::thread::sleep(Duration::from_secs(2));
    };
    assert_eq!(body, json!({ "with_key": 200, "without_key": 401 }));
}
