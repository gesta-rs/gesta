//! Run twice outside the checkout. Exit with the first booking still waiting for delivery.
use std::{env, error::Error, path::Path, sync::Arc};

use first_domain::{Availability, Book, Rejection, Seat, definition};
use gesta_deploy_native::Application;
use gesta_host::{DomainExt, Sent, Token};
use gesta_native::Native;

// ANCHOR: native-start
#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn Error>> {
    let model = definition().map_err(|errors| format!("{errors:?}"))?;
    let app = Application::new(Arc::new(model), Default::default(), Default::default())
        .secret("GESTA_TOKEN_KEY", env::var("GESTA_TOKEN_KEY")?);
    let data = Path::new("booking");
    let restart = env::args().nth(1).as_deref() == Some("resume");
    app.check()?;
    if data.exists() != restart {
        return Err("unexpected stage after check".into());
    }
    tokio::task::LocalSet::new()
        .run_until(async { book(app.open(data)?, restart).await })
        .await
}
// ANCHOR_END: native-start

async fn book(host: Native, restart: bool) -> Result<(), Box<dyn Error>> {
    let Sent::Accepted { receipt, .. } = host.send::<Seat, Book>("A1", &Book {}, "book").await?
    else {
        return Err("booking failed".into());
    };
    if receipt.duplicate != restart || receipt.version != 1 {
        return Err("unexpected booking receipt".into());
    }
    if restart {
        let token = Token::decode(&receipt.token)?;
        // ANCHOR: native-resume
        let scheduler = host.start();
        let view = tokio::select! {
            result = scheduler => return Err(format!("scheduler exited: {result:?}").into()),
            result = host.view_after::<Availability>("A1", &token) => result?,
        };
        // ANCHOR_END: native-resume
        if !view.caught_up || view.state || view.version != 1 {
            return Err("availability did not recover".into());
        }
        let again = host.send::<Seat, Book>("A1", &Book {}, "another").await?;
        if !matches!(again, Sent::Rejected(Rejection::AlreadyBooked)) {
            return Err("seat booked twice".into());
        }
    }
    Ok(())
}
