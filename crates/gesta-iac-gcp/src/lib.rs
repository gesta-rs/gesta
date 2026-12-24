//! # gesta-iac-gcp
//!
//! Google Cloud for [`gesta_iac`]: a Cloud KMS key that seals a stage's state ([`GcpKms`]).
//!
//! ```ignore
//! gesta_iac_cloudflare::Runner::new("bank")
//!     .key_wrappers(|_stage| {
//!         let ring = "projects/acme/locations/europe-west1/keyRings/gesta";
//!         vec![GcpKms::new(format!("{ring}/cryptoKeys/state")).into()]
//!     })
//!     .run(program)
//!     .await
//! ```
//!
//! ## Credentials
//!
//! It reads these from the run's secret sources, and uses the first that is set:
//!
//! 1. `GOOGLE_OAUTH_ACCESS_TOKEN`, an access token: what `gcloud auth print-access-token` prints.
//! 2. `GOOGLE_APPLICATION_CREDENTIALS`, the path of a credentials file. It may be an
//!    `authorized_user` file, which `gcloud auth application-default login` writes, or an
//!    `external_account` file, which describes workload identity federation and which
//!    `google-github-actions/auth` writes in a GitHub Actions job.
//!
//! A service account's key file is refused: use federation, or impersonate the account. No
//! metadata server is asked, and the file is read from nowhere else.
#![cfg_attr(
    not(test),
    deny(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)
)]

mod credentials;
mod kms;

pub use kms::GcpKms;
