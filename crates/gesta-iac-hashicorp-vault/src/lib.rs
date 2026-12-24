//! # gesta-iac-hashicorp-vault
//!
//! [HashiCorp Vault](https://developer.hashicorp.com/vault) for [`gesta_iac`]: a Transit key that
//! seals a stage's state ([`VaultTransit`]), and a KV secret as a secret source ([`VaultKv`]).
//!
//! ```ignore
//! gesta_iac_cloudflare::Runner::new("bank")
//!     .secrets(|stage| vec![VaultKv::new("secret", format!("bank/{}", stage.stage())).into()])
//!     .key_wrappers(|_stage| vec![VaultTransit::new("gesta-state").into()])
//!     .run(program)
//!     .await
//! ```
//!
//! ## Credentials
//!
//! Both read these from the run's secret sources, and use the first set that is complete:
//!
//! 1. `VAULT_TOKEN`.
//! 2. `VAULT_ROLE_ID` and `VAULT_SECRET_ID`, to log in with AppRole.
//! 3. `VAULT_ROLE` and an OIDC token, to log in with JWT auth. The token is `VAULT_JWT`, else what
//!    the file `VAULT_JWT_FILE` names holds, else GitHub Actions', asked for with the audience in
//!    `VAULT_JWT_AUDIENCE` if that is set.
//!
//! `VAULT_ADDR` is required. `VAULT_NAMESPACE` and `VAULT_CACERT` (a file of certificate
//! authorities to trust too) are optional. `VAULT_SKIP_VERIFY` is not read: certificates are
//! always checked. Each name also works with `BAO_` in place of `VAULT_`, for OpenBao.
#![cfg_attr(
    not(test),
    deny(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)
)]

mod client;
mod kv;
mod transit;

pub use kv::VaultKv;
pub use transit::VaultTransit;
