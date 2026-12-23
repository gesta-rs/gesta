//! # gesta-iac-aws
//!
//! AWS for [`gesta_iac`]: a KMS key that seals a stage's state ([`AwsKms`]), and a Secrets Manager
//! secret as a secret source ([`AwsSecretsManager`]).
//!
//! ```ignore
//! gesta_iac_cloudflare::Runner::new("bank")
//!     .secrets(|stage| vec![AwsSecretsManager::new(format!("bank/{}", stage.stage())).into()])
//!     .key_wrappers(|_stage| vec![AwsKms::new("alias/gesta-state").into()])
//!     .run(program)
//!     .await
//! ```
//!
//! ## Credentials
//!
//! Both read these from the run's secret sources, and use the first set that is complete:
//!
//! 1. `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY`, with `AWS_SESSION_TOKEN` when the keys are
//!    temporary. A laptop signed in with SSO sets them with
//!    `eval "$(aws configure export-credentials --format env)"`.
//! 2. `AWS_ROLE_ARN` and an OIDC token, to assume the role with
//!    `sts:AssumeRoleWithWebIdentity`. The token is `AWS_WEB_IDENTITY_TOKEN`, else what the file
//!    `AWS_WEB_IDENTITY_TOKEN_FILE` names holds, else GitHub Actions', asked for with the audience
//!    `sts.amazonaws.com`. `AWS_ROLE_SESSION_NAME` names the session (default: `gesta`).
//!
//! No profile, config file or instance metadata is read.
//!
//! The region is the program's, else the one in the ARN it names, else `AWS_REGION`, else
//! `AWS_DEFAULT_REGION`. `AWS_ENDPOINT_URL_KMS`, `AWS_ENDPOINT_URL_SECRETS_MANAGER` and
//! `AWS_ENDPOINT_URL_STS`, else `AWS_ENDPOINT_URL`, replace a service's address.
#![cfg_attr(
    not(test),
    deny(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)
)]

mod client;
mod kms;
mod secrets_manager;
mod sigv4;
mod sts;

pub use kms::AwsKms;
pub use secrets_manager::AwsSecretsManager;
