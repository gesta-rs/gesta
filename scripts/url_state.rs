use std::process::ExitCode;

use gesta_iac::{GeneratedSecret, Stack};

fn program(stack: &mut Stack) {
    let rotation = u32::from(std::env::var_os("GESTA_REHEARSAL_ROTATE").is_some());
    let secret = stack.generated_secret("key", GeneratedSecret::default().rotation(rotation));
    stack.output_secret("access_key", &secret);
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> ExitCode {
    #[cfg(feature = "legacy")]
    return gesta_iac_cloudflare::run("compat", program).await;

    #[cfg(not(feature = "legacy"))]
    gesta_iac::Runner::new("compat", gesta_iac::Providers::new())
        .backend(gesta_state_client::UrlStore)
        .run(program)
        .await
}
