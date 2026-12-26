use std::process::ExitCode;

#[tokio::main(flavor = "current_thread")]
async fn main() -> ExitCode {
    let args = std::env::args().skip(1).collect::<Vec<_>>();
    gesta_deploy::admin::run(&args, std::env::var("GESTA_ADMIN").ok()).await
}
