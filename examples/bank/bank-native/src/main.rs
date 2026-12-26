//! One bank, one private stage and two authenticated loopback listeners.
#![cfg_attr(
    not(test),
    deny(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)
)]

mod bank;
mod recorder;

use std::{
    env, fmt::Display, future::pending, net::SocketAddr, path::PathBuf, process::ExitCode, rc::Rc,
};

use gesta_native::http::{Request, serve};
use tokio::{net::TcpListener, task::LocalSet};

const USAGE: &str = "bank-native check|serve --data DIR [--listen 127.0.0.1:8788] [--recorder 127.0.0.1:8789]\n\
                     bank-native admin --data DIR COMMAND ...\n\
                     Set BANK_TOKEN_KEY, BANK_VAULT_ROOT and BANK_ACCESS_KEY. Set GESTA_ADMIN=1 to enable admin.";

#[tokio::main(flavor = "current_thread")]
async fn main() -> ExitCode {
    match LocalSet::new().run_until(run()).await {
        Ok(code) => code,
        Err(message) => {
            eprintln!("bank-native: {message}");
            ExitCode::FAILURE
        }
    }
}

fn param(req: &Request, name: &str) -> Option<String> {
    url::form_urlencoded::parse(req.uri().query()?.as_bytes())
        .find(|(key, _)| key == name)
        .map(|(_, value)| value.into_owned())
}

fn message(error: impl Display) -> String {
    error.to_string()
}

fn address(input: &str) -> Result<SocketAddr, String> {
    input
        .parse::<SocketAddr>()
        .ok()
        .filter(|addr| addr.ip().is_loopback())
        .ok_or_else(|| "expected a loopback address and port".into())
}

async fn run() -> Result<ExitCode, String> {
    let mut args = env::args().skip(1).peekable();
    let command = args.next().ok_or(USAGE)?;
    let check = match command.as_str() {
        "--help" | "-h" => {
            println!("{USAGE}");
            return Ok(ExitCode::SUCCESS);
        }
        "serve" | "admin" => false,
        "check" => true,
        _ => return Err(USAGE.into()),
    };
    let mut data = None;
    let mut listen = None;
    let mut recorder = None;
    while let Some(flag) = args.peek() {
        if command == "admin" && flag != "--data" {
            break;
        }
        let option = match flag.as_str() {
            "--data" => &mut data,
            "--listen" => &mut listen,
            "--recorder" => &mut recorder,
            _ => return Err(USAGE.into()),
        };
        args.next();
        let value = args.next().filter(|v| !v.is_empty() && !v.starts_with("--")).ok_or(USAGE)?;
        if option.replace(value).is_some() {
            return Err(USAGE.into());
        }
    }
    let dir = PathBuf::from(data.ok_or(USAGE)?);
    let model = bank::model()?;
    let key = bank::access_key()?;
    if command == "admin" {
        let command: Vec<_> = args.collect();
        return Ok(gesta_deploy_native::admin(&command, &dir, &model, key).await);
    }
    let addr = address(listen.as_deref().unwrap_or("127.0.0.1:8788"))?;
    let destination = address(recorder.as_deref().unwrap_or("127.0.0.1:8789"))?;
    if check {
        bank::application(model, &key, addr, destination)?.check()?;
        println!("bank plan valid");
        return Ok(ExitCode::SUCCESS);
    }
    // Resolve both ephemeral ports before building the Feed URL or mutating the stage.
    let front = TcpListener::bind(addr).await.map_err(message)?;
    let sink = TcpListener::bind(destination).await.map_err(message)?;
    let addr = front.local_addr().map_err(message)?;
    let destination = sink.local_addr().map_err(message)?;
    let host = bank::application(model, &key, addr, destination)?.open(&dir)?;
    let db = host.resources().recorder(recorder::STORE).map_err(message)?;
    let admin = env::var("GESTA_ADMIN").is_ok_and(|value| value == "1");
    let control =
        if admin { Some(gesta_deploy_native::control(host.clone(), &dir, addr)?) } else { None };
    let scheduler = host.start();
    let key: Rc<str> = key.into();
    let sink_key = key.clone();
    let bank = serve(front, move |req| bank::route(req, host.clone(), key.clone(), admin));
    let recorder = serve(sink, move |req| recorder::route(req, db.clone(), sink_key.clone()));
    println!("READY http://{addr} http://{destination}");
    tokio::select! {
        result = bank => result.map_err(message)?,
        result = recorder => result.map_err(message)?,
        result = scheduler => result.map_err(message)?.map_err(message)?,
        result = async {
            match control {
                Some(control) => control.await,
                None => pending().await,
            }
        } => result?,
    }
    Err("bank service stopped".into())
}
