use std::fs;
use std::process::Command;

use tempfile::TempDir;

use super::{VERSION, metadata, registry_worker};

// Exercise Cargo's own source replacement and package IDs without a network or a warm cache.
fn project(version: &str) -> TempDir {
    let project = tempfile::tempdir().unwrap();
    let root = project.path();
    fs::create_dir(root.join(".cargo")).unwrap();
    fs::write(
        root.join(".cargo/config.toml"),
        r#"
[net]
offline = true
[source.crates-io]
replace-with = "local"
[source.local]
directory = "vendor"
"#,
    )
    .unwrap();
    let package = root.join("vendor/worker");
    fs::create_dir_all(package.join("src")).unwrap();
    fs::write(
        package.join("Cargo.toml"),
        format!(
            r#"
[package]
name = "gesta-state-worker"
version = "{version}"
edition = "2024"
[lib]
crate-type = ["cdylib", "rlib"]
"#
        ),
    )
    .unwrap();
    fs::write(package.join("src/lib.rs"), "").unwrap();
    fs::write(package.join(".cargo-checksum.json"), r#"{"files":{},"package":null}"#).unwrap();
    project
}

#[test]
fn concurrent_offline_builds_write_only_to_their_own_copies() {
    let cache = project(VERSION);
    let source = cache.path().join("vendor/worker");
    let stage = || {
        let dir = tempfile::tempdir_in(cache.path()).unwrap();
        let worker = registry_worker(dir.path()).unwrap();
        let manifest = metadata(&worker, true).unwrap().packages.pop().unwrap().manifest_path;
        assert_eq!(manifest, worker.join("Cargo.toml").canonicalize().unwrap());
        (dir, worker)
    };
    let ((first, worker), (_second, other)) = std::thread::scope(|scope| {
        let first = scope.spawn(stage);
        let second = stage();
        (first.join().unwrap(), second)
    });
    fs::write(worker.join("src/lib.rs"), "modified").unwrap();
    drop(first);
    assert!(!worker.exists());
    for original in [source, other] {
        assert_eq!(fs::metadata(original.join("src/lib.rs")).unwrap().len(), 0);
    }
}

#[test]
fn an_unavailable_version_never_selects_another_release() {
    let project = project("0.0.0");
    let error = registry_worker(project.path()).unwrap_err();
    assert!(error.contains(VERSION), "{error}");
}

#[test]
fn a_path_patch_is_not_the_registry_worker() {
    let project = project(VERSION);
    let config = project.path().join(".cargo/config.toml");
    let mut text = fs::read_to_string(&config).unwrap();
    text.push_str("\n[patch.crates-io]\ngesta-state-worker = { path = \"vendor/worker\" }\n");
    fs::write(config, text).unwrap();
    let error = registry_worker(project.path()).unwrap_err();
    assert!(error.contains("crates.io"), "{error}");
}

#[test]
fn a_bad_override_stops_init_before_writing_the_token() {
    // Isolate the command's environment from the other tests and the user's secret sources.
    if std::env::var_os("GESTA_TEST_INIT").is_some() {
        assert_eq!(std::env::var(super::OVERRIDE).unwrap(), "missing");
        assert!(!std::path::Path::new("missing").exists());
        use gesta_iac::StoreBackend;
        let args = "init --yes --write test.env";
        let args = args.split_whitespace().map(str::to_owned).collect::<Vec<_>>();
        let secrets = pollster::block_on(gesta_iac::secrets::Secrets::prepare(Vec::new())).unwrap();
        let error = pollster::block_on(crate::Opener::default().command(
            &"cloudflare".parse().unwrap(),
            &secrets,
            &args,
        ))
        .unwrap_err();
        assert!(error.contains(super::OVERRIDE), "{error}");
        return;
    }
    let project = tempfile::tempdir().unwrap();
    let output = Command::new(std::env::current_exe().unwrap())
        .current_dir(project.path())
        .env_clear()
        .env("GESTA_TEST_INIT", "1")
        .env("GESTA_STATE_WORKER_DIR", "missing")
        .args(["--exact", std::thread::current().name().unwrap(), "--nocapture"])
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    assert!(!project.path().join("test.env").exists());
}
