//! Build the state Worker itself, not a crate linking its rlib. The Durable Object exports
//! must survive the link, and worker-build must never write to the registry source tree.

use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

use serde::Deserialize;
use tempfile::TempDir;

use gesta_iac_cloudflare::{BuildOptions, Bundle};
use gesta_state_client::STATE_TOKEN;

const VERSION: &str = env!("CARGO_PKG_VERSION");
const WORKER: &str = "gesta-state-worker";
const OVERRIDE: &str = "GESTA_STATE_WORKER_DIR";
// Cargo reports the logical source even when a mirror supplies the package.
const CRATES_IO: &str = "registry+https://github.com/rust-lang/crates.io-index";

/// A state Worker build. Keep this value in scope through upload: its temporary directory
/// holds the files referenced by the bundle. Dropping it removes those files.
#[derive(Debug)]
pub struct StateWorkerBuild {
    /// The modules to pass to [`state_worker`](super::state_worker).
    pub bundle: Bundle,
    output: TempDir,
}

impl StateWorkerBuild {
    /// The worker-build output, including `index.js` and its Wasm module.
    pub fn directory(&self) -> &Path {
        self.output.path()
    }
}

/// Build the same Worker as `state init`, without credentials or an upload.
///
/// Cargo resolves `gesta-state-worker` from crates.io at this crate's exact version. Normal
/// Cargo source replacement and offline settings in `CARGO_HOME` apply. For development, set
/// `GESTA_STATE_WORKER_DIR` to the local Worker crate instead. Both paths require worker-build
/// 0.9.x and the `wasm32-unknown-unknown` target on stable Rust.
pub fn build_state_worker() -> Result<StateWorkerBuild, String> {
    let project = tempfile::tempdir().map_err(|e| format!("cannot stage {WORKER}: {e}"))?;
    let source = match std::env::var_os(OVERRIDE) {
        Some(path) => local_worker(Path::new(&path)).map_err(|e| format!("{OVERRIDE}: {e}"))?,
        None => registry_worker(project.path())?,
    };
    let output = tempfile::tempdir().map_err(|e| format!("cannot stage {WORKER} output: {e}"))?;
    let options = BuildOptions { panic_unwind: false, ..BuildOptions::default() };
    let bundle = Bundle::build_with(&source, options, Some(output.path()), || {
        let mut command = build_command("worker-build");
        let target = project.path().join("target");
        command.env("CARGO_TARGET_DIR", &target).env("CARGO_BUILD_BUILD_DIR", target);
        command
    })?;
    Ok(StateWorkerBuild { bundle, output })
}

// This applies to Cargo, worker-build --version and the build itself. Do not change the
// parent's environment: another deployment can be using those credentials.
fn build_command(program: &str) -> Command {
    let mut command = Command::new(program);
    for key in [
        STATE_TOKEN,
        "GESTA_STATE_KEY",
        "GESTA_STATE_PASSPHRASE",
        "CLOUDFLARE_API_TOKEN",
        "CLOUDFLARE_ACCOUNT_ID",
        "CLOUDFLARE_API_KEY",
        "CLOUDFLARE_EMAIL",
        "CLOUDFLARE_API_EMAIL",
        "CF_ACCOUNT_ID",
        "CF_API_TOKEN",
        "CF_API_KEY",
        "CF_API_EMAIL",
    ] {
        command.env_remove(key);
    }
    command
}

#[derive(Deserialize)]
struct Metadata {
    packages: Vec<Package>,
    resolve: Option<Resolve>,
}

#[derive(Deserialize)]
struct Package {
    name: String,
    version: String,
    id: String,
    source: Option<String>,
    manifest_path: PathBuf,
}

#[derive(Deserialize)]
struct Resolve {
    root: String,
    nodes: Vec<Node>,
}

#[derive(Deserialize)]
struct Node {
    id: String,
    dependencies: Vec<String>,
}

fn metadata(dir: &Path, no_deps: bool) -> Result<Metadata, String> {
    let mut cargo = build_command("cargo");
    cargo.current_dir(dir).args(["metadata", "--format-version", "1"]);
    if no_deps {
        cargo.arg("--no-deps");
    }
    let result = cargo.output().map_err(|e| format!("cannot run cargo metadata: {e}"))?;
    if !result.status.success() {
        return Err(format!(
            "cargo metadata could not resolve {WORKER} {VERSION} ({}); check the manifest, \
             Cargo source configuration and offline cache",
            result.status
        ));
    }
    serde_json::from_slice(&result.stdout).map_err(|e| format!("invalid cargo metadata: {e}"))
}

fn local_worker(dir: &Path) -> Result<PathBuf, String> {
    // Build in the workspace so Cargo resolves the inherited fields and local paths, but
    // direct both Cargo's target and worker-build's output to private directories.
    let dir = dir.canonicalize().map_err(|e| format!("cannot open {}: {e}", dir.display()))?;
    let manifest = dir.join("Cargo.toml");
    if !metadata(&dir, true)?.packages.iter().any(|p| {
        p.manifest_path == manifest
            && p.name == WORKER
            && p.version == VERSION
            && p.source.is_none()
    }) {
        return Err(format!("expected the {WORKER} {VERSION} crate directory"));
    }
    Ok(dir)
}

fn registry_worker(project: &Path) -> Result<PathBuf, String> {
    let manifest = format!(
        r#"[workspace]
[package]
name = "gesta-state-resolver"
version = "0.0.0"
edition = "2024"
[lib]
path = "lib.rs"
[dependencies]
{WORKER} = "={VERSION}"
"#
    );
    let staging_error = |e| format!("cannot stage {WORKER} {VERSION}: {e}");
    fs::write(project.join("Cargo.toml"), manifest).map_err(staging_error)?;
    fs::write(project.join("lib.rs"), "").map_err(staging_error)?;
    let data = metadata(project, false)?;
    // The resolver has exactly one direct dependency. A matching transitive package or
    // a path/git patch of the direct dependency must not select a different Worker.
    let unexpected = || format!("expected {WORKER} {VERSION} from crates.io");
    let graph = data.resolve.ok_or_else(unexpected)?;
    let root = graph.nodes.iter().find(|n| n.id == graph.root).ok_or_else(unexpected)?;
    let [id] = root.dependencies.as_slice() else { return Err(unexpected()) };
    let package = data.packages.iter().find(|p| &p.id == id).ok_or_else(unexpected)?;
    if package.source.as_deref() != Some(CRATES_IO)
        || package.name != WORKER
        || package.version != VERSION
    {
        return Err(unexpected());
    }
    let source = package.manifest_path.parent().ok_or_else(unexpected)?;
    let worker = project.join(WORKER);
    copy_worker(source, &worker).map_err(staging_error)?;
    Ok(worker)
}

fn copy_worker(source: &Path, worker: &Path) -> std::io::Result<()> {
    fs::create_dir(worker)?;
    // Cargo normalizes workspace dependencies in Cargo.toml, but omits the workspace's
    // release profile. Keep the same size optimizations as the development build.
    let mut manifest = fs::read_to_string(source.join("Cargo.toml"))?;
    manifest.push_str(
        r#"
[workspace]
[profile.release]
opt-level = "z"
lto = true
codegen-units = 1
"#,
    );
    fs::write(worker.join("Cargo.toml"), manifest)?;
    for file in ["Cargo.lock", "build.rs"] {
        if source.join(file).try_exists()? {
            fs::copy(source.join(file), worker.join(file))?;
        }
    }
    copy_tree(&source.join("src"), &worker.join("src"))
}

fn copy_tree(source: &Path, dest: &Path) -> std::io::Result<()> {
    fs::create_dir(dest)?;
    for entry in fs::read_dir(source)? {
        let entry = entry?;
        let path = dest.join(entry.file_name());
        let kind = entry.file_type()?;
        if kind.is_dir() {
            copy_tree(&entry.path(), &path)?;
        } else if kind.is_file() {
            fs::copy(entry.path(), path)?;
        } else {
            return Err(std::io::Error::other("unexpected non-file in the Worker source"));
        }
    }
    Ok(())
}

#[cfg(test)]
#[path = "build_tests.rs"]
mod tests;
