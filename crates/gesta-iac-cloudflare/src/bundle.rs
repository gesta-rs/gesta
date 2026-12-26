//! Worker bundles: worker-build's output, read as modules.

use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

use crate::worker::Module;

/// The worker-build minor version gesta's runtime is built against.
pub const WORKER_BUILD_VERSION: &str = "0.9.";

/// How to run worker-build.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BuildOptions {
    pub release: bool,
    /// `--panic-unwind`: a panic becomes a rolled-back request rather than a trapped instance
    /// (needs a nightly toolchain with `rust-src`; see `gesta-cloudflare`).
    pub panic_unwind: bool,
    /// Cargo features of the Worker crate to build with.
    pub features: Vec<String>,
}

impl Default for BuildOptions {
    fn default() -> Self {
        Self { release: true, panic_unwind: true, features: Vec::new() }
    }
}

/// A built Worker: its modules (the main one first) and the names its main module exports.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Bundle {
    pub main_module: String,
    pub modules: Vec<Module>,
    pub exports: Vec<String>,
}

impl Bundle {
    /// Build the Worker crate in `crate_dir` with worker-build, then [read](Bundle::read) its
    /// `build/` directory. worker-build's output goes to stderr.
    pub fn build(crate_dir: &Path, options: BuildOptions) -> Result<Self, String> {
        Self::build_with(crate_dir, options, None, || Command::new("worker-build"))
    }

    /// Build with a custom output directory and command environment. `worker_build` makes
    /// a fresh command for the version check and another for the build.
    pub fn build_with(
        crate_dir: &Path,
        options: BuildOptions,
        output: Option<&Path>,
        worker_build: impl Fn() -> Command,
    ) -> Result<Self, String> {
        let version = worker_build()
            .arg("--version")
            .output()
            .map_err(|e| format!("cannot run worker-build ({e}); install it with `cargo install worker-build@0.9 --locked`"))?;
        let version = String::from_utf8_lossy(&version.stdout);
        let version = version.split_whitespace().last().unwrap_or_default();
        if !version.starts_with(WORKER_BUILD_VERSION) {
            return Err(format!(
                "worker-build {version} is installed, but gesta needs {WORKER_BUILD_VERSION}x \
                 (`cargo install worker-build@0.9 --locked`)"
            ));
        }
        let mut command = worker_build();
        if let Some(dir) = output {
            command.arg("--out-dir").arg(dir);
        }
        if options.release {
            command.arg("--release");
        }
        if options.panic_unwind {
            command.arg("--panic-unwind");
        }
        if !options.features.is_empty() {
            // worker-build passes what follows the crate's path on to `cargo build`.
            command.arg(".").arg("--features").arg(options.features.join(","));
        }
        let status = command
            .current_dir(crate_dir)
            .envs(gesta_iac::style::children().child_env().iter().copied())
            .stdout(Stdio::from(std::io::stderr()))
            .status()
            .map_err(|e| format!("cannot run worker-build: {e}"))?;
        if !status.success() {
            return Err(format!("worker-build failed in {} ({status})", crate_dir.display()));
        }
        match output {
            Some(dir) => Self::read(dir),
            None => Self::read(&crate_dir.join("build")),
        }
    }

    /// Read a worker-build output directory: `index.js` is the main module, and every other
    /// `.js`, `.mjs` and `.wasm` file beside it is a module it imports.
    pub fn read(dir: &Path) -> Result<Self, String> {
        let main = dir.join("index.js");
        let source = std::fs::read_to_string(&main)
            .map_err(|e| format!("cannot read {}: {e}", main.display()))?;
        let mut modules = vec![Module::file("index.js", &main)?];
        let mut others: Vec<PathBuf> = std::fs::read_dir(dir)
            .map_err(|e| format!("cannot list {}: {e}", dir.display()))?
            .filter_map(|entry| entry.ok().map(|e| e.path()))
            .filter(|path| path.is_file() && path != &main)
            .filter(|path| {
                path.extension()
                    .and_then(|e| e.to_str())
                    .is_some_and(|e| matches!(e, "js" | "mjs" | "wasm"))
            })
            .collect();
        others.sort();
        for path in others {
            let name = path.file_name().and_then(|n| n.to_str()).unwrap_or_default().to_owned();
            modules.push(Module::file(name, &path)?);
        }
        Ok(Self { main_module: "index.js".into(), modules, exports: exports_of(&source) })
    }
}

/// The names an ES module exports through `export { a as B, c }` lists (what bundlers emit).
pub fn exports_of(source: &str) -> Vec<String> {
    let mut names = Vec::new();
    let mut rest = source;
    while let Some(at) = rest.find("export") {
        rest = rest.get(at + "export".len()..).unwrap_or_default();
        let after = rest.trim_start();
        let Some(list) = after.strip_prefix('{') else { continue };
        let Some(end) = list.find('}') else { break };
        for item in list.get(..end).unwrap_or_default().split(',') {
            let name = item.rsplit(" as ").next().unwrap_or(item).trim();
            if !name.is_empty() {
                names.push(name.to_owned());
            }
        }
    }
    names
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exports_are_read_from_export_lists() {
        let js = r#"var x=1;export{Ue as BankDomain,qe as ContainerStartupOptions,De as default};
            import source ee from"./index_bg.wasm"; export { plain, a as   Spaced };"#;
        assert_eq!(
            exports_of(js),
            ["BankDomain", "ContainerStartupOptions", "default", "plain", "Spaced"]
        );
        assert!(exports_of("export default {}").is_empty());
    }
}
