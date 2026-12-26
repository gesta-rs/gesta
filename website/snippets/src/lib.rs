//! The Rust side of gesta's docs site (`website/`).
//!
//! - **Snippets.** Pages include code from compiled files by anchor: the lines between
//!   `// ANCHOR: name` and `// ANCHOR_END: name`. Code the bank example does not show lives in this
//!   crate's tests, one file per site section, so `cargo test --workspace` compiles and runs it.
//! - **Generated reference.** Facts with one source in the code are rendered here from that source
//!   and kept in their pages between `{/* generated:begin NAME */}` and
//!   `{/* generated:end NAME */}`: the configuration vars (`gesta-cloudflare`'s `Config`), the
//!   HTTP routes and headers (its `Router`), and the command-line usage (`gesta-iac`,
//!   `gesta-iac-cloudflare`, `gesta-deploy` and `gesta-state-cloudflare`). `tests/reference.rs` fails when a
//!   page is stale, and `UPDATE_DOCS=1 cargo test -p gesta-docs` rewrites it.
#![cfg_attr(
    not(test),
    deny(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)
)]

const CONFIG_RS: &str = include_str!("../../../crates/gesta-cloudflare/src/config.rs");
const ROUTER_RS: &str = include_str!("../../../crates/gesta-cloudflare/src/router.rs");
const HTTP_RS: &str = include_str!("../../../crates/gesta-host/src/http.rs");
const DEV_RS: &str = include_str!("../../../crates/gesta-iac-cloudflare/src/dev.rs");
const ADMIN_RS: &str = include_str!("../../../crates/gesta-deploy/src/admin.rs");
const USAGE_RS: &str = include_str!("../../../crates/gesta-iac-cloudflare/src/usage.rs");
const REMOTE_RS: &str = include_str!("../../../crates/gesta-state-cloudflare/src/lib.rs");
const STATE_FRONT_RS: &str = include_str!("../../../crates/gesta-state/src/front.rs");
const STATE_HTTP_RS: &str = include_str!("../../../crates/gesta-state/src/http.rs");

/// One generated part of a page.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Region {
    /// The page, relative to `website/src/content/docs/`.
    pub page: &'static str,
    /// The name in its `generated:begin` and `generated:end` markers.
    pub name: &'static str,
    /// What belongs between the markers.
    pub text: String,
}

/// Every generated region, rendered from the source as it is now.
pub fn regions() -> Result<Vec<Region>, String> {
    let region = |page, name, text| Region { page, name, text };
    let router = tables(&doc_before(ROUTER_RS, "pub struct Router")?);
    let [routes, admin] = router.as_slice() else {
        return Err(format!(
            "Router's docs hold {} tables, not 2 (routes, admin routes)",
            router.len()
        ));
    };
    let state = tables(&doc_before(STATE_FRONT_RS, "pub fn route(")?);
    let [state_routes, state_errors] = state.as_slice() else {
        return Err(format!(
            "gesta_state::front::route's docs hold {} tables, not 2 (routes, errors)",
            state.len()
        ));
    };
    Ok(vec![
        region("reference/configuration.mdx", "configuration", configuration()?),
        region("reference/http-api.mdx", "routes", routes.clone()),
        region("reference/http-api.mdx", "admin-routes", admin.clone()),
        region("reference/http-api.mdx", "headers", headers(HTTP_RS)?),
        region("reference/cli.mdx", "cli", engine_usage()?),
        region("reference/cli.mdx", "dev", fenced(&usage(DEV_RS)?)),
        region("reference/cli.mdx", "admin", fenced(&usage(ADMIN_RS)?)),
        region("reference/cli.mdx", "usage", fenced(&usage(USAGE_RS)?)),
        region("reference/cli.mdx", "state-worker", fenced(&usage(REMOTE_RS)?)),
        region("reference/state-store-api.mdx", "state-routes", state_routes.clone()),
        region("reference/state-store-api.mdx", "state-headers", headers(STATE_HTTP_RS)?),
        region("reference/state-store-api.mdx", "state-errors", state_errors.clone()),
    ])
}

/// `page` with region `name`'s contents replaced by `text`.
pub fn replace_region(page: &str, name: &str, text: &str) -> Result<String, String> {
    let begin = format!("{{/* generated:begin {name} */}}");
    let end = format!("{{/* generated:end {name} */}}");
    let start = page.find(&begin).ok_or_else(|| format!("no `{begin}` marker"))?;
    let after = start + begin.len();
    let stop = page.get(after..).and_then(|rest| rest.find(&end)).map(|at| after + at);
    let stop = stop.ok_or_else(|| format!("no `{end}` after `{begin}`"))?;
    let (head, tail) =
        (page.get(..after).unwrap_or_default(), page.get(stop..).unwrap_or_default());
    Ok(format!("{head}\n\n{}\n\n{tail}", text.trim()))
}

/// The `GESTA_*` vars table from `Config`'s docs. Every var the code reads must be in it.
fn configuration() -> Result<String, String> {
    let table = tables(&doc_before(CONFIG_RS, "pub struct Config")?)
        .into_iter()
        .next()
        .ok_or("Config's docs hold no table of vars")?;
    let missing: Vec<String> = quoted_vars(CONFIG_RS)
        .into_iter()
        .filter(|var| !table.contains(&format!("`{var}`")))
        .collect();
    if missing.is_empty() {
        Ok(table)
    } else {
        Err(format!("Config reads vars its docs' table omits: {}", missing.join(", ")))
    }
}

/// `| header | meaning |` for each `pub const NAME: &str = "header";` in `source`, from its docs.
fn headers(source: &str) -> Result<String, String> {
    let mut rows = vec!["| header | meaning |".to_string(), "|---|---|".to_string()];
    for line in source.lines() {
        let Some(rest) = line.strip_prefix("pub const ") else { continue };
        let Some((name, value)) = rest.split_once(": &str = \"") else { continue };
        let value = value.trim_end_matches("\";");
        let doc = doc_before(source, &format!("pub const {name}:"))?.join(" ");
        rows.push(format!("| `{value}` | {} |", inline(&doc)));
    }
    Ok(rows.join("\n"))
}

/// With no command, the published engine prints a diagnostic followed by its usage.
fn engine_usage() -> Result<String, String> {
    use gesta_iac::{Cli, Engine, MemoryStore, Providers};

    let engine = Engine::new(MemoryStore::new(), Providers::new());
    let cli = Cli::new("docs", &engine, &|_| {});
    let mut out = Vec::new();
    let code = pollster::block_on(cli.run(&[], |_| None, &mut std::io::empty(), &mut out));
    let output = std::str::from_utf8(&out).map_err(|e| e.to_string())?;
    match (code, output.split_once("\n\n")) {
        (2, Some((_, text))) if text.starts_with("usage:") => Ok(fenced(text.trim_end())),
        _ => Err(format!("expected gesta-iac usage, got exit code {code}: {output}")),
    }
}

/// The text of `const USAGE: &str = "\ … ";` in `source`.
fn usage(source: &str) -> Result<String, String> {
    let start = source.find("const USAGE: &str = \"\\\n").ok_or("no `const USAGE`")?;
    let body = source.get(start..).unwrap_or_default().lines().skip(1);
    let mut lines = Vec::new();
    for line in body {
        match line.strip_suffix("\";") {
            Some(last) => {
                lines.push(last);
                return Ok(lines.join("\n").replace("\\\"", "\"").replace("\\\\", "\\"));
            }
            None => lines.push(line),
        }
    }
    Err("`const USAGE` never ends".into())
}

fn fenced(text: &str) -> String {
    format!("```text\n{text}\n```")
}

/// The `///` docs directly above the first line starting with `item`, without the `///`.
fn doc_before(source: &str, item: &str) -> Result<Vec<String>, String> {
    let lines: Vec<&str> = source.lines().collect();
    let at = lines.iter().position(|line| line.starts_with(item));
    let at = at.ok_or_else(|| format!("no `{item}` in the source"))?;
    let mut doc = Vec::new();
    for line in lines.get(..at).unwrap_or_default().iter().rev() {
        let line = line.trim_start();
        if let Some(text) = line.strip_prefix("///") {
            doc.push(text.strip_prefix(' ').unwrap_or(text).to_string());
        } else if !line.starts_with("#[") {
            break;
        }
    }
    doc.reverse();
    Ok(doc)
}

/// Each run of table lines in `doc`, as page text.
fn tables(doc: &[String]) -> Vec<String> {
    let mut found: Vec<Vec<String>> = Vec::new();
    let mut previous_was_table = false;
    for line in doc {
        let is_table = line.starts_with('|');
        match (is_table, previous_was_table, found.last_mut()) {
            (true, true, Some(table)) => table.push(inline(line)),
            (true, _, _) => found.push(vec![inline(line)]),
            _ => {}
        }
        previous_was_table = is_table;
    }
    found.into_iter().map(|table| table.join("\n")).collect()
}

/// Every `"GESTA_…"` string literal in `source`.
fn quoted_vars(source: &str) -> Vec<String> {
    let mut vars: Vec<String> = source
        .split("\"GESTA_")
        .skip(1)
        .filter_map(|rest| rest.split_once('"').map(|(name, _)| format!("GESTA_{name}")))
        .filter(|var| var.chars().all(|c| c.is_ascii_uppercase() || c == '_' || c.is_ascii_digit()))
        .collect();
    vars.sort();
    vars.dedup();
    vars
}

/// Rustdoc markdown as page text: intra-doc links (`` [`Name`] ``) become plain code, and outside
/// code spans the characters MDX treats as syntax (`{`, `}`, `<`) are escaped.
fn inline(text: &str) -> String {
    let unlinked = text.replace("[`", "`").replace("`]", "`");
    let mut out = String::with_capacity(unlinked.len());
    let mut in_code = false;
    for c in unlinked.chars() {
        match c {
            '`' => in_code = !in_code,
            '{' | '}' | '<' if !in_code => out.push('\\'),
            _ => {}
        }
        out.push(c);
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn intra_doc_links_become_code_and_mdx_syntax_is_escaped() {
        assert_eq!(
            inline("see [`Router::admin`] and {x} `{y}`"),
            "see `Router::admin` and \\{x\\} `{y}`"
        );
    }

    #[test]
    fn regions_replace_only_their_contents() {
        let page = "a\n{/* generated:begin t */}\nold\n{/* generated:end t */}\nb";
        let new = replace_region(page, "t", "new").unwrap();
        assert_eq!(new, "a\n{/* generated:begin t */}\n\nnew\n\n{/* generated:end t */}\nb");
        assert_eq!(replace_region(&new, "t", "new").unwrap(), new, "idempotent");
        assert!(replace_region(page, "other", "x").is_err());
    }

    #[test]
    fn every_region_renders_from_the_current_source() {
        let regions = regions().unwrap();
        assert_eq!(regions.len(), 12);
        let config = &regions[0].text;
        assert!(config.contains("`GESTA_STORAGE_BUDGET`"), "{config}");
        assert!(regions[1].text.contains("POST /cmd/{aggregate}/{id}/{command}"));
        assert!(regions[3].text.contains("`gesta-after`"), "{}", regions[3].text);
        assert!(regions[4].text.contains("unprotect ID"), "{}", regions[4].text);
        assert!(regions[6].text.contains("directory seed"), "{}", regions[6].text);
        assert!(regions[7].text.contains("Account Analytics: Read"), "{}", regions[7].text);
        assert!(regions[8].text.contains("state destroy"), "{}", regions[8].text);
        assert!(regions[9].text.contains("`POST …/lease`"), "{}", regions[9].text);
        assert!(regions[10].text.contains("`gesta-lease`"), "{}", regions[10].text);
        assert!(regions[11].text.contains("`lease_lost`"), "{}", regions[11].text);
    }
}
