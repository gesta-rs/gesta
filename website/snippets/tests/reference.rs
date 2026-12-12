//! The site's generated reference regions match the code. When the code changes, refresh them with
//! `UPDATE_DOCS=1 cargo test -p crucible-docs` and commit the pages with the change.

use std::{fs, path::Path};

#[test]
fn generated_reference_pages_are_current() {
    let docs = Path::new(env!("CARGO_MANIFEST_DIR")).join("../src/content/docs");
    let update = std::env::var_os("UPDATE_DOCS").is_some();
    let mut stale = Vec::new();
    for region in crucible_docs::regions().unwrap() {
        let path = docs.join(region.page);
        let page = fs::read_to_string(&path).unwrap_or_else(|e| panic!("{}: {e}", path.display()));
        let current = crucible_docs::replace_region(&page, region.name, &region.text)
            .unwrap_or_else(|e| panic!("{}: {e}", region.page));
        if current == page {
            continue;
        }
        if update {
            fs::write(&path, current).unwrap();
        } else {
            stale.push(format!("{} ({})", region.page, region.name));
        }
    }
    assert!(
        stale.is_empty(),
        "generated reference is stale in {}: run `UPDATE_DOCS=1 cargo test -p crucible-docs` \
         and commit the pages",
        stale.join(", ")
    );
}
