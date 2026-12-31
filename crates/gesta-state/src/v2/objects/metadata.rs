use super::{Error, Json, Objects, Result, hex, require, storage::Summary};
use crate::sql::Sql;
use std::io;

mod delta;

const MAX_ENTRIES: usize = 256;
const MAX_COUNTER: u64 = (1 << 53) - 1;

struct Bounded {
    bytes: Vec<u8>,
    max: usize,
}

impl io::Write for Bounded {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if bytes.len() > self.max - self.bytes.len() {
            return Err(io::ErrorKind::FileTooLarge.into());
        }
        self.bytes.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

// serde_json normally uses sorted maps. Feature unification can select insertion order.
fn ordered(value: &Json) -> bool {
    match value {
        Json::Object(map) => map.keys().is_sorted() && map.values().all(ordered),
        Json::Array(array) => array.iter().all(ordered),
        _ => true,
    }
}

pub(super) fn canonical(value: &Json, max: usize) -> Result<Vec<u8>> {
    let mut output = Bounded { bytes: Vec::new(), max };
    serde_json::to_writer(&mut output, value).map_err(|_| Error::TooLarge)?;
    if !ordered(value) {
        let mut sorted = value.clone();
        sorted.sort_all_objects();
        output.bytes.clear();
        serde_json::to_writer(&mut output, &sorted).map_err(|_| Error::TooLarge)?;
    }
    Ok(output.bytes)
}

pub(super) fn fields(value: &Json, names: &[&str]) -> Result<()> {
    let map = value.as_object().ok_or(Error::Invalid)?;
    require(map.len() == names.len() && names.iter().all(|name| map.contains_key(*name)))
}

pub(super) fn field<'a>(value: &'a Json, name: &str) -> Result<&'a Json> {
    value.get(name).ok_or(Error::Invalid)
}

pub(super) fn text<'a>(value: &'a Json, name: &str) -> Result<&'a str> {
    field(value, name)?.as_str().ok_or(Error::Invalid)
}

fn array<'a>(value: &'a Json, name: &str) -> Result<&'a [Json]> {
    let items = field(value, name)?.as_array().ok_or(Error::Invalid)?;
    if items.len() > MAX_ENTRIES {
        return Err(Error::TooLarge);
    }
    Ok(items)
}

fn counter(value: &Json) -> Result<u64> {
    value.as_u64().filter(|n| *n <= MAX_COUNTER).ok_or(Error::Invalid)
}

fn instance(id: &str) -> Result<()> {
    require(id.len() == 16 && id.bytes().all(|b| matches!(b, b'a'..=b'z' | b'2'..=b'7')))
}

impl<S: Sql> Objects<'_, S> {
    pub(super) fn validate(&self, kind: &str, value: &Json) -> Result<Summary> {
        match kind {
            "head" => self.head(value),
            "inventory" => self.inventory(value),
            _ => match text(value, "kind")? {
                "leaf" => self.leaf(kind, value),
                "branch" => self.branch(kind, value),
                _ => Err(Error::Invalid),
            },
        }
    }

    fn head(&self, value: &Json) -> Result<Summary> {
        fields(value, &["stage", "revision", "deployment", "ownership_epoch", "roots"])?;
        require(text(value, "stage")? == self.stage)?;
        for name in ["revision", "deployment", "ownership_epoch"] {
            counter(field(value, name)?)?;
        }
        let roots = field(value, "roots")?;
        let names = ["resources", "ownership", "availability", "evidence"];
        fields(roots, &names)?;
        for name in names {
            let root = field(roots, name)?;
            if !root.is_null() {
                let role = if name == "evidence" { "evidence_index" } else { name };
                self.required(role, root.as_str().ok_or(Error::Invalid)?)?;
            }
        }
        Ok(Summary::default())
    }

    fn branch(&self, kind: &str, page: &Json) -> Result<Summary> {
        fields(page, &["kind", "children"])?;
        let children = array(page, "children")?;
        require(!children.is_empty())?;
        let mut summary = Summary::default();
        for edge in children {
            fields(edge, &["first", "page"])?;
            let first = hex(text(edge, "first")?, 32)?;
            let child = self.required(kind, text(edge, "page")?)?.summary;
            require(first == child.first && first > summary.last.as_str())?;
            if child.depth >= 16 {
                return Err(Error::TooLarge);
            }
            if summary.first.is_empty() {
                summary.first = child.first;
            }
            summary.last = child.last;
            summary.depth = summary.depth.max(child.depth + 1);
        }
        Ok(summary)
    }

    fn leaf(&self, kind: &str, page: &Json) -> Result<Summary> {
        fields(page, &["kind", "entries"])?;
        let entries = array(page, "entries")?;
        let first = entries.first().ok_or(Error::Invalid)?;
        let mut last = "";
        for entry in entries {
            fields(entry, &["key", "value"])?;
            let key = hex(text(entry, "key")?, 32)?;
            require(last < key)?;
            last = key;
            let value = field(entry, "value")?;
            match kind {
                "resources" => self.slot("resource", value)?,
                "evidence_index" => self.slot("evidence", value)?,
                "ownership" | "affected" => require(counter(value)? > 0)?,
                "availability" => require(value == true)?,
                "plan" => self.plan(key, value)?,
                "owner_delta" => delta::validate(self.stage, key, value)?,
                _ => return Err(Error::Invalid),
            }
        }
        Ok(Summary { depth: 1, first: text(first, "key")?.into(), last: last.into() })
    }

    fn slot(&self, kind: &str, value: &Json) -> Result<()> {
        fields(value, &["length", "version"])?;
        let length = counter(field(value, "length")?)?;
        require(length == self.length(kind, text(value, "version")?)? as u64)
    }

    fn plan(&self, dispatch: &str, value: &Json) -> Result<()> {
        fields(value, &["action", "instance", "intent", "requires", "resource"])?;
        hex(text(value, "resource")?, 32)?;
        instance(text(value, "instance")?)?;
        require(matches!(
            text(value, "action")?,
            "create"
                | "update"
                | "delete"
                | "cleanup"
                | "retain"
                | "replace_create_first"
                | "replace_delete_first"
                | "create_replacement"
        ))?;
        if !field(value, "requires")?.is_null() {
            require(hex(text(value, "requires")?, 32)? != dispatch)?;
        }
        self.slot("approved_intent", field(value, "intent")?)
    }

    fn inventory(&self, value: &Json) -> Result<Summary> {
        fields(value, &["kind", "next", "pages", "versions"])?;
        require(text(value, "kind")? == "inventory")?;
        let pages = array(value, "pages")?;
        let versions = array(value, "versions")?;
        if pages.len() + versions.len() > MAX_ENTRIES {
            return Err(Error::TooLarge);
        }
        // For a linked inventory the two range columns hold the first page and first
        // version of the suffix. Empty lists inherit the next nonempty list's minimum.
        let mut summary = if field(value, "next")?.is_null() {
            Summary::default()
        } else {
            self.required("inventory", text(value, "next")?)?.summary
        };
        if summary.depth >= 4096 {
            return Err(Error::TooLarge);
        }
        summary.depth += 1;
        for (items, minimum, is_page) in
            [(pages, &mut summary.first, true), (versions, &mut summary.last, false)]
        {
            let mut previous = "";
            for item in items {
                let id = hex(item.as_str().ok_or(Error::Invalid)?, 64)?;
                require(previous < id)?;
                previous = id;
                if is_page {
                    self.candidate_page(id)?;
                } else {
                    self.required("resource", id)?;
                }
            }
            if let Some(first) = items.first() {
                require(minimum.is_empty() || previous < minimum.as_str())?;
                *minimum = first.as_str().ok_or(Error::Invalid)?.into();
            }
        }
        Ok(summary)
    }
}
