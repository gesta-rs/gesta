use std::fmt;

use serde::{Deserialize, Serialize};

/// One aggregate instance's event stream, written `{aggregate}/{id}`.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct StreamId {
    pub aggregate: String,
    pub id: String,
}

impl StreamId {
    pub fn new(aggregate: impl Into<String>, id: impl Into<String>) -> Self {
        Self { aggregate: aggregate.into(), id: id.into() }
    }

    /// Inverse of `Display`. Aggregate names never contain `/`; ids may.
    pub fn parse(text: &str) -> Option<Self> {
        let (aggregate, id) = text.split_once('/')?;
        (!aggregate.is_empty()).then(|| Self::new(aggregate, id))
    }
}

impl fmt::Display for StreamId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}/{}", self.aggregate, self.id)
    }
}

/// What kind of object a host runs for an [`Address`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ObjectKind {
    Aggregate,
    View,
    Policy,
}

impl ObjectKind {
    /// Short tag used inside object names.
    pub fn tag(self) -> &'static str {
        match self {
            ObjectKind::Aggregate => "agg",
            ObjectKind::View => "view",
            ObjectKind::Policy => "policy",
        }
    }

    pub fn from_tag(tag: &str) -> Option<Self> {
        match tag {
            "agg" => Some(ObjectKind::Aggregate),
            "view" => Some(ObjectKind::View),
            "policy" => Some(ObjectKind::Policy),
            _ => None,
        }
    }
}

impl fmt::Display for ObjectKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.tag())
    }
}

/// One single-writer object: an aggregate instance, a view key or a policy key.
///
/// On Cloudflare every address is one Durable Object, named by [`Address::object_name`]; all of a
/// model's objects share one multiplexed Durable Object class.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct Address {
    pub kind: ObjectKind,
    pub name: String,
    pub key: String,
}

impl Address {
    pub fn new(kind: ObjectKind, name: impl Into<String>, key: impl Into<String>) -> Self {
        Self { kind, name: name.into(), key: key.into() }
    }

    pub fn aggregate(name: impl Into<String>, id: impl Into<String>) -> Self {
        Self::new(ObjectKind::Aggregate, name, id)
    }

    pub fn view(name: impl Into<String>, key: impl Into<String>) -> Self {
        Self::new(ObjectKind::View, name, key)
    }

    pub fn policy(name: impl Into<String>, key: impl Into<String>) -> Self {
        Self::new(ObjectKind::Policy, name, key)
    }

    /// The stream this address writes, if it is an aggregate.
    pub fn stream(&self) -> Option<StreamId> {
        (self.kind == ObjectKind::Aggregate).then(|| StreamId::new(&self.name, &self.key))
    }

    /// Stable, globally unique object name: `{model}.{tag}:{name}/{key}`, e.g. `Bank.agg:Account/a-1`.
    ///
    /// Names are validated not to contain `.`, `:` or `/`, so the key may contain anything.
    pub fn object_name(&self, model: &str) -> String {
        format!("{model}.{}:{}/{}", self.kind.tag(), self.name, self.key)
    }

    /// Inverse of [`Address::object_name`].
    pub fn parse(model: &str, object_name: &str) -> Option<Self> {
        let rest = object_name.strip_prefix(model)?.strip_prefix('.')?;
        let (tag, rest) = rest.split_once(':')?;
        let (name, key) = rest.split_once('/')?;
        Some(Self::new(ObjectKind::from_tag(tag)?, name, key))
    }
}

impl fmt::Display for Address {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}:{}/{}", self.kind.tag(), self.name, self.key)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn object_names_round_trip_even_with_slashes_in_keys() {
        let a = Address::view("AccountSummary", "org/a-1");
        let name = a.object_name("Bank");
        assert_eq!(name, "Bank.view:AccountSummary/org/a-1");
        assert_eq!(Address::parse("Bank", &name), Some(a));
        assert_eq!(Address::parse("Other", &name), None);
        assert_eq!(Address::parse("Bank", "Bank.nope:X/1"), None);
    }
}
