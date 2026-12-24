use std::fmt;

use serde::{Deserialize, Serialize};

use crate::ObjectNameTooLong;

/// The longest object name ([`Address::object_name`]), in bytes: the model name, the kind's tag
/// and the consumer or aggregate name count, as well as the key.
///
/// A Durable Object keeps the name it was reached by only up to this many UTF-8 bytes, and an
/// object without its name cannot know its address. Measured under `wrangler dev`: a 1,024-byte
/// name works and a 1,025-byte one comes back empty, with ASCII and with two-byte characters.
///
/// Every platform refuses longer names: an object with one is refused with `400`
/// ([`Address::check_object_name`]), and a commit that would send a message to one fails with
/// `413` and writes nothing.
pub const MAX_OBJECT_NAME_LEN: usize = 1_024;

/// Characters of a key shown when an error describes an address.
const SHOWN_KEY_CHARS: usize = 40;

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
    /// A node of an aggregate type's directory ([`crate::directory`]): framework code only.
    Directory,
    /// A consumer's backfill run: framework code only.
    Run,
    /// A saga instance ([`crate::Saga`]).
    Saga,
    /// A named subject's key object: its data key, or its tombstone ([`crate::Sealed`]).
    /// Framework code only.
    Key,
    /// A projection's status object: the source lanes that stopped or whose breaker is open.
    /// Framework code only.
    Projection,
    /// A partition of a split view's key ([`crate::ViewBuilder::split`]): a view key in every
    /// respect, fed by the sources that hash to it. Framework code only.
    Part,
    /// A relay of a view key ([`crate::ViewBuilder::relays`]): it holds watchers' sockets and
    /// no tables. Framework code only.
    Relay,
}

impl ObjectKind {
    /// Short tag used inside object names.
    pub fn tag(self) -> &'static str {
        match self {
            ObjectKind::Aggregate => "agg",
            ObjectKind::View => "view",
            ObjectKind::Policy => "policy",
            ObjectKind::Directory => "dir",
            ObjectKind::Run => "run",
            ObjectKind::Saga => "saga",
            ObjectKind::Key => "key",
            ObjectKind::Projection => "proj",
            ObjectKind::Part => "part",
            ObjectKind::Relay => "relay",
        }
    }

    /// Whether an object of this kind folds a view's events: a view key or a partition of one.
    pub fn folds_view(self) -> bool {
        matches!(self, ObjectKind::View | ObjectKind::Part)
    }

    pub fn from_tag(tag: &str) -> Option<Self> {
        match tag {
            "agg" => Some(ObjectKind::Aggregate),
            "view" => Some(ObjectKind::View),
            "policy" => Some(ObjectKind::Policy),
            "dir" => Some(ObjectKind::Directory),
            "run" => Some(ObjectKind::Run),
            "saga" => Some(ObjectKind::Saga),
            "key" => Some(ObjectKind::Key),
            "proj" => Some(ObjectKind::Projection),
            "part" => Some(ObjectKind::Part),
            "relay" => Some(ObjectKind::Relay),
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

    /// Partition `part` of key `key` of split view `view`: `part:{view}/{part}/{key}`.
    pub fn part(view: impl Into<String>, part: u32, key: &str) -> Self {
        Self::new(ObjectKind::Part, view, format!("{part}/{key}"))
    }

    /// Relay `relay` of key `key` of view `view`: `relay:{view}/{relay}/{key}`.
    pub fn relay(view: impl Into<String>, relay: u32, key: &str) -> Self {
        Self::new(ObjectKind::Relay, view, format!("{relay}/{key}"))
    }

    /// A partition's or a relay's number, and the view key it serves.
    pub fn serves(&self) -> Option<(u32, Address)> {
        if !matches!(self.kind, ObjectKind::Part | ObjectKind::Relay) {
            return None;
        }
        let (number, key) = self.key.split_once('/')?;
        let parsed: u32 = number.parse().ok()?;
        // One name an object: `07` is not 7.
        (parsed.to_string() == number).then(|| (parsed, Address::view(self.name.as_str(), key)))
    }

    /// The view key a reader knows this object by: a partition's or a relay's own, else itself.
    pub fn viewed(&self) -> Address {
        self.serves().map_or_else(|| self.clone(), |(_, key)| key)
    }

    pub fn policy(name: impl Into<String>, key: impl Into<String>) -> Self {
        Self::new(ObjectKind::Policy, name, key)
    }

    /// The directory node of aggregate type `aggregate` at `path` (`""`: the root).
    pub fn directory(aggregate: impl Into<String>, path: impl Into<String>) -> Self {
        Self::new(ObjectKind::Directory, aggregate, path)
    }

    /// The key object of named subject `subject` (`s:{subject}` in a sealed value):
    /// `key:s/{subject}`.
    pub fn key(subject: impl Into<String>) -> Self {
        Self::new(ObjectKind::Key, "s", subject)
    }

    /// Projection `name`'s status object: `proj:{name}/status`.
    pub fn projection(name: impl Into<String>) -> Self {
        Self::new(ObjectKind::Projection, name, "status")
    }

    /// The run of a route target (`view:Name` or `projection:Name`): `run:view/Name`; or of a
    /// rewrite run's target (`rewrite:{Rewrite}.{run}`): `run:rewrite/{Rewrite}.{run}`.
    pub fn run(target: &str) -> Option<Self> {
        let (kind, name) = target.split_once(':')?;
        matches!(kind, "view" | "projection" | "rewrite")
            .then(|| Self::new(ObjectKind::Run, kind, name))
    }

    /// The target of a run's address: `view:Name`, `projection:Name` or, for a rewrite run,
    /// `rewrite:{Rewrite}.{run}` ([`crate::rewrite_target`]).
    pub fn run_target(&self) -> Option<String> {
        (self.kind == ObjectKind::Run).then(|| format!("{}:{}", self.name, self.key))
    }

    /// The stream this address writes, if it is an aggregate.
    pub fn stream(&self) -> Option<StreamId> {
        (self.kind == ObjectKind::Aggregate).then(|| StreamId::new(&self.name, &self.key))
    }

    /// Stable, globally unique object name: `{model}.{tag}:{name}/{key}`, e.g. `Bank.agg:Account/a-1`.
    ///
    /// Names are validated not to contain `.`, `:` or `/`, so the key may contain anything. Hosts
    /// refuse a name over [`MAX_OBJECT_NAME_LEN`] bytes ([`Address::check_object_name`]).
    pub fn object_name(&self, model: &str) -> String {
        format!("{model}.{}:{}/{}", self.kind.tag(), self.name, self.key)
    }

    /// The length of [`Address::object_name`] in bytes, without building it.
    pub fn object_name_len(&self, model: &str) -> usize {
        // The `.`, `:` and `/` separators.
        model.len() + self.kind.tag().len() + self.name.len() + self.key.len() + 3
    }

    /// Refuses an address whose object name is over [`MAX_OBJECT_NAME_LEN`] bytes.
    ///
    /// Hosts check every object they serve and every object an outbox row targets with this, so
    /// a key that no platform can address is refused before anything is written.
    pub fn check_object_name(&self, model: &str) -> Result<(), ObjectNameTooLong> {
        let bytes = self.object_name_len(model);
        if bytes <= MAX_OBJECT_NAME_LEN {
            return Ok(());
        }
        let shown: String = self.key.chars().take(SHOWN_KEY_CHARS).collect();
        let cut = if shown.len() < self.key.len() { "…" } else { "" };
        let address = format!("{}:{}/{shown}{cut}", self.kind.tag(), self.name);
        Err(ObjectNameTooLong { address, bytes })
    }

    /// How a mark, a holder and a rewrite's notice name an object that folds a view's events:
    /// `view:{View}/{key}`, `part:{View}/{part}/{key}`. It is the object name without its model.
    pub fn view_target(&self) -> Option<String> {
        self.kind.folds_view().then(|| self.to_string())
    }

    /// Inverse of [`Address::view_target`].
    pub fn parse_view_target(target: &str) -> Option<Self> {
        let (tag, rest) = target.split_once(':')?;
        let (name, key) = rest.split_once('/')?;
        let kind = ObjectKind::from_tag(tag).filter(|kind| kind.folds_view())?;
        Some(Self::new(kind, name, key))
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

    #[test]
    fn partitions_and_relays_name_the_key_they_serve() {
        let part = Address::part("Totals", 3, "eu/west");
        assert_eq!(part.object_name("Bank"), "Bank.part:Totals/3/eu/west");
        assert_eq!(Address::parse("Bank", "Bank.part:Totals/3/eu/west"), Some(part.clone()));
        assert_eq!(part.serves(), Some((3, Address::view("Totals", "eu/west"))));
        assert_eq!(part.view_target().as_deref(), Some("part:Totals/3/eu/west"));
        assert_eq!(Address::parse_view_target("part:Totals/3/eu/west"), Some(part));
        let relay = Address::relay("Totals", 0, "");
        assert_eq!(relay.serves(), Some((0, Address::view("Totals", ""))));
        assert_eq!(relay.viewed(), Address::view("Totals", ""));
        assert_eq!(
            (relay.view_target(), Address::parse_view_target("relay:Totals/0/")),
            (None, None)
        );
        for bad in ["07/k", "+7/k", "x/k", "7", "/k", "4294967296/k"] {
            assert_eq!(Address::new(ObjectKind::Part, "Totals", bad).serves(), None, "{bad}");
        }
        let view = Address::view("Totals", "k");
        assert_eq!((view.serves(), view.viewed()), (None, view));
    }

    #[test]
    fn object_names_are_capped_whole_at_1024_bytes() {
        for kind in [ObjectKind::Aggregate, ObjectKind::View, ObjectKind::Policy] {
            let prefix = Address::new(kind, "Summary", "").object_name("Bank").len();
            let fits = Address::new(kind, "Summary", "k".repeat(MAX_OBJECT_NAME_LEN - prefix));
            assert_eq!(fits.object_name_len("Bank"), MAX_OBJECT_NAME_LEN);
            assert_eq!(fits.object_name("Bank").len(), MAX_OBJECT_NAME_LEN);
            assert_eq!(fits.check_object_name("Bank"), Ok(()));
            // The model name counts: one byte more, and the same key is over.
            let error = fits.check_object_name("Banks").unwrap_err();
            assert_eq!(error.bytes, MAX_OBJECT_NAME_LEN + 1);
            assert_eq!(error.address, format!("{kind}:Summary/{}…", "k".repeat(40)));
        }
        // Bytes, not characters; a short key is shown whole.
        let wide = Address::view("V", "é".repeat(510));
        assert_eq!(wide.object_name_len("M"), 1_029);
        assert!(wide.check_object_name("M").is_err());
        let error = Address::view("V", "short").check_object_name(&"M".repeat(1_100)).unwrap_err();
        assert_eq!(error.address, "view:V/short");
        assert_eq!(
            error.to_string(),
            "the object name of view:V/short is 1113 bytes, over the 1024-byte limit"
        );
    }
}
