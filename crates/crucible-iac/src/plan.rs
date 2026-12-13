//! Planning: what each resource needs, decided from its state row and its declared props.

use std::collections::BTreeMap;
use std::fmt;

use serde_json::Value as Json;

use crate::input::{Reference, pick, resolve_known};
use crate::names::StageId;
use crate::outputs::{Externals, Read, is_external};
use crate::resource::{Diff, Erased, Providers};
use crate::stack::{Declared, Stack};
use crate::state::{ResourceState, Status};
use crate::style::{Role, Styles};

/// What happens to a resource in a run.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Action {
    Noop,
    Create,
    Update,
    Replace {
        delete_first: bool,
    },
    /// No longer declared: deleted after every create, update and replace has succeeded.
    Delete,
    /// Old copies left by a replace, deleted after every create, update and replace has
    /// succeeded.
    Cleanup {
        copies: usize,
    },
}

impl fmt::Display for Action {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Noop => f.write_str("  no change"),
            Self::Create => f.write_str("+ create"),
            Self::Update => f.write_str("~ update"),
            Self::Replace { delete_first: false } => f.write_str("± replace"),
            Self::Replace { delete_first: true } => f.write_str("± replace (delete first)"),
            Self::Delete => f.write_str("- delete"),
            Self::Cleanup { copies: 1 } => f.write_str("- delete 1 old copy"),
            Self::Cleanup { copies } => write!(f, "- delete {copies} old copies"),
        }
    }
}

impl Action {
    /// The colour an action is shown in. A no-op only shows when it (un)protects: an update.
    pub(crate) fn role(self) -> Role {
        match self {
            Self::Noop | Self::Update => Role::Update,
            Self::Create => Role::Create,
            Self::Replace { .. } => Role::Replace,
            Self::Delete | Self::Cleanup { .. } => Role::Delete,
        }
    }

    /// How destructive an action is, for holding an apply to its plan: no change; then create or
    /// update; then replace; then delete-first replace (nothing of the resource exists while its
    /// new copy is made); then delete.
    pub(crate) fn severity(self) -> u8 {
        match self {
            Self::Noop => 0,
            Self::Create | Self::Update => 1,
            Self::Replace { delete_first: false } => 2,
            Self::Replace { delete_first: true } => 3,
            Self::Delete | Self::Cleanup { .. } => 4,
        }
    }
}

/// One line of a plan.
#[derive(Clone, Debug, PartialEq)]
pub struct Step {
    pub fqn: String,
    pub resource_type: String,
    pub action: Action,
    /// The status a crashed or failed run left the resource in, if it is resuming from one.
    pub resuming: Option<Status>,
    /// Values its props reference that are only known once an upstream change is applied, if
    /// `action` depended on them. The provider's diff saw them as
    /// [`Input::Ref`](crate::Input::Ref) and chose `action` anyway.
    pub unknown: Vec<Reference>,
    /// Its protection changes to this ([`Stack::protect`](crate::Stack::protect)).
    pub protect: Option<bool>,
}

/// What a run will do, made by [`Session::plan`](crate::Session::plan) or
/// [`Session::plan_destroy`](crate::Session::plan_destroy) and carried out by
/// [`Session::apply`](crate::Session::apply).
///
/// The plan is a ceiling for the apply. A step whose props reference values not known yet (see
/// [`Step::unknown`]) is decided again once they are, and may then do less than planned (an
/// update that turns out unchanged), never more: a step that would now need something more
/// destructive is refused, with [`StepResult::ExceedsPlan`](crate::StepResult::ExceedsPlan).
#[derive(Clone, Debug)]
pub struct Plan {
    pub(crate) stage: StageId,
    pub(crate) declared: Vec<Declared>,
    pub(crate) outputs: BTreeMap<String, Json>,
    /// What it read from other stages' outputs; the apply uses these values.
    pub(crate) externals: Externals,
    /// The rows the plan was made from; the apply refuses to run if they have changed.
    pub(crate) rows: Vec<ResourceState>,
    pub(crate) steps: Vec<Step>,
    pub(crate) destroy: bool,
}

/// Step counts by kind.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Summary {
    pub create: usize,
    pub update: usize,
    pub replace: usize,
    pub delete: usize,
    pub cleanup: usize,
    pub unchanged: usize,
}

impl Plan {
    pub fn stage(&self) -> &StageId {
        &self.stage
    }

    pub fn steps(&self) -> &[Step] {
        &self.steps
    }

    pub fn is_destroy(&self) -> bool {
        self.destroy
    }

    /// The other stages whose outputs the plan read ([`Stack::reference`]).
    pub fn reads(&self) -> &[Read] {
        &self.externals.reads
    }

    pub fn summary(&self) -> Summary {
        let mut summary = Summary::default();
        for step in &self.steps {
            match step.action {
                Action::Noop => summary.unchanged += 1,
                Action::Create => summary.create += 1,
                Action::Update => summary.update += 1,
                Action::Replace { .. } => summary.replace += 1,
                Action::Delete => summary.delete += 1,
                Action::Cleanup { .. } => summary.cleanup += 1,
            }
        }
        summary
    }

    /// Whether applying this plan would change anything: call a provider, or (un)protect.
    pub fn has_changes(&self) -> bool {
        self.steps.iter().any(|s| s.action != Action::Noop || s.protect.is_some())
    }
}

impl Plan {
    /// The plan as text, painted with `styles`. [`Display`](fmt::Display) is the plain render.
    pub fn render(&self, styles: Styles) -> String {
        let mut text = String::new();
        // Writing to a String cannot fail.
        let _ = self.write(&mut text, styles);
        text
    }

    fn write(&self, f: &mut impl fmt::Write, styles: Styles) -> fmt::Result {
        let what = if self.destroy { "Destroy" } else { "Plan" };
        writeln!(f, "{}", styles.paint(Role::Heading, format!("{what} for {}:", self.stage)))?;
        for read in &self.externals.reads {
            let names: Vec<String> = read
                .outputs
                .iter()
                .map(
                    |(name, secret)| {
                        if *secret { format!("{name} (secret)") } else { name.clone() }
                    },
                )
                .collect();
            let line = format!(
                "Reads {} (deployed {}): {}",
                read.stage,
                crate::cli::utc(read.deployed_at_ms),
                names.join(", ")
            );
            writeln!(f, "  {}", styles.paint(Role::Dim, line))?;
        }
        let width = self.steps.iter().map(|s| s.fqn.len()).max().unwrap_or(0);
        for step in self.steps.iter().filter(|s| s.action != Action::Noop || s.protect.is_some()) {
            let action = match (step.action, step.protect) {
                (Action::Noop, Some(true)) => "  protect".to_owned(),
                (Action::Noop, Some(false)) => "  unprotect".to_owned(),
                (action, _) => action.to_string(),
            };
            let action = styles.paint(step.action.role(), format!("{action:<28}"));
            write!(f, "  {action} {:<width$}  {}", step.fqn, step.resource_type)?;
            match (step.action, step.protect) {
                (Action::Noop, _) | (_, None) => {}
                (_, Some(true)) => write!(f, "  (and protect)")?,
                (_, Some(false)) => write!(f, "  (and unprotect)")?,
            }
            if let Some(status) = step.resuming {
                let note = format!("(resuming: left {status:?})");
                write!(f, "  {}", styles.paint(Role::Warning, note))?;
            }
            if !step.unknown.is_empty() {
                let names: Vec<String> = step.unknown.iter().map(ToString::to_string).collect();
                let note = format!("(known after apply: {})", names.join(", "));
                write!(f, "  {}", styles.paint(Role::Dim, note))?;
            }
            writeln!(f)?;
        }
        let s = self.summary();
        if !self.has_changes() {
            let note = format!("No changes ({} unchanged).", s.unchanged);
            return writeln!(f, "  {}", styles.paint(Role::Dim, note));
        }
        write!(
            f,
            "{} to create, {} to update, {} to replace, {} to delete",
            s.create, s.update, s.replace, s.delete
        )?;
        if s.cleanup > 0 {
            write!(f, ", {} with old copies to delete", s.cleanup)?;
        }
        writeln!(f, ", {} unchanged.", s.unchanged)
    }
}

impl fmt::Display for Plan {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.write(f, Styles::PLAIN)
    }
}

/// What a declared resource needs, given its row and its resolved props.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Decision {
    Noop,
    /// Create; `reuse` keeps the row's instance id (resuming an interrupted create, or recreating
    /// a resource whose delete was interrupted), so the provider can find what was half made.
    Create {
        reuse: bool,
    },
    Update,
    /// Replace; `resume` carries on the row's interrupted replace (same new instance id, same old
    /// copies), otherwise the current copy joins the old copies and a fresh instance is made.
    Replace {
        delete_first: bool,
        resume: bool,
    },
}

impl Decision {
    pub(crate) fn action(self) -> Action {
        match self {
            Self::Noop => Action::Noop,
            Self::Create { .. } => Action::Create,
            Self::Update => Action::Update,
            Self::Replace { delete_first, .. } => Action::Replace { delete_first },
        }
    }
}

/// Decide what a declared resource needs. While planning, `news` may still hold references to
/// values not known yet; the provider's diff sees them as [`Input::Ref`](crate::Input::Ref).
pub(crate) fn decide(
    provider: &dyn Erased,
    row: Option<&ResourceState>,
    news: &Json,
) -> Result<Decision, String> {
    let Some(row) = row else {
        return Ok(Decision::Create { reuse: false });
    };
    if row.status == Status::Deleting {
        return Ok(Decision::Create { reuse: true });
    }
    // A copy whose create or replace was interrupted has no known attributes.
    let attrs = match row.status {
        Status::Creating | Status::Replacing => None,
        _ => row.attrs.as_ref(),
    };
    let diff = provider.diff(news, &row.props, attrs)?;
    let decision = match (row.status, diff) {
        (_, Diff::Replace { delete_first }) => Decision::Replace { delete_first, resume: false },
        (Status::Creating, _) => Decision::Create { reuse: true },
        (Status::Updating, _) => Decision::Update,
        (Status::Replacing, _) => {
            Decision::Replace { delete_first: row.delete_first, resume: true }
        }
        (_, Diff::Noop) => Decision::Noop,
        (_, Diff::Update) => Decision::Update,
    };
    Ok(decision)
}

fn resuming(status: Status) -> Option<Status> {
    match status {
        Status::Creating | Status::Updating | Status::Replacing | Status::Deleting => Some(status),
        Status::Created | Status::Updated | Status::Replaced => None,
    }
}

/// Plan `stack` (or, with `None`, the destruction of everything in `rows`).
pub(crate) fn plan(
    providers: &Providers,
    stage: &StageId,
    stack: Option<&Stack>,
    rows: Vec<ResourceState>,
    externals: Externals,
) -> Result<Plan, Vec<String>> {
    let mut errors: Vec<String> = stack.map(|s| s.errors().to_vec()).unwrap_or_default();
    errors.extend(
        providers.duplicates().iter().map(|t| format!("two providers are registered for {t}")),
    );
    let declared: Vec<Declared> = stack.map(|s| s.resources().to_vec()).unwrap_or_default();
    let by_fqn: BTreeMap<&str, &ResourceState> = rows.iter().map(|r| (r.fqn.as_str(), r)).collect();

    let mut actions: BTreeMap<&str, Action> = BTreeMap::new();
    let mut steps = Vec::new();
    for resource in &declared {
        let row = by_fqn.get(resource.fqn.as_str()).copied();
        let Some(provider) = providers.get(resource.resource_type) else {
            errors.push(format!(
                "no provider is registered for {} (resource {:?})",
                resource.resource_type, resource.fqn
            ));
            continue;
        };
        if let Some(row) = row
            && row.resource_type != resource.resource_type
        {
            errors.push(format!(
                "resource {:?} is a {} in state but is declared as a {}; give it another id, or \
                 remove it in one deploy and add it back in the next",
                resource.fqn, row.resource_type, resource.resource_type
            ));
            continue;
        }
        // References resolve now only to upstreams whose attributes cannot change in this run.
        let known = |reference: &Reference| -> bool {
            // Another stage's outputs were read before planning: a reference that did not
            // resolve is already a plan error.
            if is_external(reference) {
                return externals.values.contains_key(reference);
            }
            let Some(up_row) = by_fqn.get(reference.fqn.as_str()) else {
                return false;
            };
            match actions.get(reference.fqn.as_str()) {
                Some(Action::Noop) => true,
                Some(Action::Update) => providers
                    .get(&up_row.resource_type)
                    .zip(reference.path.first())
                    .is_some_and(|(p, key)| p.stable_attrs().contains(&key.as_str())),
                _ => false,
            }
        };
        let lookup = |reference: &Reference| -> Option<Json> {
            if !known(reference) {
                return None;
            }
            if is_external(reference) {
                return externals.get(reference);
            }
            let attrs = by_fqn.get(reference.fqn.as_str())?.attrs.as_ref()?;
            pick(attrs, &reference.path).cloned()
        };
        let (news, unknown) = resolve_known(&resource.props, &lookup);
        // A reference into a settled upstream that still did not resolve names a missing attribute.
        if let Some(reference) = unknown.iter().find(|r| known(r)) {
            errors.push(format!(
                "{:?} references {reference}, which {:?} does not have",
                resource.fqn, reference.fqn
            ));
            continue;
        }
        // Without a row (or with one being deleted) the action is a create whatever the props are,
        // so nothing unknown can change it.
        let unknown = match row {
            Some(row) if row.status != Status::Deleting => unknown,
            _ => Vec::new(),
        };
        let action = match decide(provider, row, &news) {
            Ok(decision) => decision.action(),
            Err(e) => {
                errors.push(format!("cannot diff {:?}: {e}", resource.fqn));
                continue;
            }
        };
        let was_protected = row.is_some_and(|r| r.protected);
        if matches!(action, Action::Replace { .. }) && (was_protected || resource.protected) {
            errors.push(format!(
                "{:?} is protected, and its change needs a replace, which deletes its current \
                 copy; unprotect it first (deploy without `protect`, or run `unprotect`)",
                resource.fqn
            ));
            continue;
        }
        actions.insert(&resource.fqn, action);
        steps.push(Step {
            fqn: resource.fqn.clone(),
            resource_type: resource.resource_type.to_owned(),
            action,
            resuming: row.and_then(|r| resuming(r.status)),
            unknown,
            protect: row.filter(|r| r.protected != resource.protected).map(|_| resource.protected),
        });
    }

    for row in &rows {
        let is_declared = declared.iter().any(|d| d.fqn == row.fqn);
        if is_declared && row.old.is_empty() {
            continue;
        }
        if providers.get(&row.resource_type).is_none() {
            errors.push(format!(
                "no provider is registered for {} (resource {:?} in state); it is needed to \
                 delete it",
                row.resource_type, row.fqn
            ));
            continue;
        }
        if !is_declared && row.protected {
            let why = if stack.is_some() { "is no longer declared" } else { "would be destroyed" };
            errors.push(format!(
                "{:?} is protected, and {why}; to delete it, unprotect it first (deploy it \
                 without `protect`, or run `unprotect`)",
                row.fqn
            ));
            continue;
        }
        let (action, resuming) = if is_declared {
            (Action::Cleanup { copies: row.old.len() }, None)
        } else {
            (Action::Delete, resuming(row.status))
        };
        steps.push(Step {
            fqn: row.fqn.clone(),
            resource_type: row.resource_type.clone(),
            action,
            resuming,
            unknown: Vec::new(),
            protect: None,
        });
    }

    if !errors.is_empty() {
        return Err(errors);
    }
    Ok(Plan {
        stage: stage.clone(),
        declared,
        outputs: stack.map(|s| s.outputs().clone()).unwrap_or_default(),
        externals,
        rows,
        steps,
        destroy: stack.is_none(),
    })
}
