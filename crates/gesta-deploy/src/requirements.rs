//! Compare a model with binding capabilities, without seeing any resource handles or values.

use std::collections::BTreeMap;

use gesta_core::{BindingKind, Manifest, RequiredBinding};

pub const TOKEN_KEY: &str = "GESTA_TOKEN_KEY";
pub const TOKEN_OLDER: &str = "GESTA_TOKEN_OLDER";

/// A direct secret is available synchronously. A stored secret requires a lookup.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Capability {
    Direct(BindingKind),
    StoredSecret,
    /// A target-specific binding, such as a plain variable.
    Other,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Problem {
    Missing,
    Duplicate,
    WrongKind,
    WrongDialect,
    NeedsDirectSecret,
    Reserved,
}

/// A problem borrows the manifest's consumer list. Extra bindings have no consumers.
#[derive(Debug, PartialEq, Eq)]
pub struct Issue<'a> {
    pub name: &'a str,
    pub expected: Option<BindingKind>,
    pub used_by: &'a [String],
    pub problem: Problem,
}

#[derive(Default)]
struct Slot<'a> {
    requirement: Option<&'a RequiredBinding>,
    vault: bool,
    reserved: bool,
    supplied: usize,
}

impl Slot<'_> {
    fn expected(&self, name: &str) -> Option<BindingKind> {
        if self.vault || matches!(name, TOKEN_KEY | TOKEN_OLDER) {
            Some(BindingKind::Secret)
        } else {
            self.requirement.map(|r| r.kind)
        }
    }
}

/// Check all bindings, including duplicates among extras. `reserved` names belong to
/// the target itself and cannot be used by the model or supplied by the application.
/// Signing is mandatory even for manifests predating the signing requirement.
pub fn validate<'a>(
    manifest: &'a Manifest,
    supplied: impl IntoIterator<Item = (&'a str, Capability)>,
    reserved: impl IntoIterator<Item = &'a str>,
) -> Vec<Issue<'a>> {
    let mut slots = BTreeMap::<&str, Slot<'a>>::new();
    let mut issues = Vec::new();
    let mut report = |name: &'a str, slot: &Slot<'a>, problem| {
        issues.push(Issue {
            name,
            expected: slot.expected(name),
            used_by: slot.requirement.map_or(&[], |r| r.used_by.as_slice()),
            problem,
        });
    };
    slots.entry(TOKEN_KEY).or_default();
    for name in reserved {
        slots.entry(name).or_default().reserved = true;
    }
    for required in &manifest.bindings {
        let slot = slots.entry(&required.name).or_default();
        if slot.requirement.is_some() {
            report(&required.name, slot, Problem::Duplicate);
        } else {
            slot.requirement = Some(required);
        }
    }
    if let Some(vault) = &manifest.vault {
        for root in std::iter::once(&vault.root).chain(&vault.older) {
            let slot = slots.entry(root).or_default();
            if slot.vault {
                report(root, slot, Problem::Duplicate);
            }
            slot.vault = true;
        }
    }
    for (name, capability) in supplied {
        let slot = slots.entry(name).or_default();
        slot.supplied += 1;
        if slot.supplied == 2 {
            report(name, slot, Problem::Duplicate);
        }
        let Some(expected) = slot.expected(name) else { continue };
        if matches!(name, TOKEN_KEY | TOKEN_OLDER)
            && capability != Capability::Direct(BindingKind::Secret)
        {
            report(name, slot, Problem::NeedsDirectSecret);
            continue;
        }
        match capability {
            Capability::Direct(kind) if kind == expected => {}
            Capability::StoredSecret if expected == BindingKind::Secret => {}
            Capability::Direct(BindingKind::Sql(_)) if matches!(expected, BindingKind::Sql(_)) => {
                report(name, slot, Problem::WrongDialect);
            }
            _ => report(name, slot, Problem::WrongKind),
        }
    }
    for (name, slot) in slots {
        let token = matches!(name, TOKEN_KEY | TOKEN_OLDER);
        if (slot.reserved && (slot.supplied > 0 || slot.expected(name).is_some()))
            || (token && slot.vault)
            || ((token || slot.vault)
                && slot.requirement.is_some_and(|r| r.kind != BindingKind::Secret))
        {
            report(name, &slot, Problem::Reserved);
        } else if slot.supplied == 0 && name != TOKEN_OLDER && slot.expected(name).is_some() {
            report(name, &slot, Problem::Missing);
        }
    }
    issues.sort_by_key(|issue| issue.name);
    issues
}

#[cfg(test)]
mod tests {
    use gesta_core::{Dialect, VaultManifest};

    use super::*;
    use Capability::{Direct, Other, StoredSecret};

    fn manifest() -> Manifest {
        let binding = |name: &str, kind| RequiredBinding {
            name: name.into(),
            kind,
            used_by: vec!["first".into(), "second".into()],
        };
        Manifest {
            model: "Test".into(),
            class_name: "TestDomain".into(),
            binding: "DOMAIN".into(),
            wire_rev: gesta_core::WIRE_REV,
            aggregates: vec![],
            views: vec![],
            policies: vec![],
            projections: vec![],
            vault: Some(VaultManifest { root: "ROOT".into(), older: vec!["OLD".into()] }),
            bindings: vec![
                binding("ARCHIVE", BindingKind::BlobStore),
                binding("DB", BindingKind::Sql(Dialect::Postgres)),
                binding("OLD", BindingKind::Secret),
                binding("ROOT", BindingKind::Secret),
            ],
        }
    }

    #[test]
    fn collect_conflicts_in_name_order_including_extras_and_optional_verification() {
        let model = manifest();
        let issues = validate(
            &model,
            [
                ("ROOT", Other),
                (TOKEN_OLDER, StoredSecret),
                ("DOMAIN", Other),
                ("OLD", StoredSecret),
                ("DB", Direct(BindingKind::Sql(Dialect::Sqlite))),
                ("DB", Direct(BindingKind::Queue)),
                ("EXTRA", Other),
                ("EXTRA", Other),
            ],
            ["DOMAIN"],
        );
        assert_eq!(
            issues.iter().map(|i| (i.name, i.problem)).collect::<Vec<_>>(),
            [
                ("ARCHIVE", Problem::Missing),
                ("DB", Problem::WrongDialect),
                ("DB", Problem::Duplicate),
                ("DB", Problem::WrongKind),
                ("DOMAIN", Problem::Reserved),
                ("EXTRA", Problem::Duplicate),
                (TOKEN_KEY, Problem::Missing),
                (TOKEN_OLDER, Problem::NeedsDirectSecret),
                ("ROOT", Problem::WrongKind),
            ]
        );
        assert_eq!(issues[1].used_by, ["first", "second"]);
    }

    #[test]
    fn roles_depend_on_names_and_vault_not_consumer_text() {
        let mut model = manifest();
        let supplied = [
            ("DB", Direct(BindingKind::Sql(Dialect::Postgres))),
            ("ARCHIVE", Direct(BindingKind::BlobStore)),
            ("ROOT", StoredSecret),
            ("OLD", Direct(BindingKind::Secret)),
            (TOKEN_KEY, Direct(BindingKind::Secret)),
            ("EXTRA", Other),
        ];
        assert!(validate(&model, supplied, []).is_empty());
        model.vault.as_mut().unwrap().older.push(TOKEN_OLDER.into());
        let issues = validate(&model, supplied, []);
        assert_eq!(issues[0].name, TOKEN_OLDER);
        assert_eq!(issues[0].problem, Problem::Reserved);
    }
}
