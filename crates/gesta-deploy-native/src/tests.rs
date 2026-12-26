use super::*;
use gesta_core::{Vault, bindings::Binding};

pub(super) const KEY: &str = "lqji9ALgBg5kuWfHO6py1qV5ZtrRMGV29qytcvhQVtI";
const OTHER: &str = "iOs_h34TthLuyJ-3rqPIzJI1U9nmztYPVdPu_VvUT8Y";

pub(super) fn application(key: &str) -> Application {
    Application::new(
        Arc::new(Model::builder("Test").build().unwrap()),
        Handlers::default(),
        Plan::default(),
    )
    .secret(TOKEN_KEY, key)
}

#[test]
fn plan_reports_all_binding_conflicts_without_exposing_values_or_creating_files() {
    let temp = tempfile::tempdir().unwrap();
    let dir = temp.path().join("data");
    let model = Model::builder("Test").archive(Binding::new("HISTORY")).build().unwrap();
    let app = Application::new(Arc::new(model), Handlers::default(), Plan::default())
        .secret("GESTA_ADMIN", OTHER)
        .secret("OTHER", KEY)
        .secret("OTHER", OTHER);
    let error = app.check().unwrap_err();
    for name in [TOKEN_KEY, "GESTA_ADMIN", "OTHER", "HISTORY", "Duplicate", "Reserved"] {
        assert!(error.contains(name), "{error}");
    }
    assert!(!error.contains(OTHER) && !error.contains(KEY));
    assert!(app.open(&dir).is_err());
    assert!(!dir.exists());
}

#[test]
fn changing_signer_needs_overlap_even_after_an_interrupted_deployment() {
    let temp = tempfile::tempdir().unwrap();
    let dir = temp.path().join("data");
    let namespace = application(KEY).open(&dir).unwrap().namespace().to_owned();
    let next = || application(OTHER).secret(TOKEN_OLDER, KEY);
    assert!(application(OTHER).open(&dir).is_err());
    {
        let app = next();
        let stage = Stage::lock(&dir, &app.model).unwrap();
        let resolved = app.resolve().unwrap();
        Deployment::prepare(
            &stage,
            &app.model,
            resolved.manifest,
            resolved.identities,
            resolved.signing,
            None,
        )
        .unwrap();
    }
    assert!(application(KEY).open(&dir).is_err());
    assert_eq!(next().open(&dir).unwrap().namespace(), namespace);
    assert_eq!(application(OTHER).open(&dir).unwrap().namespace(), namespace);
    assert!(application(KEY).open(&dir).is_err());
}

#[test]
fn padded_root_cannot_duplicate_an_older_signer() {
    let model = Model::builder("Test").vault(Vault::root(Binding::new("ROOT"))).build().unwrap();
    let app = Application::new(Arc::new(model), Handlers::default(), Plan::default())
        .secret(TOKEN_KEY, KEY)
        .secret(TOKEN_OLDER, OTHER)
        .secret("ROOT", format!("{OTHER}="));
    let error = app.check().unwrap_err();
    assert!(error.contains("independent"));
    assert!(!error.contains(OTHER));
}

#[test]
fn vault_removal_and_retirement_without_completed_rotation_leave_overlap_reopenable() {
    let temp = tempfile::tempdir().unwrap();
    let dir = temp.path().join("data");
    let root = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
    let app = |active: &str, older: Option<&str>| {
        let vault = Vault::root(Binding::new("ROOT"));
        let vault = if older.is_some() { vault.older([Binding::new("OLD")]) } else { vault };
        let model = Model::builder("Test").vault(vault).build().unwrap();
        let app = Application::new(Arc::new(model), Handlers::default(), Plan::default())
            .secret(TOKEN_KEY, KEY)
            .secret("ROOT", active);
        match older {
            Some(value) => app.secret("OLD", value),
            None => app,
        }
    };
    let namespace = app(root, None).open(&dir).unwrap().namespace().to_owned();
    assert!(app(OTHER, None).open(&dir).is_err());
    drop(app(OTHER, Some(root)).open(&dir).unwrap());
    assert!(application(KEY).open(&dir).is_err());
    assert!(app(OTHER, None).open(&dir).is_err());
    assert_eq!(app(OTHER, Some(root)).open(&dir).unwrap().namespace(), namespace);
}
