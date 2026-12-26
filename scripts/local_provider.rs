// The rehearsal copies the packaged provider's fake account alongside this binary.
mod support;

use gesta_iac::{Action, LocalFileStore};
use gesta_iac_cloudflare::D1Database;
use support::{World, run};

fn main() {
    let world = World::default();
    let engine = || world.engine_on(LocalFileStore::new("state"), &world.api());
    let program = |stack: &mut gesta_iac::Stack| {
        stack.add("db", D1Database::default());
    };
    let (plan, report) = run(&engine(), Some(&program)).unwrap();
    assert_eq!(plan.steps()[0].action, Action::Create);
    assert!(report.succeeded());
    assert!(world.cloud.shape().iter().any(|item| item.starts_with("d1 app-test-db ")));
    let (plan, _) = run(&engine(), Some(&program)).unwrap();
    assert!(!plan.has_changes(), "{plan}");
}
