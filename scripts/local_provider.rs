// The rehearsal copies the packaged provider's fake account alongside this binary.
mod support;

use std::process::ExitCode;

use gesta_iac::{Action, LocalFileStore, Stack};
use gesta_iac_cloudflare::{D1Database, Module, Runner, WorkerScript};
use support::{World, run};

const COUNTER: &str = r#"
import { DurableObject } from 'cloudflare:workers';

export class Counter extends DurableObject {
  fetch() {
    const sql = this.ctx.storage.sql;
    sql.exec('CREATE TABLE IF NOT EXISTS counter (id INTEGER PRIMARY KEY, n INTEGER NOT NULL)');
    const row = sql.exec(`INSERT INTO counter VALUES (1, 1)
      ON CONFLICT(id) DO UPDATE SET n = n + 1 RETURNING n`).one();
    return Response.json(row.n);
  }
}

export default {
  fetch(request, env) {
    return env.COUNTER.getByName('shared').fetch(request);
  }
};
"#;

fn program(stack: &mut Stack) {
    let worker = WorkerScript::new(Module::text("index.js", COUNTER), "2026-11-01")
        .durable_object("COUNTER", "Counter")
        .workers_dev(true);
    stack.add("counter", worker);
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> ExitCode {
    if std::env::args_os().len() > 1 {
        return Runner::new("counter").run(program).await;
    }
    let world = World::default();
    let engine = || world.engine_on(LocalFileStore::new("state"), &world.api());
    let resources = |stack: &mut Stack| {
        stack.add("db", D1Database::default());
        program(stack);
    };
    let (plan, report) = run(&engine(), Some(&resources)).unwrap();
    assert!(plan.steps().iter().all(|step| step.action == Action::Create));
    assert!(report.succeeded());
    assert!(world.cloud.shape().iter().any(|item| item.starts_with("d1 app-test-db ")));
    let namespaces = world.cloud.namespaces.borrow().all.clone();
    assert!(namespaces.values().any(|ns| ns.class == "Counter" && ns.sqlite));
    let (plan, _) = run(&engine(), Some(&resources)).unwrap();
    assert!(!plan.has_changes(), "{plan}");
    assert_eq!(world.cloud.namespaces.borrow().all, namespaces);
    ExitCode::SUCCESS
}
