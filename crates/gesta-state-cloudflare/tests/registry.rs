#[path = "registry/race.rs"]
mod race;
#[path = "../../gesta-iac-cloudflare/tests/support/mod.rs"]
mod support;

use std::future::poll_fn;
use std::rc::Rc;
use std::task::Poll;
use std::time::Duration;

use futures_util::future::{FutureExt, LocalBoxFuture};
use gesta_iac::StoreChoice;
use gesta_iac::identity::StageAddress;
use gesta_iac::registry::intent::{Intent, Reply, Request as Mutation};
use gesta_iac::registry::{Error as Refusal, Initialize, Register};
use gesta_iac::secrets::{Env, Secrets};
use gesta_state::http::{LEASE_HEADER, Request, Response};
use gesta_state::server::{Barrier, Server};
use gesta_state::sql::Value::Integer;
use gesta_state_client::registry::Error;
use gesta_state_client::{STATE_TOKEN, StateTransport, UrlStore};
use gesta_state_cloudflare::Opener;
use support::{Script, World};

const TOKEN: &str = "private-registry-token";
const ENDPOINT: &str = "https://gesta-state-team.acme.workers.dev";
const SCRIPT: &str = "gesta-state-team";

fn id<T: std::str::FromStr>(n: u32) -> T {
    format!("{n:032x}").parse().ok().unwrap()
}

async fn secrets() -> Secrets {
    let source = Env::from_fn(|key| (key == STATE_TOKEN).then(|| TOKEN.into()));
    Secrets::prepare(vec![source.into()]).await.unwrap()
}

struct Connection {
    server: Rc<Server>,
    hold_reply: Option<&'static str>,
    preview_only: bool,
}

// Poll each connection to the next scheduled delivery.
async fn barrier() {
    let mut paused = false;
    poll_fn(move |cx| {
        if paused {
            Poll::Ready(())
        } else {
            paused = true;
            cx.waker().wake_by_ref();
            Poll::Pending
        }
    })
    .await
}

impl StateTransport for Connection {
    fn send<'a>(&'a self, request: &'a Request) -> LocalBoxFuture<'a, Result<Response, String>> {
        Box::pin(async move {
            if self.preview_only && request.header_value(LEASE_HEADER).is_some() {
                assert!(request.path.ends_with("/lease/release"), "losing preview sent work");
            }
            let mut queue = self.server.queue().unwrap();
            assert!(queue.send(1, request.clone()));
            if request.path == "/v2/register" || request.path.ends_with("/lease") {
                barrier().await;
            }
            while queue.step(1).unwrap() != Barrier::Reply {}
            if self.hold_reply.is_some_and(|suffix| request.path.ends_with(suffix)) {
                barrier().await;
            }
            Ok(queue.receive(1).unwrap())
        })
    }

    fn sleep(&self, _: Duration) -> LocalBoxFuture<'static, ()> {
        Box::pin(async {})
    }
}

#[tokio::test]
async fn a_foreign_worker_never_receives_the_registry_token() {
    let world = World::default();
    world.cloud.scripts.borrow_mut().insert(SCRIPT.into(), Script::outside(&[]));
    let choice = "cloudflare:team".parse().unwrap();
    let error = Opener::new(world.api())
        .open_registry_with(&choice, &secrets().await, None, |_| -> Connection {
            panic!("contacted a foreign worker")
        })
        .await
        .unwrap_err();
    assert_eq!(error, Error::Endpoint);
    for sensitive in [TOKEN, SCRIPT, "acme", ENDPOINT] {
        assert!(!format!("{error:?} {error}").contains(sensitive));
    }
}

#[tokio::test]
async fn named_and_url_clients_race_then_reopen_the_winners_private_intent() {
    let world = World::default();
    let worker = Script::outside(&["gesta", "gesta:stack:gesta", "gesta:stage:state"]);
    world.cloud.scripts.borrow_mut().insert(SCRIPT.into(), worker);
    let opener = Opener::new(world.api());
    let name = "cloudflare:team".parse().unwrap();
    let url = StoreChoice::url(ENDPOINT).unwrap();
    let secrets = secrets().await;
    let server = Rc::new(Server::new_v2(TOKEN));
    server.set_now(1000);
    let connect = |endpoint: &str| {
        assert_eq!(endpoint, ENDPOINT);
        Connection { server: server.clone(), hold_reply: None, preview_only: false }
    };
    let named = opener
        .open_registry_with(&name, &secrets, None, |endpoint| Connection {
            hold_reply: Some("/v2/register"),
            ..connect(endpoint)
        })
        .await
        .unwrap();
    let root = tempfile::tempdir().unwrap();
    let init =
        Mutation::Initialize(Initialize { request: id(20), store: id(1), default_project: id(2) });
    named.send(Intent::prepare(root.path().join("init"), init).unwrap()).await.unwrap();
    let by_url = UrlStore
        .open_registry_with(&url, &secrets, Some(id(1)), |endpoint| Connection {
            hold_reply: Some("/lease"),
            ..connect(endpoint)
        })
        .await
        .unwrap();
    let wrong = opener.open_registry_with(&name, &secrets, Some(id(9)), connect).await.unwrap_err();
    assert_eq!(wrong, Error::Registry(Refusal::PinMismatch));
    let address: StageAddress = "default/web/prod".parse().unwrap();
    let first = named.lookup(&address).await.unwrap();
    let other = by_url.lookup(&address).await.unwrap();
    assert_eq!(first, other);
    assert_eq!((first.stack, first.binding), (None, None));
    let prepare = |path, n| {
        let request = Mutation::Register(Register {
            request: id(20 + n),
            store: first.metadata.store,
            expected_membership_generation: first.metadata.membership_generation,
            project: first.project.unwrap(),
            stack: id(n),
            stack_name: "web".into(),
            stage: id(n + 1),
            stage_name: "prod".into(),
        });
        Intent::prepare(root.path().join(path), request).unwrap()
    };
    {
        let mut winner = Box::pin(named.send(prepare("named", 3)));
        let mut loser = Box::pin(by_url.send(prepare("url", 5)));
        assert!(winner.as_mut().now_or_never().is_none());
        assert!(loser.as_mut().now_or_never().is_none());
        assert!(winner.as_mut().now_or_never().is_none());
        assert_eq!(loser.await, Err(Error::Registry(Refusal::StaleMembership)));
        // Drop the successful reply in flight, before the named client can consume it.
    }
    drop(named);
    let current = by_url.lookup(&address).await.unwrap();
    assert_eq!(current.metadata.membership_generation, 2);
    let binding = current.binding.unwrap();
    assert_eq!(binding.stage(), id(4));
    let reopened = opener
        .open_registry_with(&name, &secrets, Some(id(1)), |endpoint| Connection {
            preview_only: true,
            ..connect(endpoint)
        })
        .await
        .unwrap();
    let retry = Intent::reopen(root.path().join("named")).unwrap();
    assert_eq!(reopened.send(retry).await.unwrap(), Reply::Registered(binding.clone()));
    assert_eq!(reopened.discover().await.unwrap(), current.metadata);
    assert_eq!(reopened.list(None, 10, None).await.unwrap().items, std::slice::from_ref(&binding));
    race::deploy(&world, &binding, reopened, by_url, || {
        UrlStore.open_registry_with(&url, &secrets, Some(id(1)), connect)
    })
    .await;
    let stage = Some(binding.locator());
    for target in [None, stage] {
        assert_eq!(
            server
                .inspect(
                    target,
                    "SELECT reservations, pending IS NOT NULL, decision_head IS NOT NULL,
            (SELECT used FROM v2_capacity_pool), (SELECT count(*) FROM v2_capacity WHERE released=0)
            FROM v2_writer_work"
                )
                .unwrap(),
            [vec![Integer(0); 5]]
        );
    }
    assert_eq!(server.inspect(None,"SELECT count(*),sum(status='installed'),
        (SELECT count(*) FROM v2_copy_claims), (SELECT count(*) FROM v2_owner_transfers WHERE published=0)
        FROM v2_claims").unwrap(),[vec![Integer(1),Integer(1),Integer(0),Integer(0)]]);
    assert_eq!(server.inspect(stage,"SELECT count(*),sum(status='published'),
        (SELECT count(*) FROM v2_replacements), (SELECT count(*) FROM v2_operations WHERE operation IS NOT NULL)
        FROM v2_declarations").unwrap(),[vec![Integer(1),Integer(1),Integer(0),Integer(0)]]);
}
