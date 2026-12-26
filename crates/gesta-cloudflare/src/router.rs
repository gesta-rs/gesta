use futures_util::StreamExt;
use gesta_core::Context;
use gesta_core::{Address, Json, Model, StoredEvent, StreamId};
use gesta_host::{
    CaughtUp, CompactionStatus, DeadLetter, LaneChange, ProjectionRead, ProjectionStatus, Resume,
    RunStatus, Token, Touched,
    follow::HotStatus,
    http::{self, Adapter, Failure, VaultAdmin},
    watch::{Cursor, Mode},
};

use crate::Client;
pub use gesta_host::http::{AFTER, CORRELATION_ID, IDEMPOTENCY_KEY};
use worker::{Method, Request, Response, Url};

/// A ready-made HTTP front for a model.
///
/// | route | answers |
/// |---|---|
/// | `POST /cmd/{aggregate}/{id}/{command}` + `Idempotency-Key`, body = command JSON | `200` accepted, `422` rejected, `409` id reused; body = the outcome |
/// | `POST /decide/{decision}` + `Idempotency-Key`, body = the decision's command JSON | as a command: `200` accepted (the receipt's `parts` name each instance's events), `422` rejected, `409` id reused. `503` `Held` or `Pending` with `Retry-After: 1`, or `Contended`: send it again with the same key |
/// | `POST /_gesta/tokens/merge`, body `{"left":"…","right":"…"}` | `200` `{"token":"…"}` signed for both dependencies. The empty string means no dependency. `400` for an invalid token or a body over 32,896 bytes. This is a client route, not an admin route |
/// | `GET /view/{view}/{key}` | `200` `{version, state}` |
/// | `GET /view/{view}/{key}?after={token}` | as above once the key reflects the commands whose receipts carried `token` (merged tokens wait for all); `202` with the state so far if `GESTA_READ_WAIT_MS` runs out, or at once for an overflowed token (a receipt's `token_overflowed`) |
/// | `GET /view/{view}/{key}?reveal=1` (with `after` or without) | as above, each sealed value in the state replaced by its plaintext, or by its `forgotten` form. Only with [`Router::reveal_views`]: `400` without it, `403` when its hook refuses, `502` naming the subject when a value cannot be revealed |
/// | `GET /projection/{name}?after={token}` | `200` `{caught_up: true, skipped}` once projection `name` (SQL or handler) holds every event `token` lists for it: each stream's source is asked, and waits up to `GESTA_READ_WAIT_MS`. `skipped` names the events dead-lettered on their way instead (`{stream, seq}`). A source that has not committed through the requested position is not caught up, even if it has never been written. `202` `{caught_up: false, stopped}` if the wait runs out first, `stopped` naming the streams whose lane to a handler is stopped, or at once for an overflowed token. `400` without a token, for an invalid one, or for one naming more than [`gesta_host::MAX_PROJECTED_STREAMS`] (32) of the projection's streams; `404` for a projection the model lacks. Only with [`Router::projection_reads`]: `404` without it, `403` when its hook refuses |
/// | `GET /watch/view/{view}/{key}?mode=&cursor=&after=` + `Upgrade: websocket` | `101` a WebSocket that pushes the key's frames ([`gesta_host::watch::Frame`]) as JSON text. `mode=state` (the default) sends the state after each change; `mode=events` replays the key's inbox, then follows it, only with [`Router::watch_view_events`] (`404` without it, `403` when its hook refuses): an inbox holds its sources' events. `cursor` resumes after the last frame the client holds; `after={token}`, on a state watch only, waits as a read after a token does, and the first frame says whether the key caught up. `400` for a bad mode, cursor or token or a cursor past the log's end; `426` without the upgrade; `503` + `Retry-After` while a refold runs or when the object holds `GESTA_WATCH_MAX_SOCKETS` sockets. The socket accepts only `ping` (answered `pong`; anything else closes it with `1003`) and closes with `4001` at `GESTA_WATCH_MAX_AGE_MS`, or `1011` when a push fails: reconnect with the cursor |
/// | `GET /watch/aggregate/{aggregate}/{id}?mode=&cursor=` + `Upgrade: websocket` | as above, for an aggregate instance and its event log. Only with [`Router::watch_aggregates`]: `404` without it, `403` when its hook refuses |
/// | `POST /rewrite/{aggregate}/{id}/{rewrite}` + `Idempotency-Key` (the rewrite's id), body = the rewrite's input JSON | the instance's history rewritten ([`gesta_core::Rewrite`]). `200` done (the receipt), `202` still running after `GESTA_READ_WAIT_MS` (its progress: send it again with the same key), `422` failed (stopped at an event it could not rewrite, or by a rollback), `409` the id was used for another rewrite. `404` for a rewrite the aggregate does not have; `503` `Rewriting` while another rewrite runs, `Held`, or `Undeclared` while a consumer that may hold copies is not declared by this build, with `Retry-After`. Only with [`Router::rewrites`]: `404` without it, `403` when its hook refuses |
/// | `POST /delete/{aggregate}/{id}` + `Idempotency-Key` | the instance deleted ([`gesta_core::DELETE_REWRITE`]), answered as a rewrite. `404` for an aggregate not declared `.deletable()`. Only with [`Router::rewrites`], whose hook is asked with the rewrite `$delete` |
///
/// With [`Router::admin`], also the routes below. They expose every object's state: enable them
/// only for tests and operators. `{kind}` is `agg`, `view`, `policy` or `saga`, or `part` for one
/// partition of a split view's key, whose `{key}` is `{number}/{key}`.
///
/// | admin route | answers |
/// |---|---|
/// | `GET /_gesta/manifest` | `200` the model's manifest |
/// | `GET /_gesta/read/{kind}/{name}/{key}` | `200` the object's version and state |
/// | `GET /_gesta/dead/{kind}/{name}/{key}` | `200` the object's dead letters |
/// | `GET /_gesta/pending/{kind}/{name}/{key}` | `200` `{pending}`: messages waiting in its outbox |
/// | `GET /_gesta/storage/{kind}/{name}/{key}` | `200` `{bytes}`: the storage it uses |
/// | `GET /_gesta/events/{aggregate}/{id}?after=&limit=` | `200` its history after `after` (default 0), at most `limit` events (default 1000), as stored: archived segments, then local rows |
/// | `POST /_gesta/backfill/{view\|projection}/{name}` | `202` the backfill run's status, once started (or, over a complete run, another round begun); safe to repeat. `409` if the run has another plan, `404` for an unknown consumer |
/// | `GET /_gesta/backfill/{view\|projection}/{name}` | `200` the run's status: `idle`, `discovering`, `merging` or `complete`, each pass's counts and times, late sources, up to 20 hot keys |
/// | `POST /_gesta/rewrite/{rewrite}?run={run}` (body: the input) | `202` the rewrite run's status, once started; begun again with its input, it changes nothing. `409` if the run has other input, `404` for a rewrite the model lacks, `400` without `run`, for a run name outside 1 to 64 of `[a-z0-9-]` or input the rewrite cannot read |
/// | `POST /_gesta/rewrite/{rewrite}/close?run={run}` (no body) | Remove the completed run's input from the directory. `202` while closing, `200` once closed. Safe to repeat. `409` before completion, `400` for a missing run id or malformed name, `404` for an unknown rewrite. Once closed, later listings miss the run. Already queued rewrites can still arrive |
/// | `GET /_gesta/rewrite/{rewrite}?run={run}` | `200` the rewrite run's status: `idle`, `rewriting`, `complete`, `closing` or `closed`. Closing preserves instances reached, events changed, instances failed (`passes[0].counts`), up to 20 failures (each instance, and why in fixed words) and the original `finished` time. `closed_at` records when the directory finished closing |
/// | `GET /_gesta/projection/{name}` | `200` the projection's status ([`gesta_host::ProjectionStatus`]): `stopped` lanes and `open` breakers, with the first 1,000 in `lanes` (stream, lane, state, entry, error and since when). `unavailable` counts reported outages, with the first 1,000 in `outages` (stream, lane, `since`). Both lists are oldest first. Reports arrive asynchronously. An idle lane cannot detect an outage. `404` for a projection the model lacks |
/// | `POST /_gesta/projection/{name}/stopped?stream={aggregate}/{id}&action=replay\|skip` | `200` `{lane, change: "resumed"}`: `replay` gives the entry the stream's lane to handler `name` stopped behind fresh attempts and drops its dead letter; `skip` drops it, its dead letter kept, and the lane carries on. `409` `NotStopped` when the lane is not stopped, `400` for a bad stream or action, `404` for a projection the model lacks |
/// | `POST /_gesta/touch`, body `{"ids": [...]}` | `200` `{touched, missing}`: wakes each object by its Durable Object id, at most 100; an id with no object behind it creates none |
/// | `POST /_gesta/vault/bootstrap`, body `{model, namespace, ids, authoritative?, verify?}` | `200` `{registered}`: probe up to 100 Durable Object ids and index their key holders. `authoritative: true` requires each id to be a holder. After importing an authoritative inventory, attest it separately with `ids: []` and `verify: true`. A listing alone cannot establish coverage. Import invalidates previous rotation evidence |
/// | `POST /_gesta/vault/rotate/start`, body `{run, epoch, target}` | `200` rotation status. Start a pass from the current epoch to the loaded active root id, or resume the same pass. `409` for a conflicting run or epoch |
/// | `GET /_gesta/vault/rotate/status` | `200` the model, namespace, run, epoch, source and target root ids, active root id and binding ids, shards advanced and scanned, completion, `inventory_unverified` and failure category. Completion alone does not authorize removing a root |
/// | `POST /_gesta/reveal`, body `{"sealed": [...]}` | `200` `{"revealed": [...]}`: what each sealed value holds, in order ([`gesta_host::Domain::reveal`]) |
/// | `POST /_gesta/forget/{subject}` | `200` `{}`: the named subject is forgotten, for good ([`gesta_host::Domain::forget`]); `400` for a malformed subject or a model without a vault |
/// | `POST /_gesta/compact/{aggregate}/{id}` | `200` the instance compacted ([`gesta_core::Compaction`]): its history rolled up into events that rebuild its state, and what they stand for removed in the background. Asked again with nothing appended since, it answers the same. `422` if the roll-up does not rebuild the state, `404` for an aggregate the model declares no compaction for, `503` while the instance is held, rewriting or refolding, with `Retry-After` |
/// | `GET /_gesta/compact/{aggregate}/{id}` | `200` how its compaction stands: `version`, `base` (the version last rolled up), `floor` (the last position removed), `removing`, `removed` (events, in all), `holders` (consumers that hold copies of them), and, if set, `pinned` (what keeps the rest) and `error` (why the last step failed) |
/// | `GET /_gesta/hot/{view}/{key}` | `200` the key's `relays` (the numbers of those it sends its state to) and, for a split view, `parts`: each partition's last report (`part`, `rev`, `version`, `rewrites`, `merging`, and `at`, when the partition made it, in ms) |
/// | `POST /_gesta/rewrite/{aggregate}/{id}/{rewrite}`, `POST /_gesta/delete/{aggregate}/{id}` (`Idempotency-Key`) | as `POST /rewrite` and `POST /delete`, asking no hook |
///
/// Ids and keys are URL path segments: percent-encode them (they may contain `/`). An id or key
/// that makes an object name over [`gesta_core::MAX_OBJECT_NAME_LEN`] bytes (1,024, counting
/// `{model}.{kind}:{name}/`) answers `400` before any object is reached.
pub struct Router<'a>(http::Router<'a, Client>);
impl<'a> Router<'a> {
    pub fn new(client: &'a Client) -> Self {
        Self(http::Router::new(client))
    }
    /// Serve `GET /projection/{name}?after={token}` to requests `hook(request, projection,
    /// streams)` allows, and `403` to the rest. Without it, the route answers `404`. `streams`
    /// are every stream the verified token names for the projection, at most
    /// [`gesta_host::MAX_PROJECTED_STREAMS`]. A signature does not grant access. Allow only
    /// callers entitled to know whether each lane is behind, stopped or dead-lettered an event.
    pub fn projection_reads(self, hook: impl Fn(&Request, &str, &[StreamId]) -> bool + 'a) -> Self {
        Self(self.0.projection_reads(hook))
    }

    /// Serve `POST /rewrite/{aggregate}/{id}/{rewrite}` and `POST /delete/{aggregate}/{id}` to
    /// requests `hook(request, aggregate, id, rewrite)` allows (`rewrite` is `$delete` for a
    /// delete), and `403` to the rest. Without it, both routes answer `404`. A rewrite changes
    /// stored history for good, and a delete removes it: allow only callers entitled to that.
    pub fn rewrites(self, hook: impl Fn(&Request, &str, &str, &str) -> bool + 'a) -> Self {
        Self(self.0.rewrites(hook))
    }

    /// Answer `GET /view/{view}/{key}?reveal=1` with each sealed value in the state revealed,
    /// when `hook(request, view, key)` allows it: the app's authorization. Each distinct subject
    /// in the state costs one call to its holder.
    pub fn reveal_views(self, hook: impl Fn(&Request, &str, &str) -> bool + 'a) -> Self {
        Self(self.0.reveal_views(hook))
    }

    /// Serve `GET /watch/aggregate/{aggregate}/{id}` to requests `hook(request, aggregate, id)`
    /// allows, and `403` to the rest. Without it, the route answers `404`. An aggregate's watch
    /// shows every event it stores: allow only callers entitled to the whole stream.
    pub fn watch_aggregates(self, hook: impl Fn(&Request, &str, &str) -> bool + 'a) -> Self {
        Self(self.0.watch_aggregates(hook))
    }

    /// Serve `GET /watch/view/{view}/{key}?mode=events` to requests `hook(request, view, key)`
    /// allows, and `403` to the rest. Without it, an events watch of a view answers `404`; a
    /// state watch needs no hook, since it shows what a read shows. A key's inbox holds the
    /// events of every source that feeds it, unfolded: for a view keyed by its source, the
    /// source's whole stream. Allow only callers entitled to those events.
    pub fn watch_view_events(self, hook: impl Fn(&Request, &str, &str) -> bool + 'a) -> Self {
        Self(self.0.watch_view_events(hook))
    }

    /// Expose the admin routes. `POST /_gesta/tokens/merge` needs no admin access.
    pub fn admin(self, enabled: bool) -> Self {
        Self(self.0.admin(enabled))
    }

    /// Context passed to `decide` with every command (e.g. the authenticated actor). It is part
    /// of the idempotency fingerprint, so derive it from the request's credentials, never from
    /// per-attempt data.
    pub fn context(self, context: Context) -> Self {
        Self(self.0.context(context))
    }

    pub async fn serve(&self, req: Request) -> worker::Result<Response> {
        self.0.serve(req).await
    }
}
impl Adapter for Client {
    type Request = Request;
    type Upgrade = Response;
    type Output = worker::Result<Response>;
    fn respond(response: http::Response<Response>) -> Self::Output {
        match response {
            http::Response::Upgrade(response) => Ok(response),
            http::Response::Json(reply) => {
                let response = Response::from_bytes(reply.bytes)?.with_status(reply.status);
                response.headers().set("content-type", "application/json")?;
                if let Some(seconds) = reply.retry_after {
                    response.headers().set("retry-after", &seconds.to_string())?;
                }
                if reply.no_store {
                    response.headers().set("cache-control", "no-store")?;
                }
                Ok(response)
            }
        }
    }
    fn model(&self) -> &Model {
        Client::model(self)
    }
    fn method(req: &Request) -> http::Method {
        match req.method() {
            Method::Get => http::Method::Get,
            Method::Post => http::Method::Post,
            other => http::Method::Other(format!("{other:?}")),
        }
    }
    fn url(req: &Request) -> Result<Url, Failure> {
        req.url().map_err(|e| Failure::BadRequest(e.to_string()))
    }
    fn header(req: &Request, name: &str) -> Result<Option<String>, Failure> {
        req.headers().get(name).map_err(|_| Failure::BadRequest(format!("invalid {name} header")))
    }
    async fn collect(req: &mut Request, input: &mut http::Input<'_>) -> Result<(), Failure> {
        if req.inner().body().is_none() {
            return Ok(());
        }
        let invalid = || Failure::BadRequest("invalid JSON body".into());
        let mut stream = req.stream().map_err(|_| invalid())?;
        while let Some(chunk) = stream.next().await {
            let chunk = chunk.map_err(|_| invalid())?;
            input.push(&chunk)?;
        }
        Ok(())
    }
    async fn upgrade(
        &self,
        req: &mut Request,
        target: &Address,
        mode: Mode,
        cursor: Option<Cursor>,
        after: Option<&Token>,
    ) -> Result<Response, Failure> {
        Ok(self.watch(target, mode, cursor, after, req).await?)
    }
    async fn backfill(&self, target: &str) -> Result<RunStatus, Self::Error> {
        Client::backfill(self, target).await
    }
    async fn backfill_status(&self, target: &str) -> Result<RunStatus, Self::Error> {
        Client::backfill_status(self, target).await
    }
    async fn rewrite_run(
        &self,
        rewrite: &str,
        run: &str,
        input: &Json,
    ) -> Result<RunStatus, Self::Error> {
        Client::rewrite_run(self, rewrite, run, input).await
    }
    async fn rewrite_run_status(&self, rewrite: &str, run: &str) -> Result<RunStatus, Self::Error> {
        Client::rewrite_run_status(self, rewrite, run).await
    }
    async fn close_rewrite_run(&self, rewrite: &str, run: &str) -> Result<RunStatus, Self::Error> {
        Client::close_rewrite_run(self, rewrite, run).await
    }
    async fn vault_admin(&self, request: &VaultAdmin) -> Result<Json, Self::Error> {
        Client::vault_admin(self, request).await
    }
    async fn projection_status(&self, name: &str) -> Result<ProjectionStatus, Self::Error> {
        Client::projection_status(self, name).await
    }
    async fn resume(
        &self,
        name: &str,
        stream: &StreamId,
        resume: Resume,
    ) -> Result<LaneChange, Self::Error> {
        Client::resume(self, name, stream, resume).await
    }
    async fn touch(&self, ids: &[String]) -> Result<Touched, Self::Error> {
        Client::touch(self, ids).await
    }
    async fn hot_status(&self, target: &Address) -> Result<HotStatus, Self::Error> {
        Client::hot_status(self, target).await
    }
    async fn compaction_status(&self, target: &Address) -> Result<CompactionStatus, Self::Error> {
        Client::compaction_status(self, target).await
    }
    async fn events(
        &self,
        stream: &StreamId,
        after: u64,
        limit: usize,
    ) -> Result<Vec<StoredEvent>, Self::Error> {
        Client::events(self, stream, after, limit).await
    }
    async fn dead_letters(&self, target: &Address) -> Result<Vec<DeadLetter>, Self::Error> {
        Client::dead_letters(self, target).await
    }
    async fn storage(&self, target: &Address) -> Result<u64, Self::Error> {
        Client::storage(self, target).await
    }
    async fn pending(&self, target: &Address) -> Result<u64, Self::Error> {
        Client::pending(self, target).await
    }
    async fn projected_if(
        &self,
        projection: &str,
        token: &Token,
        allow: impl FnOnce(&ProjectionRead) -> bool,
    ) -> Result<CaughtUp, Self::Error> {
        Client::projected_if(self, projection, token, allow).await
    }
}
