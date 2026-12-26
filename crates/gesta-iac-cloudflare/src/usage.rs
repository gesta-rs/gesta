//! `usage`: what the account used on one UTC day, beside the free plan's daily limits, from
//! Cloudflare's GraphQL Analytics API. It reads Durable Object and D1 rows written and read, and
//! Hyperdrive queries. With `--stage`, it adds the stage's share, from the namespaces, databases
//! and configs its state records. It prints figures only, never an id: not the account's, a
//! namespace's, a database's or a config's.

use std::collections::{BTreeMap, BTreeSet};
use std::time::{SystemTime, UNIX_EPOCH};

use gesta_iac::seal::KeysFn;
use gesta_iac::secrets::{Env, Secrets, SourcesFn};
use gesta_iac::style::{ColorChoice, Role, Styles};
use gesta_iac::{Resource, ResourceState, SelectedStore, StageId};
use serde_json::{Value as Json, json};

use crate::rows::thousands;
use crate::{Api, D1Database, Hyperdrive, Request, WorkerScript, WorkerScriptAttrs};

const USAGE: &str = "\
usage: <program> usage [--date YYYY-MM-DD] [--stage STAGE] [--state STORE] [--color WHEN]

Print what the account used on one UTC day: today, unless --date names another of the last 31.
It gives Durable Object and D1 rows written and read, and Hyperdrive queries, each beside the free
plan's daily limit and what is left. Cloudflare's analytics trail by up to an hour, and within an
hour of a stage's destroy they drop every Durable Object row it wrote, past days' included: add
the rows of stages destroyed that day yourself. --stage adds the stage's share, from the
namespaces, databases and configs its state records (read from the store --state or GESTA_STATE
names). It needs CLOUDFLARE_API_TOKEN, with Account Analytics: Read, and CLOUDFLARE_ACCOUNT_ID. It
prints figures only, never an id.";

/// Durable Object rows written a day on the free plan, account-wide. Past it, writes are refused
/// until 00:00 UTC.
pub const FREE_DURABLE_OBJECT_ROWS_WRITTEN: u64 = 100_000;
/// Durable Object rows read a day on the free plan.
pub const FREE_DURABLE_OBJECT_ROWS_READ: u64 = 5_000_000;
/// D1 rows written a day on the free plan.
pub const FREE_D1_ROWS_WRITTEN: u64 = 100_000;
/// D1 rows read a day on the free plan.
pub const FREE_D1_ROWS_READ: u64 = 5_000_000;
/// Hyperdrive queries a day on the free plan.
pub const FREE_HYPERDRIVE_QUERIES: u64 = 100_000;

/// How far back the Analytics API keeps these datasets, in days, today included.
const KEPT_DAYS: i64 = 31;

/// One query for the day: each dataset grouped by the id a stage's share needs.
const QUERY: &str = "\
query Usage($accountTag: string!, $date: Date!) {
  viewer { accounts(filter: { accountTag: $accountTag }) {
    durableObjects: durableObjectsPeriodicGroups(limit: 10000, filter: { date: $date }) {
      sum { rowsWritten rowsRead } dimensions { namespaceId }
    }
    d1: d1AnalyticsAdaptiveGroups(limit: 10000, filter: { date: $date }) {
      sum { rowsWritten rowsRead } dimensions { databaseId }
    }
    hyperdrive: hyperdriveQueriesAdaptiveGroups(limit: 10000, filter: { date: $date }) {
      count dimensions { configId }
    }
  } }
}";

const PERMISSION: &str = "the token cannot read analytics: give CLOUDFLARE_API_TOKEN the \
                          permission Account Analytics: Read";

/// Rows written and read.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Figures {
    pub rows_written: u64,
    pub rows_read: u64,
}

impl Figures {
    fn add(&mut self, other: Figures) {
        self.rows_written = self.rows_written.saturating_add(other.rows_written);
        self.rows_read = self.rows_read.saturating_add(other.rows_read);
    }
}

/// One UTC day's usage, account-wide.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Usage {
    /// The day, `YYYY-MM-DD`.
    pub date: String,
    pub durable_objects: Figures,
    pub d1: Figures,
    /// Hyperdrive's queries; `None` when no dataset gives them.
    pub hyperdrive: Option<u64>,
    by_namespace: BTreeMap<String, Figures>,
    by_database: BTreeMap<String, Figures>,
    by_config: BTreeMap<String, u64>,
}

/// A stage's namespaces, databases and configs.
#[derive(Debug, Default)]
pub(crate) struct Ids {
    pub namespaces: BTreeSet<String>,
    pub databases: BTreeSet<String>,
    pub configs: BTreeSet<String>,
}

/// A stage's share of the day's rows written (Hyperdrive: queries). `None`: the dataset cannot
/// be grouped by that id.
#[derive(Debug, Default)]
pub(crate) struct Share {
    durable_objects: Option<u64>,
    d1: Option<u64>,
    hyperdrive: Option<u64>,
}

/// Read the account's usage on `date` (`YYYY-MM-DD`, UTC).
pub async fn read_usage(api: &Api, date: &str) -> Result<Usage, String> {
    let request = Request::graphql(QUERY, json!({ "date": date }));
    let body = api.send(&request).await.map_err(|e| {
        if e.status == 403 || e.has_code(10000) || e.has_code(9109) {
            PERMISSION.to_owned()
        } else {
            scrub(&e.to_string())
        }
    })?;
    let errors = body.get("errors").and_then(Json::as_array).filter(|e| !e.is_empty());
    if let Some(errors) = errors {
        let refused = errors.iter().any(|error| {
            let message = error.get("message").and_then(Json::as_str).unwrap_or_default();
            let code = error.pointer("/extensions/code").and_then(Json::as_str);
            message.to_ascii_lowercase().contains("authoriz") || code == Some("authz")
        });
        if refused {
            return Err(PERMISSION.to_owned());
        }
        let messages: Vec<&str> =
            errors.iter().filter_map(|e| e.get("message").and_then(Json::as_str)).collect();
        return Err(scrub(&format!(
            "the Analytics API refused the query: {}",
            messages.join("; ")
        )));
    }
    let account = body
        .pointer("/data/viewer/accounts/0")
        .ok_or("the Analytics API returned no account: check CLOUDFLARE_ACCOUNT_ID")?;
    let mut usage = Usage { date: date.to_owned(), ..Usage::default() };
    for group in groups(account, "durableObjects") {
        let figures = figures(group);
        usage.durable_objects.add(figures);
        if let Some(id) = dimension(group, "namespaceId") {
            usage.by_namespace.entry(id).or_default().add(figures);
        }
    }
    for group in groups(account, "d1") {
        let figures = figures(group);
        usage.d1.add(figures);
        if let Some(id) = dimension(group, "databaseId") {
            usage.by_database.entry(id).or_default().add(figures);
        }
    }
    if account.get("hyperdrive").is_some() {
        let mut total = 0u64;
        for group in groups(account, "hyperdrive") {
            let count = group.get("count").and_then(Json::as_u64).unwrap_or(0);
            total = total.saturating_add(count);
            if let Some(id) = dimension(group, "configId") {
                let entry = usage.by_config.entry(id).or_default();
                *entry = entry.saturating_add(count);
            }
        }
        usage.hyperdrive = Some(total);
    }
    Ok(usage)
}

fn groups<'a>(account: &'a Json, alias: &str) -> impl Iterator<Item = &'a Json> {
    account.get(alias).and_then(Json::as_array).into_iter().flatten()
}

fn figures(group: &Json) -> Figures {
    let sum = |field: &str| group.pointer(&format!("/sum/{field}")).and_then(Json::as_u64);
    Figures {
        rows_written: sum("rowsWritten").unwrap_or(0),
        rows_read: sum("rowsRead").unwrap_or(0),
    }
}

fn dimension(group: &Json, name: &str) -> Option<String> {
    let value = group.pointer(&format!("/dimensions/{name}")).and_then(Json::as_str)?;
    (!value.is_empty()).then(|| value.to_owned())
}

/// `text` without the account's id.
fn scrub(text: &str) -> String {
    match std::env::var("CLOUDFLARE_ACCOUNT_ID") {
        Ok(account) if !account.trim().is_empty() => text.replace(account.trim(), "<account>"),
        _ => text.to_owned(),
    }
}

/// The stage's ids: the namespaces of its scripts with Durable Object classes (from the
/// account's listing), and the ids of its D1 databases and Hyperdrive configs.
pub(crate) async fn stage_ids(api: &Api, rows: &[ResourceState]) -> Result<Ids, String> {
    let id = |row: &ResourceState| {
        row.attrs.as_ref()?.get("id").and_then(Json::as_str).map(str::to_owned)
    };
    let of_type = |kind: &'static str| rows.iter().filter(move |row| row.resource_type == kind);
    let scripts: BTreeSet<String> = of_type(WorkerScript::TYPE)
        .filter_map(|row| serde_json::from_value::<WorkerScriptAttrs>(row.attrs.clone()?).ok())
        .filter(|attrs| !attrs.durable_object_classes.is_empty())
        .map(|attrs| attrs.name)
        .collect();
    let mut ids = Ids {
        databases: of_type(D1Database::TYPE).filter_map(id).collect(),
        configs: of_type(Hyperdrive::TYPE).filter_map(id).collect(),
        ..Ids::default()
    };
    if !scripts.is_empty() {
        let namespaces = api
            .list(&Request::get("/workers/durable_objects/namespaces"))
            .await
            .map_err(|e| scrub(&e.to_string()))?;
        ids.namespaces = namespaces
            .iter()
            .filter(|ns| {
                ns.get("script").and_then(Json::as_str).is_some_and(|s| scripts.contains(s))
            })
            .filter_map(|ns| ns.get("id").and_then(Json::as_str).map(str::to_owned))
            .collect();
    }
    Ok(ids)
}

/// The stage's share of `usage`. A dataset that has rows but none grouped by id cannot give one.
pub(crate) fn share(usage: &Usage, ids: &Ids) -> Share {
    fn of<V: Copy>(
        by: &BTreeMap<String, V>,
        ids: &BTreeSet<String>,
        total: u64,
        value: impl Fn(V) -> u64,
    ) -> Option<u64> {
        if by.is_empty() && total > 0 {
            return None;
        }
        Some(by.iter().filter(|(id, _)| ids.contains(*id)).map(|(_, v)| value(*v)).sum())
    }
    let written = |figures: Figures| figures.rows_written;
    Share {
        durable_objects: of(
            &usage.by_namespace,
            &ids.namespaces,
            usage.durable_objects.rows_written,
            written,
        ),
        d1: of(&usage.by_database, &ids.databases, usage.d1.rows_written, written),
        hyperdrive: usage
            .hyperdrive
            .and_then(|total| of(&usage.by_config, &ids.configs, total, |count| count)),
    }
}

/// The table `usage` prints.
pub(crate) fn render(usage: &Usage, read_at: &str, stage: Option<(&str, &Share)>) -> String {
    let mut out = format!(
        "Usage on {} (UTC), read at {read_at}. Analytics trail by up to an hour.\n\
         Durable Object rows leave out stages destroyed since.\n\n",
        usage.date
    );
    out.push_str(&format!("{:<29}{:>10}{:>13}{:>12}\n", "", "used", "free plan", "left"));
    let mut line = |product: &str, measure: &str, used: u64, limit: u64| {
        out.push_str(&format!(
            "{product:<17}{measure:<12}{:>10}{:>13}{:>12}\n",
            thousands(used),
            thousands(limit),
            thousands(limit.saturating_sub(used)),
        ));
    };
    let (objects, d1) = (usage.durable_objects, usage.d1);
    line("Durable Objects", "rows written", objects.rows_written, FREE_DURABLE_OBJECT_ROWS_WRITTEN);
    line("", "rows read", objects.rows_read, FREE_DURABLE_OBJECT_ROWS_READ);
    line("D1", "rows written", d1.rows_written, FREE_D1_ROWS_WRITTEN);
    line("", "rows read", d1.rows_read, FREE_D1_ROWS_READ);
    if let Some(queries) = usage.hyperdrive {
        line("Hyperdrive", "queries", queries, FREE_HYPERDRIVE_QUERIES);
    }
    if let Some((name, share)) = stage {
        let part = |label: &str, value: Option<u64>, by: &str| match value {
            Some(n) => format!("{label} {}", thousands(n)),
            None => {
                format!("{}: not grouped by {by}", label.split(" rows").next().unwrap_or(label))
            }
        };
        let mut parts = vec![
            part("Durable Objects rows written", share.durable_objects, "namespace"),
            part("D1 rows written", share.d1, "database"),
        ];
        if usage.hyperdrive.is_some() {
            let queries = share.hyperdrive;
            parts.push(match queries {
                Some(n) => format!("Hyperdrive queries {}", thousands(n)),
                None => "Hyperdrive: not grouped by config".to_owned(),
            });
        }
        out.push_str(&format!("\n{:<17}{}\n", format!("Stage {name}"), parts.join("; ")));
    }
    out
}

/// Days since 1970-01-01 of a `YYYY-MM-DD` date, or `None` if it is not one.
fn days_of(date: &str) -> Option<i64> {
    let bytes = date.as_bytes();
    if bytes.len() != 10 || bytes.get(4) != Some(&b'-') || bytes.get(7) != Some(&b'-') {
        return None;
    }
    let digits = |range: std::ops::Range<usize>| {
        let text = date.get(range)?;
        text.bytes().all(|b| b.is_ascii_digit()).then(|| text.parse::<i64>().ok())?
    };
    let (y, m, d) = (digits(0..4)?, digits(5..7)?, digits(8..10)?);
    if !(1..=12).contains(&m) || !(1..=31).contains(&d) {
        return None;
    }
    let y = if m <= 2 { y - 1 } else { y };
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    let days = era * 146_097 + doe - 719_468;
    // 2026-02-30 counts on into March: it is no date.
    (date_of(days) == date).then_some(days)
}

/// The `YYYY-MM-DD` of a day number.
fn date_of(days: i64) -> String {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = yoe + era * 400 + i64::from(m <= 2);
    format!("{y:04}-{m:02}-{d:02}")
}

/// Today's day number in UTC, and the time as `HH:MM`.
fn now_utc() -> (i64, String) {
    let secs = SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| d.as_secs());
    let secs = i64::try_from(secs).unwrap_or(i64::MAX);
    let (day, rest) = (secs.div_euclid(86_400), secs.rem_euclid(86_400));
    (day, format!("{:02}:{:02}", rest / 3600, rest % 3600 / 60))
}

/// Today's UTC date, `YYYY-MM-DD`: the day `usage` reads by default.
pub fn today_utc() -> String {
    date_of(now_utc().0)
}

/// The day to read: `date`, if it is one of the [`KEPT_DAYS`] ending `today`, else today.
fn pick_date(date: Option<&str>, today: i64) -> Result<String, String> {
    let Some(date) = date else { return Ok(date_of(today)) };
    let first = today - (KEPT_DAYS - 1);
    match days_of(date) {
        Some(day) if (first..=today).contains(&day) => Ok(date.to_owned()),
        _ => Err(format!(
            "--date must be a day from {} to {} (UTC), not {date}",
            date_of(first),
            date_of(today)
        )),
    }
}

/// Whether `command` is this module's: `usage`.
pub(crate) fn handles(command: &str) -> bool {
    command == "usage"
}

struct Args {
    date: Option<String>,
    stage: Option<String>,
    store: Option<String>,
    color: ColorChoice,
}

fn parse(args: &[String]) -> Result<Args, String> {
    let mut parsed = Args { date: None, stage: None, store: None, color: ColorChoice::Auto };
    let mut iter = args.iter().skip(1);
    while let Some(arg) = iter.next() {
        let mut value = |name: &str| iter.next().cloned().ok_or(format!("{name} needs a value"));
        match arg.as_str() {
            "--date" => parsed.date = Some(value("--date")?),
            "--stage" => parsed.stage = Some(value("--stage")?),
            "--state" => parsed.store = Some(value("--state")?),
            "--color" => parsed.color = value("--color")?.parse()?,
            other if other.starts_with("--state=") => {
                parsed.store = Some(other.trim_start_matches("--state=").to_owned());
            }
            other if other.starts_with("--color=") => {
                parsed.color = other.trim_start_matches("--color=").parse()?;
            }
            other => return Err(format!("unknown argument {other}")),
        }
    }
    Ok(parsed)
}

/// Run `usage` with `args` (the process's arguments after the program).
pub(crate) async fn run(
    stack_name: &str,
    args: &[String],
    env: Option<Env>,
    sources: Option<&SourcesFn>,
    keys: Option<&KeysFn>,
    selector: &SelectedStore,
) -> std::process::ExitCode {
    let args = match parse(args) {
        Ok(args) => args,
        Err(e) => {
            eprintln!("{e}\n\n{USAGE}");
            return std::process::ExitCode::from(2);
        }
    };
    let lookup = |name: &str| std::env::var(name).ok();
    let stderr = Styles::new(
        args.color.enabled(&lookup, std::io::IsTerminal::is_terminal(&std::io::stderr())),
    );
    match command(stack_name, args, env, sources, keys, selector, &Api::from_env()).await {
        Ok(text) => {
            print!("{text}");
            std::process::ExitCode::SUCCESS
        }
        Err(error) => {
            eprintln!("{} {error}", stderr.paint(Role::Error, "error:"));
            std::process::ExitCode::FAILURE
        }
    }
}

async fn command(
    stack_name: &str,
    args: Args,
    env: Option<Env>,
    sources: Option<&SourcesFn>,
    keys: Option<&KeysFn>,
    selector: &SelectedStore,
    api: &Api,
) -> Result<String, String> {
    let (today, read_at) = now_utc();
    let date = pick_date(args.date.as_deref(), today)?;
    let Some(stage) = args.stage else {
        return Ok(render(&read_usage(api, &date).await?, &read_at, None));
    };
    let stage = StageId::new(stack_name, stage).map_err(|e| e.to_string())?;
    let secrets = Secrets::for_stage(&stage, env, sources).await.map_err(|e| e.to_string())?;
    let flag = args.store.as_deref();
    let rows = crate::admin::read_state(&stage, &secrets, keys, api, flag, selector).await?;
    let usage = read_usage(api, &date).await?;
    let ids = stage_ids(api, &rows).await?;
    Ok(render(&usage, &read_at, Some((stage.stage(), &share(&usage, &ids)))))
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use futures_util::future::LocalBoxFuture;
    use serde_json::json;

    use super::*;
    use crate::{D1Database, Hyperdrive, Response, Retry, Transport};

    struct Canned(Json);

    impl Transport for Canned {
        fn send<'a>(
            &'a self,
            request: &'a Request,
        ) -> LocalBoxFuture<'a, Result<Response, String>> {
            let body = match request.path.as_str() {
                "/graphql" => self.0.clone(),
                "/workers/durable_objects/namespaces" => json!({ "success": true, "result": [
                    { "id": "ns-ours-0001", "script": "bank-m16w-api-x1", "class": "BankDomain" },
                    { "id": "ns-other-0002", "script": "someone-else", "class": "Thing" },
                ], "result_info": { "page": 1, "total_pages": 1 } }),
                other => panic!("unexpected request {other}"),
            };
            Box::pin(async move { Ok(Response { status: 200, body, retry_after: None }) })
        }

        fn sleep(&self, _: Duration) -> LocalBoxFuture<'static, ()> {
            Box::pin(async {})
        }
    }

    fn api(answer: Json) -> Api {
        Api::with_retry(Canned(answer), Retry::none())
    }

    fn day() -> Json {
        json!({ "data": { "viewer": { "accounts": [{
            "durableObjects": [
                { "sum": { "rowsWritten": 10_000, "rowsRead": 200_000 },
                  "dimensions": { "namespaceId": "ns-ours-0001" } },
                { "sum": { "rowsWritten": 2_345, "rowsRead": 34_567 },
                  "dimensions": { "namespaceId": "ns-other-0002" } },
            ],
            "d1": [
                { "sum": { "rowsWritten": 1_000, "rowsRead": 45_000 },
                  "dimensions": { "databaseId": "db-ours-0003" } },
                { "sum": { "rowsWritten": 234, "rowsRead": 678 },
                  "dimensions": { "databaseId": "db-other-0004" } },
            ],
            "hyperdrive": [{ "count": 321, "dimensions": { "configId": "hd-ours-0005" } }],
        }] } }, "errors": null })
    }

    fn row(resource_type: &str, attrs: Json) -> ResourceState {
        serde_json::from_value(json!({
            "format": 1, "fqn": "x", "resource_type": resource_type, "instance_id": "i",
            "status": "created", "props": {}, "attrs": attrs,
        }))
        .unwrap()
    }

    #[tokio::test]
    async fn stage_usage_does_not_fall_back_to_local_rows_without_a_remote_token() {
        let local = tempfile::tempdir().unwrap();
        let selector = SelectedStore::new(local.path()).backend(gesta_state_client::UrlStore);
        let words = ["usage", "--stage", "prod", "--state", "http://localhost:1"];
        let args = parse(&words.map(str::to_owned)).unwrap();
        let error =
            command("bank", args, None, None, None, &selector, &api(day())).await.unwrap_err();
        assert!(error.contains(gesta_state_client::STATE_TOKEN), "{error}");
        assert!(selector.chosen().is_none());
    }

    #[test]
    fn each_products_figures_are_summed_for_the_day() {
        let usage = pollster::block_on(read_usage(&api(day()), "2026-12-19")).unwrap();
        assert_eq!(usage.date, "2026-12-19");
        assert_eq!(usage.durable_objects, Figures { rows_written: 12_345, rows_read: 234_567 });
        assert_eq!(usage.d1, Figures { rows_written: 1_234, rows_read: 45_678 });
        assert_eq!(usage.hyperdrive, Some(321));
    }

    #[test]
    fn a_day_with_no_data_is_all_zero() {
        let empty = json!({ "data": { "viewer": { "accounts": [{
            "durableObjects": [], "d1": [], "hyperdrive": [],
        }] } } });
        let usage = pollster::block_on(read_usage(&api(empty), "2026-12-19")).unwrap();
        assert_eq!(usage.durable_objects, Figures::default());
        assert_eq!(usage.d1, Figures::default());
        assert_eq!(usage.hyperdrive, Some(0));
    }

    #[test]
    fn the_table_shows_the_limits_and_whats_left_and_no_ids() {
        let usage = pollster::block_on(read_usage(&api(day()), "2026-12-19")).unwrap();
        let ids = Ids {
            namespaces: ["ns-ours-0001".to_owned()].into(),
            databases: ["db-ours-0003".to_owned()].into(),
            configs: ["hd-ours-0005".to_owned()].into(),
        };
        let text = render(&usage, "14:32", Some(("m16w", &share(&usage, &ids))));
        assert!(text.contains("Usage on 2026-12-19 (UTC), read at 14:32."), "{text}");
        assert!(
            text.contains("\nDurable Object rows leave out stages destroyed since.\n"),
            "{text}"
        );
        assert!(
            text.contains("Durable Objects  rows written    12,345      100,000      87,655"),
            "{text}"
        );
        assert!(text.contains("4,765,433"), "{text}");
        assert!(text.contains("Hyperdrive       queries            321      100,000      99,679"));
        assert!(
            text.contains(
                "Stage m16w       Durable Objects rows written 10,000; D1 rows written 1,000; \
                 Hyperdrive queries 321"
            ),
            "{text}"
        );
        for id in ["ns-ours", "ns-other", "db-ours", "db-other", "hd-ours", "bank-m16w-api"] {
            assert!(!text.contains(id), "{id} in {text}");
        }
    }

    #[test]
    fn a_dataset_not_grouped_by_id_says_so() {
        let mut usage = pollster::block_on(read_usage(&api(day()), "2026-12-19")).unwrap();
        usage.by_namespace.clear();
        let share = share(&usage, &Ids::default());
        assert_eq!(share.durable_objects, None);
        assert_eq!(share.d1, Some(0));
        let text = render(&usage, "14:32", Some(("m16w", &share)));
        assert!(text.contains("Durable Objects: not grouped by namespace"), "{text}");
    }

    #[test]
    fn a_token_without_analytics_gets_an_error_naming_the_permission() {
        let refused = json!({ "data": null, "errors": [{
            "message": "not authorized for that account", "path": ["viewer", "accounts"],
            "extensions": { "code": "authz" },
        }] });
        let error = pollster::block_on(read_usage(&api(refused), "2026-12-19")).unwrap_err();
        assert!(error.contains("Account Analytics: Read"), "{error}");
    }

    #[test]
    fn other_query_errors_are_passed_on() {
        let failed = json!({ "data": null, "errors": [
            { "message": "unknown field foo" }, { "message": "bad date" },
        ] });
        let error = pollster::block_on(read_usage(&api(failed), "2026-12-19")).unwrap_err();
        assert!(error.contains("unknown field foo; bad date"), "{error}");
    }

    #[test]
    fn the_stages_ids_come_from_its_state_and_the_namespace_listing() {
        let rows = vec![
            row(
                WorkerScript::TYPE,
                json!({ "name": "bank-m16w-api-x1", "durable_object_classes": ["BankDomain"] }),
            ),
            row(WorkerScript::TYPE, json!({ "name": "bank-m16w-recorder-x4" })),
            row(D1Database::TYPE, json!({ "id": "db-ours-0003", "name": "bank-m16w-ledger-x2" })),
            row(Hyperdrive::TYPE, json!({ "id": "hd-ours-0005", "name": "bank-m16w-pg-x3" })),
        ];
        let ids = pollster::block_on(stage_ids(&api(day()), &rows)).unwrap();
        assert_eq!(ids.namespaces, ["ns-ours-0001".to_owned()].into());
        assert_eq!(ids.databases, ["db-ours-0003".to_owned()].into());
        assert_eq!(ids.configs, ["hd-ours-0005".to_owned()].into());
    }

    #[test]
    fn dates_count_days_and_refuse_what_is_not_a_date() {
        assert_eq!(days_of("1970-01-01"), Some(0));
        assert_eq!(days_of("2027-01-01").zip(days_of("2026-12-31")).map(|(a, b)| a - b), Some(1));
        assert_eq!(days_of("2024-03-01").zip(days_of("2024-02-28")).map(|(a, b)| a - b), Some(2));
        assert_eq!(date_of(days_of("2026-12-19").unwrap()), "2026-12-19");
        for bad in ["2026-02-30", "2026-13-01", "26-12-19", "2026-12-1", "today"] {
            assert_eq!(days_of(bad), None, "{bad}");
        }
    }

    #[test]
    fn a_date_must_be_one_of_the_last_31_days() {
        let today = days_of("2026-12-19").unwrap();
        assert_eq!(pick_date(None, today), Ok("2026-12-19".to_owned()));
        assert_eq!(pick_date(Some("2026-11-19"), today), Ok("2026-11-19".to_owned()));
        for refused in ["2026-11-18", "2026-12-20", "yesterday"] {
            let error = pick_date(Some(refused), today).unwrap_err();
            assert!(error.contains("2026-11-19") && error.contains("2026-12-19"), "{error}");
        }
    }
}
