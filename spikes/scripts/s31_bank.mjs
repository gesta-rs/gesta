// (cd examples/bank/bank-worker && CARGO_NET_OFFLINE=true worker-build --release --panic-unwind --out-dir "$PWD/../../../target/m31/bank-worker" . --features local-observe)
// npx --offline --package=wrangler@4.177.0 -c 'node spikes/scripts/s31_bank.mjs'
// Use Wrangler's pinned local runtime library, never its CLI, credentials or dev registry.
import { existsSync, mkdtempSync, readFileSync, readdirSync, rmSync } from "node:fs";
import { createRequire } from "node:module";
import { tmpdir } from "node:os";
import { delimiter, join } from "node:path";
import { setTimeout as sleep } from "node:timers/promises";
import { fileURLToPath } from "node:url";

const root = fileURLToPath(new URL("../../examples/bank/", import.meta.url));
const host = "127.0.0.1";
const payer = "canary-payer";
const stream = `Account/${payer}`;
const bankKey = "canary-bank-key";
const recorderKey = "canary-recorder-key";
const historyKinds = ["Opened", "Deposited", "Deposited", "PaymentRequested", "Debited", "Refunded"];
let stage = "loading cached runtime";
function check(ok) {
  if (!ok) throw new Error(stage);
}

function runtime() {
  const bin = process.env.PATH.split(delimiter).find(dir => existsSync(join(dir, "wrangler")));
  check(bin);
  const require = createRequire(join(bin, "wrangler"));
  check(require("miniflare/package.json").version === "5.20261217.1");
  return require("miniflare");
}

async function origin(server) {
  const url = await server.ready;
  check(url.hostname === host && url.protocol === "http:" && Number(url.port) > 0);
  return url.origin;
}

function client(base, key) {
  return async (path, body, id, status = 200) => {
    const response = await fetch(base + path, {
      method: body === undefined ? "GET" : "POST", body: JSON.stringify(body),
      redirect: "error", signal: AbortSignal.timeout(8000),
      headers: {
        authorization: `Bearer ${key}`, "content-type": "application/json",
        "x-correlation-id": "canary-correlation", ...(id && { "idempotency-key": id }),
      },
    });
    const text = await response.text();
    check(response.status === status);
    return status >= 400 && !id ? text : JSON.parse(text);
  };
}

// The outbound service is the only path from the bank to the network. Never forward
// an arbitrary URL, a redirect, or a batch other than this payer's Feed.
function transport(base, Response) {
  const fault = { state: "idle", writes: 0, unavailable: 0, failed: false };
  fault.post = async request => {
    try {
      check(request.url === `${base}/entries` && request.method === "POST");
      const authorization = request.headers.get("authorization");
      check(authorization === `Bearer ${recorderKey}`);
      const body = await request.text();
      const { projection, entries } = JSON.parse(body);
      check(projection === "Feed" && entries.length && entries.every(e => e.stream === stream));
      const debit = entries.some(e => e.kind === "Debited");
      if (fault.state === "down") {
        check(debit);
        fault.unavailable++;
        return new Response("canary-handler-unavailable", { status: 503 });
      }
      const reply = await fetch(`${base}/entries`, {
        method: "POST", headers: { authorization, "content-type": "application/json" }, body,
        redirect: "error", signal: AbortSignal.timeout(5000),
      });
      const text = await reply.text();
      check(reply.status === 200 && JSON.parse(text).written === entries.length);
      if (fault.state === "armed" && debit) {
        fault.state = "down";
        return new Response(null, { headers: { "x-witness-lost": "1" } });
      }
      fault.writes++;
      return new Response(text);
    } catch {
      fault.failed = true;
      return new Response(null, { status: 503 });
    }
  };
  return fault;
}

async function schema(db, bank) {
  stage = "database error canary";
  await db.prepare("CREATE VIEW accounts AS SELECT * FROM canary_database_error").run();
  const error = await bank("/accounts", undefined, null, 500);
  check(error.includes("canary_database_error"));
  await db.prepare("DROP VIEW accounts").run();
  stage = "ledger migrations";
  const dir = join(root, "bank-domain/migrations");
  for (const name of readdirSync(dir).filter(n => n.endsWith(".sql")).sort()) {
    const sql = readFileSync(join(dir, name), "utf8").replace(/^--.*$/gm, "");
    for (const statement of sql.split(";").map(s => s.trim()).filter(Boolean)) {
      await db.prepare(statement).run();
    }
  }
}

async function witness(bank, recorder, fault) {
  const facts = {};
  let checks;
  async function collect() {
    const sample = await bank("/_test/observations", {});
    checks = sample.checks;
    check(!fault.failed && !checks.unsafe);
    for (const [key, count] of Object.entries(sample.facts)) facts[key] = (facts[key] ?? 0) + count;
    check(facts.lost === 0 && facts.spent === 0 && facts.unexpected === 0);
  }
  async function until(ready, ms = 15000) {
    const deadline = performance.now() + ms;
    do {
      const done = await ready();
      await collect();
      if (done) return;
      await sleep(50);
    } while (performance.now() < deadline);
    throw new Error(stage);
  }
  const balance = async () => (await bank(`/_gesta/read/agg/${stream}`)).state.balance;
  const history = () => bank(`/_gesta/events/${stream}?after=0&limit=100`);
  const pending = async () => (await bank(`/_gesta/pending/agg/${stream}`)).pending;
  const entries = () => recorder(`/entries?stream=${stream}`);
  const arrivals = () => recorder(`/arrivals?stream=${stream}`);
  const status = async () => {
    const report = await bank("/_gesta/projection/Feed");
    check(report.stopped === 0 && report.open === 0 && report.lanes.length === 0);
    return report;
  };
  async function acknowledged() {
    await until(async () => (await status()).unavailable === 0 && await pending() === 0);
    check((await bank(`/_gesta/dead/agg/${stream}`)).length === 0);
  }
  async function compare(events, count) {
    const rows = await entries();
    check(rows.length === count && rows.every(({ key, seq, kind }, i) =>
      key === `Feed/${stream}/${events[i].seq}` && seq === events[i].seq &&
      kind === events[i].kind && kind === historyKinds[i]));
  }
  const send = (name, body, id, code) => bank(`/cmd/${stream}/${name}`, body, id, code);
  stage = "invalid path and after canaries";
  await bank("/view/AccountSummary/canary-path?after=canary-query", undefined, null, 400);
  stage = "opening and welcome bonus";
  check((await send("Open", { owner: "canary-owner" }, "canary-open")).outcome === "accepted");
  await until(async () => await balance() === 10);
  await acknowledged();
  stage = "deposit, duplicate, reuse and rejection";
  const deposit = (amount, code, id = "canary-deposit") =>
    send("Deposit", { amount, note: "canary-payload" }, id, code);
  const { receipt } = await deposit(100);
  check(!receipt.duplicate && receipt.token);
  const duplicate = (await deposit(100)).receipt;
  check(duplicate.duplicate && duplicate.token === receipt.token);
  check((await deposit(101, 409)).outcome === "command_id_reused");
  check((await deposit(0, 422, "canary-rejection")).outcome === "rejected");
  stage = "initial source and recorder catch-up";
  await acknowledged();
  const initial = await history();
  check(initial.length === 3 && await balance() === 110);
  await compare(initial, 3);
  check(facts.events === 3 && facts.duplicate === 1 && facts.reused === 1 && facts.rejected === 1);

  stage = "payment";
  fault.state = "armed";
  const pay = await send("Pay", { to: "canary-unopened", amount: 30 }, "canary-pay");
  const payment = pay.receipt.reply.payment;
  stage = "refund and pre-write 503";
  await until(async () => {
    const { state } = await bank(`/view/Payments/${encodeURIComponent(payment)}`);
    if (state.length < 3 || fault.unavailable === 0) return false;
    check(state.length === 3 && state.every(({ account, event }, i) =>
      account === payer && event.type === historyKinds[i + 3] && event.payment === payment && event.amount === 30));
    return await balance() === 110;
  }, 35000);
  stage = "outage before restore";
  await until(async () => (await status()).unavailable === 1 && await pending() > 0);
  check(fault.state === "down" && checks.lostAnswer === 1);
  check(facts.outages === 1 && facts.recoveries === 0 && checks.outage === 1 && checks.recovered === 0);
  const events = await history();
  check(events.length === 6 && events.every((e, i) => e.kind === historyKinds[i] && e.seq === i + 1));
  await compare(events, 5);
  const debitCount = async () => (await arrivals()).filter(seq => seq === events[4].seq).length;
  check(await debitCount() === 1);

  stage = "source acknowledgement after restore";
  fault.state = "restored";
  await acknowledged();
  await until(async () => (await entries()).length === 6);
  stage = "physical retry and logical deduplication";
  await compare(events, 6);
  check(await debitCount() === 2 && (await history()).length === 6);
  stage = "safe facts and raw console arguments";
  await collect();
  check(facts.events === 6 && facts.accepted === 3 && facts.unavailable > 0);
  check(facts.failures === fault.unavailable + 1 && facts.writes === fault.writes);
  check(facts.outages === 1 && facts.recoveries === 1 && checks.outage === 1 && checks.recovered === 1);
  stage = "row log privacy and accounting";
  check(checks.account && checks.rows > 0 && checks.alarms > 0);
  check(facts.rows === checks.rows && facts.alarms === checks.alarms);
}

async function run() {
  const { Miniflare, convertV4MiniflareOptions, Response, Log, LogLevel } = runtime();
  const dir = mkdtempSync(join(tmpdir(), "m31-bank-"));
  const servers = [];
  let diagnosticLeak = false;
  function start(name, options) {
    const server = new Miniflare(convertV4MiniflareOptions({
      host, port: 0, cf: false, compatibilityDate: "2026-11-01", unsafeObservability: false,
      telemetry: { enabled: false }, resourcePersistencePath: join(dir, name),
      log: new Log(LogLevel.NONE), logRequests: false,
      handleStructuredLogs({ message }) { if (/canary/i.test(message)) diagnosticLeak = true; },
      ...options,
    }));
    servers.push(server);
    return server;
  }
  try {
    stage = "recorder startup";
    const recorder = await origin(start("recorder", {
      modules: true, scriptPath: join(root, "bank-infra/recorder/index.js"),
      durableObjects: { RECORDER: { className: "Recorder", useSQLite: true } },
      bindings: { RECORDER_KEY: recorderKey }, outboundService: () => new Response(null, { status: 403 }),
    }));
    const fault = transport(recorder, Response);
    stage = "bank startup";
    const build = join(root, "../../target/m31/bank-worker");
    const server = start("bank", {
      modulesRoot: build,
      modules: [
        { type: "ESModule", path: join(build, "witness.mjs"), contents: readFileSync(join(root, "bank-e2e/witness.mjs"), "utf8") },
        { type: "ESModule", path: join(build, "index.js") },
        { type: "CompiledWasm", path: join(build, "index_bg.wasm") },
      ],
      durableObjects: { DOMAIN: { className: "BankDomain", useSQLite: true } },
      d1Databases: ["LEDGER"], r2Buckets: ["ARCHIVE"], queueProducers: ["ALERTS"],
      outboundService: fault.post,
      bindings: {
        BANK_ACCESS_KEY: bankKey, BANK_RECORDER_URL: recorder, BANK_RECORDER_KEY: recorderKey,
        GESTA_TOKEN_KEY: "A".repeat(43), BANK_VAULT_ROOT: "B".repeat(42) + "A",
        GESTA_ADMIN: "1", GESTA_PROJECTION_OUTAGE_MS: "0", GESTA_ROW_LOG: "1",
        GESTA_BASE_BACKOFF_MS: "100", GESTA_MAX_BACKOFF_MS: "500",
      },
    });
    const bank = client(await origin(server), bankKey);
    await schema(await server.getD1Database("LEDGER"), bank);
    await witness(bank, client(recorder, recorderKey), fault);
  } finally {
    try {
      await Promise.all(servers.map(server => server.dispose()));
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  }
  stage = "runtime diagnostic privacy";
  check(!diagnosticLeak);
}

try {
  await run();
  console.log("Local workerd bank: refund, lost acceptance, 503, recovery and privacy checks passed.");
} catch {
  console.error(`Local workerd bank failed at ${stage}.`);
  process.exitCode = 1;
}
