// Loaded in memory beside worker-build's index.js only by s31_bank.mjs.
import Bank, { BankDomain } from "./index.js";
export { BankDomain };
export default Bank;

// Inspect the actual arguments at the console boundary. Neither the arguments nor
// the platform's envelopes should reach stdout, the test client or a destination.
const checks = { unsafe: 0, outage: 0, recovered: 0, lostAnswer: 0, rows: 0, alarms: 0, account: false };
const groups = new Set([
  "agg:Account", "dir:Account", "view:AccountSummary", "view:OwnerBalance", "view:Payments",
  "policy:WelcomeBonus", "policy:Transfers", "policy:LargeWithdrawals", "saga:Payment",
  "proj:Feed", "proj:Accounts", "unknown",
]);
const count = value => Number.isSafeInteger(value) && value >= 0;

// The development tally is a raw JSON line, not a structured transition. Require
// the entire original string to match, including any duplicate or unparsed fields.
console.log = (...args) => {
  checks.unsafe++;
  const [line] = args;
  if (args.length !== 1 || typeof line !== "string" || /canary/i.test(line)) return;
  const { gesta, object, on, rows, alarms, fresh } = JSON.parse(line);
  if (gesta !== "rows" || !["fetch", "alarm"].includes(on) || typeof fresh !== "boolean" ||
      !count(rows) || !count(alarms) ||
      !(groups.has(object) || /^(agg|dir|view|policy|saga|proj|run|key):unknown$/.test(object)) ||
      JSON.stringify({ gesta, object, on, rows, alarms, fresh }) !== line) return;
  checks.rows += rows;
  checks.alarms += alarms;
  checks.account ||= object === "agg:Account";
  checks.unsafe--;
};

for (const method of ["debug", "info", "warn", "error", "trace"]) {
  console[method] = (...args) => {
    checks.unsafe++;
    const [record] = args;
    if (args.length !== 1 || !record || /canary/i.test(JSON.stringify(args)) ||
        Object.keys(record).sort().join() !== "elapsed_ms,event,family,projection" ||
        record.family !== "sink" || record.projection !== "Feed" ||
        !count(record.elapsed_ms)) return;
    if (method === "warn" && record.event === "gesta.dependency.outage") checks.outage++;
    else if (method === "info" && record.event === "gesta.dependency.recovered") checks.recovered++;
    else return;
    checks.unsafe--;
    // A throwing JS sink must not break an alarm or duplicate a send.
    throw new Error("canary-console");
  };
}

// Miniflare can turn exceptions in a Node outbound service into HTTP 500s. Reject
// the actual fetch promise here, only after the service confirms acceptance.
const send = globalThis.fetch;
globalThis.fetch = async (...args) => {
  const response = await send.apply(globalThis, args);
  if (response.headers.has("x-witness-lost")) {
    await response.body?.cancel();
    checks.lostAnswer++;
    throw new Error("canary-handler");
  }
  return response;
};

const serve = Bank.prototype.fetch;
Bank.prototype.fetch = async function (request) {
  const response = await serve.call(this, request);
  if (!response.ok || new URL(request.url).pathname !== "/_test/observations") return response;
  return Response.json({ facts: await response.json(), checks });
};
