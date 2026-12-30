// npx --offline --package=wrangler@4.177.0 -c 'node spikes/scripts/s31_otel.mjs'
// Uses only the bundled workerd executable. No Wrangler login, config, or persisted state.
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { once } from "node:events";
import { createServer } from "node:http";
import { createInterface } from "node:readline";
import { setTimeout as sleep } from "node:timers/promises";

const loopback = "127.0.0.1";
const phases = ["request", "object", "alarm"];
const callerTrace = "abcdef1234567890".repeat(2);
const canaries = ["path", "query", "after", "header", "body", "handler", "db", "name"];
let stage;

// Compare the fixture ID in memory. Report only counts and a finite set of matches.
function scan(raw, matches, syntheticId) {
  for (const key of canaries) if (raw.includes(`${key}_canary_731`)) matches.add(key);
  if (syntheticId && raw.includes(syntheticId)) matches.add("objectId");
}

function receiver() {
  const matches = { logs: new Set(), traces: new Set(), consoleRecord: new Set() };
  const counts = { logs: 0, console: 0, spans: 0, request: 0, object: 0, alarm: 0 };
  let failed = false;
  let syntheticId;
  const server = createServer(async (req, res) => {
    try {
      assert.equal(req.method, "POST");
      assert.ok(req.url === "/v1/logs" || req.url === "/v1/traces");
      const logs = req.url === "/v1/logs";
      let raw = "";
      for await (const chunk of req.setEncoding("utf8")) {
        raw += chunk;
        assert.ok(raw.length <= 2 ** 20);
      }
      scan(raw, logs ? matches.logs : matches.traces, syntheticId);
      const batch = JSON.parse(raw);
      for (const resource of logs ? batch.resourceLogs : batch.resourceSpans) {
        for (const scope of logs ? resource.scopeLogs : resource.scopeSpans) {
          for (const item of logs ? scope.logRecords : scope.spans) {
            if (logs) {
              counts.logs++;
              if (JSON.stringify(item.body)?.includes("probe_console")) {
                counts.console++;
                scan(JSON.stringify(item), matches.consoleRecord, syntheticId);
              }
            } else {
              counts.spans++;
              if (item.traceId === callerTrace) matches.traces.add("joinedCallerTrace");
              for (const phase of phases) if (item.name === `probe.${phase}`) counts[phase]++;
            }
          }
        }
      }
      res.writeHead(200, { "content-type": "application/json" }).end("{}");
    } catch {
      failed = true;
      res.writeHead(400).end();
    }
  });
  return {
    server,
    identify(id) {
      assert.match(id, /^[0-9a-f]{64}$/i);
      syntheticId = id;
    },
    report() {
      assert.ok(!failed);
      return { counts, observed: Object.fromEntries(Object.entries(matches).map(([k, v]) => [k, [...v].sort()])) };
    },
  };
}

async function run(mode) {
  stage = "receiver";
  const { server, report, identify } = receiver();
  server.listen(0, loopback);
  await once(server, "listening");
  const sampleRatio = mode === "logs" ? 0 : 1;
  stage = "workerd startup";
  const child = spawn("workerd", ["serve", "probe.capnp", "--control-fd=3"], {
    cwd: new URL("../otel-worker/", import.meta.url),
    env: {
      PATH: process.env.PATH,
      OTEL_EXPORTER_OTLP_ENDPOINT: `http://${loopback}:${server.address().port}`,
      OTEL_EXPORTER_OTLP_PROTOCOL: "http/json",
      OTEL_TRACES_SAMPLER_ARG: String(sampleRatio),
    },
    stdio: ["ignore", "pipe", "pipe", "pipe"],
    timeout: 8000, killSignal: "SIGKILL",
  });
  const closed = once(child, "close").catch(() => null);
  const local = new Set();
  let localConsole = false;
  for (const stream of [child.stdout, child.stderr]) {
    createInterface(stream).on("line", line => {
      scan(line, local);
      if (line.includes("probe_console")) localConsole = true;
    });
  }
  try {
    const control = createInterface(child.stdio[3]);
    const line = await Promise.race([once(control, "line"), closed]);
    const ready = JSON.parse(line[0]);
    assert.equal(ready.event, "listen");
    assert.ok(Number.isInteger(ready.port) && ready.port > 0);
    const signal = AbortSignal.timeout(6000);
    async function request(path, status = 200, body) {
      const response = await fetch(`http://${loopback}:${ready.port}${path}`, {
        method: body ? "POST" : "GET",
        headers: {
          mode, probe: "header_canary_731",
          ...(body && { traceparent: `00-${callerTrace}-1234567890abcdef-01` }),
        },
        body, signal, redirect: "error",
      });
      assert.equal(response.status, status);
      if (status === 200) return response.json();
      await response.body?.cancel();
    }
    stage = "synthetic identity";
    identify(await request("/identity"));
    stage = "overlapping calls";
    const call = () => request("/path_canary_731?after=after_canary_731&other=query_canary_731", 200, "body_canary_731");
    const calls = await Promise.all([call(), call()]);
    assert.deepEqual(calls.map(x => x.order).sort(), [1, 2]);
    stage = "alarm";
    let alarm;
    do {
      await sleep(25, undefined, { signal });
      alarm = await request("/status");
    } while (!alarm);
    assert.equal(alarm.count, 1);
    const context = {};
    for (const phase of phases) {
      const observations = phase === "alarm" ? [alarm] : calls;
      context[phase] = observations.map(item => {
        assert.equal(item[phase].calls, 1);
        assert.ok(["active", "unavailable"].includes(item[phase].context));
        return item[phase].context;
      });
    }
    stage = "handler exception";
    await request("/error", 500);
    stage = "SQL exception";
    await request("/database", 500);
    stage = "local OTLP capture";
    await sleep(300, undefined, { signal });
    assert.equal(child.exitCode, null);
    assert.equal(child.signalCode, null);
    const otlp = report();
    assert.ok(localConsole || otlp.counts.console > 0);
    return {
      mode, sampleRatio, moduleApi: calls[0].moduleApi, contextApi: calls[0].contextApi,
      context, localConsole, localObserved: [...local].sort(), otlp,
    };
  } finally {
    child.kill("SIGKILL");
    server.close();
    server.closeAllConnections();
    await closed;
  }
}

const results = [];
for (const mode of ["logs", "automatic", "custom"]) {
  try {
    results.push(await run(mode));
  } catch {
    console.error(`Local ${mode} probe failed at ${stage}. Check the cached workerd version and probe configuration.`);
    process.exitCode = 1;
    break;
  }
}
if (!process.exitCode) console.log(JSON.stringify({
  scope: "local workerd only; logs uses zero trace sampling, not a platform logs-only setting",
  evidence: "Counts and matches in the capture window only. Absence does not establish exclusion.",
  unverified: ["production capture", "external destinations", "Rust panic", "Rust futures"],
  results,
}, null, 2));
