import assert from 'node:assert/strict';
import { execFileSync, spawn } from 'node:child_process';
import { once } from 'node:events';
import { existsSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { createRequire } from 'node:module';
import { createServer } from 'node:net';
import { tmpdir } from 'node:os';
import { delimiter, join } from 'node:path';

// Miniflare 5.20261217.1 dist/src/workers/analytics-engine/analytics-engine.worker.js
// only forwards writes if env.remote is set. Exercise that build without a remote,
// including a point over the documented limit, to distinguish a call from storage.
export async function analytics(point) {
  const bin = process.env.PATH.split(delimiter).find(dir => existsSync(join(dir, 'wrangler')));
  assert(bin, 'run under npx --offline --package=wrangler@4.177.0');
  const require = createRequire(join(bin, 'wrangler'));
  const version = require('miniflare/package.json').version;
  assert.equal(version, '5.20261217.1');
  const { Miniflare, convertV4MiniflareOptions } = require('miniflare');
  const mf = new Miniflare(convertV4MiniflareOptions({
    host: '127.0.0.1', cf: false, modules: true, script: 'export default {}',
    analyticsEngineDatasets: { METRICS: { dataset: 'm31' } },
  }));
  try {
    const { METRICS } = await mf.getBindings();
    assert.equal(await METRICS.writeDataPoint(point), undefined);
    assert.equal(await METRICS.writeDataPoint({ doubles: Array(21).fill(1) }), undefined);
    return { miniflare: version, binding: 'METRICS', localStorage: false,
      rejected21Doubles: false, sampling: 'unverified', missingPoints: null };
  } finally {
    await mf.dispose();
  }
}

// Each replay invocation has exactly one series. The connector accepts a scalar
// histogram value, not a bucket vector. Export independent deltas instead of
// inventing sample values, sums or extrema inside each bucket.
function config(endpoint, path, bucketCount) {
  const expressions = ['1', 'log.body["series"][0][1]',
    ...Array.from({ length: bucketCount }, (_, i) => `log.body["series"][0][2][${i}]`)];
  return {
    receivers: { otlp: { protocols: { http: { endpoint } } } },
    processors: { transform: { error_mode: 'propagate', log_statements: [
      'set(log.body, ParseJSON(log.body))',
      'set(log.attributes["workload"], log.body["series"][0][0])',
    ] } },
    connectors: { signal_to_metrics: { error_mode: 'propagate', logs: expressions.map((value, i) => ({
      name: ['summaries', 'samples'][i] ?? `bucket.${i - 2}`,
      attributes: [{ key: 'workload' }], sum: { monotonic: true, value: `Int(${value})` },
    })) } },
    exporters: { file: { path } },
    service: { telemetry: { metrics: { level: 'none' } }, pipelines: {
      logs: { receivers: ['otlp'], processors: ['transform'], exporters: ['signal_to_metrics'] },
      metrics: { receivers: ['signal_to_metrics'], exporters: ['file'] },
    } },
  };
}

export async function collect(records, bucketCount) {
  const binary = process.env.OTELCOL_CONTRIB ?? 'otelcol-contrib';
  const version = execFileSync(binary, ['--version'], { encoding: 'utf8' }).trim();
  assert.equal(version, 'otelcol-contrib version 0.167.0');
  const socket = createServer().listen(0, '127.0.0.1');
  await once(socket, 'listening');
  const endpoint = `127.0.0.1:${socket.address().port}`;
  socket.close();
  const dir = mkdtempSync(join(tmpdir(), 'm31-'));
  const output = join(dir, 'metrics.jsonl');
  try {
    const path = join(dir, 'config.yaml');
    writeFileSync(path, JSON.stringify(config(endpoint, output, bucketCount)));
    const child = spawn(binary, ['--config', path], { stdio: ['ignore', 'ignore', 'pipe'], timeout: 30000 });
    const exited = once(child, 'exit');
    let diagnostics = '', otlpBytes = 0;
    try {
      await new Promise((resolve, reject) => {
        child.stderr.on('data', chunk => {
          diagnostics += chunk;
          if (diagnostics.includes('Everything is ready')) resolve();
        });
        child.stderr.on('end', () => reject(new Error(diagnostics)));
      });
      for (let i = 0; i < records.length; i += 512) {
        const logRecords = records.slice(i, i + 512).map(stringValue => ({ body: { stringValue } }));
        const body = JSON.stringify({ resourceLogs: [{ scopeLogs: [{ logRecords }] }] });
        otlpBytes += Buffer.byteLength(body);
        const result = await fetch(`http://${endpoint}/v1/logs`, {
          method: 'POST', headers: { 'Content-Type': 'application/json' }, body,
          redirect: 'error', signal: AbortSignal.timeout(5000),
        });
        assert.equal(result.status, 200, `${await result.text()}\n${diagnostics}`);
      }
    } finally {
      child.kill();
      const [code] = await exited;
      assert.equal(code, 0, diagnostics);
    }
    const totals = {};
    const raw = readFileSync(output, 'utf8');
    for (const line of raw.trim().split('\n')) {
      for (const resource of JSON.parse(line).resourceMetrics) {
        for (const scope of resource.scopeMetrics) {
          for (const { name, sum } of scope.metrics) {
            assert.equal(sum.aggregationTemporality, 1); // OTLP delta
            assert.equal(sum.isMonotonic, true);
            for (const point of sum.dataPoints) {
              const workload = point.attributes.find(a => a.key === 'workload').value.stringValue;
              const series = totals[workload] ??= {};
              series[name] = (series[name] ?? 0) + Number(point.asInt);
            }
          }
        }
      }
    }
    return { version, otlpBytes, metricFileBytes: Buffer.byteLength(raw), totals };
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
}
