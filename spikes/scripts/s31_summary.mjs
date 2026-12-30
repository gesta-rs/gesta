// M31.1: put otelcol-contrib 0.167.0 on PATH, then run:
// npx --offline --package=wrangler@4.177.0 -c 'node spikes/scripts/s31_summary.mjs SAMPLES.json'
// Input: scripts/native_baseline.py --samples-json SAMPLES.json. Replay timings as
// synthetic invocation groups, not as a measurement of Worker traffic or delivery.
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { analytics, collect } from '../otel-metrics/probe.mjs';

const bounds = [0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60, 300, 900];
const workloads = ['payment', 'hot_key', 'feed_catchup'];
const cap = 4096;
const envelope = (series, omitted) => ({ gesta: 'duration_v1', series, omitted });
const bytes = value => Buffer.byteLength(JSON.stringify(value));
const maxCount = 0xffffffff;
const header = bytes(envelope([], maxCount));
const maxBuckets = Array(bounds.length + 1).fill(maxCount);

// Reserve space for growth before admitting a series. A series key is a declared
// workload or a synthetic label in the saturation test, never an object key.
class Summary {
  series = new Map();
  reserved = header;
  omitted = 0;

  observe(name, seconds) {
    let row = this.series.get(name);
    if (!row) {
      const cost = bytes([name, maxCount, maxBuckets]) + (this.series.size ? 1 : 0);
      if (this.reserved + cost > cap) {
        this.omitted++;
        return;
      }
      this.reserved += cost;
      row = [name, 0, Array(bounds.length + 1).fill(0)];
      this.series.set(name, row);
    }
    let bucket = 0;
    while (bucket < bounds.length && seconds > bounds[bucket]) bucket++;
    row[1]++;
    row[2][bucket]++;
  }

  encode() {
    const record = envelope([...this.series.values()], this.omitted);
    const json = JSON.stringify(record);
    const size = Buffer.byteLength(json);
    assert(size <= this.reserved && this.reserved <= cap);
    return { record, json, size };
  }
}

async function replay(runs, groupSize) {
  const records = [];
  const expected = {};
  let totalBytes = 0, largest = 0, samples = 0, pointPayloadBytes = 0, firstPoint;
  for (const run of runs) {
    for (const name of workloads) {
      const values = run[name];
      assert(Array.isArray(values) && values.length > 0, `missing ${name} samples`);
      const totals = Array(bounds.length + 1).fill(0);
      const series = expected[name] ??= { summaries: 0, samples: 0 };
      series.samples += values.length;
      for (let offset = 0; offset < values.length; offset += groupSize) {
        const summary = new Summary();
        for (let i = offset; i < Math.min(values.length, offset + groupSize); i++) {
          assert(Number.isFinite(values[i]) && values[i] >= 0, 'invalid duration');
          summary.observe(name, values[i] / 1000);
        }
        const { record, json, size } = summary.encode();
        assert.equal(record.omitted, 0);
        assert.equal(record.series.length, 1);
        records.push(json);
        series.summaries++;
        // https://developers.cloudflare.com/analytics/analytics-engine/limits/
        // One point per series. Count index and double payload, not wire framing.
        const [index, delta, buckets] = record.series[0];
        const point = { indexes: [index], doubles: [delta, ...buckets] };
        firstPoint ??= point;
        assert(Buffer.byteLength(index) <= 96 && point.doubles.length <= 20);
        pointPayloadBytes += Buffer.byteLength(index) + 8 * point.doubles.length;
        assert.equal(point.indexes[0], name);
        assert.equal(point.doubles[0], Math.min(groupSize, values.length - offset));
        for (let i = 0; i < totals.length; i++) totals[i] += point.doubles[i + 1];
        totalBytes += size;
        largest = Math.max(largest, size);
      }
      // Compare every cumulative boundary with the raw observations, including overflow.
      let cumulative = 0;
      for (const [i, upper] of [...bounds, Infinity].entries()) {
        cumulative += totals[i];
        assert.equal(cumulative, values.filter(ms => ms / 1000 <= upper).length);
        const key = `bucket.${i}`;
        series[key] = (series[key] ?? 0) + totals[i];
      }
      samples += values.length;
    }
  }
  const { totals, ...collector } = await collect(records, bounds.length + 1);
  assert.deepEqual(totals, expected);
  const summaries = records.length;
  const received = Object.values(totals).reduce((n, row) => n + row.summaries, 0);
  return {
    groupSize, samples, summaries, totalBytes, largest, maxSummaryBytes: summaries * cap,
    collector: { ...collector, sampling: 'none', missingSummaries: summaries - received, matchingBuckets: true,
      deltaSeries: Object.values(totals).reduce((n, row) => n + Object.keys(row).length, 0) },
    analytics: { ...await analytics(firstPoint), projectedPoints: summaries, pointPayloadBytes,
      matchingBucketsBeforeWrite: true },
  };
}

function saturation() {
  const summary = new Summary();
  for (let i = 0; i < 256; i++) summary.observe(`série${i}`, 0.001);
  summary.observe('série0', 901);
  const { record, size } = summary.encode();
  assert(record.omitted > 0);
  assert.equal(record.omitted + record.series.length, 256);
  assert.equal(record.series[0][2][0], 1);
  assert.equal(record.series[0][2].at(-1), 1);
  return { size, retainedSeries: record.series.length, omittedSamples: record.omitted,
    analyticsExcessPointsWithoutSummaryCap: Math.max(0, 256 - 250) };
}

const { unit, runs } = JSON.parse(readFileSync(process.argv[2], 'utf8'));
assert.equal(unit, 'ms');
assert(Array.isArray(runs) && runs.length > 0, 'no baseline runs');
console.log(JSON.stringify({
  syntheticInvocations: true, externalExport: false, dailyExternalBudgetBytes: 0,
  // Marginal rates, not bills. The log envelope, storage and destination costs
  // are unknown. Analytics Engine lists prospective pricing only.
  // https://developers.cloudflare.com/observability/pricing/
  // https://developers.cloudflare.com/analytics/analytics-engine/pricing/
  paidOverageRatesUSD: { persistedLogsPerGB: 0.25, prospectiveAnalyticsPerMillionPoints: 0.25 },
  scenarios: [await replay(runs, 1), await replay(runs, 16)],
  saturation: saturation(),
}));
