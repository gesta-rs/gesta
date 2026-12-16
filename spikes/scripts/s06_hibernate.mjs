// M14 spike: do hibernatable WebSockets survive eviction of a Rust Durable Object?
//
//   node scripts/s06_hibernate.mjs [BASE] [IDLE_SECONDS,...]   # default http://127.0.0.1:8787 15,75
//   node scripts/s06_hibernate.mjs BASE closes                  # time server and client closes
//   node scripts/s06_hibernate.mjs BASE reload                  # hold a socket and report its close
//
// Needs Node 22+ (global WebSocket). Every frame names the object instance that sent it; a socket
// accepted by one instance that hears from another outlived its object.
const base = process.argv[2] ?? "http://127.0.0.1:8787";
const mode = process.argv[3] ?? "15,75";
const t0 = Date.now();
const log = (...a) => console.log(`${((Date.now() - t0) / 1000).toFixed(1).padStart(6)}s`, ...a);
const sleep = (s) => new Promise((r) => setTimeout(r, s * 1000));
const http = async (path) => {
  const r = await fetch(base + path);
  const text = await r.text();
  try { return JSON.parse(text); } catch { return { status: r.status, text }; }
};
const name = `h${t0}`;

function open(label, query = "") {
  const ws = new WebSocket(base.replace(/^http/, "ws") + `/obj/${name}/watch${query}`);
  const s = { ws, frames: [], closed: null, wake: () => {} };
  ws.onmessage = (e) => {
    const d = typeof e.data === "string" ? e.data : `<binary ${e.data.byteLength}>`;
    s.frames.push(d);
    log(label, "<-", d.length > 300 ? `<${d.length} bytes>` : d);
    s.wake();
  };
  ws.onclose = (e) => {
    s.closed = { code: e.code, reason: e.reason, clean: e.wasClean };
    log(label, "closed", JSON.stringify(s.closed));
    s.wake();
  };
  ws.onerror = (e) => log(label, "error", e.message ?? String(e));
  return s;
}

async function until(s, test, seconds = 10) {
  const deadline = Date.now() + seconds * 1000;
  for (;;) {
    const hit = s.frames.find(test);
    if (hit !== undefined) return hit;
    if (s.closed || Date.now() > deadline) return undefined;
    await new Promise((r) => { s.wake = r; setTimeout(r, 250); });
  }
}
const parsed = (d) => { try { return JSON.parse(d); } catch { return null; } };
const what = (w) => (d) => parsed(d)?.what === w;

if (mode === "closes") {
  const timed = async (s, label, seconds = 20) => {
    const start = Date.now();
    await until(s, () => false, seconds);
    return { ...s.closed, after_ms: s.closed ? Date.now() - start : null, label };
  };
  const out = {};
  const c1 = open("c1"), c2 = open("c2");
  await until(c1, what("hello")); await until(c2, what("hello"));
  await http(`/obj/${name}/close?code=4001`);
  out.server_close = [await timed(c1, "c1"), await timed(c2, "c2")];
  for (const quiet of [1, 0]) {
    await http(`/obj/${name}/quiet?on=${quiet}`);
    const d = open(`d-quiet${quiet}`);
    await until(d, what("hello"));
    d.ws.close(1000, "bye");
    out[`client_close_quiet_${quiet}`] = await timed(d, `d-quiet${quiet}`);
  }
  console.log(JSON.stringify(out, null, 2));
  process.exit(0);
}

if (mode === "reload") {
  const s = open("reload");
  await until(s, what("hello"));
  log("holding the socket: rebuild the Worker now");
  await until(s, () => false, 180);
  log("result", JSON.stringify(s.closed));
  process.exit(0);
}

const results = {};
const a = open("a");
const hello = parsed(await until(a, what("hello")));
const first = hello?.instance;
log("accepted by", first);

const bump0 = await http(`/obj/${name}/bump`);
await until(a, (d) => parsed(d)?.what === "bump" && parsed(d)?.count === bump0.count);
a.ws.send("ping");
results.ping_before = await until(a, (d) => d === "pong" || d.startsWith("handler-pong"));

let count = bump0.count;
for (const idle of mode.split(",").map(Number)) {
  log(`idle ${idle}s`);
  await sleep(idle);
  const from = a.frames.length;
  a.ws.send("ping");
  const pong = await until(a, (d, i) => i >= from && (d === "pong" || d.startsWith("handler-pong")), 5);
  await sleep(3);
  const info = await http(`/obj/${name}/info`);
  const builtAt = Number(String(info.instance).split("#")[0]);
  log("info", JSON.stringify(info));
  const bump = await http(`/obj/${name}/bump`);
  count = bump.count;
  const frame = parsed(await until(a, (d) => parsed(d)?.what === "bump" && parsed(d)?.count === count));
  results[`idle_${idle}`] = {
    socket_open: !a.closed,
    accepted_by: first,
    now_instance: info.instance,
    evicted: info.instance !== first,
    pong_after_idle: pong,
    ping_woke_object: builtAt < Date.now() - 2500 && info.instance !== first,
    attachment: info.attachments?.[0],
    tags: info.tags?.[0],
    auto_response: info.auto_response,
    bump_frame_from: frame?.instance,
  };
}

// An alarm that fires after the object was evicted pushes on a socket an earlier instance accepted.
const lastIdle = Math.max(...mode.split(",").map(Number));
await http(`/obj/${name}/alarm?ms=${lastIdle * 1000}`);
log(`alarm in ${lastIdle}s`);
const alarm = parsed(await until(a, what("alarm"), lastIdle + 20));
results.alarm = { frame_from: alarm?.instance, accepted_by: first };

// Frame size: what a 4 MB state needs, and beyond.
for (const bytes of [4_000_000, 20_000_000]) {
  const sent = await http(`/obj/${name}/big?bytes=${bytes}`);
  const got = await until(a, (d) => d.length === bytes, 30);
  results[`big_${bytes}`] = { server: sent.results, client_got: got ? got.length : null };
}

// A frame other than ping: the handler closes with 1003.
const b = open("b");
await until(b, what("hello"));
b.ws.send("hello?");
await until(b, () => false, 5);
results.unsupported = b.closed;

// A server close with 4001 reaches the client with its reason.
const c = open("c");
await until(c, what("hello"));
const closeAll = await http(`/obj/${name}/close?code=4001`);
await until(c, () => false, 5);
await until(a, () => false, 1);
results.close_4001 = { server: closeAll.results, c: c.closed, a: a.closed };

// A client close: is it answered? (the server logs its own close's result)
const d = open("d");
await until(d, what("hello"));
d.ws.close(1000, "bye");
await until(d, () => false, 5);
results.client_close = d.closed;

console.log(JSON.stringify(results, null, 2));
process.exit(0);
