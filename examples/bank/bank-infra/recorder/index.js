// The bank's recorder: the store `Feed` (and the late build's `Audit`) posts every account event
// to, kept by entry key in one Durable Object. It answers:
//   POST /entries                 a batch from gesta's HTTP handler: {"projection", "entries"} or
//                                 {"projection", "rewrites"}; 422 if a key in it is refused;
//   GET  /entries?stream=S&projection=P
//                                 S's entries from projection P (default Feed), in the order they
//                                 first arrived;
//   GET  /arrivals?stream=S&projection=P
//                                 every seq of S that arrived from P, repeats included;
//   POST /refuse?key=K&refused=B  refuse (or accept again) entry K, to stop a lane on purpose.
// With RECORDER_KEY bound, every request needs `Authorization: Bearer {key}`.

export class Recorder {
  constructor(state) {
    this.sql = state.storage.sql;
    this.sql.exec(`CREATE TABLE IF NOT EXISTS entries (
      key TEXT PRIMARY KEY, projection TEXT NOT NULL, stream TEXT NOT NULL, seq INTEGER NOT NULL,
      kind TEXT NOT NULL, event TEXT NOT NULL, arrived INTEGER NOT NULL)`);
    this.sql.exec(`CREATE TABLE IF NOT EXISTS arrivals (
      n INTEGER PRIMARY KEY AUTOINCREMENT, projection TEXT NOT NULL, stream TEXT NOT NULL,
      seq INTEGER NOT NULL)`);
    this.sql.exec(`CREATE TABLE IF NOT EXISTS refused (key TEXT PRIMARY KEY)`);
  }

  async fetch(request) {
    const url = new URL(request.url);
    const stream = url.searchParams.get("stream") ?? "";
    const projection = url.searchParams.get("projection") ?? "Feed";
    if (request.method === "POST" && url.pathname === "/entries") {
      return this.write(await request.json());
    }
    if (request.method === "GET" && url.pathname === "/entries") {
      const rows = this.sql.exec(
        `SELECT key, seq, kind, event FROM entries WHERE stream = ? AND projection = ?
         ORDER BY arrived`,
        stream, projection,
      ).toArray();
      return Response.json(rows.map((row) => ({ ...row, event: JSON.parse(row.event) })));
    }
    if (request.method === "GET" && url.pathname === "/arrivals") {
      const rows = this.sql.exec(
        "SELECT seq FROM arrivals WHERE stream = ? AND projection = ? ORDER BY n",
        stream, projection,
      ).toArray();
      return Response.json(rows.map((row) => row.seq));
    }
    if (request.method === "POST" && url.pathname === "/refuse") {
      const key = url.searchParams.get("key") ?? "";
      if (url.searchParams.get("refused") === "false") {
        this.sql.exec("DELETE FROM refused WHERE key = ?", key);
      } else {
        this.sql.exec("INSERT OR IGNORE INTO refused (key) VALUES (?)", key);
      }
      return Response.json({ key });
    }
    return new Response("not found", { status: 404 });
  }

  write(body) {
    const entries = body.entries ?? [];
    const rewrites = body.rewrites ?? [];
    for (const { key } of [...entries, ...rewrites]) {
      if (this.sql.exec("SELECT 1 FROM refused WHERE key = ?", key).toArray().length > 0) {
        return new Response(`entry ${key} is refused`, { status: 422 });
      }
    }
    let next = this.sql.exec("SELECT COALESCE(MAX(arrived), 0) + 1 AS n FROM entries").one().n;
    for (const entry of entries) {
      this.sql.exec(
        "INSERT INTO arrivals (projection, stream, seq) VALUES (?, ?, ?)",
        body.projection, entry.stream, entry.seq,
      );
      this.sql.exec(
        `INSERT INTO entries (key, projection, stream, seq, kind, event, arrived)
         VALUES (?, ?, ?, ?, ?, ?, ?) ON CONFLICT (key) DO NOTHING`,
        entry.key, body.projection, entry.stream, entry.seq, entry.kind,
        JSON.stringify(entry.event), next++,
      );
    }
    for (const { key, new: replacement } of rewrites) {
      if (replacement === null) {
        this.sql.exec("DELETE FROM entries WHERE key = ?", key);
      } else {
        this.sql.exec(
          "UPDATE entries SET kind = ?, event = ? WHERE key = ?",
          replacement.kind, JSON.stringify(replacement.event), key,
        );
      }
    }
    return Response.json({ written: entries.length, rewritten: rewrites.length });
  }
}

export default {
  async fetch(request, env) {
    if (env.RECORDER_KEY && !same(request.headers.get("authorization") ?? "", `Bearer ${env.RECORDER_KEY}`)) {
      return new Response("unauthorized", { status: 401 });
    }
    return env.RECORDER.get(env.RECORDER.idFromName("recorder")).fetch(request);
  },
};

// Compare without revealing, through timing, how much of a guess was right.
function same(given, expected) {
  const [a, b] = [new TextEncoder().encode(given), new TextEncoder().encode(expected)];
  return a.byteLength === b.byteLength && crypto.subtle.timingSafeEqual(a, b);
}
