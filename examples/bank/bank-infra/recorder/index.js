// The bank's recorder: the store `Feed` (and the late build's `Audit`) posts every account event
// to, kept by entry key in one Durable Object. It answers:
//   POST /entries                 a batch from gesta's HTTP handler: {"projection", "entries"},
//                                 {"projection", "rewrites"} or {"projection", "recall"}; 422 if
//                                 a key in it is refused;
//   GET  /entries?stream=S&projection=P
//                                 S's entries from projection P (default Feed), in the order they
//                                 first arrived;
//   GET  /arrivals?stream=S&projection=P
//                                 every seq of S that arrived from P, repeats included;
//   POST /refuse?key=K&refused=B  refuse (or accept again) entry K, to stop a lane on purpose.
// With RECORDER_KEY bound, every request needs `Authorization: Bearer {key}`. With GESTA_ROW_LOG
// on, it logs the rows each request wrote, in the line gesta's objects log.

export class Recorder {
  constructor(state, env) {
    this.sql = state.storage.sql;
    this.log = !["", "0", "false"].includes(String(env.GESTA_ROW_LOG ?? "").trim().toLowerCase());
    this.written = 0;
    this.fresh = true;
    this.exec(`CREATE TABLE IF NOT EXISTS entries (
      key TEXT PRIMARY KEY, projection TEXT NOT NULL, stream TEXT NOT NULL, seq INTEGER NOT NULL,
      kind TEXT NOT NULL, event TEXT NOT NULL, arrived INTEGER NOT NULL)`);
    this.exec(`CREATE TABLE IF NOT EXISTS arrivals (
      n INTEGER PRIMARY KEY AUTOINCREMENT, projection TEXT NOT NULL, stream TEXT NOT NULL,
      seq INTEGER NOT NULL)`);
    this.exec(`CREATE TABLE IF NOT EXISTS refused (key TEXT PRIMARY KEY)`);
  }

  // Runs a statement and counts the rows it wrote, for the row log.
  exec(query, ...params) {
    const cursor = this.sql.exec(query, ...params);
    const rows = cursor.toArray();
    this.written += cursor.rowsWritten;
    return rows;
  }

  // One line per request that wrote rows (or the instance's first), as gesta's objects log.
  logRows() {
    const [rows, fresh] = [this.written, this.fresh];
    [this.written, this.fresh] = [0, false];
    if (this.log && (rows > 0 || fresh)) {
      console.log(JSON.stringify({ gesta: "rows", object: "recorder", on: "fetch", rows, alarms: 0, fresh }));
    }
  }

  async fetch(request) {
    try {
      return await this.route(request);
    } finally {
      this.logRows();
    }
  }

  async route(request) {
    const url = new URL(request.url);
    const stream = url.searchParams.get("stream") ?? "";
    const projection = url.searchParams.get("projection") ?? "Feed";
    if (request.method === "POST" && url.pathname === "/entries") {
      return this.write(await request.json());
    }
    if (request.method === "GET" && url.pathname === "/entries") {
      const rows = this.exec(
        `SELECT key, seq, kind, event FROM entries WHERE stream = ? AND projection = ?
         ORDER BY arrived`,
        stream, projection,
      );
      return Response.json(rows.map((row) => ({ ...row, event: JSON.parse(row.event) })));
    }
    if (request.method === "GET" && url.pathname === "/arrivals") {
      const rows = this.exec(
        "SELECT seq FROM arrivals WHERE stream = ? AND projection = ? ORDER BY n",
        stream, projection,
      );
      return Response.json(rows.map((row) => row.seq));
    }
    if (request.method === "POST" && url.pathname === "/refuse") {
      const key = url.searchParams.get("key") ?? "";
      if (url.searchParams.get("refused") === "false") {
        this.exec("DELETE FROM refused WHERE key = ?", key);
      } else {
        this.exec("INSERT OR IGNORE INTO refused (key) VALUES (?)", key);
      }
      return Response.json({ key });
    }
    return new Response("not found", { status: 404 });
  }

  write(body) {
    const entries = body.entries ?? [];
    const rewrites = body.rewrites ?? [];
    for (const { key } of [...entries, ...rewrites]) {
      if (this.exec("SELECT 1 FROM refused WHERE key = ?", key).length > 0) {
        return new Response(`entry ${key} is refused`, { status: 422 });
      }
    }
    let next = this.exec("SELECT COALESCE(MAX(arrived), 0) + 1 AS n FROM entries")[0].n;
    for (const entry of entries) {
      this.exec(
        "INSERT INTO arrivals (projection, stream, seq) VALUES (?, ?, ?)",
        body.projection, entry.stream, entry.seq,
      );
      this.exec(
        `INSERT INTO entries (key, projection, stream, seq, kind, event, arrived)
         VALUES (?, ?, ?, ?, ?, ?, ?) ON CONFLICT (key) DO NOTHING`,
        entry.key, body.projection, entry.stream, entry.seq, entry.kind,
        JSON.stringify(entry.event), next++,
      );
    }
    for (const { key, new: replacement } of rewrites) {
      if (replacement === null) {
        this.exec("DELETE FROM entries WHERE key = ?", key);
      } else {
        this.exec(
          "UPDATE entries SET kind = ?, event = ? WHERE key = ?",
          replacement.kind, JSON.stringify(replacement.event), key,
        );
      }
    }
    if (body.recall) this.recall(body.projection, body.recall);
    return Response.json({ written: entries.length, rewritten: rewrites.length });
  }

  // A rewrite or a delete of an account whose history was compacted, for the entries of the events
  // it no longer holds. A delete drops them. A rewrite cannot be run here: any rewrite drops the
  // notes still plain, which is what the bank's rewrites are for.
  recall(projection, { stream, through, name }) {
    const which = "projection = ? AND stream = ? AND seq <= ?";
    if (name === "$delete") {
      this.exec(`DELETE FROM entries WHERE ${which}`, projection, stream, through);
    } else {
      this.exec(
        `UPDATE entries SET event = json_remove(event, '$.note')
         WHERE ${which} AND json_type(event, '$.note') = 'text'`,
        projection, stream, through,
      );
    }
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
