import * as workers from "cloudflare:workers";

const moduleApi = typeof workers.tracing?.enterSpan === "function";

// Count callback entry independently of whether the runtime stores a span.
async function observe(custom, phase, work, ctx) {
  const api = moduleApi ? workers.tracing : ctx?.tracing;
  const active = () => api?.getActiveSpan?.()?.spanContext?.()?.spanId;
  const parent = active();
  const evidence = { calls: 0, context: "unavailable" };
  async function run(span) {
    if (++evidence.calls !== 1) throw new Error("duplicate callback");
    const id = span?.spanContext?.()?.spanId;
    const before = active();
    span?.setAttribute("probe.phase", phase);
    console.log({ event: "probe_console", phase });
    const result = await work();
    if (id && before && !/^0+$/.test(id)) {
      evidence.context = id !== parent && id === before && id === active() ? "active" : "mismatch";
    }
    return result;
  }
  const result = custom && typeof api?.enterSpan === "function"
    ? await api.enterSpan(`probe.${phase}`, run)
    : await run();
  if (parent !== active()) evidence.context = "mismatch";
  return { ...result, [phase]: evidence };
}

export class Probe extends workers.DurableObject {
  arrivals = 0;

  async fetch(request) {
    const path = new URL(request.url).pathname;
    const storage = this.ctx.storage;
    if (path === "/status") return Response.json((await storage.get("result")) ?? null);
    if (path === "/database") storage.sql.exec("SELECT * FROM db_canary_731");

    const custom = request.headers.get("mode") === "custom";
    return Response.json(await observe(custom, "object", async () => {
      // Both requests must enter this instance before either can finish.
      const order = ++this.arrivals;
      while (this.arrivals < 2) await scheduler.wait(5);
      if (order === 2) {
        await storage.put("custom", custom);
        await storage.setAlarm(Date.now() + 25);
      }
      return { order };
    }));
  }

  async alarm() {
    const storage = this.ctx.storage;
    const result = await observe(await storage.get("custom"), "alarm", async () => {
      const count = (await storage.get("count")) ?? 0;
      await storage.put("count", count + 1);
      return { count: count + 1 };
    });
    await storage.put("result", result);
  }
}

export default {
  async fetch(request, env, ctx) {
    const url = new URL(request.url);
    const object = env.OBJECT.getByName("name_canary_731");
    if (url.pathname === "/identity") return Response.json(object.id.toString());
    if (url.pathname === "/status" || url.pathname === "/database") return object.fetch(request);
    const custom = request.headers.get("mode") === "custom";
    const result = await observe(custom, "request", async () => {
      if (url.pathname === "/error") throw new Error("handler_canary_731");
      if (url.pathname !== "/path_canary_731" || url.searchParams.get("after") !== "after_canary_731" ||
          url.searchParams.get("other") !== "query_canary_731" ||
          request.headers.get("probe") !== "header_canary_731" || await request.text() !== "body_canary_731") {
        throw new Error("invalid fixture");
      }
      const response = await object.fetch(request.url, { headers: { mode: request.headers.get("mode") } });
      return response.json();
    }, ctx);
    return Response.json({
      ...result,
      moduleApi,
      contextApi: typeof ctx.tracing?.enterSpan === "function",
    });
  },
};
