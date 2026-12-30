using Workerd = import "/workerd/workerd.capnp";

const config :Workerd.Config = (
  services = [(name = "probe", worker = (
    modules = [(name = "probe.mjs", esModule = embed "probe.mjs")],
    compatibilityDate = "2026-12-01",
    bindings = [(name = "OBJECT", durableObjectNamespace = "Probe")],
    durableObjectNamespaces = [(className = "Probe", uniqueKey = "synthetic-probe", enableSql = true)],
    durableObjectStorage = (inMemory = void),
  ))],
  sockets = [(name = "probe", address = "127.0.0.1:0", http = (), service = "probe")],
);
