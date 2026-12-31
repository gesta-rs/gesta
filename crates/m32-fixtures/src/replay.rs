use crate::{
    Corpus, Coverage,
    admission::Pool,
    authority::Authority,
    graph::{closure, index, journal_entries},
    num,
    registry::Registry,
    staging::Staging,
    text,
};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Default)]
struct Provider<'a> {
    instances: BTreeSet<String>,
    admitted: BTreeMap<&'a str, Value>,
    calls: BTreeMap<&'a str, &'a Value>,
    order: Vec<&'a str>,
    deferred: BTreeMap<&'a str, &'a Value>,
    creates: u64,
    deletes: u64,
    updates: u64,
}
impl<'a> Provider<'a> {
    fn apply(&mut self, s: &Value) {
        let id = text(&s["instance"]);
        match text(&s["provider"]) {
            "create" | "create_replacement" | "replace_create_first" => {
                assert!(self.instances.insert(id.to_owned()));
                self.creates += 1;
            }
            "update" => {
                assert!(self.instances.contains(id));
                self.updates += 1;
            }
            "cleanup" | "delete" | "replace_delete_first" => {
                assert!(self.instances.remove(id));
                self.deletes += 1;
            }
            other => panic!("unknown action {other}"),
        }
    }
    fn step(&mut self, s: &'a Value, a: &Authority, st: &Staging, c: &Corpus) {
        a.allowed(s);
        if s["provider"] == "observe" {
            let d = text(&s["dispatch_id"]);
            assert!(st.journal.contains_key(d));
            assert_eq!(self.instances.contains(text(&s["instance"])), s["expect"] == "present");
            match text(&s["proof"]) {
                "applied" | "deleted" => {
                    assert!(self.deferred.is_empty());
                    assert_eq!(self.calls[d]["instance"], s["instance"]);
                    if c.version >= 8 {
                        assert_eq!(s["proof"] == "deleted", s["expect"] == "absent");
                    }
                }
                "not_applied_final" => assert!(!self.calls.contains_key(d)),
                "absent" | "present" => assert_eq!(s["expect"], s["proof"]),
                p => panic!("unknown proof {p}"),
            };
            return;
        }
        let d = text(&s["dispatch"]);
        assert_eq!(self.admitted[d], a.active);
        assert!(self.calls.insert(d, s).is_none());
        self.order.push(d);
        let record = &c.opened[text(&st.journal[d])];
        assert_eq!(record["action"], s["provider"]);
        if let Some(key) = s["defer"].as_str() {
            assert!(self.deferred.insert(key, s).is_none());
        } else if s["result"] != "definitive_refusal" {
            self.apply(s);
        }
    }
}
fn clear(dirty: &mut Value) {
    if !dirty["root"].is_null() {
        *dirty = json!({"generation":num(&dirty["generation"])+1,"root":null});
    }
}
fn strings(v: &Value) -> BTreeSet<String> {
    v.as_array().into_iter().flatten().map(|id| text(id).to_owned()).collect()
}
fn error(case: &Value) -> Option<&str> {
    let ok = &case["expect"]["ok"];
    if case["check"] == "http" && num(&ok["status"]) >= 400 {
        Some(text(&ok["body"]["error"]))
    } else {
        case["expect"]["error"].as_str()
    }
}

pub(crate) fn run<'a>(c: &'a Corpus, case: &'a Value, stats: &mut Coverage) {
    let initial = &case["input"]["initial"];
    let mut a = Authority::new(initial);
    let mut reg = Registry::new(initial, &c.limits);
    let mut pool = Pool::new(initial);
    let mut st = Staging::default();
    let mut provider = Provider { instances: strings(&initial["instances"]), ..Default::default() };
    let mut head = initial["head"].clone();
    let mut dirty = initial.get("dirty").cloned().unwrap_or(json!({"generation":0,"root":null}));
    let mut pending = initial["pending"].clone();
    let (mut identity, mut binding, mut receipt, mut installed, mut stage_ack, mut gate) =
        (Value::Null, Value::Null, Value::Null, Value::Null, Value::Null, Value::Null);
    let (mut release, mut release_ack, mut progress, mut ticket, mut historical) =
        (Value::Null, Value::Null, Value::Null, Value::Null, Value::Null);
    let (mut held, mut pins, mut proofs) = (BTreeMap::new(), BTreeMap::new(), BTreeMap::new());
    let mut unused = BTreeSet::new();
    let mut reclaimed = BTreeSet::new();
    let mut protected = false;
    let mut exhausted = false;
    let mut fresh = false;
    let mut must_discover = false;
    let mut reader = None;
    let mut shadow = Value::Null;
    let mut aborting = false;
    let mut retired = BTreeSet::new();
    let mut claims = BTreeSet::new();
    let mut declarations = BTreeMap::new();
    let mut edge_receipt = None;
    let mut opening_generation = 0;
    for original in case["input"]["steps"].as_array().unwrap() {
        stats.steps += 1;
        let mut s = original;
        let mut delivered = false;
        if let Some(key) = s["hold"].as_str() {
            assert!(held.insert(key, (s, a.active.clone())).is_none());
            continue;
        }
        if let Some(fault) = s["fault"].as_str() {
            a.fault(s);
            match fault {
                "restart" | "fresh_client" => {
                    st.restart();
                    reader = None;
                    fresh = fault == "fresh_client";
                    must_discover = c.version >= 8;
                }
                "provider_complete" => {
                    let deferred = provider.deferred.remove(text(&s["message"])).unwrap();
                    provider.apply(deferred);
                }
                "exhaust_unreserved" => exhausted = true,
                "clock" | "unavailable" | "restore" | "barrier" => {}
                "deliver" => {
                    let (sent, grant) = held.remove(text(&s["message"])).unwrap();
                    let x = &c.cases[text(&sent["run"])]["input"];
                    match text(&s["expect"]) {
                        "original" => {
                            s = sent;
                            delivered = true
                        }
                        "aborting" | "decided" => assert_eq!(reg.decision["phase"], s["expect"]),
                        "stale_writer" => assert_ne!(grant, a.active),
                        "stale_journal" => {
                            let b = &x["request"]["body"];
                            assert_ne!(st.journal[text(&b["dispatch"])], b["expected"]);
                        }
                        "superseded_operation" => assert_ne!(x["message"]["operation"], pending),
                        other => panic!("held reply {other}"),
                    }
                }
                other => panic!("unknown fault {other}"),
            }
            if !delivered {
                continue;
            }
        }
        if let Some((client, generation, operation)) = &reader
            && !delivered
            && s.get("authority").is_none()
            && s.get("client").is_some()
            && !pending.is_null()
        {
            assert_eq!(client, &s["client"]);
            assert_eq!(generation, &a.active["writer_generation"]);
            assert_eq!(operation, &pending);
        }
        if s.get("provider").is_some() {
            assert!(!must_discover);
            provider.step(s, &a, &st, c);
            continue;
        }
        let key = text(&s["run"]);
        let item = &c.cases[key];
        let check = text(&item["check"]);
        let x = &item["input"];
        let r = &item["expect"]["ok"];
        let req = &x["request"];
        let path = req["path"].as_str().unwrap_or("");
        let b = &req["body"];
        let reply = &r["body"];
        let act = x["action"].as_str().unwrap_or("");
        let msg = &x["message"];
        let err = error(item);
        if must_discover {
            assert!(
                matches!(check, "discover" | "discover_ticket" | "retry_input" | "read_shadow")
                    || path.ends_with("/lease"),
                "missing discovery before {key}"
            );
        }
        if path.ends_with("/lease") && err.is_none() && !pending.is_null() {
            must_discover = c.version >= 8;
            reader = None;
            st.restart();
        }
        if act == "promote" && err.is_none() {
            assert!(!receipt.is_null());
            assert_eq!(msg["receipt"], receipt);
        }
        if reg.closed && matches!(check, "inspect_owner" | "inspect") {
            assert_eq!(
                err,
                Some(if a.offline.is_empty() { "fenced" } else { "authority_unavailable" })
            );
        }
        if a.apply(s, item) {
            continue;
        }
        if !delivered && err.is_none() {
            a.validate(s, item);
        }
        if check == "participant" {
            assert!(matches!(
                (text(&x["to"]), text(&x["from_object"])),
                ("registry", "stage") | ("stage", "registry")
            ));
            if err.is_none()
                && matches!(
                    act,
                    "charge_capacity"
                        | "release_capacity"
                        | "stage_owners"
                        | "publish_owners"
                        | "publish"
                        | "open_gate"
                        | "retire_reservation"
                        | "release_instance"
                        | "install"
                )
            {
                progress = act.into();
            }
            if matches!(act, "admit_bounds" | "confirm_bounds") {
                assert_eq!(x["to"], if act == "admit_bounds" { "registry" } else { "stage" });
                a.validate(s, item);
            }
            if pool.participant(act, msg, r, err) {
                continue;
            }
        }
        if let Some(reason) = err {
            match reason {
                "stale_dirty" => assert_ne!(
                    x.get("expected_generation").unwrap_or(&x["dirty_generation"]),
                    &dirty["generation"]
                ),
                "fenced" => assert!(reg.closed),
                "batch_conflict" => reg.conflict(msg),
                "incomplete" => assert!(!reg.front.is_empty() || receipt.is_null()),
                "decided" => assert_eq!(reg.decision["phase"], "decided"),
                "already_ready" => assert!(!identity.is_null()),
                "recovery_required" => assert!(!dirty["root"].is_null()),
                "not_dirty" => assert!(dirty["root"].is_null()),
                "retired" => assert!(!reg.retired.is_empty()),
                "stale_cursor" => assert_ne!(b["expected_version"], st.cursor["version"]),
                "stale_obligations" => assert!(
                    b["expected_root"] != st.obligations
                        || b["phase"] != "recovering"
                        || journal_entries(c, &b["expected_journal"]) != st.journal
                ),
                "outcome_unknown" => assert!(st.journal.values().any(|h| matches!(
                    c.opened[text(h)]["outcome"].as_str(),
                    Some("pending" | "unknown")
                ))),
                "inconclusive" => assert!(
                    matches!(text(&x["proof"]), "absent" | "present")
                        && st.journal.contains_key(text(&x["dispatch"]))
                ),
                "blocked" => {
                    let plan = index(c, &st.plan);
                    let prior = text(&plan[text(&x["dispatch"])]["requires"]);
                    assert!(
                        st.journal
                            .get(prior)
                            .is_none_or(|h| c.opened[text(h)]["outcome"] != "deleted_prior")
                    );
                }
                "protected" => assert!(
                    protected
                        && reg.owners.contains_key(text(&x["resource"]))
                        && provider.calls.is_empty()
                ),
                "capacity" if check == "allocate" => assert!(exhausted),
                "capacity" => assert!(!pool.fits(b)),
                "stale_membership" => {
                    assert_ne!(b["expected_membership_generation"], binding["registered_at"])
                }
                "restart" | "not_reachable" => {
                    let (path, id) = path.split_once("?pin=").unwrap();
                    let pin: &Value = &pins[id];
                    if reason == "restart" {
                        assert!(a.now >= num(&pin["expires_ms"]));
                    } else {
                        assert!(
                            !closure(c, &pin["head"]).contains(path.rsplit('/').next().unwrap())
                        );
                    }
                }
                "bounds_pending" => {
                    a.allowed(s);
                    assert_eq!(x["operation"], pending);
                    assert_eq!(pool.progress()["plan_phase"], "bounds_accepted");
                    assert!(st.intents.contains_key(text(&x["dispatch"])));
                    assert!(!pool.admitted && provider.calls.is_empty());
                }
                "reservation_conflict" => {
                    a.validate(s, item);
                    pool.quote_conflict(b);
                }
                "request_conflict" => {
                    pool.reserve(req, text(&req["headers"]["gesta-request"]), true, true)
                }
                other => panic!("unknown refusal {other}"),
            };
            continue;
        }
        match check {
            "initialize" => {
                assert!(identity.is_null() || identity == *r);
                identity = r.clone();
            }
            "discover" => {
                a.allowed(s);
                let mut facts = st.discover(c, &x["stage"], num(&x["page_limit"]));
                if c.version >= 9 {
                    assert_eq!(pending, st.operation);
                    assert!(!pending.is_null());
                    let generation = &a.active["writer_generation"];
                    facts["reader"] = json!({"client":s["client"],"writer_generation":generation,"operation":pending});
                    facts["obligations"] = st.obligations.clone();
                    let mut state = pool.progress();
                    state["aborting"] = aborting.into();
                    state["retired"] = json!(retired);
                    state["verification"] = st.cursor.clone();
                    state["installed"] = installed.clone();
                    state["shadow"] = shadow.clone();
                    state["flipped"] =
                        if shadow.is_null() { Value::Null } else { reg.flipped.clone() };
                    state["stage_ack"] = stage_ack.clone();
                    state["gate"] = gate.clone();
                    state["release"] = release.clone();
                    state["release_ack"] = release_ack.clone();
                    facts["progress"] = state;
                    reader = Some((s["client"].clone(), generation.clone(), pending.clone()));
                } else {
                    facts["progress"] = progress.clone();
                }
                facts["decision"] = reg.decision.clone();
                facts["dirty"] = dirty.clone();
                facts["capacity"] = pool.id.clone();
                assert_eq!(*r, facts, "{key}");
                must_discover = false;
            }
            "retry_input" => {
                assert!(c.version < 9 || pending.is_null());
                assert_eq!(r["request"], x["request"]);
                must_discover = false;
            }
            "discover_ticket" => {
                assert!(c.version < 9 || pending.is_null());
                assert_eq!(*r, ticket);
                must_discover = false;
            }
            "read_shadow" => {
                assert!(c.version < 9 || pending.is_null());
                assert_eq!(r["next_batch"], reg.history.len());
                assert_eq!(r["offset"], reg.history.last().unwrap().1["offset"]);
                must_discover = false;
            }
            "record_emergency" => {
                assert!(
                    exhausted && pool.ready() && provider.calls.contains_key(text(&x["dispatch"]))
                );
                st.journal.insert(text(&x["dispatch"]).into(), r["version"].clone());
            }
            "inspect_owner" => {
                assert_eq!(
                    reg.owners.get(text(&x["resource"])).unwrap_or(&Value::Null),
                    &r["active"]
                );
                assert_eq!(r["reserved"], pending);
            }
            "resolve" => {
                assert_eq!(binding["address"], x["address"]);
                assert_eq!(r["binding"], binding);
                assert_eq!(r["membership_generation"], binding["registered_at"]);
            }
            "resolve_declaration" => {
                let declaration: &Value = declarations[&crate::raw(&x["key"])];
                assert_eq!(x["operation"], pending);
                assert_eq!(declaration["operation"], pending);
                assert_eq!(r["id"], declaration["resource"]);
                assert_eq!(r["instance"], declaration["instance"]);
                assert!(claims.contains(text(&r["id"])));
            }
            "inspect" => {
                assert!(!reg.closed);
                assert_eq!(r["head"], head);
                assert_eq!(r["owner"], json!(reg.owners.values().next()));
                assert_eq!(r["reservations"], u8::from(pool.charged()));
                assert!(claims.is_empty());
            }
            "plan" => {
                assert_eq!(r["head"], head);
                assert_eq!(x["address"], binding["address"]);
                assert!(!reg.closed && pending.is_null() && dirty["root"].is_null());
                let wanted = &x["resource"];
                assert_eq!(wanted["stage"], binding["stage"]);
                let rows = index(c, &c.objects[text(&head)]["roots"]["resources"]);
                let mut matches = rows.iter().filter(|(_, reference)| {
                    let row = &c.opened[text(&reference["version"])];
                    ["name", "type", "parent"].iter().all(|field| row[*field] == wanted[*field])
                });
                let (id, _) = matches.next().unwrap();
                assert!(matches.next().is_none() && reg.owners.contains_key(id));
                assert_eq!(r["changes"], json!([]));
            }
            "inspect_copies" => {
                let resource = text(&x["resource"]);
                let prior = &reg.owners[resource]["instances"][0]["id"];
                let deleted = st.journal.values().any(|version| {
                    let row = &c.opened[text(version)];
                    row["resource"] == resource
                        && row["outcome"] == "deleted_prior"
                        && row["prior"]["instance"] == *prior
                });
                assert_eq!(r["proposed"], *unused.first().unwrap());
                assert_eq!(provider.instances.contains(text(prior)), !deleted);
                assert_eq!(r["current"], json!((!deleted).then_some(prior)));
                assert_eq!(r["cleanup"], if deleted { json!([]) } else { json!([prior]) });
            }
            "pin_disposition" => {
                assert_eq!(x["manifest"], st.manifest);
                assert_eq!(x["operation"], st.operation);
                assert_eq!(r["disposition"], x["evidence"]);
                assert!(reg.dispositions.iter().any(|d| d["operation"] == st.operation
                    && d["evidence"] == x["evidence"]
                    && d["action"] == "retained"));
                let evidence = index(c, &c.objects[text(&st.predecessor)]["roots"]["evidence"]);
                assert_eq!(r["reference"], evidence[text(&x["evidence"])]);
            }
            "check_intent" => {
                let proposed = &x["proposed"];
                let dispatch = text(&proposed["dispatch"]);
                let version = &st.intents[dispatch];
                assert_eq!(x["approved"]["version"], *version);
                assert_eq!(
                    x["approved"]["length"],
                    crate::decode(text(&c.versions[text(version)])).len()
                );
                let mut allowed = c.opened[text(version)].clone();
                assert_eq!(allowed["action"], "replace_create_first");
                assert_eq!(allowed["operation"], pending);
                assert!(unused.contains(text(&allowed["instance"])));
                allowed["order"] = Value::Null;
                allowed["instance"] = allowed["prior_instance"].clone();
                allowed["action"] = proposed["action"].clone();
                match text(&allowed["action"]) {
                    "noop" => allowed["proposal"] = Value::Null,
                    "update" => {
                        for field in ["instance", "lookup"] {
                            allowed["proposal"][field] = allowed["prior"][field].clone();
                        }
                    }
                    other => panic!("unapproved reduction {other}"),
                }
                assert_eq!(&allowed, proposed);
                assert_eq!(*r, true);
            }
            "inspect_registry" => {
                assert!(!reg.closed && !reg.flipped.is_null());
                assert_eq!(r["gate"], "open");
                assert_eq!(r["owners"], json!(reg.owners));
                assert!(r["shadow"].is_null());
                assert_eq!(r["reclaimable"], pending.is_null());
            }
            "inspect_published" => {
                assert!(!reg.closed);
                assert_eq!(head, r["head"]);
                assert_eq!(reg.owners[text(&r["owner"]["resource"])], r["owner"]);
                assert_eq!(strings(&r["instances"]), provider.instances);
            }
            "journal_root" => {
                assert_eq!(x["operation"], pending);
                assert_eq!(journal_entries(c, r), st.journal);
            }
            "read_operation" => {
                assert_eq!(x["operation"], pending);
                assert_eq!(r["operation"], pending);
                assert_eq!(r["predecessor_head"], st.predecessor);
                assert_eq!(r["plan_root"], st.plan);
                assert_eq!(r["checkpoint"], st.checkpoint);
                assert_eq!(r["dirty"], dirty);
                assert_eq!(r["obligations_root"], st.obligations);
                if c.version >= 9 {
                    assert_eq!(r["resolution_root"], st.resolution);
                }
                assert_eq!(&r["capacity"], pool.reservation());
                assert_eq!(journal_entries(c, &r["journal_root"]), st.journal);
                assert_eq!(a.active["mode"], "recovery_only");
                assert_eq!(r["phase"], "recovering");
                for field in [
                    "store",
                    "stage",
                    "binding_generation",
                    "membership_generation",
                    "graph_generation",
                ] {
                    assert_eq!(r[field], a.active[field]);
                }
            }
            "read_verification" => {
                assert_eq!(x["operation"], pending);
                assert_eq!(*r, st.cursor);
            }
            "read_intent" => {
                let version = &st.journal[text(&x["dispatch"])];
                assert_eq!(r["version"], *version);
                assert_eq!(r["length"], crate::decode(text(&c.versions[text(version)])).len());
                let row = &c.opened[text(version)];
                for field in ["operation", "resource", "outcome", "dispatch"] {
                    assert_eq!(r[field], row[field]);
                }
            }
            "availability" => {
                assert_eq!(r["head"], head);
                assert_eq!(
                    r["available"],
                    !index(c, &dirty["root"]).contains_key(text(&x["resource"]))
                );
            }
            "inspect_dirty" => assert_eq!(*r, dirty),
            "capacity_status" | "inspect_charges" => pool.inspect(r),
            "reserve_copy" => {
                assert!(pool.admitted && unused.insert(text(&r["reserved"])));
            }
            "reserve" => {
                assert!(pool.admitted);
                claims.insert(text(&x["resource"]));
            }
            "release_unused" => {
                assert!(claims.remove(text(&x["resource"])));
            }
            "collect_one" | "start_collection" => {
                let parent = &x["head"];
                assert_ne!(*parent, head);
                let pinned = pins
                    .values()
                    .any(|pin| pin["head"] == *parent && num(&pin["expires_ms"]) > a.now);
                if check == "collect_one" {
                    assert!(pinned);
                    assert_eq!(*r, json!({"reason":"pinned","reclaimed":false}));
                } else {
                    assert!(!pinned);
                    assert_eq!(r["parent"], *parent);
                    assert!(closure(c, parent).contains(text(&r["edge"])));
                    ticket = r.clone();
                }
            }
            "release_edge" => {
                assert_eq!(*x, ticket);
                if let Some(previous) = edge_receipt {
                    assert_eq!(previous, r);
                } else {
                    assert!(!closure(c, &head).contains(text(&x["edge"])));
                    assert_eq!(r["remaining"], 0);
                    assert_eq!(r["enqueue"], x["edge"]);
                    assert!(reclaimed.insert(text(&x["parent"]).to_string()));
                    edge_receipt = Some(r);
                }
            }
            "collect_batch" => reclaimed.extend(strings(&r["retired"])),
            "freeze_dispatch" => {
                assert_eq!(st.cursor["phase"], "verified");
                assert_eq!(r["manifest"], st.manifest);
                assert_eq!(r["admission"], "closed");
                proofs.insert(text(&x["choice"]), r);
            }
            "extend_dirty" => {
                assert!(pool.admitted);
                assert_eq!(x["expected_generation"], dirty["generation"]);
                let mut names: BTreeSet<_> = index(c, &dirty["root"]).into_keys().collect();
                names.extend(strings(&x["add"]));
                assert!(index(c, &r["root"]).into_keys().eq(names));
                dirty = r.clone();
            }
            "admit_dispatch" => {
                a.allowed(s);
                let d = text(&x["dispatch"]);
                assert!(pool.admitted && !reg.closed);
                assert!(release.is_null() || release["state"] == "confirmed");
                assert_eq!(st.journal[d], x["version"]);
                assert_eq!(dirty["generation"], x["dirty_generation"]);
                let row = &c.opened[text(&st.journal[d])];
                assert!(index(c, &dirty["root"]).contains_key(text(&row["resource"])));
                provider.admitted.insert(d, a.active.clone());
            }
            "reclaim_operation" => {
                assert_eq!(head, r["head"]);
                if let Some(e) = r.get("evidence") {
                    assert_eq!(c.objects[text(&head)]["roots"]["evidence"], *e);
                }
            }
            "disposition" => {
                protected = x["captured"]["protect"] == true || x["effective"]["protect"] == true;
                assert_eq!(protected, *r == "refuse");
                if *r == "retain" {
                    st.retain(c);
                }
            }
            "participant" => match act {
                "release_instance" => {
                    for (k, v) in release.as_object().unwrap() {
                        if k != "state" {
                            assert_eq!(&msg[k], v);
                        }
                    }
                    release_ack = release.clone();
                    release_ack["state"] = "registry_released".into();
                    assert_eq!(r["receipt"], release_ack);
                    unused.remove(text(&msg["instance"]));
                }
                "confirm_instance_release" => {
                    assert!(!release_ack.is_null());
                    assert_eq!(msg["receipt"], release_ack);
                    release["state"] = "confirmed".into();
                    assert_eq!(release, *r);
                }
                "retire_reservation" => {
                    reg.retired.insert(text(&r["retired"]).into());
                    retired.insert(text(&r["retired"]));
                    claims.remove(text(&r["retired"]));
                    declarations.retain(|_, d: &mut &Value| d["resource"] != r["retired"]);
                }
                "arbitrate" => {
                    assert_eq!(x["to"], "registry");
                    assert_eq!(&msg["proof"], proofs[text(&msg["choice"])]);
                    assert!(reg.decision.is_null() || reg.decision == *r);
                    reg.decide(r);
                    if r["phase"] == "aborting" {
                        aborting = true;
                        pool.abort();
                    }
                }
                "record_abort" => assert_eq!(reg.decision["phase"], "aborting"),
                "install" => {
                    assert!(reg.closed);
                    assert_eq!(r["gate_sequence"], reg.sequence);
                    assert_eq!(reg.decision, msg["decision"]);
                    assert_eq!(reg.decision["phase"], "decided");
                    head = r["installed"].clone();
                    assert_eq!(c.objects[text(&st.manifest)]["candidate_head"], head);
                    installed = r.clone();
                }
                "begin_ownership" => {
                    assert_eq!(msg["ack"], installed);
                    assert_eq!(x["to"], "registry");
                    let decision = reg.decision.clone();
                    reg.begin(msg, &decision);
                    shadow = r.clone();
                }
                "stage_owners" => {
                    assert_eq!(x["to"], "registry");
                    reg.batch(msg, r);
                    shadow = reg.history.last().unwrap().1.clone();
                }
                "publish_owners" => {
                    reg.flip(msg, r);
                    claims.retain(|k| !reg.owners.contains_key(*k));
                }
                "publish" => {
                    assert_eq!(msg["ack"], reg.flipped);
                    assert_eq!(r["installed"], head);
                    assert_eq!(r["ownership_epoch"], reg.epoch);
                    assert_eq!(reg.epoch, c.objects[text(&head)]["ownership_epoch"]);
                    if stage_ack.is_null() {
                        assert_eq!(dirty, c.objects[text(&st.checkpoint)]["dirty"]);
                        clear(&mut dirty);
                        stage_ack = r.clone();
                    } else {
                        assert_eq!(stage_ack, *r);
                    }
                }
                "open_gate" => {
                    assert_eq!(msg["ack"], stage_ack);
                    assert_eq!(x["to"], "registry");
                    reg.reopen(&stage_ack, r);
                    gate = r.clone();
                }
                "finish_publication" => {
                    assert!(!gate.is_null());
                    assert_eq!(msg["gate"], gate);
                    assert_eq!(r["manifest"], st.manifest);
                    receipt = r.clone();
                    pending = Value::Null;
                    pool.terminal();
                }
                other => panic!("unknown participant action {other}"),
            },
            "http" => {
                let action = path.rsplit('/').next().unwrap();
                if path.contains("/recover/") {
                    assert_eq!(a.active["mode"], "recovery_only");
                    st.recover(c, s, action, b, reply, &release);
                    continue;
                }
                match action {
                    "register" => {
                        assert!(binding.is_null() || binding == *reply);
                        binding = reply.clone();
                        if head.is_null() {
                            head = c
                                .objects
                                .as_object()
                                .unwrap()
                                .iter()
                                .find(|(_, h)| {
                                    h["revision"] == 0
                                        && h["stage"] == binding["stage"]
                                        && h.get("roots").is_some()
                                })
                                .unwrap()
                                .0
                                .clone()
                                .into();
                        }
                    }
                    "pins" => {
                        assert_eq!(reply["head"], head);
                        assert_eq!(reply["revision"], c.objects[text(&head)]["revision"]);
                        assert_eq!(reply["dirty"], dirty);
                        assert!(pins.insert(text(&reply["id"]), reply.clone()).is_none());
                    }
                    "release" if path.ends_with("/pins/release") => {
                        pins.remove(text(&b["id"])).unwrap();
                    }
                    "open" => {
                        assert_eq!(head, b["predecessor"]);
                        assert_eq!(reply["requested_capacity"], b["requested_capacity"]);
                        pool.open(b);
                        st = Staging::open(c, b);
                        pending = st.operation.clone();
                        opening_generation = num(&dirty["generation"]);
                        reg.decision = Value::Null;
                        proofs.clear();
                        installed = Value::Null;
                        stage_ack = Value::Null;
                        gate = Value::Null;
                        release = Value::Null;
                        release_ack = Value::Null;
                        progress = Value::Null;
                        shadow = Value::Null;
                        aborting = false;
                        retired.clear();
                        reader = None;
                    }
                    "finish" if path.ends_with("/abort/finish") => {
                        assert!(!pool.charged());
                        assert!(reg.decision.is_null() || reg.decision["phase"] == "aborting");
                        assert!(
                            st.journal.values().all(|h| c.opened[text(h)]["outcome"] == "failed")
                        );
                        receipt = reply.clone();
                        pending = Value::Null;
                        pool.terminal();
                        if num(&dirty["generation"]) != opening_generation {
                            clear(&mut dirty);
                        }
                    }
                    "abort" | "begin-release" => {
                        progress = reply["phase"].clone();
                        if action == "begin-release" {
                            pool.begin_release();
                        } else {
                            aborting = true;
                            pool.abort();
                        }
                        if progress == "aborted" {
                            pool.terminal();
                            pending = Value::Null;
                            receipt = reply.clone();
                        }
                    }
                    "reserve" if path.ends_with("/owners/reserve") => {
                        assert!(pool.admitted);
                        assert_eq!(b["operation"], pending);
                        assert!(!reg.retired.contains(text(&b["resource"])));
                        for field in ["resource", "operation", "instance"] {
                            assert_eq!(reply[field], b[field]);
                            assert_eq!(reply["declaration"][field], b[field]);
                        }
                        assert_eq!(reply["declaration"]["key"], b["key"]);
                        let d = &reply["declaration"];
                        if let Some(previous) = declarations.insert(crate::raw(&b["key"]), d) {
                            assert_eq!(previous, d);
                        }
                        claims.insert(text(&reply["resource"]));
                    }
                    "begin" | "reserve" if path.contains("/capacity/") => pool.reserve(
                        req,
                        text(s.get("request_id").unwrap_or(&req["headers"]["gesta-request"])),
                        action == "reserve",
                        false,
                    ),
                    "release"
                        if path.ends_with("/capacity/release")
                            || path.ends_with("/abort/release") =>
                    {
                        if path.ends_with("/capacity/release")
                            && !st.manifest.is_null()
                            && !c.objects[text(&st.manifest)]["delta_root"].is_null()
                        {
                            assert!(!gate.is_null());
                            assert_eq!(receipt["manifest"], st.manifest);
                        }
                        pool.release();
                    }
                    "resume" if path.ends_with("/capacity/resume") => {
                        assert_eq!(b["operation"], pending);
                        assert_eq!(b["id"], pool.id);
                        assert_eq!(reply, pool.reservation());
                    }
                    "staging" => {
                        assert!(pool.ready());
                        st.stage(c, b, reply);
                    }
                    "freeze-plan" => {
                        st.freeze(c, b);
                        pool.frozen(c, b, &c.objects[text(&head)]["stage"]);
                    }
                    "admit-bounds" => pool.admit(b, reply),
                    "resolve-dispatch" => {
                        assert!(pool.admitted);
                        assert_eq!(st.plan, b["plan_root"]);
                        assert_eq!(st.resolution, b["expected_root"]);
                        st.resolve(c, b, reply);
                        release = reply["release"].clone();
                        assert!(unused.contains(text(&release["instance"])));
                        assert_eq!(release["state"], "pending");
                        assert_eq!(release["intent"], b["resolution"]["intent"]);
                        assert_eq!(release["resolution_root"], st.resolution);
                        assert_eq!(index(c, &st.resolution)[text(&b["dispatch"])], b["resolution"]);
                    }
                    "resolve-release" => {
                        assert_eq!(release["state"], "confirmed");
                        assert_eq!(release["resolution_root"], b["root"]);
                        assert_eq!(release["instance"], b["instance"]);
                        assert_eq!(reply["released"], true);
                    }
                    "dirty" => {
                        assert!(pool.admitted);
                        assert_eq!(dirty["generation"], b["expected_generation"]);
                        assert!(index(c, &reply["root"]).into_keys().eq(strings(&b["members"])));
                        dirty = reply.clone();
                    }
                    "journal" => {
                        assert!(pool.admitted);
                        st.record(c, b, reply, &dirty, fresh);
                    }
                    "obligations" => {
                        assert_eq!(st.obligations, b["expected_root"]);
                        assert_eq!(journal_entries(c, &b["expected_journal"]), st.journal);
                        st.obligations = reply["root"].clone();
                        st.block(c, &b["entries"]);
                        assert_eq!(c.objects[text(&st.obligations)]["entries"], b["entries"]);
                    }
                    "checkpoint" => {
                        assert!(pool.admitted);
                        assert!(release.is_null() || release["state"] == "confirmed");
                        st.checkpoint(c, b, reply, &dirty);
                    }
                    "prepare" => st.prepare(b, reply),
                    "verify" => {
                        assert_eq!(b["expected_version"], st.cursor["version"]);
                        assert_eq!(reply["manifest"], st.manifest);
                        assert!(
                            reply["phase"] == "verified"
                                || num(&reply["version"]) == num(&st.cursor["version"]) + 1
                        );
                        st.cursor = reply.clone();
                    }
                    "decide" | "swap" => {
                        assert_eq!(st.cursor["phase"], "verified");
                        assert_eq!(b["manifest"], st.manifest);
                        let m = &c.objects[text(&st.manifest)];
                        if action == "decide" {
                            reg.decide(reply);
                        } else if head != m["candidate_head"] {
                            assert!(m["delta_root"].is_null());
                            head = m["candidate_head"].clone();
                            receipt = reply.clone();
                            pending = Value::Null;
                            pool.terminal();
                            clear(&mut dirty);
                        } else {
                            assert_eq!(*reply, receipt);
                        }
                    }
                    _ if reply["phase"] == "completed" => assert_eq!(reply["receipt"], receipt),
                    _ if path.contains("?pin=") && reply.get("revision").is_some() => {
                        let (route, id) = path.split_once("?pin=").unwrap();
                        let pin = &pins[id];
                        assert!(a.now < num(&pin["expires_ms"]));
                        historical = pin["revision"].clone();
                        assert_eq!(historical, reply["revision"]);
                        let key = route.rsplit('/').next().unwrap();
                        assert!(closure(c, &pin["head"]).contains(key));
                        if route.contains("/pages/") {
                            assert_eq!(reply["dirty"], pin["dirty"]);
                            assert_eq!(reply["availability"], pin["availability"]);
                            assert_eq!(reply["page"], c.objects[key]);
                        } else {
                            assert!(route.contains("/versions/"));
                            assert_eq!(reply["bytes"], c.versions[key]);
                        }
                    }
                    _ if reply["phase"] == "aborted" => assert_eq!(*reply, receipt),
                    _ => panic!("unhandled HTTP step {key}"),
                }
            }
            _ => panic!("unhandled schedule step {key}"),
        }
    }
    assert!(held.is_empty() && provider.deferred.is_empty() && !must_discover);
    let expected = &case["expect"]["ok"];
    let owners = &reg.owners;
    let copies: Vec<_> = owners
        .values()
        .flat_map(|v| v["instances"].as_array().unwrap().iter().map(|i| &i["id"]))
        .collect();
    let mut actual = json!({"head":head,"dirty":dirty,"receipt":receipt,"active":a.active,"pending":pending,"decision":reg.decision,"operation":st.operation,"reservations":u8::from(pool.charged()),"owner":owners.values().next(),"owners":owners,"active_owners":owners.len(),"owner_count":owners.len(),"retired":reg.retired,"dispositions":reg.dispositions,"active_instances":copies,"gate_sequence":reg.sequence,"gate":if reg.closed{"closed"}else{"open"},"registry_ack":reg.flipped,"batches":reg.history.len(),"registry_publications":reg.publications,"publications":reg.publications,"fenced":reg.closed||!dirty["root"].is_null(),"dispatches":provider.order,"creates":provider.creates,"updates":provider.updates,"deletes":provider.deletes,"binding":binding,"bindings":u8::from(!binding.is_null()),"identity":identity,"projects":u8::from(!identity.is_null()),"pins":pins.len(),"historical_revision":historical,"free_bytes":pool.free});
    for key in ["writer_generation", "token", "mode"] {
        actual[key] = a.active[key].clone();
    }
    actual["authorized"] = (a.active["mode"] == "active"
        && a.active == a.eligible
        && a.now < num(&a.active["expires_ms"]))
    .into();
    actual["membership_generation"] = binding["registered_at"].clone();
    if !head.is_null() {
        actual["deployment"] = c.objects[text(&head)]["deployment"].clone();
    }
    if expected.get("unstarted").is_some() {
        let mut unstarted = vec![];
        let mut replan = vec![];
        for (d, row) in index(c, &st.plan) {
            let call = provider.calls.get(d.as_str());
            if call.is_none() {
                unstarted.push(d);
            }
            if call.is_none_or(|s| s["result"] == "definitive_refusal") {
                replan.push(row["resource"].clone());
            }
        }
        actual["unstarted"] = json!(unstarted);
        actual["replan"] = json!(replan);
    }
    if expected.get("outstanding").is_some() {
        actual["outstanding"] = json!(
            st.journal
                .iter()
                .filter(|(_, h)| matches!(
                    c.opened[text(h)]["outcome"].as_str(),
                    Some("pending" | "unknown")
                ))
                .map(|(d, _)| d)
                .collect::<Vec<_>>()
        );
    }
    for (k, v) in expected.as_object().unwrap() {
        match k.as_str() {
            "instances" => assert_eq!(strings(v), provider.instances),
            "absent" => {
                for id in strings(v) {
                    assert!(!actual.to_string().contains(&id) && !provider.instances.contains(&id));
                }
            }
            "reachable" => {
                let set = strings(v);
                assert!(set.is_subset(&closure(c, &head)) && set.is_disjoint(&reclaimed));
            }
            "reclaimed" => assert_eq!(strings(v), reclaimed),
            _ => assert_eq!(actual.get(k).unwrap(), v, "final {k}"),
        }
    }
}
