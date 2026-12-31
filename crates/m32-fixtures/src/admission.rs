use crate::{Corpus, graph::index, num, raw, text};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};

fn total(q: &Value) -> u64 {
    assert_eq!(q.as_object().unwrap().len(), 5);
    ["cache", "shadow", "receipts", "frontier", "overhead"].iter().map(|k| num(&q[*k])).sum()
}

pub(crate) fn quote(c: &Corpus, case: &Value) {
    let x = &case["input"];
    let b = &x["bounds"];
    let free = &x["available"];
    let q = if b.is_null() { &x["index"] } else { &b["index"] };
    let amount = total(q);
    assert!(num(&q["cache"]) <= num(&c.limits["owner_cache_bytes"]));
    let (fits, answer) = if b.is_null() {
        let page = &c.objects[text(&x["delta_root"])];
        assert_eq!(q["cache"], raw(page).len());
        assert_eq!(q["shadow"], raw(&page["entries"]).len());
        (num(free) >= amount, json!({"bytes":amount}))
    } else {
        let stage: u64 =
            b.as_object().unwrap().iter().filter(|(k, _)| *k != "index").map(|(_, v)| num(v)).sum();
        assert_eq!(x["request"]["index_bytes"], amount);
        assert_eq!(x["request"]["stage_bytes"], stage);
        (num(&free["stage"]) >= stage && num(&free["index"]) >= amount, x["request"].clone())
    };
    assert_eq!(
        case["expect"],
        if fits { json!({"ok":answer}) } else { json!({"error":"capacity"}) }
    );
}

pub(crate) struct Pool {
    pub id: Value,
    pub free: Value,
    pub admitted: bool,
    opening: u64,
    stage: u64,
    registry: u64,
    ready: bool,
    releasing: bool,
    aborted: bool,
    stage_id: Value,
    operation: Value,
    reservation: Value,
    quote: Value,
    summary: Value,
    ack: Value,
    confirmed: bool,
    released: BTreeSet<String>,
    requests: BTreeMap<String, (String, bool)>,
}
impl Pool {
    pub fn new(seed: &Value) -> Self {
        Self {
            id: Value::Null,
            free: json!({"free":seed["free"].as_u64().unwrap_or(4096),"stage_free":seed["stage_free"].as_u64().unwrap_or(655360),"index_free":seed["index_free"].as_u64().unwrap_or(65536)}),
            admitted: false,
            opening: 0,
            stage: 0,
            registry: 0,
            ready: false,
            releasing: false,
            aborted: false,
            stage_id: Value::Null,
            operation: Value::Null,
            reservation: Value::Null,
            quote: Value::Null,
            summary: Value::Null,
            ack: Value::Null,
            confirmed: false,
            released: BTreeSet::new(),
            requests: BTreeMap::new(),
        }
    }
    pub fn charged(&self) -> bool {
        self.stage != 0 || self.registry != 0
    }
    pub fn open(&mut self, body: &Value) {
        assert!(!self.charged() && self.opening == 0);
        self.id = body["requested_capacity"].clone();
        assert!(!self.released.contains(text(&self.id)));
        self.stage_id = body["grant"]["stage"].clone();
        self.operation = body["operation"].clone();
        self.opening = num(&body["opening_bytes"]);
        self.debit("free", self.opening);
        self.releasing = false;
        self.aborted = false;
        self.reservation = Value::Null;
        self.quote = Value::Null;
        self.confirmed = false;
        self.admitted = false;
        self.ack = Value::Null;
        self.summary = Value::Null;
    }
    fn debit(&mut self, k: &str, n: u64) {
        self.free[k] =
            num(&self.free[k]).checked_sub(n).expect("insufficient live capacity").into();
    }
    fn credit(&mut self, k: &str, n: u64) {
        self.free[k] = (num(&self.free[k]) + n).into();
    }
    pub fn terminal(&mut self) {
        self.credit("free", self.opening);
        self.opening = 0;
    }
    pub fn fits(&self, body: &Value) -> bool {
        if let Some(n) = body.get("opening_bytes") {
            return num(n) <= num(&self.free["free"]);
        }
        let r = &body["reservation"];
        num(&r["stage_bytes"]) <= num(&self.free["stage_free"])
            && num(&r["index_bytes"]) <= num(&self.free["index_free"])
    }
    fn check_identity(&self, b: &Value) {
        assert_eq!(b["grant"]["stage"], self.stage_id);
        assert_eq!(b["operation"], self.operation);
        assert_eq!(b["reservation"]["id"], self.id);
        if let Some(id) = b.get("id") {
            assert_eq!(id, &self.id);
        }
    }
    fn same_quote(&self, b: &Value) -> bool {
        self.quote == b["bounds"] && self.reservation == b["reservation"]
    }
    pub fn quote_conflict(&self, b: &Value) {
        self.check_identity(b);
        assert!(!self.reservation.is_null() && !self.same_quote(b));
    }
    pub fn reserve(&mut self, request: &Value, key: &str, both: bool, conflict: bool) {
        let b = &request["body"];
        self.check_identity(b);
        assert!(!self.aborted && !self.releasing);
        if let Some((id, aggregate)) = self.requests.get(key) {
            assert_eq!(conflict, id != text(&self.id) || *aggregate != both || !self.same_quote(b));
            return;
        }
        assert!(!conflict);
        if self.reservation.is_null() {
            let r = &b["reservation"];
            assert_eq!(total(&b["bounds"]["index"]), r["index_bytes"]);
            let stage = num(&r["stage_bytes"]);
            self.debit("stage_free", stage);
            self.stage = stage;
            self.quote = b["bounds"].clone();
            self.reservation = r.clone();
            if both {
                self.charge();
                self.ready = true;
            }
        } else {
            assert!(self.same_quote(b));
            assert!(!both || self.ready);
        }
        self.requests.insert(key.into(), (text(&self.id).into(), both));
    }
    fn charge(&mut self) {
        assert!(self.stage > 0 && !self.aborted && !self.releasing);
        if self.registry == 0 {
            let n = num(&self.reservation["index_bytes"]);
            self.debit("index_free", n);
            self.registry = n;
        }
    }
    pub fn abort(&mut self) {
        self.aborted = true;
        self.admitted = false;
    }
    pub fn begin_release(&mut self) {
        assert!(!self.reservation.is_null());
        self.releasing = true;
        self.ready = false;
        self.admitted = false;
    }
    fn release_index(&mut self) {
        assert!(self.releasing);
        if !self.released.contains(text(&self.id)) {
            self.released.insert(text(&self.id).into());
            self.credit("index_free", self.registry);
            self.registry = 0;
        }
    }
    fn release_stage(&mut self) {
        assert!(self.released.contains(text(&self.id)));
        assert_eq!(self.registry, 0);
        if self.stage != 0 {
            self.credit("stage_free", self.stage);
            self.stage = 0;
        }
    }
    pub fn release(&mut self) {
        self.begin_release();
        self.release_index();
        self.release_stage();
    }
    pub fn frozen(&mut self, c: &Corpus, b: &Value, stage: &Value) {
        assert!(self.ready());
        assert_eq!(stage, &self.stage_id);
        assert_eq!(self.operation, b["operation"]);
        assert_eq!(self.id, b["capacity"]);
        if !self.summary.is_null() {
            assert_eq!(self.summary["plan_root"], b["plan_root"]);
            return;
        }
        let plan = index(c, &b["plan_root"]);
        let count = plan.values().map(|e| text(&e["resource"])).collect::<BTreeSet<_>>().len();
        self.summary = json!({"stage":stage,"operation":b["operation"],"capacity":self.id,"plan_root":b["plan_root"],"resources":count});
        self.confirmed = c.version == 7;
        self.admitted = self.confirmed;
    }
    pub fn reservation(&self) -> &Value {
        assert!(self.ready());
        &self.reservation
    }
    pub fn ready(&self) -> bool {
        self.ready && !self.aborted
    }
    pub fn progress(&self) -> Value {
        let capacity_phase = if self.releasing {
            if self.stage == 0 {
                "released"
            } else if self.released.contains(text(&self.id)) {
                "index_released"
            } else {
                "releasing"
            }
        } else if self.ready {
            "ready"
        } else if self.registry != 0 {
            "both_charged"
        } else if self.stage != 0 {
            "stage_charged"
        } else {
            "opening"
        };
        let plan_phase = if self.confirmed {
            "admitted"
        } else if !self.ack.is_null() {
            "bounds_accepted"
        } else if !self.summary.is_null() {
            "frozen"
        } else {
            "unfrozen"
        };
        json!({"capacity_phase":capacity_phase,"quote":self.quote,"plan_phase":plan_phase,"bounds_ack":self.ack})
    }
    pub fn admit(&mut self, b: &Value, reply: &Value) {
        assert!(!self.summary.is_null());
        assert_eq!(b["grant"]["stage"], self.summary["stage"]);
        for key in ["operation", "capacity", "plan_root"] {
            assert_eq!(b[key], self.summary[key]);
        }
        let mut ack = self.summary.clone();
        ack["admitted"] = true.into();
        let message = json!({"summary":self.summary});
        assert!(self.participant("admit_bounds", &message, &ack, None));
        assert!(self.participant("confirm_bounds", &json!({"ack":ack}), reply, None));
    }
    pub fn inspect(&self, answer: &Value) {
        if let Some(phase) = answer.get("phase") {
            assert_eq!(phase, if self.ready { "ready" } else { "stage_charged" });
            assert!(self.stage > 0);
        } else {
            assert_eq!(answer["stage_bytes"], self.stage);
            assert_eq!(answer["index_bytes"], self.registry);
            if answer.get("opening_bytes").is_some() {
                assert_eq!(answer["opening_bytes"], self.opening);
            }
        }
    }
    pub fn participant(
        &mut self,
        action: &str,
        m: &Value,
        answer: &Value,
        error: Option<&str>,
    ) -> bool {
        match action {
            "charge_capacity" => {
                let id = &m["charge"]["id"];
                if self.released.contains(text(id)) {
                    assert_eq!(error, Some("released"));
                    return true;
                }
                assert_eq!(id, &self.id);
                assert_eq!(m["index"], self.quote["index"]);
                let mut charge = json!({"id":self.id,"stage":self.stage_id,"operation":self.operation,"stage_bytes":self.stage,"index_bytes":self.reservation["index_bytes"]});
                assert_eq!(m["charge"], charge);
                if self.registry == 0 && num(&charge["index_bytes"]) > num(&self.free["index_free"])
                {
                    assert_eq!(error, Some("capacity"));
                    return true;
                }
                assert!(error.is_none());
                charge["phase"] = "both_charged".into();
                assert_eq!(answer, &charge);
                self.charge();
            }
            "confirm_capacity" => {
                if self.released.contains(text(&self.id)) {
                    assert_eq!(error, Some("released"));
                    return true;
                }
                if self.registry == 0 {
                    assert_eq!(error, Some("missing_charge"));
                    return true;
                }
                assert!(!self.aborted && !self.releasing);
                let mut charge = json!({"id":self.id,"stage":self.stage_id,"operation":self.operation,"stage_bytes":self.stage,"index_bytes":self.registry,"phase":"both_charged"});
                if m["ack"] != charge {
                    assert_eq!(error, Some("reservation_mismatch"));
                    return true;
                }
                assert!(error.is_none());
                charge["phase"] = "ready".into();
                assert_eq!(answer, &charge);
                self.ready = true;
            }
            "release_capacity" => {
                assert!(error.is_none());
                if m["id"] == self.id {
                    assert_eq!(m["stage"], self.stage_id);
                    assert_eq!(m["operation"], self.operation);
                    assert_eq!(
                        *answer,
                        json!({"id":self.id,"stage":self.stage_id,"operation":self.operation,"phase":"index_released"})
                    );
                    self.release_index()
                } else {
                    assert!(self.released.contains(text(&m["id"])))
                }
            }
            "finish_capacity_release" => {
                assert!(error.is_none());
                if m["ack"]["id"] == self.id {
                    let mut release = json!({"id":self.id,"stage":self.stage_id,"operation":self.operation,"phase":"index_released"});
                    assert_eq!(m["ack"], release);
                    release["phase"] = "released".into();
                    assert_eq!(answer, &release);
                    self.release_stage()
                } else {
                    assert!(self.released.contains(text(&m["ack"]["id"])))
                }
            }
            "admit_bounds" => {
                assert!(self.ready() && !self.summary.is_null());
                assert_eq!(m["summary"], self.summary);
                if !self.ack.is_null() {
                    assert!(error.is_none());
                    assert_eq!(answer, &self.ack);
                    return true;
                }
                let n = num(&self.summary["resources"]);
                let fits = [
                    ("cache", 2048 * n.min(32)),
                    ("shadow", 6144 * n),
                    ("frontier", 8192),
                    ("receipts", 2048 * n),
                    ("overhead", 16384),
                ]
                .iter()
                .all(|(k, min)| num(&self.quote["index"][*k]) >= *min);
                if !fits {
                    assert_eq!(error, Some("underquoted"));
                    return true;
                }
                assert!(error.is_none());
                self.ack = self.summary.clone();
                self.ack["admitted"] = true.into();
                assert_eq!(answer, &self.ack);
            }
            "confirm_bounds" => {
                if self.released.contains(text(&self.id)) {
                    assert_eq!(error, Some("released"));
                    return true;
                }
                if self.ack.is_null() {
                    assert_eq!(error, Some("incomplete"));
                    return true;
                }
                if m["ack"] != self.ack {
                    assert_eq!(error, Some("ack_mismatch"));
                    return true;
                }
                assert!(error.is_none() && self.ready());
                let mut expected = self.summary.clone();
                expected["phase"] = "reserved".into();
                assert_eq!(answer, &expected);
                self.confirmed = true;
                self.admitted = true;
            }
            _ => return false,
        }
        true
    }
}
