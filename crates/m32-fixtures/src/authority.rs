use std::collections::BTreeSet;

use serde_json::Value;

use crate::text;

pub(crate) struct Authority {
    pub active: Value,
    pub eligible: Value,
    pub now: u64,
    pub offline: BTreeSet<String>,
    writer: Option<String>,
    generation: u64,
    token: u64,
    pending: Value,
}

fn number(value: &Value) -> u64 {
    value.as_u64().unwrap()
}

fn payload(case: &Value) -> &Value {
    let input = &case["input"];
    match text(&case["check"]) {
        "http" => &input["request"]["body"],
        "participant" => &input["message"],
        _ => input,
    }
}

impl Authority {
    pub(crate) fn new(seed: &Value) -> Self {
        let active = &seed["active"];
        let counter = |key: &str| active[key].as_u64().or_else(|| seed[key].as_u64()).unwrap_or(0);
        Self {
            active: active.clone(),
            eligible: active.clone(),
            now: seed["now_ms"].as_u64().unwrap_or(2000),
            offline: BTreeSet::new(),
            // The seeded lease belongs to A. Acquisitions below name their own client.
            writer: (!active.is_null()).then(|| "A".to_owned()),
            generation: counter("writer_generation"),
            token: counter("token"),
            pending: seed["pending"].clone(),
        }
    }

    pub(crate) fn fault(&mut self, s: &Value) {
        match text(&s["fault"]) {
            "clock" => {
                let next = number(&s["now_ms"]);
                assert!(next >= self.now);
                self.now = next;
            }
            "unavailable" => {
                self.offline.insert(text(&s["target"]).to_owned());
            }
            "restore" => assert!(self.offline.remove(text(&s["target"]))),
            _ => {}
        }
    }

    fn check_writer(&self, s: &Value) {
        assert_eq!(self.writer.as_deref(), Some(text(&s["client"])), "{s}");
    }

    pub(crate) fn allowed(&self, s: &Value) {
        // A provider call without a client follows a client-checked admission.
        if s.get("provider").is_none() || s.get("client").is_some() {
            self.check_writer(s);
        }
        assert!(self.offline.is_empty());
        assert_eq!(self.active, self.eligible);
        assert!(matches!(self.active["mode"].as_str(), Some("active" | "recovery_only")));
        assert!(self.now < number(&self.active["expires_ms"]));
    }

    // A new send substitutes the client's live grant and token together. Only an
    // explicitly original send uses the reusable case's serialized credentials.
    fn grant<'a>(&'a self, s: &Value, case: &'a Value) -> &'a Value {
        let original = &payload(case)["grant"];
        assert!(original.is_object());
        match s.get("authority") {
            None => {
                self.check_writer(s);
                &self.active
            }
            Some(authority) => {
                assert_eq!(authority, "original");
                if case["check"] == "http" {
                    let headers = &case["input"]["request"]["headers"];
                    assert_eq!(
                        text(&headers["gesta-lease"]).parse::<u64>().unwrap(),
                        number(&original["token"])
                    );
                }
                original
            }
        }
    }

    pub(crate) fn validate(&self, s: &Value, case: &Value) {
        let body = payload(case);
        if body.get("grant").is_none() {
            return;
        }
        self.allowed(s);
        assert_eq!(self.grant(s, case), &self.active);
        if self.active["mode"] == "recovery_only" {
            if let Some(operation) = body.get("operation") {
                assert_eq!(operation, &self.active["operation"]);
            }
            if let Some(path) = case["input"]["request"]["path"].as_str() {
                assert!(!path.ends_with("/open"));
                if path.contains("/recover/") {
                    assert!(path.split('/').any(|part| part == self.active["operation"]));
                }
            }
        }
    }

    fn acquire(&mut self, s: &Value, grant: &Value, request: &Value) {
        assert!(self.offline.is_empty());
        assert!(self.eligible.is_null() || self.now >= number(&self.eligible["expires_ms"]));
        for key in [
            "store",
            "binding_generation",
            "membership_generation",
            "graph_generation",
            "holder",
            "nonce",
        ] {
            assert_eq!(grant[key], request[key], "{key}");
        }
        assert!(self.now < number(&grant["expires_ms"]));
        self.generation += 1;
        self.token += 1;
        assert_eq!(grant["writer_generation"], self.generation);
        assert_eq!(grant["token"], self.token);
        self.writer = Some(text(&s["client"]).to_owned());
        self.active = grant.clone();
    }

    fn refuse(&self, s: &Value, case: &Value, error: &str) -> bool {
        let input = &case["input"];
        match error {
            "authority_unavailable" => {
                assert!(!self.offline.is_empty());
                if let Some(target) = input["to"].as_str() {
                    assert!(self.offline.contains(target));
                }
            }
            "renewal_incomplete" => {
                assert_ne!(self.active, self.eligible);
                assert_eq!(self.grant(s, case), &self.active);
            }
            "lease_lost" => {
                assert_eq!(self.grant(s, case), &self.active);
                assert!(self.now >= number(&self.active["expires_ms"]));
            }
            "lease_busy" => assert!(self.now < number(&self.eligible["expires_ms"])),
            "grant_mismatch" | "stale_writer" => {
                let sent = self.grant(s, case);
                assert_ne!(sent, &self.active);
                assert_eq!(
                    sent["writer_generation"] == self.active["writer_generation"],
                    error == "grant_mismatch"
                );
            }
            "not_admitted" => assert!(
                self.active["mode"] == "bound"
                    || (self.writer.is_some()
                        && self.writer.as_deref() != s["client"].as_str()
                        && input["operation"] != self.pending)
            ),
            "recovery_only" => assert_eq!(self.active["mode"], "recovery_only"),
            _ => return false,
        }
        true
    }

    pub(crate) fn apply(&mut self, s: &Value, case: &Value) -> bool {
        let input = &case["input"];
        let result = &case["expect"]["ok"];
        let check = text(&case["check"]);
        let error = if check == "http" && number(&result["status"]) >= 400 {
            Some(text(&result["body"]["error"]))
        } else {
            case["expect"]["error"].as_str()
        };
        if check == "admit_write" && self.active != self.eligible {
            assert_eq!(error, Some("renewal_incomplete"));
        }
        if let Some(error) = error {
            return self.refuse(s, case, error);
        }
        let body = payload(case);
        match check {
            "inspect_authority" => {
                assert_eq!(result["registry"], self.eligible);
                assert_eq!(result["stage"], self.active);
            }
            "http" => {
                let path = text(&input["request"]["path"]);
                let reply = &result["body"];
                let grant = &reply["grant"];
                match path.rsplit('/').next().unwrap() {
                    "lease" => {
                        assert_eq!(path, format!("/v2/stages/{}/lease", text(&grant["stage"])));
                        assert_eq!(grant["expires_ms"], self.now + number(&body["ttl_ms"]));
                        assert_eq!(grant["operation"], self.pending);
                        assert_eq!(
                            grant["mode"],
                            if self.pending.is_null() { "active" } else { "recovery_only" }
                        );
                        self.acquire(s, grant, body);
                        self.eligible = self.active.clone();
                    }
                    "release" if path.ends_with("/lease/release") => {
                        self.validate(s, case);
                        self.generation += 1;
                        assert_eq!(reply["writer_generation"], self.generation);
                        assert_eq!(reply["mode"], "closed");
                        self.writer = None;
                        self.active = Value::Null;
                        self.eligible = Value::Null;
                    }
                    "renew" => {
                        self.validate(s, case);
                        let expiry = self.now + number(&body["ttl_ms"]);
                        assert!(expiry > number(&self.active["expires_ms"]));
                        self.active["expires_ms"] = expiry.into();
                        assert_eq!(grant, &self.active);
                        self.eligible = self.active.clone();
                    }
                    "open" => {
                        self.pending = body["operation"].clone();
                        return false;
                    }
                    "swap" | "finish" | "abort"
                        if reply["phase"] == "aborted" || path.ends_with("/swap") =>
                    {
                        self.pending = Value::Null;
                        return false;
                    }
                    _ => return false,
                }
            }
            "participant" => {
                let action = text(&input["action"]);
                let target = match action {
                    "bind" | "activate" | "extend_lease" => "stage",
                    "admit" | "promote" | "extend_eligibility" => "registry",
                    "finish_publication" => {
                        self.pending = Value::Null;
                        return false;
                    }
                    _ => return false,
                };
                assert_eq!(input["to"], target);
                assert_eq!(
                    input["from_object"],
                    if target == "stage" { "registry" } else { "stage" }
                );
                assert!(!self.offline.contains(target));
                if action != "bind" {
                    self.check_writer(s);
                    assert!(self.now < number(&self.active["expires_ms"]));
                }
                match action {
                    "bind" => {
                        assert_eq!(result["mode"], "bound");
                        assert_eq!(result["pending"], self.pending);
                        for (key, value) in body.as_object().unwrap() {
                            assert_eq!(&result[key], value);
                        }
                        self.acquire(s, result, body);
                    }
                    "admit" => {
                        assert_eq!(body, &self.active);
                        assert_eq!(body["mode"], "bound");
                        self.eligible = body.clone();
                        let fields = self.eligible.as_object_mut().unwrap();
                        fields.remove("head");
                        fields.remove("pending");
                        self.eligible["operation"] = self.pending.clone();
                        self.eligible["mode"] =
                            if self.pending.is_null() { "active" } else { "recovery_only" }.into();
                        assert_eq!(result, &self.eligible);
                    }
                    "activate" => {
                        assert_eq!(body, &self.eligible);
                        assert_eq!(result, &self.eligible);
                        assert_eq!(body["token"], self.active["token"]);
                        self.active = self.eligible.clone();
                    }
                    "promote" => {
                        self.validate(s, case);
                        assert_eq!(self.active["mode"], "recovery_only");
                        assert!(self.pending.is_null());
                        assert_eq!(body["receipt"]["operation"], self.active["operation"]);
                        self.eligible["mode"] = "active".into();
                        self.eligible["operation"] = Value::Null;
                        assert_eq!(result, &self.eligible);
                    }
                    "extend_eligibility" => {
                        self.validate(s, case);
                        assert!(number(&body["expires_ms"]) > number(&self.active["expires_ms"]));
                        self.eligible["expires_ms"] = body["expires_ms"].clone();
                        assert_eq!(result, &self.eligible);
                    }
                    "extend_lease" => {
                        assert_eq!(self.grant(s, case), &self.active);
                        assert_eq!(body["eligible"], self.eligible);
                        assert_eq!(result, &self.eligible);
                        self.active = self.eligible.clone();
                    }
                    _ => unreachable!(),
                }
            }
            _ => return false,
        }
        true
    }
}
