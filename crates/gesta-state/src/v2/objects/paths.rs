//! Point lookups during verification use admission rows, not another walk over
//! the page payloads. A role is part of every edge, even for identical bytes.
use super::{Error, Objects, Result};
use crate::sql::{Sql, SqlError, Value};
use serde_json::Value as Json;

fn corrupt() -> Error {
    Error::Sql(SqlError("invalid admitted index entry".into()))
}

impl<S: Sql> Objects<'_, S> {
    pub(super) fn project(&self, kind: &str, id: &str, node: &Json) -> Result<()> {
        if !matches!(
            kind,
            "resources"
                | "ownership"
                | "owner_delta"
                | "evidence_index"
                | "affected"
                | "head"
                | "availability"
        ) {
            return Ok(());
        }
        let mut args = [
            Value::text(self.stage),
            Value::text(kind),
            Value::text(id),
            Value::Null,
            Value::Null,
            Value::Null,
        ];
        let mut add = |key: &str, child: Value, value: Value| -> Result<()> {
            let [_, _, _, k, c, v] = &mut args;
            *k = Value::text(key);
            *c = child;
            *v = value;
            self.sql.exec("INSERT INTO v2_object_paths(stage,kind,page,minimum,child,entry) VALUES (?1,?2,?3,?4,?5,?6)",&args)?;
            Ok(())
        };
        let encode =
            |entry: &Json| serde_json::to_vec(entry).map(Value::Blob).map_err(|_| corrupt());
        if kind == "head" {
            return add("", Value::Null, encode(&node["roots"])?);
        }
        if let Some(entries) = node["entries"].as_array() {
            for entry in entries {
                add(entry["key"].as_str().ok_or_else(corrupt)?, Value::Null, encode(entry)?)?;
            }
        } else {
            for edge in node["children"].as_array().ok_or_else(corrupt)? {
                add(
                    edge["first"].as_str().ok_or_else(corrupt)?,
                    Value::text(edge["page"].as_str().ok_or_else(corrupt)?),
                    Value::Null,
                )?;
            }
        }
        Ok(())
    }

    pub(in crate::v2) fn entry(&self, kind: &str, root: &str, key: &str) -> Result<Option<Json>> {
        let mut args =
            [Value::text(self.stage), Value::text(kind), Value::text(root), Value::text(key)];
        for _ in 0..16 {
            let Some(row)=self.sql.query("SELECT minimum,child,entry FROM v2_object_paths WHERE stage=?1 AND kind=?2 AND page=?3 AND minimum<=?4 ORDER BY minimum DESC LIMIT 1",&args)?.pop()else{return Ok(None)};
            let [Value::Text(minimum), child, entry] =
                <[Value; 3]>::try_from(row).map_err(|_| corrupt())?
            else {
                return Err(corrupt());
            };
            match (child, entry) {
                (Value::Null, Value::Blob(bytes)) => {
                    return if minimum == key {
                        Ok(Some(serde_json::from_slice(&bytes).map_err(|_| corrupt())?))
                    } else {
                        Ok(None)
                    };
                }
                (id @ Value::Text(_), Value::Null) => {
                    let [_, _, page, _] = &mut args;
                    *page = id;
                }
                _ => return Err(corrupt()),
            }
        }
        Err(corrupt())
    }
}
