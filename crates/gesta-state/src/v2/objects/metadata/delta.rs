//! Only the public claim projection belongs in a delta. The publication verifier compares
//! these claims with live ownership and the operation's evidence, never at upload time.

use super::{Error, Json, Result, array, counter, field, fields, hex, instance, require, text};

pub(super) fn validate(stage: &str, key: &str, value: &Json) -> Result<()> {
    fields(value, &["before", "after", "disposition"])?;
    let before = field(value, "before")?;
    let after = field(value, "after")?;
    require(!before.is_null() || !after.is_null())?;
    for claim in [before, after] {
        if !claim.is_null() {
            owner(stage, key, claim)?;
        }
    }
    let disposition = field(value, "disposition")?;
    if disposition.is_null() {
        return Ok(());
    }
    instance(text(disposition, "instance")?)?;
    match text(disposition, "action")? {
        "deleted" => {
            fields(disposition, &["action", "dispatch", "instance"])?;
            hex(text(disposition, "dispatch")?, 32)?;
        }
        "retained" => {
            fields(
                disposition,
                &["action", "evidence", "instance", "operation", "resource", "safeguard", "stage"],
            )?;
            identity(stage, key, disposition)?;
            hex(text(disposition, "evidence")?, 32)?;
            let policy = field(disposition, "safeguard")?;
            fields(policy, &["protect", "removal"])?;
            require(field(policy, "protect")? == false && text(policy, "removal")? == "retain")?;
        }
        _ => return Err(Error::Invalid),
    }
    Ok(())
}

fn identity(stage: &str, key: &str, value: &Json) -> Result<()> {
    hex(text(value, "operation")?, 32)?;
    require(text(value, "stage")? == stage && text(value, "resource")? == key)
}

fn owner(stage: &str, key: &str, value: &Json) -> Result<()> {
    fields(
        value,
        &["stage", "resource", "operation", "owner_generation", "kind", "type", "instances"],
    )?;
    identity(stage, key, value)?;
    require(counter(field(value, "owner_generation")?)? > 0)?;
    let token = text(value, "type")?;
    require(
        token.len() <= 128
            && token.split('.').all(|part| {
                let mut bytes = part.bytes();
                bytes.next().is_some_and(|b| b.is_ascii_alphabetic())
                    && bytes.all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
            }),
    )?;
    let kind = text(value, "kind")?;
    require((kind == "state") == (token.split('.').next() == Some("Gesta")))?;
    let mut copies = array(value, "instances")?;
    match kind {
        "provider" => require((1..=17).contains(&copies.len()))?,
        "state" => require(copies.is_empty())?,
        "component" => require(copies.is_empty() && token.contains('.'))?,
        _ => return Err(Error::Invalid),
    }
    while let Some((copy, rest)) = copies.split_first() {
        fields(copy, &["id", "evidence"])?;
        let id = text(copy, "id")?;
        instance(id)?;
        hex(text(copy, "evidence")?, 32)?;
        require(!rest.iter().any(|other| other.get("id").and_then(Json::as_str) == Some(id)))?;
        copies = rest;
    }
    Ok(())
}
