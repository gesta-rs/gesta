//! A client can forward a receipt and ask the front to merge two. It cannot supply claims.

use gesta_core::{Address, Mark};
use gesta_host::{DomainError, DomainExt, Sent, Token, Touched, watch::Mode};

use super::{
    Outcome, accepted, credit, ensure, ids, ledger, note, profile, read, send, settle_up, view,
};
use crate::fixture::{
    Credit, Ledger, Recorded, Totals,
    settle::{Settle, SettleUp},
};
use crate::{Harness, failure};

pub(super) fn decode(text: &str) -> Result<Token, String> {
    Token::decode(text).map_err(|e| format!("token: {e}"))
}

pub(super) fn parts(text: &str) -> Result<(&str, &str, &str), String> {
    let mut fields = text.split('.');
    match (fields.next(), fields.next(), fields.next(), fields.next(), fields.next()) {
        (Some("ct3"), Some(kid), Some(payload), Some(tag), None) if tag.len() == 43 => {
            Ok((kid, payload, tag))
        }
        _ => Err("expected a signed receipt".into()),
    }
}

/// Change a significant digit without changing the alphabet or length.
pub(super) fn altered(field: &str) -> Result<String, String> {
    let mut chars = field.chars();
    let first = chars.next().ok_or("empty token field")?;
    Ok(format!("{}{}", if first == '0' { '1' } else { '0' }, chars.as_str()))
}

pub(super) fn refused<T, E: DomainError>(what: &str, result: Result<T, E>) -> Outcome {
    match result {
        Err(error) if error.status() == 400 => Ok(()),
        Err(error) => Err(format!("{what}: expected 400, got {}", error.status())),
        Ok(_) => Err(format!("{what}: accepted an invalid token")),
    }
}

pub(crate) async fn a_forged_token_never_reaches_an_object<H: Harness>(harness: &H) -> Outcome {
    let id = ids(harness, "forged");
    let (a, b) = (id("a"), id("b"));
    let first = accepted(send(harness, &ledger(&a), &credit(&id("c1"), 5)).await?)?;
    let second = accepted(send(harness, &ledger(&a), &credit(&id("c2"), 7)).await?)?;
    let (kid, payload, tag) = parts(&first.token)?;
    let (_, later, _) = parts(&second.token)?;
    let bad_tag = format!("ct3.{kid}.{payload}.{}", altered(tag)?);
    // The last digit of a 32-byte tag has two unused bits. Set one without changing the bytes.
    let mut alias = tag.to_string();
    let last = alias.pop().ok_or("missing tag")?;
    alias.push(char::from(last as u8 + 1));
    let target = profile(&id("p"));
    let owner = id("owner");
    let mut request = note(&id("n"), &owner, "private");
    for (what, after) in [
        ("version", format!("ct4.{kid}.{payload}.{tag}")),
        ("key id", format!("ct3.{}.{payload}.{tag}", altered(kid)?)),
        ("substituted claims", format!("ct3.{kid}.{later}.{tag}")),
        ("tag", bad_tag.clone()),
        ("trailing bits", format!("ct3.{kid}.{payload}.{alias}")),
        ("padding", format!("{}=", first.token)),
        ("unsigned first format", "ct1.W10".into()),
        ("unsigned claims", format!("ct2.{payload}")),
    ] {
        request.meta.after = after;
        refused(what, harness.command(&target, &request).await)?;
    }

    // A structurally valid envelope is still untrusted, even on a duplicate command.
    let bad = decode(&bad_tag)?;
    let mut duplicate = credit(&id("c1"), 5);
    duplicate.meta.after = bad.encode();
    refused("duplicate", harness.command(&ledger(&a), &duplicate).await)?;
    let mut decision = settle_up(&id("d"), &a, &b, 1);
    decision.meta.after = bad.encode();
    refused("decision", harness.decision(&decision).await)?;
    let totals = view(<Totals as gesta_core::View>::NAME, &a);
    refused("read", harness.read_after(&totals, &bad).await)?;
    refused("projection", harness.handled::<Recorded>(&bad).await)?;
    refused("watch", harness.watch(&totals, Mode::State, None, Some(&bad)).await)?;
    let empty = Token::new();
    refused("left operand", harness.merge_tokens(&bad, &empty).await)?;
    refused("right operand", harness.merge_tokens(&empty, &bad).await)?;

    let good = decode(&second.token)?;
    let add = Credit { amount: 1, mirror: false, of: None };
    refused("typed command", harness.send::<Ledger, _>(&b, &add, id("c3")).after(&bad).await)?;
    refused(
        "command merge",
        harness.send::<Ledger, _>(&b, &add, id("c4")).after(&bad).after(&good).await,
    )?;
    let pay = SettleUp { from: a.clone(), to: b.clone(), amount: 1 };
    refused("typed decision", harness.decide::<Settle>(&pay, id("d2")).after(&bad).await)?;
    refused(
        "decision merge",
        harness.decide::<Settle>(&pay, id("d3")).after(&good).after(&bad).await,
    )?;
    let touched = harness.touch(&[target, Address::key(owner), ledger(&b)]).await?;
    ensure(touched == Touched { touched: 0, missing: 3 }, || {
        format!("a refusal created an object or a subject key: {touched:?}")
    })?;
    ensure(read(harness, &ledger(&a)).await?.version == 2, || {
        "a refused decision changed its primary".into()
    })
}

pub(crate) async fn only_verified_tokens_order_commands_and_decisions<H: Harness>(
    harness: &H,
) -> Outcome {
    let id = ids(harness, "order");
    let (a, b) = (id("a"), id("b"));
    let first = accepted(send(harness, &ledger(&a), &credit(&id("c1"), 5)).await?)?;
    let token = decode(&first.token)?;
    let mut command = credit(&id("c2"), 2);
    command.meta.after = first.token;
    let mut decision = settle_up(&id("d"), &a, &b, 1);
    decision.meta.after = command.meta.after.clone();
    for meta in [&mut command.meta, &mut decision.meta] {
        meta.hlc = first.hlc;
    }
    refused("raw command stamp", harness.command(&ledger(&b), &command).await)?;
    refused("raw decision stamp", harness.decision(&decision).await)?;
    for meta in [&mut command.meta, &mut decision.meta] {
        meta.hlc = 0;
        meta.marks.push(Mark {
            target: Mark::projection_target(<Recorded as gesta_core::Handler>::NAME),
            source: first.stream.clone(),
            seq: 99,
            hlc: first.hlc,
        });
    }
    refused("raw command marks", harness.command(&ledger(&b), &command).await)?;
    refused("raw decision marks", harness.decision(&decision).await)?;

    let empty = Token::new();
    let neither = harness.merge_tokens(&empty, &empty).await.map_err(failure)?;
    ensure(neither.encode().is_empty(), || "two empty operands must stay empty".into())?;
    let add = Credit { amount: 2, mirror: false, of: None };
    let sent =
        harness.send::<Ledger, _>(&b, &add, id("c2")).after(&token).await.map_err(failure)?;
    let Sent::Accepted { receipt: second, .. } = sent else {
        return Err("a valid dependency must allow the credit".into());
    };
    ensure(second.hlc > first.hlc && second.version == 1, || {
        "the first credit on b must follow a".into()
    })?;
    let next = decode(&second.token)?;
    let pay = SettleUp { from: a, to: b, amount: 1 };
    let sent = harness
        .decide::<Settle>(&pay, id("d"))
        .after(&next)
        .after(&token)
        .await
        .map_err(failure)?;
    ensure(matches!(sent, Sent::Accepted { receipt, .. } if receipt.hlc > second.hlc), || {
        "the decision must follow both credits".into()
    })
}
