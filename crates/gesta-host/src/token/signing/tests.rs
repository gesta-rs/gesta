use super::*;
use gesta_core::StreamId;

fn signed(keys: &TokenKeys, stamp: u64) -> Token {
    let mut claims = Token::new().with_hlc(stamp);
    claims.add_projection("Ledger", &StreamId::new("Account", "one"), stamp);
    keys.issue("Bank", claims).unwrap()
}

#[test]
fn retiring_a_signer_invalidates_old_credentials_but_not_refreshed_merges() {
    let a = base64url::encode(&[7; 32]);
    let b = base64url::encode(&[9; 32]);
    let old = TokenKeys::new(&a, &[]).unwrap();
    let overlap = TokenKeys::new(&b, &[&a]).unwrap();
    let new = TokenKeys::new(&b, &[]).unwrap();
    let first = signed(&old, 8);
    let second = signed(&new, 5);
    let refreshed = overlap.merge("Bank", &first, &second).unwrap();
    assert_eq!(new.verify("Bank", &first), Err(HostError::InvalidToken));
    assert_eq!(old.verify("Bank", &refreshed), Err(HostError::InvalidToken));
    let claims = new.verify("Bank", &refreshed).unwrap();
    assert_eq!(claims.hlc(), 8);
    assert_eq!(claims.projections_for("Ledger"), [(StreamId::new("Account", "one"), 8)]);
    assert_eq!(new.verify("Shop", &refreshed), Err(HostError::InvalidToken));
    assert_eq!(new.verify("Bank", &claims), Err(HostError::InvalidToken));
    assert!(!format!("{overlap:?}").contains(&b));
    assert!(TokenKeys::new(&a, &[&a]).is_err());
    assert!(TokenKeys::new("", &[]).is_err());
}

#[test]
fn no_segment_can_change_or_supply_unsigned_causes() {
    let keys = TokenKeys::for_tests();
    let token = signed(&keys, 7);
    let text = token.encode();
    let mut offset = 0;
    for segment in text.split('.') {
        let mut changed = text.clone();
        changed.replace_range(offset..offset + 1, if segment.starts_with('a') { "b" } else { "a" });
        let altered = Token::credential(&changed).unwrap();
        assert_eq!(keys.merge("Bank", &token, &altered), Err(HostError::InvalidToken));
        offset += segment.len() + 1;
    }
    let meta = SendMeta { after: text, ..SendMeta::default() };
    let admitted = keys.admit("Bank", &meta).unwrap();
    assert_eq!(admitted.marks, token.causes());
    assert_eq!(admitted.hlc, 7);
    assert!(admitted.after.is_empty());
    assert_eq!(keys.admit("Bank", &admitted), Err(HostError::InvalidToken));
    assert_eq!(keys.admit("Bank", &SendMeta { hlc: 1, ..meta }), Err(HostError::InvalidToken));
    assert_eq!(keys.verify("Bank", &token.with_hlc(8)), Err(HostError::InvalidToken));
}

#[test]
fn only_the_empty_string_can_omit_a_signature() {
    let keys = TokenKeys::for_tests();
    assert_eq!(keys.verify("Bank", &Token::decode("").unwrap()).unwrap(), Token::new());
    for text in ["ct1.W10", "ct2.e30"] {
        let token = Token::decode(text).unwrap();
        assert_eq!(token.encode(), text);
        assert_eq!(keys.verify("Bank", &token), Err(HostError::InvalidToken));
    }
}

#[test]
fn envelope_overhead_counts_towards_overflow() {
    let keys = TokenKeys::for_tests();
    let mut claims = Token::new().with_hlc(17);
    claims.add_projection("P", &StreamId::new("Account", "x".repeat(12220)), 2);
    let stored = claims.encode();
    assert!(!Token::decode(&stored).unwrap().overflowed());
    let credential = keys.issue("Bank", claims).unwrap();
    let decoded = keys.verify("Bank", &credential).unwrap();
    assert!(decoded.overflowed());
    assert_eq!(decoded.hlc(), 17);
    assert!(decoded.projections_for("P").is_empty());
    let merged = keys.merge("Bank", &credential, &signed(&keys, 19)).unwrap();
    assert!(merged.overflowed());
    assert_eq!(merged.hlc(), 19);
}
