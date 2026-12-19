use super::*;

#[test]
fn a_bootstrap_page_cannot_attest_itself_or_a_different_namespace() {
    let mut page = Bootstrap {
        model: "Bank".into(),
        namespace: "original".into(),
        ids: vec!["a".repeat(64)],
        authoritative: true,
        verify: true,
    };
    assert!(check_bootstrap(&page, "Bank", "original").is_err());
    page.authoritative = false;
    assert!(check_bootstrap(&page, "Bank", "original").is_err());
    page.ids.clear();
    assert!(check_bootstrap(&page, "Bank", "replacement").is_err());
    assert!(check_bootstrap(&page, "Other", "original").is_err());
    assert!(check_bootstrap(&page, "Bank", "original").is_ok());
}
