//! A stage sealed under a Transit key, against a fake Vault.

mod support;

use base64::Engine as _;
use base64::engine::general_purpose::{STANDARD, STANDARD_NO_PAD};
use fake_http::Lost;
use gesta_iac::StageId;
use gesta_iac::kms::Kms;
use gesta_iac::seal::{Key, KeyWrapper, Keyring, OpenKeyring, SealError, StateKey};
use gesta_iac_hashicorp_vault::VaultTransit;
use support::{TOKEN, TransitKey, Vars, Vault, aes};

const ROW: &[u8] = br#"{"format":1,"fqn":"photos"}"#;

fn stage() -> StageId {
    StageId::new("bank", "prod").unwrap()
}

fn key(transit: VaultTransit, vars: &Vars) -> Kms<VaultTransit> {
    let mut kms = Kms::new(transit);
    kms.prepare(&vars.get());
    kms
}

fn state(vars: &Vars) -> Kms<VaultTransit> {
    key(VaultTransit::new("gesta-state"), vars)
}

async fn create(wrappers: &[&dyn KeyWrapper]) -> Result<OpenKeyring, SealError> {
    let mut ring = OpenKeyring::create(&stage(), wrappers).await?;
    ring.finish()?;
    Ok(ring)
}

async fn open(ring: &Keyring, wrappers: &[&dyn KeyWrapper]) -> Result<OpenKeyring, SealError> {
    OpenKeyring::open(&stage(), ring.clone(), wrappers).await
}

async fn error(ring: &Keyring, wrapper: &dyn KeyWrapper) -> String {
    open(ring, &[wrapper]).await.err().expect("the keyring should not open").to_string()
}

#[tokio::test]
async fn a_transit_key_seals_and_opens_a_stage() {
    let vault = Vault::start();
    let vars = vault.vars(&[("VAULT_TOKEN", TOKEN)]);
    let made = create(&[&state(&vars)]).await.unwrap();
    let sealed = made.sealer().seal("photos", ROW).unwrap();

    let seen = vault.server.seen();
    let paths: Vec<_> = seen.iter().map(|r| (r.method.as_str(), r.path.as_str())).collect();
    assert_eq!(
        paths,
        [("POST", "/v1/transit/encrypt/gesta-state"), ("POST", "/v1/transit/decrypt/gesta-state")]
    );
    assert!(seen.iter().all(|r| r.header("x-vault-token") == Some(TOKEN)));
    assert!(seen.iter().all(|r| r.header("x-vault-namespace").is_none()));
    // The stage is in what Vault authenticates, and the data key is only in what it encrypts.
    let sent = seen[0].json();
    assert!(sent["associated_data"].is_string());
    assert_eq!(sent["associated_data"], seen[1].json()["associated_data"]);

    let kms = made.keyring().data_keys[0].wrappings[0].kms.clone().unwrap();
    assert_eq!((kms.key.as_str(), kms.version.as_deref()), ("transit/gesta-state", Some("1")));
    assert!(made.keyring().wrapper_ids()[0].starts_with("vault-transit:"));

    let opened = open(made.keyring(), &[&state(&vars)]).await.unwrap();
    assert_eq!(opened.sealer().open("photos", &sealed).unwrap(), ROW);

    // Vault rotates its key: the old wrapping still opens, and a new one has the new version.
    vault.account().keys.get_mut("|transit/gesta-state").unwrap().versions = 2;
    let mut opened = open(made.keyring(), &[&state(&vars)]).await.unwrap();
    opened.replace(&[&state(&vars)]).await.unwrap();
    let kms = opened.keyring().data_keys[0].wrappings[0].kms.clone().unwrap();
    assert_eq!(kms.version.as_deref(), Some("2"));
    open(opened.keyring(), &[&state(&vars)]).await.unwrap();
}

#[tokio::test]
async fn another_key_a_changed_wrapping_and_another_stage_are_refused() {
    let vault = Vault::start();
    vault.account().keys.insert("|transit/other".into(), aes("b"));
    let vars = vault.vars(&[("VAULT_TOKEN", TOKEN)]);
    let local = StateKey::new(Key::generate().unwrap());
    let made = create(&[&state(&vars), &local]).await.unwrap();

    let other = key(VaultTransit::new("other"), &vars);
    let text = error(made.keyring(), &other).await;
    assert!(text.contains("HashiCorp Vault key transit/other refused the wrapping"), "{text}");
    assert!(text.contains("message authentication failed"), "{text}");
    // Another key that is listed first does not keep the right one from opening the stage.
    open(made.keyring(), &[&other, &local]).await.unwrap();
    open(made.keyring(), &[&other, &state(&vars)]).await.unwrap();

    let elsewhere = StageId::new("bank", "dev").unwrap();
    let moved = OpenKeyring::open(&elsewhere, made.keyring().clone(), &[&state(&vars)]).await;
    assert!(moved.is_err(), "a keyring moved to another stage opened");

    let mut changed = made.keyring().clone();
    let wrappings = &mut changed.data_keys[0].wrappings;
    let wrapping = wrappings.iter_mut().find(|w| w.kms.is_some()).unwrap();
    let text = String::from_utf8(STANDARD_NO_PAD.decode(&wrapping.ciphertext).unwrap()).unwrap();
    let made = STANDARD.decode(text.strip_prefix("vault:v1:").unwrap()).unwrap();
    let made =
        String::from_utf8(made).unwrap().replacen("\"plaintext\":\"", "\"plaintext\":\"AAAA", 1);
    wrapping.ciphertext = STANDARD_NO_PAD.encode(format!("vault:v1:{}", STANDARD.encode(made)));
    let text = error(&changed, &state(&vars)).await;
    assert!(text.contains("message authentication failed"), "{text}");
}

#[tokio::test]
async fn a_key_that_cannot_authenticate_the_stage_never_seals_it() {
    let vault = Vault::start();
    let vars = vault.vars(&[("VAULT_TOKEN", TOKEN)]);
    let rsa = TransitKey { aead: false, ..aes("r") };
    let derived = TransitKey { derived: true, ..aes("d") };
    vault.account().keys.insert("|transit/rsa".into(), rsa);
    vault.account().keys.insert("|transit/derived".into(), derived);
    for (name, why) in [
        ("rsa", "400 Bad Request: '[0].associated_data' provided for non-AEAD"),
        ("derived", "400 Bad Request: missing 'context'"),
        ("missing", "403 Forbidden: 1 error occurred"),
    ] {
        let made = create(&[&key(VaultTransit::new(name), &vars)]).await;
        let text = made.err().expect(name).to_string();
        assert!(text.contains(why), "{name}: {text}");
    }
    // A key that may encrypt and not decrypt would seal a stage nobody opens.
    vault.account().denied.insert("transit/decrypt/gesta-state".into());
    let text = create(&[&state(&vars)]).await.err().unwrap().to_string();
    assert!(text.contains("cannot unwrap it, so the keyring was not changed"), "{text}");
}

#[tokio::test]
async fn a_lost_answer_at_any_request_changes_nothing() {
    for n in 0..2 {
        for lost in [Lost::Before, Lost::After] {
            let vault = Vault::start();
            let vars = vault.vars(&[("VAULT_TOKEN", TOKEN)]);
            vault.server.lose(n, lost);
            let made = create(&[&state(&vars)]).await.unwrap();
            assert_eq!(made.keyring().wrapper_ids().len(), 1, "{n} {lost:?}");
            assert_eq!(vault.server.seen().len(), 3, "{n} {lost:?}");
            vault.server.reset();
            vault.server.lose(0, lost);
            open(made.keyring(), &[&state(&vars)]).await.unwrap();
        }
    }
}

#[tokio::test]
async fn a_sealed_or_busy_vault_is_asked_again_and_an_outage_is_not_a_wrong_key() {
    let vault = Vault::start();
    let vars = vault.vars(&[("VAULT_TOKEN", TOKEN)]);
    let local = StateKey::new(Key::generate().unwrap());
    let made = create(&[&state(&vars), &local]).await.unwrap();
    for status in [412, 429, 500, 502, 503] {
        vault.account().statuses = vec![status];
        open(made.keyring(), &[&state(&vars)]).await.unwrap_or_else(|e| panic!("{status}: {e}"));
    }
    vault.take_paths();
    vault.account().statuses = vec![501];
    let text = error(made.keyring(), &state(&vars)).await;
    assert!(text.contains("could not be asked: POST /v1/transit/decrypt/gesta-state"), "{text}");
    assert!(text.contains("501 Not Implemented: Vault is sealed"), "{text}");
    assert_eq!(vault.take_paths().len(), 1);

    vault.server.down(true);
    let result = open(made.keyring(), &[&state(&vars)]).await;
    assert!(matches!(result, Err(SealError::Unavailable(_))));
    open(made.keyring(), &[&state(&vars), &local]).await.unwrap();
}

#[tokio::test]
async fn mounts_and_namespaces_are_part_of_the_key_s_name() {
    let vault = Vault::start();
    vault.account().keys.insert("team/a|infra/kms/gesta-state".into(), aes("n"));
    // OpenBao's names work as Vault's do.
    let vars = vault.vars(&[("BAO_TOKEN", TOKEN), ("BAO_NAMESPACE", "/team/a/")]);
    let kms = || key(VaultTransit::new("gesta-state").mount("/infra/kms/"), &vars);
    let made = create(&[&kms()]).await.unwrap();
    let seen = vault.server.seen();
    assert_eq!(seen[0].path, "/v1/infra/kms/encrypt/gesta-state");
    assert_eq!(seen[0].header("x-vault-namespace"), Some("team/a"));
    let named = made.keyring().data_keys[0].wrappings[0].kms.clone().unwrap().key;
    assert_eq!(named, "team/a/infra/kms/gesta-state");
    open(made.keyring(), &[&kms()]).await.unwrap();
}

#[tokio::test]
async fn a_name_cannot_reach_another_path() {
    let vault = Vault::start();
    let vars = vault.vars(&[("VAULT_TOKEN", TOKEN)]);
    for name in ["../../sys/seal", "a/b?x=1"] {
        assert!(create(&[&key(VaultTransit::new(name), &vars)]).await.is_err());
    }
    assert!(create(&[&key(VaultTransit::new(".."), &vars)]).await.is_err());
    for path in vault.take_paths() {
        assert!(path.starts_with("transit/encrypt/") && path.matches('/').count() == 2, "{path}");
    }
}
