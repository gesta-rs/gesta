use std::{borrow::Cow, fmt};

use gesta_core::SendMeta;
use hmac::{Hmac, KeyInit, Mac};
use sha2::{Digest, Sha256};
use zeroize::Zeroizing;

use super::{MAX_TOKEN_LEN, PREFIX, Token, base64url};
use crate::{CommandRequest, CommandResponse, DecideRequest, HostError, RewriteResponse};
use HostError::{InvalidToken, TokenConfiguration};

const ID_LEN: usize = 16;
const TAG_LEN: usize = 43;
const HEADER: &str = "ct3.";
const OVERHEAD: usize = HEADER.len() + ID_LEN + 2 + TAG_LEN - PREFIX.len();

#[derive(Clone)]
struct Key {
    id: String,
    bytes: Zeroizing<[u8; 32]>,
}

impl Key {
    fn parse(text: &str) -> Result<Self, HostError> {
        if text.len() != TAG_LEN {
            return Err(TokenConfiguration);
        }
        let bytes = Zeroizing::new(base64url::decode(text).ok_or(TokenConfiguration)?);
        Ok(Self::new(bytes.as_slice().try_into().map_err(|_| TokenConfiguration)?))
    }

    fn new(bytes: [u8; 32]) -> Self {
        let bytes = Zeroizing::new(bytes);
        let digest = Sha256::new()
            .chain_update(b"gesta-token-key-v1\0")
            .chain_update(bytes.as_slice())
            .finalize();
        let id = digest.iter().take(ID_LEN / 2).map(|byte| format!("{byte:02x}")).collect();
        Self { id, bytes }
    }

    fn mac(&self, model: &str, message: &str) -> Result<Hmac<Sha256>, HostError> {
        let mut mac = Hmac::<Sha256>::new_from_slice(self.bytes.as_slice())
            .map_err(|_| TokenConfiguration)?;
        let len = u32::try_from(model.len()).map_err(|_| TokenConfiguration)?;
        mac.update(b"gesta-token-v1\0");
        mac.update(&len.to_be_bytes());
        mac.update(model.as_bytes());
        mac.update(message.as_bytes());
        Ok(mac)
    }
}

pub(super) struct Envelope<'a> {
    id: &'a str,
    pub(super) body: &'a str,
    message: &'a str,
    tag: Vec<u8>,
}

impl<'a> Envelope<'a> {
    pub(super) fn parse(text: &'a str) -> Result<Self, HostError> {
        if text.len() > MAX_TOKEN_LEN {
            return Err(InvalidToken);
        }
        let (message, tag) = text.rsplit_once('.').ok_or(InvalidToken)?;
        let (id, body) =
            message.strip_prefix(HEADER).and_then(|s| s.split_once('.')).ok_or(InvalidToken)?;
        if id.len() != ID_LEN || tag.len() != TAG_LEN || body.is_empty() {
            return Err(InvalidToken);
        }
        Ok(Self { id, body, message, tag: base64url::decode(tag).ok_or(InvalidToken)? })
    }
}

/// A deployment's active consistency-token signer and verification-only predecessors.
/// Use independent random keys for each deployment. Never use a vault root here.
#[derive(Clone)]
pub struct TokenKeys {
    active: Key,
    older: Vec<Key>,
}

impl fmt::Debug for TokenKeys {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TokenKeys").field("active", &self.active.id).finish_non_exhaustive()
    }
}

impl TokenKeys {
    /// Each key is 32 random bytes in unpadded base64url. Duplicate key ids are refused.
    pub fn new(active: &str, older: &[&str]) -> Result<Self, HostError> {
        let active = Key::parse(active)?;
        let mut keys = Self { active, older: Vec::with_capacity(older.len()) };
        for text in older {
            let key = Key::parse(text)?;
            if keys.key(&key.id).is_some() {
                return Err(TokenConfiguration);
            }
            keys.older.push(key);
        }
        Ok(keys)
    }

    /// Reproducible public key material for isolated memory tests only.
    pub fn for_tests() -> Self {
        Self { active: Key::new([42; 32]), older: Vec::new() }
    }

    fn key(&self, id: &str) -> Option<&Key> {
        std::iter::once(&self.active).chain(&self.older).find(|k| k.id == id)
    }

    fn verify_text(&self, model: &str, text: &str) -> Result<Token, HostError> {
        if text.is_empty() {
            return Ok(Token::new());
        }
        let envelope = Envelope::parse(text)?;
        let key = self.key(envelope.id).ok_or(InvalidToken)?;
        key.mac(model, envelope.message)?.verify_slice(&envelope.tag).map_err(|_| InvalidToken)?;
        Token::decode_body(envelope.body, false).map_err(|_| InvalidToken)
    }

    /// Authenticate the exact bytes before parsing. The result is internal claims, not
    /// a credential. Locally constructed nonempty claims cannot pass this boundary.
    pub fn verify(&self, model: &str, token: &Token) -> Result<Token, HostError> {
        match token.credential.as_deref() {
            Some(text) => self.verify_text(model, text),
            None if token.is_empty() => Ok(Token::new()),
            None => Err(InvalidToken),
        }
    }

    /// A client may supply a credential but never raw causes or a clock.
    pub fn admit(&self, model: &str, meta: &SendMeta) -> Result<SendMeta, HostError> {
        if meta.hlc != 0 || !meta.marks.is_empty() {
            return Err(InvalidToken);
        }
        let claims = self.verify_text(model, &meta.after)?;
        Ok(SendMeta {
            command_id: meta.command_id.clone(),
            correlation_id: meta.correlation_id.clone(),
            context: meta.context.clone(),
            after: String::new(),
            hlc: claims.hlc(),
            marks: claims.causes(),
        })
    }

    /// Verify before fetching sealing keys or calling the aggregate.
    pub fn command<'a>(
        &self,
        model: &str,
        request: &'a CommandRequest,
    ) -> Result<Cow<'a, CommandRequest>, HostError> {
        if plain(&request.meta) {
            return Ok(Cow::Borrowed(request));
        }
        Ok(Cow::Owned(CommandRequest {
            meta: self.admit(model, &request.meta)?,
            command: request.command.clone(),
            payload: request.payload.clone(),
        }))
    }

    /// Verify before contacting any participant.
    pub fn decision<'a>(
        &self,
        model: &str,
        request: &'a DecideRequest,
    ) -> Result<Cow<'a, DecideRequest>, HostError> {
        if plain(&request.meta) {
            return Ok(Cow::Borrowed(request));
        }
        Ok(Cow::Owned(DecideRequest {
            meta: self.admit(model, &request.meta)?,
            decision: request.decision.clone(),
            payload: request.payload.clone(),
        }))
    }

    fn issue(&self, model: &str, mut claims: Token) -> Result<Token, HostError> {
        if claims.is_empty() {
            return Ok(claims);
        }
        let (stored, overflowed) = claims.encode_claims(MAX_TOKEN_LEN - OVERHEAD);
        let body = stored
            .strip_prefix(PREFIX)
            .ok_or_else(|| HostError::corrupt("invalid token payload"))?;
        if overflowed {
            claims = Token { overflowed, hlc: claims.hlc(), ..Token::new() };
        }
        let mut text = format!("{HEADER}{}.{body}", self.active.id);
        let tag = self.active.mac(model, &text)?.finalize().into_bytes();
        text.push('.');
        text.push_str(&base64url::encode(&tag));
        claims.credential = Some(text);
        Ok(claims)
    }

    /// Authenticate both operands even if one already overflowed.
    pub fn merge(&self, model: &str, left: &Token, right: &Token) -> Result<Token, HostError> {
        let mut claims = self.verify(model, left)?;
        claims.merge(&self.verify(model, right)?);
        self.issue(model, claims)
    }

    fn receipt(&self, model: &str, text: &mut String) -> Result<bool, HostError> {
        let claims = Token::stored(text).map_err(HostError::corrupt)?;
        let token = self.issue(model, claims)?;
        let overflow = token.overflowed();
        *text = token.credential.unwrap_or_default();
        Ok(overflow)
    }

    /// Sign a trusted object response at the front, including duplicate receipts.
    pub fn sign_response(
        &self,
        model: &str,
        mut response: CommandResponse,
    ) -> Result<CommandResponse, HostError> {
        if let CommandResponse::Accepted { receipt } = &mut response {
            receipt.token_overflowed = self.receipt(model, &mut receipt.token)?;
        }
        Ok(response)
    }

    /// Sign the view rewrite marks in a completed rewrite or delete receipt.
    pub fn sign_rewrite(
        &self,
        model: &str,
        mut response: RewriteResponse,
    ) -> Result<RewriteResponse, HostError> {
        if let RewriteResponse::Done { receipt } = &mut response {
            self.receipt(model, &mut receipt.token)?;
        }
        Ok(response)
    }
}

fn plain(meta: &SendMeta) -> bool {
    meta.after.is_empty() && meta.hlc == 0 && meta.marks.is_empty()
}

#[cfg(test)]
mod tests;
