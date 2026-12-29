use crate::{Caller, protocol::Fault};
use axum::http::{HeaderMap, HeaderName, Uri, Version, header};
use std::collections::HashSet;
use subtle::ConstantTimeEq;

/// A fixed-size bearer secret bound to an application identity. No Debug output.
pub struct Credential {
    secret: [u8; 32],
    caller: Caller,
}

impl Credential {
    /// Supply 32 independently generated URL-safe ASCII bytes. No padding or spaces.
    /// Reject invalid syntax without exposing the supplied value.
    pub fn new(caller: Caller, token: &[u8]) -> Result<Self, Fault> {
        let secret = token.try_into().map_err(|_| Fault::Denied)?;
        if !token
            .iter()
            .all(|b| b.is_ascii_alphanumeric() || matches!(*b, b'-' | b'_'))
        {
            return Err(Fault::Denied);
        }
        Ok(Self { secret, caller })
    }

    pub(super) fn validate_all(credentials: &[Self]) -> bool {
        let mut seen = HashSet::new();
        (1..=1024).contains(&credentials.len())
            && credentials.iter().all(|entry| seen.insert(&entry.secret))
    }
}

pub(super) struct Policy {
    pub(super) host: String,
    pub(super) credentials: Vec<Credential>,
}

impl Policy {
    pub(super) fn authorize(
        &self,
        uri: &Uri,
        version: Version,
        headers: &HeaderMap,
    ) -> Result<Caller, Fault> {
        if version != Version::HTTP_11
            || uri.authority().is_some()
            || uri.query().is_some()
            || headers.contains_key(header::ORIGIN)
            || single(headers, header::HOST) != Some(self.host.as_bytes())
        {
            return Err(Fault::Denied);
        }

        let token = single(headers, header::AUTHORIZATION)
            .and_then(|bytes| bytes.strip_prefix(b"Bearer "))
            .filter(|token| token.len() == 32)
            .ok_or(Fault::Denied)?;
        let mut caller = None;
        for credential in &self.credentials {
            if bool::from(credential.secret.as_slice().ct_eq(token)) {
                caller = Some(credential.caller);
            }
        }
        caller.ok_or(Fault::Denied)
    }
}

pub(crate) fn single(headers: &HeaderMap, name: HeaderName) -> Option<&[u8]> {
    let mut values = headers.get_all(name).iter();
    let value = values.next()?;
    values.next().is_none().then_some(value.as_bytes())
}
