use std::fmt;
use std::num::{NonZeroU16, NonZeroU64, NonZeroU128};

use super::Fault;
use crate::Error;

/// Opaque namespace allocated by the trusted identity service.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub struct Tenant(NonZeroU128);

impl Tenant {
    /// Use the authenticated tenant mapping, never a tenant selected in a request.
    pub const fn from_authenticated(identity: NonZeroU128) -> Self {
        Self(identity)
    }

    /// The stable, full-width namespace for storage keys.
    pub const fn identity(self) -> NonZeroU128 {
        self.0
    }
}

impl fmt::Debug for Tenant {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Tenant(..)")
    }
}

/// The receiving process must prove this exact identity at the authority.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Node {
    /// Logical server identity.
    pub id: NonZeroU64,
    /// Fresh, never reused process lifetime assigned by the authority.
    pub incarnation: NonZeroU64,
}

/// Current exclusive assignment of one virtual shard.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Owner {
    /// Process which can serve the shard.
    pub node: Node,
    /// Monotonic per-shard-generation number.
    pub epoch: NonZeroU64,
}

/// Advisory placement. Recompute the shard and check every field in the transaction.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Route {
    /// Routing format and algorithm.
    pub version: u8,
    /// Immutable virtual shard count.
    pub shards: NonZeroU16,
    /// Zero-based index in the authoritative placement table.
    pub shard: u16,
    /// Authenticated namespace at routing time.
    pub tenant: Tenant,
    /// Expected server lifetime and generation.
    pub owner: Owner,
}

/// A fixed virtual shard space, independent of the number of physical nodes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Router {
    shards: NonZeroU16,
    max_key_bytes: usize,
}

impl Router {
    /// Version of the portable hash and key framing.
    pub const VERSION: u8 = 1;

    /// Both parameters are trusted configuration. Every owner must agree.
    pub const fn new(shards: NonZeroU16, max_key_bytes: usize) -> Self {
        Self {
            shards,
            max_key_bytes,
        }
    }

    /// Exact required length of the placement table.
    pub const fn shards(self) -> NonZeroU16 {
        self.shards
    }

    /// Reject invalid keys before hashing. The digest is never a storage identity.
    pub fn hash(self, tenant: Tenant, key: &[u8]) -> Result<u64, Fault> {
        if key.is_empty() {
            return Err(Error::EmptyKey.into());
        }
        if key.len() > self.max_key_bytes {
            return Err(Error::KeyTooLarge {
                actual: key.len(),
                limit: self.max_key_bytes,
            }
            .into());
        }
        let bytes = [Self::VERSION]
            .into_iter()
            .chain(tenant.identity().get().to_be_bytes())
            .chain((key.len() as u64).to_be_bytes())
            .chain(key.iter().copied());
        let mut hash = bytes.fold(0xcbf2_9ce4_8422_2325_u64, |acc, byte| {
            (acc ^ u64::from(byte)).wrapping_mul(0x100_0000_01b3)
        });
        // Mix high bits into low bits before reducing to a power-of-two shard count.
        hash = (hash ^ (hash >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        hash = (hash ^ (hash >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        Ok(hash ^ (hash >> 31))
    }

    /// Return the ordinal for a complete binary key, or a key validation error.
    pub fn shard(self, tenant: Tenant, key: &[u8]) -> Result<u16, Fault> {
        Ok((self.hash(tenant, key)? % u64::from(self.shards.get())) as u16)
    }

    /// Resolve one key against exactly one assignment per virtual shard.
    /// Reject missing or excess entries instead of resizing the shard space.
    pub fn route(self, tenant: Tenant, key: &[u8], table: &[Owner]) -> Result<Route, Fault> {
        if table.len() != usize::from(self.shards.get()) {
            return Err(Fault::Placement);
        }
        let shard = self.shard(tenant, key)?;
        Ok(Route {
            version: Self::VERSION,
            shards: self.shards,
            shard,
            tenant,
            owner: table[usize::from(shard)],
        })
    }
}
