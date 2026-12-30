use std::num::{NonZeroU64, NonZeroU128};

use crate::catalog::Value;
use crate::sql::{ReadOptions, ReadResult};
use crate::{Deadline, Delete, DeleteOutcome, Get, Lookup, Put, PutOutcome};

use super::{Clock, Fault, Route, Tenant};

/// Transport correlation and advisory placement. Neither field authenticates a caller.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Request {
    /// Unique within the caller's transport session, independent of logical retries.
    pub request_id: u64,
    /// Placement the caller expects the authority to confirm.
    pub route: Route,
}

/// A server-issued logical operation, distinct from a request number.
/// Decoding the wire representation grants no permission to start a write.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub struct MutationId(NonZeroU128);

impl std::fmt::Debug for MutationId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("MutationId(..)")
    }
}

impl MutationId {
    pub(super) fn issue(shard: u16, sequence: NonZeroU64) -> Self {
        let number = (u128::from(shard) << 64) | u128::from(sequence.get());
        Self(NonZeroU128::new(number).expect("sequence is nonzero"))
    }

    /// Reserved high bits and zero sequence numbers are invalid.
    /// The authority must additionally find an exact, retained reservation.
    pub fn decode(number: NonZeroU128) -> Option<Self> {
        (number.get() >> 80 == 0 && number.get() as u64 != 0).then_some(Self(number))
    }

    /// Encode this number as sixteen big-endian bytes on the wire.
    pub const fn encoded(self) -> NonZeroU128 {
        self.0
    }
}

/// All three paths share the same owner and uncertainty gate.
/// Typed reads are restricted to one binary binding. Prepare and release
/// the keyed projection locally at the owner.
#[derive(Clone, Copy)]
pub enum Read<'a> {
    /// Read one raw record.
    Raw(Get<'a>),
    /// Read one cached record.
    Cache(Get<'a>),
    /// Execute a bounded keyed projection with exactly one binding.
    Typed {
        /// Must be a single nonempty binary value.
        bindings: &'a [Value],
        /// Owner-local execution budgets, deadline and cancellation signal.
        options: ReadOptions<'a>,
    },
}

impl<'a> Read<'a> {
    /// Return the only key the read may observe. Reject scans, fan-out,
    /// cancellation and expired typed reads before any access.
    pub fn key(self) -> Result<&'a [u8], Fault> {
        match self {
            Self::Raw(get) | Self::Cache(get) => Ok(get.key),
            Self::Typed { bindings, options } => Ok(options.bind_key(bindings)?),
        }
    }
}

/// A fully owned successful read. No owner-local handles are exportable.
#[derive(Debug, PartialEq, Eq)]
pub enum ReadReply {
    /// Raw or cached snapshot.
    Record(Lookup),
    /// Complete, budget-checked projection.
    Rows(ReadResult),
}

/// The mode is part of the durable request identity.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mode {
    /// Atomic store mutation.
    Raw,
    /// The application coordinates a fenced source mutation.
    WriteAside,
    /// The adapter coordinates a fenced source mutation.
    WriteThrough,
}

/// Exact logical request bytes and options, independent of the current route.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mutation<'a> {
    /// Apply the condition and expiry of the supplied put.
    Put(Mode, Put<'a>),
    /// Apply the condition of the supplied delete.
    Delete(Mode, Delete<'a>),
}

impl<'a> Mutation<'a> {
    /// Full binary key, excluding the separately authenticated tenant.
    pub const fn key(self) -> &'a [u8] {
        match self {
            Self::Put(_, put) => put.key,
            Self::Delete(_, delete) => delete.key,
        }
    }

    /// Select the corresponding fenced participant.
    pub const fn mode(self) -> Mode {
        match self {
            Self::Put(mode, _) | Self::Delete(mode, _) => mode,
        }
    }
}

/// A first execution or retry must present both fields, even after migration.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct Attempt<'a> {
    /// Stable server-issued identity.
    pub id: MutationId,
    /// The unchanged original operation.
    pub mutation: Mutation<'a>,
}

/// Historical response. A replay returns the original deadline and revision,
/// even if the value is now expired or overwritten.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Receipt {
    /// Put result plus the exact expiry of the new record, if any.
    Put(PutOutcome, Option<Deadline>),
    /// Delete result, including conflicts and misses.
    Delete(DeleteOutcome),
}

/// A participant must distinguish proof of non-commit from an uncertain result.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EffectError {
    /// Proof that no effect took place and none can arrive later.
    Rejected,
    /// No conclusive evidence. Keep the key fenced.
    Unknown,
}

/// Inputs to one participant transaction, valid only in its serialization boundary.
pub struct Effect<'a> {
    /// Current authoritative assignment and tenant.
    pub route: Route,
    /// Identity and complete request to verify at the effect.
    pub attempt: Attempt<'a>,
    /// Clock sampled inside this transaction.
    pub now: Clock,
    /// Original absolute put expiry, including during recovery.
    pub expires_at: Option<Deadline>,
}

/// A store or source able to join the authority's serialization and durability
/// boundary. Persist the identity and decision atomically with the effect.
/// Cache participants must publish or invalidate before reporting success.
/// Never implement this by checking a lease and then calling an ordinary store.
pub trait FencedParticipant {
    /// Commit once, verifying the assignment at the actual effect.
    /// Return Unknown if there is any doubt about finality.
    fn commit(&mut self, effect: &Effect<'_>) -> Result<Receipt, EffectError>;

    /// Inspect durable evidence and finish any cache repair. Never resubmit
    /// the original mutation. Return Unknown for incomplete evidence.
    fn recover(&mut self, effect: &Effect<'_>) -> Result<Receipt, EffectError>;
}

/// Select a participant inside the authority transaction. Unsupported
/// adapters cannot receive a callback.
pub enum Target<'a> {
    /// Store with atomic ownership validation.
    Store(&'a mut dyn FencedParticipant),
    /// Source with atomic ownership validation.
    Source(&'a mut dyn FencedParticipant),
    /// No suitable participant exists.
    Unfenced,
}

impl<'a> Target<'a> {
    pub(super) fn select(self, mode: Mode) -> Result<&'a mut dyn FencedParticipant, Fault> {
        match (mode, self) {
            (Mode::Raw, Self::Store(store)) => Ok(store),
            (Mode::WriteAside | Mode::WriteThrough, Self::Source(source)) => Ok(source),
            _ => Err(Fault::Unsupported),
        }
    }
}

/// Integration port for a real authority. Derive caller identity from trusted
/// context and perform every operation inside its shard transaction. Use
/// [`super::Ownership`] there, including on retries. Budget front-end work
/// with [`super::Admission`]. Never infer non-commit from a transport timeout.
pub trait Authority {
    /// Execute a single-key read or return a typed refusal.
    fn read(&self, caller: Tenant, request: Request, read: Read<'_>) -> Result<ReadReply, Fault>;

    /// Allocate a durable reservation without invoking any participant.
    /// Only a trusted issuer may allocate. Never auto-create unknown wire IDs.
    fn issue(
        &self,
        caller: Tenant,
        request: Request,
        mutation: Mutation<'_>,
    ) -> Result<MutationId, Fault>;

    /// Execute once or return the retained result. Ambiguity blocks the key.
    fn apply(
        &self,
        caller: Tenant,
        request: Request,
        attempt: Attempt<'_>,
    ) -> Result<Receipt, Fault>;

    /// Resolve a pending operation from evidence at the current owner.
    fn recover(
        &self,
        caller: Tenant,
        request: Request,
        attempt: Attempt<'_>,
    ) -> Result<Receipt, Fault>;
}
