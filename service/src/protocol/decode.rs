//! Keep each opcode beside its exact arity. Declared counts never size allocations.
use super::{
    CacheOp, Failure, Fault, Handle, Operation, Publication, Request, SourceMode, VERSION,
};
use crate::Limits;
use minicbor::{Decoder, data::Type};
use sparsekv::{Condition, Deadline, Expiry, Revision, catalog::Value};
use std::{num::NonZeroU128, time::Duration};

/// Check the entire body, including nested sizes, before returning a request.
/// Invalid or incomplete envelopes have correlation zero when no ID was decoded.
pub fn decode(bytes: &[u8], limits: &Limits) -> Result<Request, Failure> {
    let mut decoder = Parser {
        wire: Decoder::new(bytes),
        limits,
        id: 0,
    };
    decoder.request(bytes.len()).map_err(|fault| Failure {
        id: decoder.id,
        fault,
    })
}

struct Parser<'a, 'b> {
    wire: Decoder<'a>,
    limits: &'b Limits,
    id: u64,
}

impl Parser<'_, '_> {
    fn request(&mut self, len: usize) -> Result<Request, Fault> {
        if len > self.limits.request_bytes {
            return Err(Fault::TooLarge);
        }
        self.array(5)?;
        let version = self.wire.u8()?;
        self.id = self.wire.u64()?;
        if self.id == 0 {
            return Err(Fault::Malformed);
        }
        if version != VERSION {
            return Err(Fault::Version);
        }
        let timeout = Duration::from_millis(self.wire.u64()?);
        if timeout.is_zero() {
            return Err(Fault::Expired);
        }
        if timeout > self.limits.timeout {
            return Err(Fault::TooLarge);
        }
        let mutation_id = if self.wire.datatype()? == Type::Null {
            self.wire.null()?;
            None
        } else {
            Some(NonZeroU128::new(self.token()?).ok_or(Fault::Malformed)?)
        };
        let operation = self.operation()?;
        if self.wire.position() != len || (mutation_id.is_some() && !operation.changes_state()) {
            return Err(Fault::Malformed);
        }
        Ok(Request {
            limits: *self.limits,
            id: self.id,
            timeout,
            mutation_id,
            operation,
        })
    }

    fn array(&mut self, len: u64) -> Result<(), Fault> {
        if self.wire.array()? != Some(len) {
            return Err(Fault::Malformed);
        }
        Ok(())
    }

    fn operation(&mut self) -> Result<Operation, Fault> {
        let n = self.wire.array()?.ok_or(Fault::Malformed)?;
        let code = self.wire.u8()?;
        Ok(match (code, n) {
            (1, 2) => Operation::Get(self.key()?),
            (2, 5) => Operation::Put(
                self.key()?,
                self.value()?,
                self.condition()?,
                self.expiry()?,
            ),
            (3, 3) => Operation::Delete(self.key()?, self.condition()?),
            (4, 2) => Operation::Prepare(self.script()?),
            (5, 3) => Operation::Execute(self.handle()?, self.bindings()?),
            (6, 2) => Operation::Release(self.handle()?),
            (10..=22, _) => Operation::Cache(self.cache(code, n)?),
            (23, 5) => self.source_put(SourceMode::Aside)?,
            (24, 3) => self.source_delete(SourceMode::Aside)?,
            (25, 5) => self.source_put(SourceMode::Through)?,
            (26, 3) => self.source_delete(SourceMode::Through)?,
            _ => return Err(Fault::Malformed),
        })
    }

    fn source_put(&mut self, mode: SourceMode) -> Result<Operation, Fault> {
        Ok(Operation::Cache(CacheOp::FencedPut(
            mode,
            self.key()?,
            self.value()?,
            self.condition()?,
            self.expiry()?,
        )))
    }

    fn source_delete(&mut self, mode: SourceMode) -> Result<Operation, Fault> {
        Ok(Operation::Cache(CacheOp::FencedDelete(
            mode,
            self.key()?,
            self.condition()?,
        )))
    }

    fn cache(&mut self, code: u8, n: u64) -> Result<CacheOp, Fault> {
        let key = self.key()?;
        Ok(match (code, n) {
            (10, 2) => CacheOp::Get(key),
            (11, 2) => CacheOp::BeginFill(key),
            (12, 5) => CacheOp::FinishFill(key, self.handle()?, self.value()?, self.expiry()?),
            (13, 3) => CacheOp::CancelFill(key, self.handle()?),
            (14, 2) => CacheOp::BeginWrite(key),
            (15, 3) => CacheOp::Reject(key, self.handle()?),
            (16, 4) => CacheOp::Confirm(key, self.handle()?, self.publication()?),
            (17, 3) => CacheOp::Abandon(key, self.handle()?),
            (18, 2) => CacheOp::Recover(key),
            (19, 4) => CacheOp::Reconcile(key, self.handle()?, self.publication()?),
            (20, 3) => CacheOp::PutThrough(key, self.value()?),
            (21, 2) => CacheOp::DeleteThrough(key),
            (22, 2) => CacheOp::Invalidate(key),
            _ => return Err(Fault::Malformed),
        })
    }

    fn token(&mut self) -> Result<u128, Fault> {
        let bytes = self
            .wire
            .bytes()?
            .try_into()
            .map_err(|_| Fault::Malformed)?;
        Ok(u128::from_be_bytes(bytes))
    }

    fn handle(&mut self) -> Result<Handle, Fault> {
        Handle::new(self.token()?).ok_or(Fault::Malformed)
    }

    fn key(&mut self) -> Result<Vec<u8>, Fault> {
        let key = self.wire.bytes()?;
        if key.is_empty() {
            return Err(Fault::EmptyKey);
        }
        if key.len() > self.limits.key_bytes {
            return Err(Fault::TooLarge);
        }
        Ok(key.to_vec())
    }

    fn value(&mut self) -> Result<Vec<u8>, Fault> {
        let value = self.wire.bytes()?;
        if value.len() > self.limits.value_bytes {
            return Err(Fault::TooLarge);
        }
        Ok(value.to_vec())
    }

    fn script(&mut self) -> Result<String, Fault> {
        let text = self.wire.str()?;
        if text.len() > self.limits.read.max_script_bytes {
            return Err(Fault::ReadLimit);
        }
        Ok(text.to_owned())
    }

    fn bindings(&mut self) -> Result<Vec<Value>, Fault> {
        // Version one supports exactly one present binary key.
        self.array(1).map_err(|_| Fault::Binding)?;
        self.array(2).map_err(|_| Fault::Binding)?;
        if self.wire.u8()? != 1 {
            return Err(Fault::Binding);
        }
        let key = self.wire.bytes()?;
        if key.is_empty() {
            return Err(Fault::Binding);
        }
        if key.len() > self.limits.read.max_binding_bytes || key.len() > self.limits.key_bytes {
            return Err(Fault::ReadLimit);
        }
        Ok(vec![Value::Binary(key.to_vec())])
    }

    fn condition(&mut self) -> Result<Condition, Fault> {
        match (self.wire.array()?, self.wire.u8()?) {
            (Some(1), 0) => Ok(Condition::Any),
            (Some(1), 1) => Ok(Condition::Absent),
            (Some(2), 2) => Revision::from_u128(self.token()?)
                .map(Condition::Matches)
                .ok_or(Fault::Malformed),
            _ => Err(Fault::Malformed),
        }
    }

    fn expiry(&mut self) -> Result<Expiry, Fault> {
        match (self.wire.array()?, self.wire.u8()?) {
            (Some(1), 0) => Ok(Expiry::Never),
            (Some(2), 1) => match self.wire.u64()? {
                0 => Err(Fault::ZeroTtl),
                ttl => Ok(Expiry::TtlMillis(ttl)),
            },
            (Some(2), 2) => Ok(Expiry::At(Deadline::from_millis(self.wire.u64()?))),
            _ => Err(Fault::Malformed),
        }
    }

    fn publication(&mut self) -> Result<Publication, Fault> {
        match (self.wire.array()?, self.wire.u8()?) {
            (Some(1), 0) => Ok(Publication::Put),
            (Some(1), 1) => Ok(Publication::Delete),
            (Some(3), 2) => Ok(Publication::Refresh(self.value()?, self.expiry()?)),
            _ => Err(Fault::Malformed),
        }
    }
}
