//! A test participant shares the shard transaction. Simulated source evidence
//! lives only while a result is uncertain and moves with its authoritative data.

use std::collections::HashMap;
use std::sync::{Arc, Barrier};

use sparsekv::cluster::*;
use sparsekv::{DeleteOutcome, Put, PutOutcome, Record, Revision};

use crate::model::LIMITS;

// Nested keys allow a borrowed lookup with no temporary key buffer.
type Rows = HashMap<Tenant, HashMap<Vec<u8>, Record>>;

#[derive(Clone, PartialEq, Eq, Default)]
pub struct Data {
    pub records: Rows,
    cache: Rows,
    evidence: HashMap<MutationId, Receipt>,
    sequence: u64,
}

fn remove(rows: &mut Rows, tenant: Tenant, key: &[u8]) -> bool {
    let Some(bucket) = rows.get_mut(&tenant) else {
        return false;
    };
    let present = bucket.remove(key).is_some();
    if bucket.is_empty() {
        rows.remove(&tenant);
    }
    present
}

fn admit(rows: &Rows, tenant: Tenant, put: Put<'_>) -> Result<(), EffectError> {
    let mut bytes = 0;
    let mut count = 0;
    for (namespace, bucket) in rows {
        for (key, row) in bucket {
            if *namespace != tenant || key.as_slice() != put.key {
                count += 1;
                bytes += key.len() + row.value.len();
            }
        }
    }
    LIMITS
        .check_capacity(count, bytes, put)
        .map_err(|_| EffectError::Rejected)
}

impl Data {
    pub fn lookup(&self, tenant: Tenant, key: &[u8], now: Clock, cached: bool) -> Option<&Record> {
        let map = if cached { &self.cache } else { &self.records };
        map.get(&tenant)?.get(key).filter(|row| {
            row.expires_at
                .is_none_or(|end| now.millis < end.as_millis())
        })
    }

    pub fn retained(&self) -> (usize, usize) {
        let count = |rows: &Rows| rows.values().map(HashMap::len).sum::<usize>();
        (count(&self.records), count(&self.cache))
    }

    pub fn reclaim(&mut self, now: Clock) {
        for rows in [&mut self.records, &mut self.cache] {
            rows.retain(|_, bucket| {
                bucket.retain(|_, row| {
                    row.expires_at
                        .is_none_or(|end| now.millis < end.as_millis())
                });
                !bucket.is_empty()
            });
        }
    }

    fn mutate(&mut self, effect: &Effect<'_>) -> Result<Receipt, EffectError> {
        let mutation = effect.attempt.mutation;
        let tenant = effect.route.tenant;
        self.reclaim(effect.now);
        let current = self
            .lookup(tenant, mutation.key(), effect.now, false)
            .map(|record| record.revision);
        match mutation {
            Mutation::Delete(_, delete) => {
                let result = if !delete.condition.allows(current) {
                    DeleteOutcome::Conflict
                } else if remove(&mut self.records, tenant, delete.key) {
                    DeleteOutcome::Deleted
                } else {
                    DeleteOutcome::Missing
                };
                Ok(Receipt::Delete(result))
            }
            Mutation::Put(_, put) => {
                if !put.condition.allows(current) {
                    return Ok(Receipt::Put(PutOutcome::Conflict, None));
                }
                admit(&self.records, tenant, put)?;
                self.sequence = self.sequence.checked_add(1).ok_or(EffectError::Rejected)?;
                let revision =
                    Revision::new(u64::from(effect.route.shard) + 1, self.sequence).unwrap();
                self.records.entry(tenant).or_default().insert(
                    put.key.to_vec(),
                    Record {
                        value: put.value.to_vec(),
                        revision,
                        expires_at: effect.expires_at,
                    },
                );
                Ok(Receipt::Put(
                    PutOutcome::Stored(revision),
                    effect.expires_at,
                ))
            }
        }
    }

    fn publish(&mut self, effect: &Effect<'_>) {
        let tenant = effect.route.tenant;
        let key = effect.attempt.mutation.key();
        self.reclaim(effect.now);
        remove(&mut self.cache, tenant, key);
        // A full cache can safely invalidate instead of republishing.
        if effect.attempt.mutation.mode() == Mode::WriteThrough
            && let Some(row) = self.records.get(&tenant).and_then(|rows| rows.get(key))
            && admit(&self.cache, tenant, Put::new(key, &row.value)).is_ok()
        {
            self.cache
                .entry(tenant)
                .or_default()
                .insert(key.to_vec(), row.clone());
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Injection {
    Normal,
    Unfenced,
    Reject,
    UnknownAfterCommit,
    WrongReceipt,
    Malformed(Receipt),
}

impl Injection {
    fn forged(self) -> Option<Receipt> {
        match self {
            Self::WrongReceipt => Some(Receipt::Delete(DeleteOutcome::Missing)),
            Self::Malformed(receipt) => Some(receipt),
            _ => None,
        }
    }
}

pub struct Pause {
    pub entered: std::sync::mpsc::Sender<()>,
    pub release: Arc<Barrier>,
}

pub struct Participant<'a> {
    pub owner: Owner,
    pub data: &'a mut Data,
    pub dispatches: &'a mut usize,
    pub injection: Injection,
    pub pause: &'a mut Option<Pause>,
}

impl FencedParticipant for Participant<'_> {
    fn commit(&mut self, effect: &Effect<'_>) -> Result<Receipt, EffectError> {
        if let Some(pause) = self.pause.take() {
            pause.entered.send(()).unwrap();
            pause.release.wait();
        }
        assert_eq!(effect.route.owner, self.owner);
        *self.dispatches += 1;
        if self.injection == Injection::Reject {
            return Err(EffectError::Rejected);
        }
        let receipt = self.data.mutate(effect)?;
        if self.injection == Injection::UnknownAfterCommit || self.injection.forged().is_some() {
            assert!(
                self.data
                    .evidence
                    .insert(effect.attempt.id, receipt)
                    .is_none()
            );
            return self.injection.forged().ok_or(EffectError::Unknown);
        }
        self.data.publish(effect);
        Ok(receipt)
    }

    fn recover(&mut self, effect: &Effect<'_>) -> Result<Receipt, EffectError> {
        assert_eq!(effect.route.owner, self.owner);
        if self.injection != Injection::Normal {
            return self.injection.forged().ok_or(EffectError::Unknown);
        }
        let receipt = self
            .data
            .evidence
            .remove(&effect.attempt.id)
            .ok_or(EffectError::Unknown)?;
        self.data.publish(effect);
        Ok(receipt)
    }
}
