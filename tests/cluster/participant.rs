//! A test participant shares the shard transaction. Simulated source evidence
//! lives only while a result is uncertain and moves with its authoritative data.

use std::collections::HashMap;
use std::sync::{Arc, Barrier};

use sparsekv::cluster::*;
use sparsekv::{DeleteOutcome, PutOutcome, Record, Revision};

use crate::model::LIMITS;

type Key = (Tenant, Vec<u8>);

#[derive(Clone, PartialEq, Eq, Default)]
pub struct Data {
    pub records: HashMap<Key, Record>,
    cache: HashMap<Key, Record>,
    evidence: HashMap<MutationId, Receipt>,
    sequence: u64,
}

impl Data {
    pub fn lookup(&self, tenant: Tenant, key: &[u8], now: Clock, cached: bool) -> Option<&Record> {
        let map = if cached { &self.cache } else { &self.records };
        map.get(&(tenant, key.to_vec())).filter(|row| {
            row.expires_at
                .is_none_or(|end| now.millis < end.as_millis())
        })
    }

    fn mutate(&mut self, effect: &Effect<'_>) -> Result<Receipt, EffectError> {
        let mutation = effect.attempt.mutation;
        let key = (effect.route.tenant, mutation.key().to_vec());
        self.records.retain(|_, row| {
            row.expires_at
                .is_none_or(|end| effect.now.millis < end.as_millis())
        });
        let current = self.records.get(&key).map(|record| record.revision);
        match mutation {
            Mutation::Delete(_, delete) => {
                let result = if !delete.condition.allows(current) {
                    DeleteOutcome::Conflict
                } else if self.records.remove(&key).is_some() {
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
                let others = self.records.iter().filter(|(other, _)| **other != key);
                let bytes = others
                    .map(|(other, row)| other.1.len() + row.value.len())
                    .sum::<usize>();
                let entries = self.records.len() - usize::from(current.is_some());
                LIMITS
                    .check_capacity(entries, bytes, put)
                    .map_err(|_| EffectError::Rejected)?;
                self.sequence = self.sequence.checked_add(1).ok_or(EffectError::Rejected)?;
                let revision =
                    Revision::new(u64::from(effect.route.shard) + 1, self.sequence).unwrap();
                self.records.insert(
                    key,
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
        let key = (effect.route.tenant, effect.attempt.mutation.key().to_vec());
        self.cache.remove(&key);
        if effect.attempt.mutation.mode() == Mode::WriteThrough
            && let Some(row) = self.records.get(&key)
            && row
                .expires_at
                .is_none_or(|end| effect.now.millis < end.as_millis())
        {
            self.cache.insert(key, row.clone());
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
        if matches!(
            self.injection,
            Injection::UnknownAfterCommit | Injection::WrongReceipt
        ) {
            assert!(
                self.data
                    .evidence
                    .insert(effect.attempt.id, receipt)
                    .is_none()
            );
            if self.injection == Injection::WrongReceipt {
                return Ok(Receipt::Delete(DeleteOutcome::Missing));
            }
            return Err(EffectError::Unknown);
        }
        self.data.publish(effect);
        Ok(receipt)
    }

    fn recover(&mut self, effect: &Effect<'_>) -> Result<Receipt, EffectError> {
        assert_eq!(effect.route.owner, self.owner);
        if self.injection != Injection::Normal {
            return Err(EffectError::Unknown);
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
