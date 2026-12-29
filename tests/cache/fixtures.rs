//! Small consumer-side fixtures with a controllable store clock and source.

use std::cell::Cell;
use std::collections::BTreeMap;

use sparsekv::cache::{Cache, Canonical, Confirmation, Source, SourceError};
use sparsekv::{
    Delete, DeleteOutcome, Error, Get, Kv, Limits, Lookup, Put, PutOutcome, Record, Revision,
};

#[derive(Default)]
pub struct Controls {
    pub clock: Cell<u64>,
    pub offline: Cell<bool>,
    pub panic_on_next_put: Cell<bool>,
}

impl Controls {
    pub fn cache(&self, slots: usize, lifetime: u64) -> Cache<Store<'_>> {
        Cache::new(
            Store {
                controls: self,
                rows: Vec::new(),
                lifetime,
                sequence: 0,
            },
            slots,
        )
    }
}

pub struct Store<'a> {
    controls: &'a Controls,
    rows: Vec<(Vec<u8>, Record)>,
    lifetime: u64,
    sequence: u64,
}

impl Store<'_> {
    fn sample(&mut self) -> Result<u64, Error> {
        if self.controls.offline.get() {
            return Err(Error::Unavailable);
        }
        let now = self.controls.clock.get();
        self.rows
            .retain(|(_, row)| row.expires_at.is_none_or(|end| now < end.as_millis()));
        Ok(now)
    }

    fn record(&self, key: &[u8]) -> Option<&Record> {
        self.rows.iter().find(|(k, _)| k == key).map(|(_, row)| row)
    }
}

impl Kv for Store<'_> {
    fn limits(&self) -> Limits {
        Limits {
            max_key_bytes: 8,
            max_value_bytes: 16,
            max_entries: 4,
            max_live_bytes: 64,
        }
    }

    fn get(&mut self, request: Get<'_>) -> Result<Lookup, Error> {
        self.limits().validate_key(request.key)?;
        self.sample()?;
        Ok(self
            .record(request.key)
            .cloned()
            .map_or(Lookup::Missing, Lookup::Found))
    }

    fn put(&mut self, request: Put<'_>) -> Result<PutOutcome, Error> {
        self.limits().validate_put(request)?;
        if self.controls.panic_on_next_put.replace(false) {
            panic!("interrupted cache publication");
        }
        let expires_at = request.expiry.resolve(self.sample()?)?;
        let current = self.record(request.key).map(|row| row.revision);
        if !request.condition.allows(current) {
            return Ok(PutOutcome::Conflict);
        }
        let others = self.rows.iter().filter(|(key, _)| key != request.key);
        let entries = others.clone().count();
        let bytes = others.map(|(key, row)| key.len() + row.value.len()).sum();
        self.limits().check_capacity(entries, bytes, request)?;
        self.sequence = self
            .sequence
            .checked_add(1)
            .ok_or(Error::RevisionExhausted)?;
        let revision =
            Revision::new(self.lifetime, self.sequence).ok_or(Error::RevisionExhausted)?;
        let row = Record {
            value: request.value.to_vec(),
            revision,
            expires_at,
        };
        self.rows.retain(|(key, _)| key != request.key);
        self.rows.push((request.key.to_vec(), row));
        Ok(PutOutcome::Stored(revision))
    }

    fn delete(&mut self, request: Delete<'_>) -> Result<DeleteOutcome, Error> {
        self.limits().validate_key(request.key)?;
        self.sample()?;
        let current = self.record(request.key).map(|row| row.revision);
        if !request.condition.allows(current) {
            return Ok(DeleteOutcome::Conflict);
        }
        if current.is_none() {
            return Ok(DeleteOutcome::Missing);
        }
        self.rows.retain(|(key, _)| key != request.key);
        Ok(DeleteOutcome::Deleted)
    }
}

#[derive(Clone, Copy, Default)]
pub enum Reply {
    #[default]
    Committed,
    Refused,
    Lost,
    Interrupted,
}

#[derive(Debug, PartialEq, Eq)]
pub enum Call {
    Put(Vec<u8>, Vec<u8>),
    Delete(Vec<u8>),
}

#[derive(Default)]
pub struct Origin {
    pub calls: Vec<Call>,
    reply: Reply,
    rows: BTreeMap<Vec<u8>, Vec<u8>>,
}

impl Origin {
    pub fn responding(reply: Reply) -> Self {
        Self {
            reply,
            ..Self::default()
        }
    }

    pub fn external_put(&mut self, key: &[u8], input: &[u8]) {
        self.rows.insert(key.to_vec(), input.to_ascii_uppercase());
    }

    pub fn external_delete(&mut self, key: &[u8]) {
        self.rows.remove(key);
    }

    pub fn settled(&self, key: &[u8]) -> Confirmation {
        match self.rows.get(key) {
            Some(value) => Confirmation::Refresh(Canonical::new(value.clone())),
            None => Confirmation::Delete,
        }
    }

    fn apply(
        &mut self,
        call: Call,
        mutation: impl FnOnce(&mut Self),
    ) -> Result<(), SourceError<&'static str>> {
        self.calls.push(call);
        if matches!(self.reply, Reply::Refused) {
            return Err(SourceError::Rejected("denied"));
        }
        mutation(self);
        match self.reply {
            Reply::Committed => Ok(()),
            Reply::Lost => Err(SourceError::Unknown("lost reply")),
            Reply::Interrupted => panic!("lost control after commit"),
            Reply::Refused => unreachable!(),
        }
    }
}

impl Source for Origin {
    type Error = &'static str;

    fn put(&mut self, key: &[u8], value: &[u8]) -> Result<Canonical, SourceError<Self::Error>> {
        self.apply(Call::Put(key.to_vec(), value.to_vec()), |origin| {
            origin.external_put(key, value);
        })?;
        Ok(Canonical::new(self.rows[key].clone()))
    }

    fn delete(&mut self, key: &[u8]) -> Result<(), SourceError<Self::Error>> {
        self.apply(Call::Delete(key.to_vec()), |origin| {
            origin.external_delete(key)
        })
    }
}
