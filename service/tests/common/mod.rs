//! Shared fixtures and independent request/response helpers for loopback clients.
use super::trace;
use minicbor::{Decoder, Encoder, data::Type};
use sparsekv::{
    Condition, Deadline, Delete, DeleteOutcome, Error, Expiry, Get, Kv, Lookup, Put, PutOutcome,
    Record, Resource, Revision,
    cache::{Canonical, Source, SourceError},
    catalog::{Catalog, Projection, Value},
    sql::{
        PlanId, PreparedRead, ReadBatch, ReadError, ReadMetrics, ReadOptions, ReadPlan, ReadResult,
    },
};

use sparsekv_service::{Caller, Credential, Local, LocalOptions};
use std::{
    collections::{HashMap, HashSet},
    num::{NonZeroU64, NonZeroU128},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering::SeqCst},
        mpsc,
    },
    time::Duration,
};
use tokio::sync::oneshot;

pub(crate) const SELECT: &str = "SELECT payload FROM records WHERE key = ?";
pub(crate) const WAIT: Duration = Duration::from_secs(5);
pub(crate) const NULL: u8 = 0xf6;

#[derive(Clone, Default)]
pub(crate) struct Hook {
    pause: Arc<Mutex<Option<Gate>>>,
    pub(crate) calls: Arc<AtomicUsize>,
}

impl Hook {
    pub(crate) fn arm(&self) -> (oneshot::Receiver<()>, mpsc::Sender<()>) {
        let (pause, arrival, resume) = gate();
        *self.pause.lock().unwrap() = Some(pause);
        (arrival, resume)
    }

    pub(crate) fn wait(&self) {
        self.calls.fetch_add(1, SeqCst);
        let gate = self.pause.lock().unwrap().take();
        if let Some(gate) = gate {
            gate.wait();
        }
    }
}

#[derive(Clone, Default)]
pub(crate) struct Hooks {
    pub(crate) limits: Hook,
    pub(crate) prepare: Hook,
    pub(crate) execute: Hook,
    pub(crate) release: Hook,
    pub(crate) fail_release: Arc<AtomicBool>,
    pub(crate) blocked_plan: Arc<Mutex<Option<PlanId>>>,
    pub(crate) saw_cancel: Arc<AtomicBool>,
}

pub(crate) struct Store {
    pub(crate) bounds: sparsekv::Limits,
    clock: Arc<AtomicU64>,
    records: HashMap<Vec<u8>, Record>,
    instance: u64,
    next: u64,
    plans: HashSet<PlanId>,
    pub(crate) releases: Arc<AtomicUsize>,
    pub(crate) hooks: Hooks,
}

impl Store {
    pub(crate) fn new(instance: u64, clock: Arc<AtomicU64>) -> Self {
        Self {
            bounds: trace::LIMITS,
            clock,
            records: HashMap::new(),
            instance,
            next: 0,
            plans: HashSet::new(),
            releases: Arc::default(),
            hooks: Hooks::default(),
        }
    }
    fn now(&mut self) -> u64 {
        let now = self.clock.load(SeqCst);
        self.records
            .retain(|_, record| record.expires_at.is_none_or(|end| now < end.as_millis()));
        now
    }
}

impl Kv for Store {
    fn limits(&self) -> sparsekv::Limits {
        self.hooks.limits.wait();
        self.bounds
    }

    fn get(&mut self, query: Get<'_>) -> Result<Lookup, Error> {
        self.limits().validate_key(query.key)?;
        self.now();
        Ok(self
            .records
            .get(query.key)
            .cloned()
            .map_or(Lookup::Missing, Lookup::Found))
    }

    fn put(&mut self, query: Put<'_>) -> Result<PutOutcome, Error> {
        self.limits().validate_put(query)?;
        let expires_at = query.expiry.resolve(self.now())?;
        if !query
            .condition
            .allows(self.records.get(query.key).map(|record| record.revision))
        {
            return Ok(PutOutcome::Conflict);
        }
        let others = self
            .records
            .iter()
            .filter(|(key, _)| key.as_slice() != query.key);
        let bytes = others
            .clone()
            .map(|(key, record)| key.len() + record.value.len())
            .sum();
        self.limits().check_capacity(others.count(), bytes, query)?;
        self.next += 1;
        let revision = Revision::new(self.instance, self.next).unwrap();
        self.records.insert(
            query.key.to_vec(),
            Record {
                value: query.value.to_vec(),
                revision,
                expires_at,
            },
        );
        Ok(PutOutcome::Stored(revision))
    }

    fn delete(&mut self, query: Delete<'_>) -> Result<DeleteOutcome, Error> {
        self.limits().validate_key(query.key)?;
        self.now();
        if !query
            .condition
            .allows(self.records.get(query.key).map(|record| record.revision))
        {
            return Ok(DeleteOutcome::Conflict);
        }
        Ok(if self.records.remove(query.key).is_some() {
            DeleteOutcome::Deleted
        } else {
            DeleteOutcome::Missing
        })
    }
}

pub(crate) struct Plan(PlanId, Projection, ReadMetrics);

impl ReadPlan for Plan {
    fn id(&self) -> PlanId {
        self.0
    }
    fn projection(&self) -> &Projection {
        &self.1
    }
    fn metrics(&self) -> ReadMetrics {
        self.2
    }
}

impl PreparedRead for Store {
    type Plan = Plan;

    fn prepare(&mut self, script: &str, options: ReadOptions<'_>) -> Result<Plan, ReadError> {
        options.check_script(script)?;
        self.hooks.prepare.wait();
        if script != SELECT {
            return Err(ReadError::UnsupportedStatement);
        }
        let metrics = options.prepared(script, 512, 1024)?;
        self.next += 1;
        let id = PlanId::new(self.instance, self.next).unwrap();
        let projection = Catalog::records().projection(&["payload"])?;
        self.plans.insert(id);
        Ok(Plan(id, projection, metrics))
    }

    fn execute(
        &mut self,
        plan: &Plan,
        bindings: &[Value],
        options: ReadOptions<'_>,
    ) -> Result<ReadResult, ReadError> {
        plan.id()
            .check(self.instance, self.plans.get(&plan.id()).copied())?;
        self.hooks.execute.wait();
        self.hooks
            .saw_cancel
            .store(options.cancelled.load(SeqCst), SeqCst);
        options.check()?;
        let key = options.bind_key(bindings)?;
        let mut batch = ReadBatch::new(plan, &Catalog::records(), options)?.visit(1)?;
        self.now();
        if let Some(record) = self.records.get(key) {
            let bytes = record.value.len();
            batch = batch
                .check_row(bytes, bytes)?
                .push(vec![Value::Binary(record.value.clone())])?;
        }
        batch.finish()
    }

    fn release(&mut self, plan: &Plan) -> Result<(), ReadError> {
        self.hooks.release.wait();
        if self.hooks.fail_release.swap(false, SeqCst)
            || self.hooks.blocked_plan.lock().unwrap().as_ref() == Some(&plan.id())
        {
            return Err(ReadError::Backend);
        }
        if !self.plans.remove(&plan.id()) {
            return Err(ReadError::ReleasedPlan);
        }
        self.releases.fetch_add(1, SeqCst);
        Ok(())
    }
}

pub(crate) struct Gate {
    entered: oneshot::Sender<()>,
    resume: mpsc::Receiver<()>,
}

impl Gate {
    pub(crate) fn wait(self) {
        self.entered.send(()).unwrap();
        self.resume.recv_timeout(WAIT).unwrap();
    }
}

pub(crate) fn gate() -> (Gate, oneshot::Receiver<()>, mpsc::Sender<()>) {
    let (entered, arrival) = oneshot::channel();
    let (release, resume) = mpsc::channel();
    (Gate { entered, resume }, arrival, release)
}

#[derive(Default)]
pub(crate) struct Authority {
    pub(crate) calls: Arc<AtomicUsize>,
    pub(crate) pause: Option<Gate>,
}

impl Source for Authority {
    type Error = &'static str;
    fn put(&mut self, _: &[u8], value: &[u8]) -> Result<Canonical, SourceError<Self::Error>> {
        self.calls.fetch_add(1, SeqCst);
        if let Some(gate) = self.pause.take() {
            gate.wait();
        }
        match value {
            b"lost" => Err(SourceError::Unknown("private detail")),
            b"no" => Err(SourceError::Rejected("private detail")),
            b"big" => Ok(Canonical::new(b"exceeds store".to_vec())),
            _ => Ok(Canonical::new(value.to_ascii_uppercase())),
        }
    }
    fn delete(&mut self, _: &[u8]) -> Result<(), SourceError<Self::Error>> {
        self.calls.fetch_add(1, SeqCst);
        Ok(())
    }
}

pub(crate) fn caller(tenant: u128, principal: u128) -> Caller {
    Caller {
        tenant: NonZeroU128::new(tenant).unwrap(),
        principal: NonZeroU128::new(principal).unwrap(),
    }
}

pub(crate) fn options() -> LocalOptions {
    LocalOptions {
        tenant: caller(1, 1).tenant,
        instance: NonZeroU64::new(71).unwrap(),
        slots: 4,
        lease: Duration::from_secs(30),
    }
}

pub(crate) fn local(
    store: Store,
    source: Authority,
    config: LocalOptions,
) -> Local<Store, Store, Authority> {
    let cache = Store::new(8, store.clock.clone());
    Local::new(config, store, cache, source).unwrap()
}

pub(crate) fn credentials() -> Vec<Credential> {
    [(1, 1, b'a'), (1, 2, b'b'), (2, 1, b'c')]
        .into_iter()
        .map(|(tenant, user, token)| Credential::new(caller(tenant, user), &[token; 32]).unwrap())
        .collect()
}

fn precondition(out: &mut Encoder<Vec<u8>>, condition: Condition) {
    match condition {
        Condition::Any => out.array(1).unwrap().u8(0).unwrap(),
        Condition::Absent => out.array(1).unwrap().u8(1).unwrap(),
        Condition::Matches(rev) => out
            .array(2)
            .unwrap()
            .u8(2)
            .unwrap()
            .bytes(&rev.to_u128().to_be_bytes())
            .unwrap(),
    };
}

fn revision(decoder: &mut Decoder<'_>) -> Revision {
    let token = decoder.bytes().unwrap().try_into().unwrap();
    Revision::from_u128(u128::from_be_bytes(token)).unwrap()
}

pub(crate) fn lookup(payload: &[u8]) -> Lookup {
    if payload == [NULL] {
        return Lookup::Missing;
    }
    let mut decoder = Decoder::new(payload);
    assert_eq!(decoder.array().unwrap(), Some(3));
    let value = decoder.bytes().unwrap().to_vec();
    let revision = revision(&mut decoder);
    let expires_at = if decoder.datatype().unwrap() == Type::Null {
        decoder.null().unwrap();
        None
    } else {
        Some(Deadline::from_millis(decoder.u64().unwrap()))
    };
    assert_eq!(decoder.position(), payload.len());
    Lookup::Found(Record {
        value,
        revision,
        expires_at,
    })
}

pub(crate) fn serialize_put(query: Put<'_>) -> Vec<u8> {
    let mut out = Encoder::new(Vec::new());
    out.array(5)
        .unwrap()
        .u8(2)
        .unwrap()
        .bytes(query.key)
        .unwrap()
        .bytes(query.value)
        .unwrap();
    precondition(&mut out, query.condition);
    match query.expiry {
        Expiry::Never => out.array(1).unwrap().u8(0).unwrap(),
        Expiry::TtlMillis(ttl) => out.array(2).unwrap().u8(1).unwrap().u64(ttl).unwrap(),
        Expiry::At(end) => out
            .array(2)
            .unwrap()
            .u8(2)
            .unwrap()
            .u64(end.as_millis())
            .unwrap(),
    };
    out.into_writer()
}

/// Adapt either wire client's (status code, payload) call to the shared key trace.
pub(crate) struct Keys<F>(pub(crate) F);

impl<F: FnMut(&[u8]) -> (u8, Vec<u8>)> Keys<F> {
    fn expect(&mut self, op: &[u8], expected: u8) -> Vec<u8> {
        let (code, payload) = (self.0)(op);
        assert_eq!(code, expected);
        payload
    }
}

impl<F: FnMut(&[u8]) -> (u8, Vec<u8>)> Kv for Keys<F> {
    fn limits(&self) -> sparsekv::Limits {
        trace::LIMITS
    }
    fn get(&mut self, query: Get<'_>) -> Result<Lookup, Error> {
        let mut out = Encoder::new(Vec::new());
        out.array(2)
            .unwrap()
            .u8(1)
            .unwrap()
            .bytes(query.key)
            .unwrap();
        Ok(lookup(&self.expect(&out.into_writer(), 0)))
    }

    fn put(&mut self, query: Put<'_>) -> Result<PutOutcome, Error> {
        let (code, payload) = (self.0)(&serialize_put(query));
        match code {
            0 if payload == [NULL] => Ok(PutOutcome::Conflict),
            0 => Ok(PutOutcome::Stored(revision(&mut Decoder::new(&payload)))),
            13 => Err(Error::ValueTooLarge {
                actual: query.value.len(),
                limit: self.limits().max_value_bytes,
            }),
            15 => Err(Error::DeadlineOverflow),
            16 => Err(Error::DeadlineElapsed),
            17 => Err(Error::Capacity {
                resource: Resource::Entries,
                limit: self.limits().max_entries,
            }),
            18 => Err(Error::Capacity {
                resource: Resource::LiveBytes,
                limit: self.limits().max_live_bytes,
            }),
            code => panic!("unexpected put code {code}"),
        }
    }

    fn delete(&mut self, query: Delete<'_>) -> Result<DeleteOutcome, Error> {
        let mut out = Encoder::new(Vec::new());
        out.array(3)
            .unwrap()
            .u8(3)
            .unwrap()
            .bytes(query.key)
            .unwrap();
        precondition(&mut out, query.condition);
        Ok(match self.expect(&out.into_writer(), 0).as_slice() {
            [0] => DeleteOutcome::Missing,
            [1] => DeleteOutcome::Deleted,
            [2] => DeleteOutcome::Conflict,
            _ => panic!("invalid delete outcome"),
        })
    }
}

pub(crate) fn point(code: u8, key: u8) -> Vec<u8> {
    vec![0x82, code, 0x41, key]
}

pub(crate) fn ticket(code: u8, key: u8, handle: &[u8]) -> Vec<u8> {
    [&[0x83, code, 0x41, key][..], handle].concat()
}

pub(crate) fn publish(code: u8, handle: &[u8], value: u8) -> Vec<u8> {
    [
        &[0x84, code, 0x41, b'k'][..],
        handle,
        &[0x83, 2, 0x41, value, 0x81, 0],
    ]
    .concat()
}

pub(crate) fn through(value: &[u8]) -> Vec<u8> {
    let mut out = Encoder::new(Vec::new());
    out.array(3)
        .unwrap()
        .u8(20)
        .unwrap()
        .bytes(b"k")
        .unwrap()
        .bytes(value)
        .unwrap();
    out.into_writer()
}

pub(crate) fn prepare() -> Vec<u8> {
    let mut out = Encoder::new(Vec::new());
    out.array(2).unwrap().u8(4).unwrap().str(SELECT).unwrap();
    out.into_writer()
}

pub(crate) fn bind(handle: &[u8], tag: u8, key: u8) -> Vec<u8> {
    [&[0x83, 5][..], handle, &[0x81, 0x82, tag, 0x41, key]].concat()
}
