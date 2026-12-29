//! Downstream consumer and reference adapter. Only the public library and
//! standard library are available to the implementation and its assertions.

#[path = "common/trace.rs"]
mod trace;

use std::cell::Cell;
use std::collections::BTreeMap;

use sparsekv::{
    Condition, Deadline, Delete, DeleteOutcome, Error, Expiry, Get, Kv, Limits, Lookup, Put,
    PutOutcome, Record, Resource, Revision,
};

struct Oracle<'clock> {
    clock: &'clock Cell<u64>,
    records: BTreeMap<Vec<u8>, Record>,
    lifetime: u64,
    sequence: u64,
    available: bool,
}

impl<'clock> Oracle<'clock> {
    fn new(clock: &'clock Cell<u64>, lifetime: u64) -> Self {
        Self {
            clock,
            records: BTreeMap::new(),
            lifetime,
            sequence: 0,
            available: true,
        }
    }

    fn time(&self) -> Result<u64, Error> {
        self.available
            .then(|| self.clock.get())
            .ok_or(Error::Unavailable)
    }

    fn live(&self, key: &[u8], now_ms: u64) -> Option<&Record> {
        self.records
            .get(key)
            .filter(|record| visible(record, now_ms))
    }

    fn check_space(&self, request: Put<'_>, now_ms: u64) -> Result<(), Error> {
        // Recount the other live rows from scratch. This oracle deliberately
        // retains expired rows to exercise visibility before physical cleanup.
        let mut entries = 0;
        let mut bytes = 0;
        for (key, record) in &self.records {
            if key.as_slice() != request.key && visible(record, now_ms) {
                entries += 1;
                bytes += key.len() + record.value.len();
            }
        }
        self.limits().check_capacity(entries, bytes, request)
    }
}

fn visible(record: &Record, now_ms: u64) -> bool {
    record.expires_at.is_none_or(|end| !end.has_elapsed(now_ms))
}

impl Kv for Oracle<'_> {
    fn limits(&self) -> Limits {
        trace::LIMITS
    }

    fn get(&mut self, request: Get<'_>) -> Result<Lookup, Error> {
        self.limits().validate_key(request.key)?;
        let now = self.time()?;
        Ok(self
            .live(request.key, now)
            .cloned()
            .map_or(Lookup::Missing, Lookup::Found))
    }

    fn put(&mut self, request: Put<'_>) -> Result<PutOutcome, Error> {
        self.limits().validate_put(request)?;
        let now = self.time()?;
        let expires_at = request.expiry.resolve(now)?;
        let current = self.live(request.key, now).map(|record| record.revision);
        if !request.condition.allows(current) {
            return Ok(PutOutcome::Conflict);
        }
        self.check_space(request, now)?;
        let sequence = self
            .sequence
            .checked_add(1)
            .ok_or(Error::RevisionExhausted)?;
        let revision = Revision::new(self.lifetime, sequence).ok_or(Error::RevisionExhausted)?;
        let record = Record {
            value: request.value.to_vec(),
            revision,
            expires_at,
        };
        self.records.insert(request.key.to_vec(), record);
        self.sequence = sequence;
        Ok(PutOutcome::Stored(revision))
    }

    fn delete(&mut self, request: Delete<'_>) -> Result<DeleteOutcome, Error> {
        self.limits().validate_key(request.key)?;
        let now = self.time()?;
        let current = self.live(request.key, now).map(|record| record.revision);
        if !request.condition.allows(current) {
            return Ok(DeleteOutcome::Conflict);
        }
        if current.is_none() {
            return Ok(DeleteOutcome::Missing);
        }
        self.records.remove(request.key);
        Ok(DeleteOutcome::Deleted)
    }
}

fn found(value: &[u8], revision: Revision, end: Option<u64>) -> Lookup {
    Lookup::Found(Record {
        value: value.to_vec(),
        revision,
        expires_at: end.map(Deadline::from_millis),
    })
}

#[test]
fn relative_ttl_resolves_once_to_an_absolute_deadline() {
    let end = Deadline::from_millis(42);
    assert_eq!(Expiry::TtlMillis(0).resolve(10), Err(Error::ZeroTtl));
    assert_eq!(Expiry::TtlMillis(32).resolve(10), Ok(Some(end)));
    assert_eq!(Expiry::At(end).resolve(41), Ok(Some(end)));
    assert_eq!(end.as_millis(), 42);
    assert!(!end.has_elapsed(41));
    assert!(end.has_elapsed(42));
    assert!(end.has_elapsed(43));
}

#[test]
fn replay_frozen_trace() {
    let time = Cell::new(0);
    let mut store = Oracle::new(&time, 1);
    trace::replay(&mut store, |now| {
        assert!(now >= time.get());
        time.set(now);
    });
}

#[test]
fn requests_borrow_buffers_and_reads_own_their_snapshots() {
    let time = Cell::new(7);
    let mut store = Oracle::new(&time, 3);
    let mut key = [255, 0];
    let mut value = [128, 1];
    let write = Put {
        key: &key,
        value: &value,
        condition: Condition::Absent,
        expiry: Expiry::TtlMillis(1),
    };
    let original = Revision::new(3, 1).unwrap();
    assert_eq!(store.put(write), Ok(PutOutcome::Stored(original)));
    key.fill(0);
    value.fill(0);
    assert_eq!(store.get(Get { key: &key }), Ok(Lookup::Missing));
    let read = store.get(Get::new(&[255, 0]));
    assert_eq!(
        store.delete(Delete {
            key: &[255, 0],
            condition: Condition::Matches(original)
        }),
        Ok(DeleteOutcome::Deleted)
    );
    drop(store);
    assert_eq!(read, Ok(found(&[128, 1], original, Some(8))));
}

#[test]
fn revision_encoding_preserves_both_nonzero_halves() {
    for (lifetime, sequence) in [(0, 0), (0, 1), (1, 0)] {
        assert_eq!(Revision::new(lifetime, sequence), None);
        let bits = (u128::from(lifetime) << 64) | u128::from(sequence);
        assert_eq!(Revision::from_u128(bits), None);
    }
    for (lifetime, sequence, encoded) in [
        (1, 2, 0x0000_0000_0000_0001_0000_0000_0000_0002),
        (u64::MAX, u64::MAX, u128::MAX),
    ] {
        let revision = Revision::new(lifetime, sequence).unwrap();
        assert_eq!(revision.to_u128(), encoded);
        assert_eq!(Revision::from_u128(encoded), Some(revision));
    }
}

#[test]
fn a_token_from_an_earlier_lifetime_cannot_change_a_replacement() {
    let time = Cell::new(10);
    let write = Put::new(b"k", b"v");
    let stale = {
        let mut old = Oracle::new(&time, 1);
        let Ok(PutOutcome::Stored(token)) = old.put(write) else {
            panic!("initial write failed");
        };
        Condition::Matches(token)
    };
    let mut new = Oracle::new(&time, 2);
    let fresh = Revision::new(2, 1).unwrap();
    assert_eq!(new.put(write), Ok(PutOutcome::Stored(fresh)));
    assert_eq!(
        new.put(write.with_condition(stale)),
        Ok(PutOutcome::Conflict)
    );
    assert_eq!(
        new.delete(Delete::new(b"k").with_condition(stale)),
        Ok(DeleteOutcome::Conflict)
    );
    assert_eq!(new.get(Get::new(b"k")), Ok(found(b"v", fresh, None)));
}

#[test]
fn validation_precedes_unavailability_and_unavailability_precedes_time() {
    let time = Cell::new(10);
    let mut store = Oracle::new(&time, 1);
    let write = Put::new(b"k", b"v");
    let initial = Revision::new(1, 1).unwrap();
    assert_eq!(store.put(write), Ok(PutOutcome::Stored(initial)));
    store.available = false;

    let oversized = Error::KeyTooLarge {
        actual: 4,
        limit: 3,
    };
    assert_eq!(store.get(Get::new(b"")), Err(Error::EmptyKey));
    assert_eq!(store.delete(Delete::new(b"long")), Err(oversized));
    let invalid: [(&[u8], &[u8], Error); 4] = [
        (b"", b"12345", Error::EmptyKey),
        (b"long", b"12345", oversized),
        (
            b"k",
            b"12345",
            Error::ValueTooLarge {
                actual: 5,
                limit: 4,
            },
        ),
        (b"k", b"v", Error::ZeroTtl),
    ];
    for (key, value, expected) in invalid {
        let request = Put::new(key, value).with_expiry(Expiry::TtlMillis(0));
        assert_eq!(store.put(request), Err(expected));
    }
    let elapsed = Expiry::At(Deadline::from_millis(10));
    assert_eq!(
        store.put(write.with_expiry(elapsed)),
        Err(Error::Unavailable)
    );
    assert_eq!(store.get(Get::new(b"k")), Err(Error::Unavailable));
    assert_eq!(store.delete(Delete::new(b"k")), Err(Error::Unavailable));
    store.available = true;
    assert_eq!(store.get(Get::new(b"k")), Ok(found(b"v", initial, None)));
}

#[test]
fn quota_counts_only_live_records_and_replaces_in_place() {
    let time = Cell::new(0);
    let mut store = Oracle::new(&time, 1);
    let data = Put::new(b"key", b"data");
    let expiring = data.with_expiry(Expiry::TtlMillis(1));
    let first = Revision::new(1, 1).unwrap();
    assert_eq!(store.put(expiring), Ok(PutOutcome::Stored(first)));
    assert!(matches!(
        store.put(Put::new(b"p", b"")),
        Ok(PutOutcome::Stored(_))
    ));
    let next = Revision::new(1, 3).unwrap();
    assert_eq!(
        store.put(data.with_condition(Condition::Matches(first))),
        Ok(PutOutcome::Stored(next))
    );
    time.set(1);
    assert_eq!(store.get(Get::new(b"key")), Ok(found(b"data", next, None)));
    assert!(matches!(store.put(expiring), Ok(PutOutcome::Stored(_))));
    time.set(2);
    let different = Put::new(b"new", b"data").with_condition(Condition::Absent);
    assert!(matches!(store.put(different), Ok(PutOutcome::Stored(_))));
    assert_eq!(store.get(Get::new(b"key")), Ok(Lookup::Missing));
}

#[test]
fn quota_arithmetic_rejects_overflow_and_respects_zero_limits() {
    let limits = Limits {
        max_entries: usize::MAX,
        max_live_bytes: usize::MAX,
        ..trace::LIMITS
    };
    let write = Put::new(b"k", b"v");
    let bytes = Error::Capacity {
        resource: Resource::LiveBytes,
        limit: usize::MAX,
    };
    assert_eq!(limits.check_capacity(0, usize::MAX - 2, write), Ok(()));
    assert_eq!(limits.check_capacity(0, usize::MAX - 1, write), Err(bytes));
    assert_eq!(limits.check_capacity(0, usize::MAX, write), Err(bytes));
    assert_eq!(
        limits.check_capacity(usize::MAX, usize::MAX, write),
        Err(Error::Capacity {
            resource: Resource::Entries,
            limit: usize::MAX
        })
    );
    let zero = Limits {
        max_entries: 0,
        max_value_bytes: 0,
        ..limits
    };
    assert_eq!(zero.validate_put(Put::new(b"k", b"")), Ok(()));
    assert_eq!(
        zero.validate_put(write),
        Err(Error::ValueTooLarge {
            actual: 1,
            limit: 0
        })
    );
    assert_eq!(
        zero.check_capacity(0, 0, Put::new(b"k", b"")),
        Err(Error::Capacity {
            resource: Resource::Entries,
            limit: 0
        })
    );
}

#[test]
fn revision_exhaustion_preserves_the_last_commit() {
    let time = Cell::new(3);
    let mut store = Oracle::new(&time, 7);
    store.sequence = u64::MAX - 1;
    let write = Put::new(b"k", b"v");
    let last = Revision::new(7, u64::MAX).unwrap();
    assert_eq!(
        store.put(write.with_expiry(Expiry::TtlMillis(1))),
        Ok(PutOutcome::Stored(last))
    );
    assert_eq!(
        store.put(write.with_condition(Condition::Absent)),
        Ok(PutOutcome::Conflict)
    );
    assert_eq!(
        store.put(Put::new(b"key", b"data")),
        Err(Error::Capacity {
            resource: Resource::LiveBytes,
            limit: 8
        })
    );
    assert_eq!(store.put(write), Err(Error::RevisionExhausted));
    assert_eq!(store.get(Get::new(b"k")), Ok(found(b"v", last, Some(4))));
}

#[test]
fn diagnostics_omit_request_and_record_bytes() {
    let key = b"abc";
    let value = b"safe";
    let record = Record {
        value: value.to_vec(),
        revision: Revision::new(1, 1).unwrap(),
        expires_at: None,
    };
    let error: &dyn std::error::Error = &Error::ValueTooLarge {
        actual: 4,
        limit: 3,
    };
    for output in [
        format!("{:?}", Get::new(key)),
        format!("{:?}", Put::new(key, value)),
        format!("{:?}", Delete::new(key)),
        format!("{:?}", Lookup::Found(record)),
        format!("{error}"),
    ] {
        for payload in [
            format!("{key:?}"),
            format!("{value:?}"),
            "abc".into(),
            "safe".into(),
        ] {
            assert!(!output.contains(&payload));
        }
    }
}
