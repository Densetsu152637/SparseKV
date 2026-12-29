//! Shared expectations for any fresh store. Times and outcomes are fixed.
//! Revision names bind to successful writes because engines choose their own
//! lifetime identifiers. Every later comparison uses the original binding.

use sparsekv::{
    Condition, Deadline, Delete, DeleteOutcome, Error, Expiry, Get, Kv, Limits, Lookup, Put,
    PutOutcome, Record, Resource, Revision,
};

/// Small quotas let the trace cross both bounds with a handful of bytes.
pub const LIMITS: Limits = Limits {
    max_key_bytes: 3,
    max_value_bytes: 4,
    max_entries: 2,
    max_live_bytes: 8,
};

const KEY: &[u8] = b"\0\xff\x80";
const PREFIX: &[u8] = b"\0";
const VALUE: &[u8] = b"\xff\0\x01\x02";

/// Replay against an empty store configured with [`LIMITS`]. The callback
/// sets the store's absolute logical time in milliseconds before each phase.
pub fn replay(store: &mut dyn Kv, mut set_time: impl FnMut(u64)) {
    assert_eq!(store.limits(), LIMITS);
    set_time(100);
    let first = insert_empty(store);

    set_time(101);
    let second = replace_empty(store, first);

    set_time(104);
    reject_stale_and_oversized(store, first, second);
    let prefix = fill_to_capacity(store, second);
    assert_ne!(prefix, first);

    set_time(105);
    let third = replace_expired(store, second);
    assert_ne!(third, first);
    assert_ne!(third, prefix);
    let fourth = delete_and_reinsert(store, third, [first, second, prefix]);

    set_time(u64::MAX - 1);
    check_clock_boundary(store, [first, second, third, fourth, prefix]);

    set_time(u64::MAX);
    assert_eq!(store.get(Get::new(KEY)), Ok(Lookup::Missing));
}

fn stored(store: &mut dyn Kv, request: Put<'_>) -> Revision {
    match store.put(request) {
        Ok(PutOutcome::Stored(token)) => token,
        other => panic!("expected a committed write, received {other:?}"),
    }
}

fn assert_record(store: &mut dyn Kv, value: &[u8], revision: Revision, end: Option<u64>) {
    let expected = Record {
        value: value.to_vec(),
        revision,
        expires_at: end.map(Deadline::from_millis),
    };
    assert_eq!(store.get(Get::new(KEY)), Ok(Lookup::Found(expected)));
}

fn insert_empty(store: &mut dyn Kv) -> Revision {
    assert_eq!(store.get(Get::new(KEY)), Ok(Lookup::Missing));
    let insert = Put::new(KEY, b"")
        .with_condition(Condition::Absent)
        .with_expiry(Expiry::At(Deadline::from_millis(102)));
    let first = stored(store, insert);
    assert_record(store, b"", first, Some(102));
    assert_eq!(store.put(insert), Ok(PutOutcome::Conflict));
    first
}

fn replace_empty(store: &mut dyn Kv, first: Revision) -> Revision {
    let replacement = Put::new(KEY, VALUE)
        .with_condition(Condition::Matches(first))
        .with_expiry(Expiry::TtlMillis(4));
    let second = stored(store, replacement);
    assert_ne!(second, first);
    assert_record(store, VALUE, second, Some(105));
    second
}

fn reject_stale_and_oversized(store: &mut dyn Kv, first: Revision, second: Revision) {
    // The original deadline at 102 must no longer apply.
    assert_record(store, VALUE, second, Some(105));
    let stale = Condition::Matches(first);
    assert_eq!(
        store.put(Put::new(KEY, b"bad").with_condition(stale)),
        Ok(PutOutcome::Conflict)
    );
    assert_eq!(
        store.delete(Delete::new(KEY).with_condition(stale)),
        Ok(DeleteOutcome::Conflict)
    );
    for condition in [Condition::Matches(second), stale] {
        let oversized = Put::new(KEY, b"12345").with_condition(condition);
        assert_eq!(
            store.put(oversized),
            Err(Error::ValueTooLarge {
                actual: 5,
                limit: 4
            })
        );
        assert_record(store, VALUE, second, Some(105));
    }
}

fn fill_to_capacity(store: &mut dyn Kv, second: Revision) -> Revision {
    assert_eq!(store.get(Get::new(PREFIX)), Ok(Lookup::Missing));
    let prefix = stored(store, Put::new(PREFIX, b""));
    assert_ne!(prefix, second);
    let too_many_bytes = Put::new(PREFIX, b"x");
    assert_eq!(
        store.put(too_many_bytes.with_condition(Condition::Matches(second))),
        Ok(PutOutcome::Conflict)
    );
    assert_eq!(
        store.put(too_many_bytes),
        Err(Error::Capacity {
            resource: Resource::LiveBytes,
            limit: 8
        })
    );
    assert_eq!(
        store.put(Put::new(b"c", b"x")),
        Err(Error::Capacity {
            resource: Resource::Entries,
            limit: 2
        })
    );
    assert_eq!(store.get(Get::new(b"c")), Ok(Lookup::Missing));
    assert_eq!(
        store.get(Get::new(PREFIX)),
        Ok(Lookup::Found(Record {
            value: vec![],
            revision: prefix,
            expires_at: None
        }))
    );
    assert_record(store, VALUE, second, Some(105));
    prefix
}

fn replace_expired(store: &mut dyn Kv, expired: Revision) -> Revision {
    assert_eq!(store.get(Get::new(KEY)), Ok(Lookup::Missing));
    let stale = Condition::Matches(expired);
    assert_eq!(
        store.delete(Delete::new(KEY).with_condition(stale)),
        Ok(DeleteOutcome::Conflict)
    );
    let insert = Put::new(KEY, VALUE).with_condition(Condition::Absent);
    let third = stored(store, insert);
    assert_ne!(third, expired);
    assert_eq!(
        store.put(Put::new(KEY, b"bad").with_condition(stale)),
        Ok(PutOutcome::Conflict)
    );
    assert_eq!(
        store.delete(Delete::new(KEY).with_condition(stale)),
        Ok(DeleteOutcome::Conflict)
    );
    assert_record(store, VALUE, third, None);
    third
}

fn delete_and_reinsert(store: &mut dyn Kv, current: Revision, previous: [Revision; 3]) -> Revision {
    let delete = Delete::new(KEY);
    let absent = delete.with_condition(Condition::Absent);
    let matching = delete.with_condition(Condition::Matches(current));
    assert_eq!(store.delete(absent), Ok(DeleteOutcome::Conflict));
    assert_eq!(store.delete(matching), Ok(DeleteOutcome::Deleted));
    assert_eq!(store.get(Get::new(KEY)), Ok(Lookup::Missing));
    assert_eq!(store.delete(matching), Ok(DeleteOutcome::Conflict));
    assert_eq!(store.delete(absent), Ok(DeleteOutcome::Missing));
    assert_eq!(store.delete(delete), Ok(DeleteOutcome::Missing));

    let replacement = stored(store, Put::new(KEY, VALUE));
    assert_ne!(current, replacement);
    assert!(!previous.contains(&replacement), "reused a prior revision");
    assert_eq!(store.delete(matching), Ok(DeleteOutcome::Conflict));
    assert_eq!(
        store.put(Put::new(KEY, b"bad").with_condition(matching.condition)),
        Ok(PutOutcome::Conflict)
    );
    assert_record(store, VALUE, replacement, None);
    assert_eq!(store.delete(delete), Ok(DeleteOutcome::Deleted));
    assert_eq!(store.get(Get::new(KEY)), Ok(Lookup::Missing));
    replacement
}

fn check_clock_boundary(store: &mut dyn Kv, previous: [Revision; 5]) {
    let write = Put::new(KEY, b"x");
    let last = stored(store, write.with_expiry(Expiry::TtlMillis(1)));
    assert!(!previous.contains(&last));
    let impossible = write.with_condition(Condition::Absent);
    assert_eq!(
        store.put(impossible.with_expiry(Expiry::TtlMillis(2))),
        Err(Error::DeadlineOverflow)
    );
    for deadline in [u64::MAX - 2, u64::MAX - 1] {
        let expiry = Expiry::At(Deadline::from_millis(deadline));
        assert_eq!(
            store.put(impossible.with_expiry(expiry)),
            Err(Error::DeadlineElapsed)
        );
    }
    assert_record(store, b"x", last, Some(u64::MAX));
}
