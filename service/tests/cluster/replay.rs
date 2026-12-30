use super::{
    KEY, SELECT, VALUE, WAIT,
    client::Client,
    common::{NULL, lookup},
    model::{Loss, WINDOW, tenant},
    put, revision_bytes,
    wire::{Envelope, Host, execute, operation, point, prepare},
};
use sparsekv::{
    Condition, Deadline, Expiry, Get, Lookup, Put, PutOutcome, Revision,
    cluster::{Attempt, Fault, Mode, Mutation, Read, Receipt},
};
use std::sync::atomic::Ordering::SeqCst;
use tokio::time::timeout;

#[tokio::test]
async fn stale_owner_between_resolution_and_access_cannot_read_or_apply() {
    let host = Host::start().await;
    let mut client = Client::open(&host.server).await;
    let mutation = host.farm.reserve(tenant(1), put(Mode::WriteThrough));
    for request in [
        Envelope::write(1, mutation),
        Envelope::read(2, &point(1, KEY)),
    ] {
        let (entered, resume) = host.farm.resolved.arm();
        request.send(&mut client).await;
        timeout(WAIT, entered).await.unwrap().unwrap();
        host.farm.move_shard(0);
        resume.send(()).unwrap();
        client.abort(request.id, 10).await;
        let shard = host.farm.shard(0);
        assert_eq!((shard.dispatches, shard.reads), (0, 0));
    }
    host.farm.agreed.store(false, SeqCst);
    Envelope::read(3, &point(10, KEY))
        .http(&host, 'a', 10)
        .await;
    // Once handed to an unavailable write endpoint we conservatively report unknown.
    Envelope::write(4, mutation).http(&host, 'a', 7).await;
    assert_eq!(host.farm.shard(0).dispatches, 0);
    host.farm.agreed.store(true, SeqCst);
    let applied = Envelope::write(5, mutation).http(&host, 'a', 0).await;
    assert_eq!(applied, revision_bytes(Revision::new(1, 1).unwrap()));
    assert_eq!(host.farm.shard(0).dispatches, 1);
    host.close().await;
}

async fn check_fence(host: &Host, client: &mut Client, request: Attempt<'_>) {
    let plan = client.expect(&prepare(SELECT), 0).await;
    for op in [point(1, KEY), point(10, KEY), execute(&plan, &[KEY])] {
        client.expect(&op, 20).await;
        Envelope::read(4, &op).http(host, 'a', 20).await;
    }
    assert_eq!(
        host.farm.read(tenant(1), Read::Raw(Get::new(KEY)), None),
        Err(Fault::Ambiguous)
    );
    assert_eq!(host.farm.shard(0).reads, 0);
    assert_eq!(host.farm.recover(tenant(1), request), Err(Fault::Ambiguous));
    Envelope::write(19, request).ws(client, 7).await;
    assert_eq!(host.farm.participant.calls.load(SeqCst), 1);
}

async fn settle_after_handoff(host: &Host, client: &mut Client, request: Attempt<'_>, loss: Loss) {
    let alice = tenant(1);
    host.farm.shard(0).loss = Loss::None;
    let settled = host.farm.recover(alice, request);
    let retry = Envelope::write(41, request);
    if loss == Loss::Before {
        assert_eq!(settled, Err(Fault::NotCommitted));
        retry.ws(client, 22).await;
        retry.http(host, 'a', 22).await;
        assert_eq!(host.farm.shard(0).dispatches, 0);
        assert_eq!(client.expect(&point(1, KEY), 0).await, [NULL]);
    } else {
        let revision = Revision::new(1, 1).unwrap();
        let deadline = Some(Deadline::from_millis(150));
        assert_eq!(
            settled,
            Ok(Receipt::Put(PutOutcome::Stored(revision), deadline))
        );
        assert_eq!(retry.ws(client, 0).await, revision_bytes(revision));
        let Lookup::Found(row) = lookup(&client.expect(&point(1, KEY), 0).await) else {
            panic!("committed row missing");
        };
        assert_eq!(
            (&row.value[..], row.revision, row.expires_at),
            (VALUE, revision, deadline)
        );
        let cache = lookup(&client.expect(&point(10, KEY), 0).await);
        if request.mutation.mode() == Mode::WriteThrough {
            assert_eq!(cache, Lookup::Found(row));
        } else {
            assert_eq!(cache, Lookup::Missing);
        }
        host.farm.at(150);
        assert_eq!(retry.http(host, 'a', 0).await, revision_bytes(revision));
        assert_eq!(client.expect(&point(1, KEY), 0).await, [NULL]);
        assert_eq!(client.expect(&point(10, KEY), 0).await, [NULL]);
        assert_eq!(host.farm.shard(0).dispatches, 1);
    }
    assert_eq!(host.farm.participant.calls.load(SeqCst), 1);
    assert_eq!(host.farm.recover(alice, request), Err(Fault::StaleCallback));
}

#[tokio::test]
async fn acknowledgement_loss_on_either_side_of_commit_requires_evidence_at_the_new_owner() {
    for mode in [Mode::Raw, Mode::WriteAside, Mode::WriteThrough] {
        for loss in [Loss::Before, Loss::After] {
            let host = Host::start().await;
            let mut client = Client::open(&host.server).await;
            let request = host.farm.reserve(tenant(1), put(mode));
            let later = host.farm.reserve(tenant(1), put(mode));
            host.farm.shard(0).loss = loss;
            Envelope::write(40, request).http(&host, 'a', 7).await;
            host.farm.at(119);
            host.farm.move_shard(0);
            Envelope::write(1, later).ws(&mut client, 7).await;
            check_fence(&host, &mut client, request).await;
            settle_after_handoff(&host, &mut client, request, loss).await;
            host.close().await;
        }
    }
}

#[tokio::test]
async fn changed_attempts_and_expired_receipts_never_reach_a_participant() {
    let host = Host::start().await;
    let mut client = Client::open(&host.server).await;
    let alice = tenant(1);
    let original = host.farm.reserve(alice, put(Mode::WriteAside));
    let unused = host.farm.reserve(alice, put(Mode::WriteAside));
    let op = operation(original.mutation);
    Envelope::read(1, &op).http(&host, 'a', 21).await;
    client.tagged(&op, 255, 21).await;
    assert_eq!(host.farm.participant.calls.load(SeqCst), 0);
    let saved = Envelope::write(17, original).http(&host, 'a', 0).await;
    let put_value = Put::new(KEY, VALUE);
    let changed = [
        put(Mode::Raw),
        put(Mode::WriteThrough),
        Mutation::Put(
            Mode::WriteAside,
            put_value.with_expiry(Expiry::TtlMillis(51)),
        ),
        Mutation::Put(
            Mode::WriteAside,
            Put::new(KEY, b"changed").with_expiry(Expiry::TtlMillis(50)),
        ),
        Mutation::Put(
            Mode::WriteAside,
            put_value
                .with_condition(Condition::Absent)
                .with_expiry(Expiry::TtlMillis(50)),
        ),
        Mutation::Put(
            Mode::WriteAside,
            Put::new(b"k", VALUE).with_expiry(Expiry::TtlMillis(50)),
        ),
    ];
    for (index, mutation) in changed.into_iter().enumerate() {
        let replay = Envelope::new(index as u64 + 2, Some(original.id), &operation(mutation));
        replay.http(&host, 'a', 21).await;
        replay.ws(&mut client, 21).await;
    }
    host.farm.move_shard(0);
    host.farm.at(100 + WINDOW - 1);
    assert_eq!(
        Envelope::write(50, original).ws(&mut client, 0).await,
        saved
    );
    host.farm.at(100 + WINDOW);
    for (id, request) in [(51, original), (52, unused)] {
        Envelope::write(id, request).http(&host, 'a', 21).await;
        Envelope::write(id, request).ws(&mut client, 21).await;
    }
    assert_eq!(host.farm.shard(0).dispatches, 1);
    assert_eq!(client.expect(&point(1, KEY), 0).await, [NULL]);
    host.close().await;
}
