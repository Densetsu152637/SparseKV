use super::{
    KEY, SELECT, WAIT,
    client::{Client, connect},
    common::{NULL, caller},
    model::{Farm, Loss, WINDOW, tenant},
    put, revision_bytes,
    wire::{Envelope, Host, execute, point, prepare, release},
};
use sparsekv::{
    Deadline, Get, Lookup, Put, PutOutcome, Revision,
    cluster::{Mode, Mutation, Read, ReadReply, Receipt, Tenant},
};
use sparsekv_service::{
    Limits,
    protocol::{self, Fault, Reply},
};
use std::{
    sync::atomic::Ordering::SeqCst,
    time::{Duration, Instant},
};
use tokio::{task::yield_now, time::timeout};

fn key_for(farm: &Farm, tenant: Tenant, shard: u16) -> [u8; 2] {
    (0u16..1024)
        .map(u16::to_be_bytes)
        .find(|key| farm.index(tenant, key) == shard)
        .unwrap()
}

async fn wait_for_admission(host: &Host, count: usize) {
    timeout(WAIT, async {
        while host.cluster.admission().in_flight() != count {
            yield_now().await;
        }
    })
    .await
    .unwrap();
}

async fn check_rejections(host: &Host) {
    let dispatcher = host.cluster.dispatcher();
    let dispatched = dispatcher.metrics().dispatched.load(SeqCst);
    // A hot tenant cannot bypass its own budget on a different shard.
    let cold_key = key_for(&host.farm, tenant(1), 1);
    let request = Envelope::read(1, &point(1, &cold_key));
    assert!(matches!(
        request.embedded(host, caller(1, 1)).await,
        Err(Fault::Busy)
    ));
    // A rotating identity cannot bypass the hot shard's budget or occupy
    // worker/queue slots while it waits for the same transaction lock.
    for id in 2..=129 {
        let key = key_for(&host.farm, tenant(id), 0);
        let request = Envelope::read(2, &point(1, &key));
        assert!(matches!(
            request.embedded(host, caller(id, 1)).await,
            Err(Fault::Busy)
        ));
    }
    assert_eq!(dispatcher.metrics().dispatched.load(SeqCst), dispatched);
    assert_eq!(host.cluster.admission().tracked_tenants(), Ok(1));
    assert_eq!(host.cluster.admission().in_flight(), 1);
}

#[tokio::test]
async fn hot_source_keeps_its_permit_across_disconnect_while_a_cold_owner_commits() {
    let host = Host::with_limits(Limits {
        connections: 1,
        workers: 2,
        queue: 1,
        ..Limits::default()
    })
    .await;
    let hot = host.farm.reserve(tenant(1), put(Mode::WriteThrough));
    let cold = host.farm.reserve(tenant(2), put(Mode::Raw));
    assert_eq!(host.farm.index(tenant(2), KEY), 3);
    let first_owner = host.farm.shard(0).ownership.owner();
    assert_ne!(first_owner.node, host.farm.shard(3).ownership.owner().node);
    host.farm.shard(0).loss = Loss::After;
    let (arrival, resume) = host.farm.participant.arm();
    let mut first = Client::open(&host.server).await;
    Envelope::write(1, hot).send(&mut first).await;
    timeout(WAIT, arrival).await.unwrap().unwrap();
    assert!(
        timeout(WAIT, connect(host.server.local_addr(), 'c'))
            .await
            .unwrap()
            .is_none()
    );
    first.close_with_echo().await;
    assert_eq!(
        host.cluster.dispatcher().metrics().cancelled.load(SeqCst),
        1
    );
    check_rejections(&host).await;

    let mut second = timeout(WAIT, connect(host.server.local_addr(), 'c'))
        .await
        .unwrap()
        .unwrap();
    let observed = Envelope::write(1, cold).ws(&mut second, 0).await;
    assert_eq!(observed, revision_bytes(Revision::new(4, 1).unwrap()));
    assert_eq!(host.farm.shard(3).dispatches, 1);
    assert_eq!(host.cluster.admission().in_flight(), 1);
    second.close_with_echo().await;
    let mut retry = Client::open(&host.server).await;
    Envelope::write(1, hot).ws(&mut retry, 6).await;
    resume.send(()).unwrap();
    wait_for_admission(&host, 0).await;
    host.farm.at(100 + WINDOW);
    host.farm.move_shard(0);
    retry.expect(&point(10, KEY), 20).await;
    Envelope::write(3, hot).ws(&mut retry, 7).await;
    host.farm.shard(0).loss = Loss::None;
    let revision = Revision::new(1, 1).unwrap();
    let receipt = Receipt::Put(
        PutOutcome::Stored(revision),
        Some(Deadline::from_millis(150)),
    );
    assert_eq!(host.farm.recover(tenant(1), hot), Ok(receipt));
    assert_eq!(
        Envelope::write(4, hot).ws(&mut retry, 0).await,
        revision_bytes(revision)
    );
    assert_eq!(retry.expect(&point(10, KEY), 0).await, [NULL]);
    assert_eq!(host.farm.shard(0).dispatches, 1);
    host.close().await;
}

#[tokio::test]
async fn failed_queue_admission_and_cancelled_waiters_release_every_slot() {
    let host = Host::with_limits(Limits {
        workers: 1,
        queue: 1,
        ..Limits::default()
    })
    .await;
    let hot = host.farm.reserve(tenant(1), put(Mode::Raw));
    let cold = host.farm.reserve(tenant(2), put(Mode::Raw));
    let mut first = Client::open(&host.server).await;
    let (arrival, resume) = host.farm.participant.arm();
    Envelope::write(1, hot).send(&mut first).await;
    timeout(WAIT, arrival).await.unwrap().unwrap();
    let mut other = timeout(WAIT, connect(host.server.local_addr(), 'c'))
        .await
        .unwrap()
        .unwrap();
    Envelope::write(1, cold).send(&mut other).await;
    wait_for_admission(&host, 2).await;
    let key = key_for(&host.farm, tenant(3), 2);
    let rejected = Envelope::read(9, &point(1, &key));
    assert!(matches!(
        rejected.embedded(&host, caller(3, 1)).await,
        Err(Fault::Busy)
    ));
    assert_eq!(host.cluster.admission().tracked_tenants(), Ok(2));
    other.cancel(1).await;
    other.abort(1, 7).await;
    wait_for_admission(&host, 1).await;
    resume.send(()).unwrap();
    assert_eq!(first.receive(1, 1).await.0, 0);
    wait_for_admission(&host, 0).await;
    assert_eq!(host.farm.shard(3).dispatches, 0);
    assert_eq!(
        host.farm.read(tenant(2), Read::Raw(Get::new(KEY)), None),
        Ok(ReadReply::Record(Lookup::Missing))
    );
    Envelope::write(2, cold).ws(&mut other, 0).await;
    assert_eq!(host.farm.shard(3).dispatches, 1);
    host.close().await;
}

#[tokio::test]
async fn identity_churn_distributes_requests_without_retaining_idle_tenant_counters() {
    let host = Host::start().await;
    let probes = 256u128;
    for number in 1..=probes {
        let op = Envelope::read(number as u64, &point(1, KEY));
        assert!(matches!(
            op.embedded(&host, caller(number, 1)).await,
            Ok(Reply::Lookup(Lookup::Missing))
        ));
        assert_eq!(host.cluster.admission().tracked_tenants(), Ok(0));
    }
    let histogram: Vec<_> = (0..4).map(|shard| host.farm.shard(shard).reads).collect();
    println!("single-key reads by virtual shard = {histogram:?}");
    assert_eq!(histogram.iter().sum::<usize>(), probes as usize);
    assert!(histogram.iter().all(|count| *count > 0));
    host.close().await;
}

#[tokio::test]
async fn saturated_tenant_cannot_prepare_or_release_before_dispatch() {
    let host = Host::start().await;
    let prepare = Envelope::read(1, &prepare(SELECT));
    let plan = prepare.http(&host, 'a', 0).await;
    let mut client = Client::open(&host.server).await;
    let hot = host.farm.reserve(tenant(1), put(Mode::Raw));
    let (arrival, resume) = host.farm.participant.arm();
    Envelope::write(1, hot).send(&mut client).await;
    timeout(WAIT, arrival).await.unwrap().unwrap();

    let dispatcher = host.cluster.dispatcher();
    let before = dispatcher.metrics().dispatched.load(SeqCst);
    prepare.http(&host, 'b', 6).await;
    Envelope::read(2, &release(&plan)).http(&host, 'a', 6).await;
    assert_eq!(dispatcher.metrics().dispatched.load(SeqCst), before);

    let other = prepare.http(&host, 'c', 0).await;
    Envelope::read(3, &release(&other))
        .http(&host, 'c', 0)
        .await;
    assert_eq!(dispatcher.metrics().dispatched.load(SeqCst), before + 2);
    resume.send(()).unwrap();
    assert_eq!(client.receive(1, 1).await.0, 0);

    // The refused release could not retire the caller's lease.
    assert_ne!(client.expect(&execute(&plan, &[KEY]), 0).await, [0x80]);
    client.expect(&release(&plan), 0).await;
    host.close().await;
}

#[tokio::test]
async fn expired_oldest_script_frees_both_global_and_tenant_capacity() {
    let lease = Duration::from_nanos(1);
    let host = Host::with_plans(Limits::default(), lease, 1, 1).await;
    let op = Envelope::read(1, &prepare(SELECT));
    let first = op.http(&host, 'a', 0).await;
    // Installation precedes receipt. Wait for a strictly later monotonic
    // tick so even a coarse clock has crossed the exclusive lease deadline.
    let received = Instant::now();
    timeout(WAIT, async {
        while received.elapsed() < lease {
            yield_now().await;
        }
    })
    .await
    .unwrap();
    // No release or intervening lookup can have removed the sole entry.
    let next = op.http(&host, 'a', 0).await;
    assert_ne!(first, next);
    Envelope::read(2, &execute(&first, &[KEY]))
        .http(&host, 'a', 21)
        .await;
    host.close().await;
}

#[tokio::test]
async fn scripts_are_bounded_by_tenant_and_shutdown_closes_the_shared_dispatcher() {
    let host = Host::start().await;
    let mut client = Client::open(&host.server).await;
    let op = prepare(SELECT);
    let first = client.expect(&op, 0).await;
    let second = client.expect(&op, 0).await;
    Envelope::read(7, &op).http(&host, 'b', 6).await;
    let other = Envelope::read(8, &op).http(&host, 'c', 0).await;
    // A, A, C fill all three slots. C still has one tenant slot free.
    Envelope::read(9, &op).http(&host, 'c', 6).await;
    client.expect(&release(&first), 0).await;
    let retried = Envelope::read(10, &op).http(&host, 'c', 0).await;
    assert_ne!(retried, other);
    Envelope::read(11, &release(&other))
        .http(&host, 'c', 0)
        .await;
    let renewed = client.expect(&op, 0).await;
    assert_ne!(renewed, first);
    assert_ne!(renewed, second);
    client.expect(&execute(&first, &[KEY]), 21).await;
    let dispatcher = host.cluster.dispatcher();
    host.close().await;
    let bytes = super::client::request(1, &op, 1000);
    let request = protocol::decode(&bytes, dispatcher.limits()).unwrap();
    let result = dispatcher
        .execute(caller(1, 1), request, Instant::now())
        .await;
    assert!(matches!(result, Err(Fault::Unavailable)));
}

#[tokio::test]
async fn oversized_results_and_read_budget_exhaustion_return_only_an_error() {
    let mut limits = Limits {
        response_bytes: 64,
        ..Limits::default()
    };
    limits.read.max_rows = 0;
    let host = Host::with_limits(limits).await;
    let value = [7; 96];
    let request = host
        .farm
        .reserve(tenant(1), Mutation::Put(Mode::Raw, Put::new(KEY, &value)));
    let mut client = Client::open(&host.server).await;
    Envelope::write(1, request).ws(&mut client, 0).await;
    let op = point(1, KEY);
    client.expect(&op, 9).await;
    Envelope::read(8, &op).http(&host, 'a', 9).await;
    let handle = client.expect(&prepare(SELECT), 0).await;
    let bound = execute(&handle, &[KEY]);
    client.expect(&bound, 27).await;
    Envelope::read(9, &bound).http(&host, 'a', 27).await;
    host.close().await;
}
