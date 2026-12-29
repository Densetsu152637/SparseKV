//! Gate backend steps independently of the HTTP transport and Tokio timers.
use super::*;
use protocol::CacheOp;
use std::{
    sync::Mutex,
    task::{Context, Wake, Waker},
};

#[derive(Clone, Default)]
pub(super) struct Hook {
    pause: Arc<Mutex<Option<Gate>>>,
    calls: Arc<AtomicUsize>,
}

impl Hook {
    fn arm(&self) -> (oneshot::Receiver<()>, mpsc::Sender<()>) {
        let (pause, arrival, resume) = gate();
        *self.pause.lock().unwrap() = Some(pause);
        (arrival, resume)
    }

    pub(super) fn wait(&self) {
        self.calls.fetch_add(1, SeqCst);
        let gate = self.pause.lock().unwrap().take();
        if let Some(gate) = gate {
            gate.wait();
        }
    }
}

#[derive(Clone, Default)]
pub(super) struct Hooks {
    pub(super) limits: Hook,
    pub(super) prepare: Hook,
    pub(super) execute: Hook,
    pub(super) release: Hook,
    pub(super) fail_release: Arc<AtomicBool>,
    pub(super) blocked_plan: Arc<Mutex<Option<PlanId>>>,
    pub(super) saw_cancel: Arc<AtomicBool>,
}

fn call(backend: &impl Backend, op: Operation, cancelled: &AtomicBool) -> Result<Reply, Fault> {
    backend.execute(Call {
        caller: caller(1, 1),
        id: 9,
        mutation_id: None,
        operation: op,
        controls: ReadOptions {
            deadline: Instant::now() + WAIT,
            limits: Limits::default().read,
            cancelled,
        },
    })
}

fn run(backend: &impl Backend, op: Operation) -> Result<Reply, Fault> {
    call(backend, op, &AtomicBool::new(false))
}

struct WorkerWake(mpsc::SyncSender<()>);
impl Wake for WorkerWake {
    fn wake(self: Arc<Self>) {
        let _ = self.0.try_send(());
    }
}

// Block only this test's current-thread reactor. The worker's wake tells us
// the join handle is ready before Tokio can poll its elapsed timer again.
async fn delayed_poll(op: &[u8], late: bool) -> Result<Reply, Fault> {
    let (pause, arrival, resume) = gate();
    let backend = Probe::new(Some(pause));
    let dispatch = Dispatcher::new(backend, Limits::default()).unwrap();
    let request = protocol::decode(&body(op, 200), dispatch.limits()).unwrap();
    let mut pending = Box::pin(dispatch.execute(caller(1, 1), request, Instant::now()));
    let (notify, wake) = mpsc::sync_channel(1);
    let waker = Waker::from(Arc::new(WorkerWake(notify)));
    assert!(
        pending
            .as_mut()
            .poll(&mut Context::from_waker(&waker))
            .is_pending()
    );
    timeout(WAIT, arrival).await.unwrap().unwrap();
    if late {
        std::thread::sleep(Duration::from_millis(225));
    }
    resume.send(()).unwrap();
    wake.recv_timeout(WAIT).unwrap();
    if !late {
        std::thread::sleep(Duration::from_millis(225));
    }
    pending.await
}

#[tokio::test]
async fn a_delayed_reactor_uses_worker_completion_time() {
    assert!(matches!(
        delayed_poll(&point(1, b'k'), false).await,
        Ok(Reply::Lookup(Lookup::Missing))
    ));
    assert!(matches!(
        delayed_poll(&point(1, b'k'), true).await,
        Err(Fault::Expired)
    ));
    assert!(matches!(
        delayed_poll(&through(b"ok"), true).await,
        Err(Fault::Unknown)
    ));
}

#[tokio::test]
async fn cancel_during_cache_admission_reuses_the_slot_without_calling_source() {
    let cache = Store::new(8, Arc::default());
    let limits = cache.hooks.limits.clone();
    let source = Authority::default();
    let calls = source.calls.clone();
    let adapter = Local::new(
        LocalOptions {
            slots: 1,
            ..options()
        },
        Store::new(7, Arc::default()),
        cache,
        source,
    )
    .unwrap();
    assert_eq!(limits.calls.load(SeqCst), 1);
    let (arrival, resume) = limits.arm();
    let cancelled = Arc::new(AtomicBool::new(false));
    let signal = cancelled.clone();
    let worker = spawn_blocking(move || {
        let op = Operation::Cache(CacheOp::PutThrough(b"k".to_vec(), b"ok".to_vec()));
        let outcome = call(&adapter, op, &signal);
        (adapter, outcome)
    });
    timeout(WAIT, arrival).await.unwrap().unwrap();
    cancelled.store(true, SeqCst);
    resume.send(()).unwrap();
    let (adapter, outcome) = worker.await.unwrap();
    assert!(matches!(outcome, Err(Fault::Cancelled)));
    assert_eq!(calls.load(SeqCst), 0);
    assert!(matches!(
        run(&adapter, Operation::Cache(CacheOp::Get(b"k".to_vec()))),
        Ok(Reply::Lookup(Lookup::Missing))
    ));
    run(
        &adapter,
        Operation::Cache(CacheOp::PutThrough(b"z".to_vec(), b"ok".to_vec())),
    )
    .unwrap();
    assert_eq!(calls.load(SeqCst), 1);
}

fn tagged(client: Client, tag: u8, op: &[u8]) -> Packet {
    let mut request = vec![0x85, 1, 9, 0x19, 3, 232, 0x50];
    request.extend_from_slice(&[tag; 16]);
    request.extend_from_slice(op);
    client.request("/v1/execute", &client.headers(), &request)
}

#[tokio::test]
async fn delayed_recovery_never_retires_a_newer_same_caller_writer() {
    let backend = local(
        Store::new(7, Arc::default()),
        Authority::default(),
        options(),
    );
    let (server, _, client) = start(backend, Limits::default()).await;
    spawn_blocking(move || {
        let begin = point(14, b'k');
        let recover = point(18, b'k');
        let a = client.handle(&begin);
        client.expect(&publish(16, &a, b'a'), 0);
        let b = client.handle(&begin);
        client.expect(&recover, 20);
        client.expect(&publish(16, &b, b'b'), 0);
        assert_cache(client, b"b");

        let tagged_b = tagged(client, 2, &begin);
        assert_eq!(tagged_b.code, 0);
        assert_eq!(tagged(client, 1, &recover).code, 20);
        client.expect(&ticket(17, b'k', &tagged_b.payload), 0);
        client.expect(&recover, 21);
        assert_eq!(tagged(client, 1, &recover).code, 21);
        let repair = tagged(client, 2, &recover);
        assert_eq!(repair.code, 0);
        assert_eq!(tagged(client, 1, &recover).code, 21);
        client.expect(&publish(19, &repair.payload, b'z'), 0);
        assert_cache(client, b"z");

        assert_eq!(tagged(client, 3, &through(b"lost")).code, 7);
        assert_eq!(tagged(client, 2, &recover).code, 21);
        let repair = tagged(client, 3, &recover);
        assert_eq!(repair.code, 0);
        client.expect(&publish(19, &repair.payload, b'x'), 0);
        assert_cache(client, b"x");
    })
    .await
    .unwrap();
    server.shutdown().await.unwrap();
}
fn prepare_op() -> Operation {
    Operation::Prepare(SELECT.to_owned())
}

#[tokio::test]
async fn plan_lease_begins_after_slow_preparation() {
    let raw = Store::new(7, Arc::default());
    let (arrival, resume) = raw.hooks.prepare.arm();
    let config = LocalOptions {
        lease: Duration::from_millis(150),
        ..options()
    };
    let backend = local(raw, Authority::default(), config);
    let work = spawn_blocking(move || {
        let Reply::Handle(plan) = run(&backend, prepare_op()).unwrap() else {
            panic!()
        };
        let result = run(
            &backend,
            Operation::Execute(plan, vec![Value::Binary(vec![b'k'])]),
        )
        .unwrap();
        assert!(matches!(result, Reply::Rows(_)));
        run(&backend, Operation::Release(plan)).unwrap();
    });
    timeout(WAIT, arrival).await.unwrap().unwrap();
    tokio::time::sleep(Duration::from_millis(180)).await;
    resume.send(()).unwrap();
    work.await.unwrap();
}

#[tokio::test]
async fn cache_leases_begin_after_slow_admission() {
    let cache = Store::new(8, Arc::default());
    let limits = cache.hooks.limits.clone();
    let config = LocalOptions {
        lease: Duration::from_millis(150),
        ..options()
    };
    let backend = Arc::new(
        Local::new(
            config,
            Store::new(7, Arc::default()),
            cache,
            Authority::default(),
        )
        .unwrap(),
    );
    for open in [
        CacheOp::BeginFill(vec![b'k']),
        CacheOp::BeginWrite(vec![b'k']),
    ] {
        let (arrival, resume) = limits.arm();
        let adapter = backend.clone();
        let work = spawn_blocking(move || {
            let done = match run(&*adapter, Operation::Cache(open)).unwrap() {
                Reply::Handle(write) => CacheOp::Reject(vec![b'k'], write),
                Reply::Fill(fill, _) => CacheOp::CancelFill(vec![b'k'], fill),
                _ => panic!("no lease"),
            };
            run(&*adapter, Operation::Cache(done)).unwrap();
        });
        timeout(WAIT, arrival).await.unwrap().unwrap();
        tokio::time::sleep(Duration::from_millis(180)).await;
        resume.send(()).unwrap();
        work.await.unwrap();
    }
}

#[tokio::test]
async fn cancellation_during_expiry_cleanup_stops_reaping_and_preparation() {
    let raw = Store::new(7, Arc::default());
    let hooks = raw.hooks.clone();
    let config = LocalOptions {
        lease: Duration::from_millis(150),
        slots: 3,
        ..options()
    };
    let backend = local(raw, Authority::default(), config);
    for _ in 0..3 {
        run(&backend, prepare_op()).unwrap();
    }
    tokio::time::sleep(Duration::from_millis(180)).await;
    let (arrival, resume) = hooks.release.arm();
    let cancelled = Arc::new(AtomicBool::new(false));
    let signal = cancelled.clone();
    let worker = spawn_blocking(move || {
        let outcome = call(&backend, prepare_op(), &signal);
        (backend, outcome)
    });
    timeout(WAIT, arrival).await.unwrap().unwrap();
    cancelled.store(true, SeqCst);
    resume.send(()).unwrap();
    let (backend, outcome) = worker.await.unwrap();
    assert!(matches!(outcome, Err(Fault::Cancelled)));
    assert_eq!(hooks.release.calls.load(SeqCst), 1);
    assert_eq!(hooks.prepare.calls.load(SeqCst), 3);
    run(&backend, prepare_op()).unwrap();
    assert_eq!(hooks.release.calls.load(SeqCst), 2);
    backend.shutdown().unwrap();
    assert_eq!(hooks.release.calls.load(SeqCst), 4);
}

#[tokio::test]
async fn shutdown_reports_failure_and_releases_other_plans_off_the_reactor() {
    let raw = Store::new(7, Arc::default());
    let hooks = raw.hooks.clone();
    let backend = local(raw, Authority::default(), options());
    let (server, dispatcher, client) = start(backend, Limits::default()).await;
    spawn_blocking(move || {
        client.handle(&prepare());
        client.handle(&prepare());
    })
    .await
    .unwrap();
    let (arrival, resume) = hooks.release.arm();
    hooks.fail_release.store(true, SeqCst);
    let shutdown = tokio::spawn(server.shutdown());
    // With cleanup running on the reactor this rendezvous would deadlock.
    timeout(WAIT, arrival).await.unwrap().unwrap();
    assert!(!shutdown.is_finished());
    resume.send(()).unwrap();
    let error = timeout(WAIT, shutdown).await.unwrap().unwrap().unwrap_err();
    assert_eq!(error.to_string(), "backend resource cleanup failed");
    assert_eq!(hooks.release.calls.load(SeqCst), 2);
    drop(dispatcher);
    assert_eq!(hooks.release.calls.load(SeqCst), 2);
}

#[tokio::test]
async fn bound_reads_obey_the_store_key_limit_before_execution() {
    let raw = Store::new(7, Arc::default());
    let hooks = raw.hooks.clone();
    let backend = local(raw, Authority::default(), options());
    let (server, _, client) = start(backend, Limits::default()).await;
    spawn_blocking(move || {
        let plan = client.handle(&prepare());
        let prefix = [&[0x83, 5][..], &plan, &[0x81, 0x82, 1]].concat();
        client.expect(&[&prefix[..], &[0x43, 0, 1, 2]].concat(), 0);
        client.expect(&[&prefix[..], &[0x44, 0, 1, 2, 3]].concat(), 12);
    })
    .await
    .unwrap();
    server.shutdown().await.unwrap();
    assert_eq!(hooks.execute.calls.load(SeqCst), 1);
}

#[tokio::test]
async fn disconnected_prepared_read_observes_cancellation_before_publishing() {
    let raw = Store::new(7, Arc::default());
    let hooks = raw.hooks.clone();
    let (arrival, resume) = hooks.execute.arm();
    let backend = local(raw, Authority::default(), options());
    let (server, dispatcher, client) = start(backend, Limits::default()).await;
    let stream = spawn_blocking(move || {
        let plan = client.handle(&prepare());
        let request = body(&bind(&plan, 1, b'k'), 5000);
        client.send("/v1/execute", &client.headers(), &request)
    })
    .await
    .unwrap();
    timeout(WAIT, arrival).await.unwrap().unwrap();
    drop(stream);
    let cancellation = timeout(Duration::from_secs(2), async {
        while dispatcher.metrics().cancelled.load(SeqCst) == 0 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await;
    resume.send(()).unwrap();
    server.shutdown().await.unwrap();
    cancellation.unwrap();
    assert!(hooks.saw_cancel.load(SeqCst));
    assert_eq!(hooks.release.calls.load(SeqCst), 1);
    assert_eq!(dispatcher.metrics().completed.load(SeqCst), 1);
}
#[tokio::test]
async fn cancellation_during_fill_or_write_admission_leaves_no_slot_or_fence() {
    for open in [
        CacheOp::BeginFill(vec![b'k']),
        CacheOp::BeginWrite(vec![b'k']),
    ] {
        let cache = Store::new(8, Arc::default());
        let limits = cache.hooks.limits.clone();
        let source = Authority::default();
        let calls = source.calls.clone();
        let config = LocalOptions {
            slots: 1,
            ..options()
        };
        let backend = Local::new(config, Store::new(7, Arc::default()), cache, source).unwrap();
        assert_eq!(limits.calls.load(SeqCst), 1);
        let (arrival, resume) = limits.arm();
        let cancelled = Arc::new(AtomicBool::new(false));
        let signal = cancelled.clone();
        let worker = spawn_blocking(move || {
            let outcome = call(&backend, Operation::Cache(open), &signal);
            (backend, outcome)
        });
        timeout(WAIT, arrival).await.unwrap().unwrap();
        cancelled.store(true, SeqCst);
        resume.send(()).unwrap();
        let (adapter, outcome) = worker.await.unwrap();
        assert!(matches!(outcome, Err(Fault::Cancelled)));
        let cache = |op| run(&adapter, Operation::Cache(op));
        assert!(matches!(
            cache(CacheOp::Get(vec![b'k'])),
            Ok(Reply::Lookup(Lookup::Missing))
        ));
        assert!(matches!(
            cache(CacheOp::Recover(vec![b'k'])),
            Err(Fault::Stale)
        ));
        let Reply::Handle(write) = cache(CacheOp::BeginWrite(vec![b'z'])).unwrap() else {
            panic!()
        };
        cache(CacheOp::Reject(vec![b'z'], write)).unwrap();
        assert_eq!(calls.load(SeqCst), 0);
    }
}

async fn standalone_prepare(dispatcher: &Dispatcher) -> Result<Reply, Fault> {
    let request = protocol::decode(&body(&prepare(), 3000), dispatcher.limits()).unwrap();
    dispatcher
        .execute(caller(1, 1), request, Instant::now())
        .await
}

#[tokio::test]
async fn standalone_dispatcher_closes_admission_and_retries_failed_cleanup() {
    let raw = Store::new(7, Arc::default());
    let hooks = raw.hooks.clone();
    let backend = local(raw, Authority::default(), options());
    let dispatcher = Dispatcher::new(backend, Limits::default()).unwrap();
    standalone_prepare(&dispatcher).await.unwrap();
    standalone_prepare(&dispatcher).await.unwrap();
    let (arrival, resume) = hooks.release.arm();
    hooks.fail_release.store(true, SeqCst);
    let copy = dispatcher.clone();
    let shutdown = tokio::spawn(async move { copy.shutdown().await });
    timeout(WAIT, arrival).await.unwrap().unwrap();
    assert!(matches!(
        standalone_prepare(&dispatcher).await,
        Err(Fault::Unavailable)
    ));
    resume.send(()).unwrap();
    assert_eq!(shutdown.await.unwrap(), Err(Fault::Unavailable));
    assert_eq!(hooks.release.calls.load(SeqCst), 2);
    dispatcher.shutdown().await.unwrap();
    assert_eq!(hooks.release.calls.load(SeqCst), 3);
    dispatcher.shutdown().await.unwrap();
    assert_eq!(hooks.release.calls.load(SeqCst), 3);
    assert!(matches!(
        standalone_prepare(&dispatcher).await,
        Err(Fault::Unavailable)
    ));
    assert_eq!(hooks.prepare.calls.load(SeqCst), 2);
}

#[tokio::test]
async fn unreleasable_oldest_plan_cannot_starve_other_expired_slots() {
    let raw = Store::new(7, Arc::default());
    let hooks = raw.hooks.clone();
    let config = LocalOptions {
        slots: 3,
        lease: Duration::from_millis(200),
        ..options()
    };
    let backend = local(raw, Authority::default(), config);
    let dispatcher = Dispatcher::new(backend, Limits::default()).unwrap();
    standalone_prepare(&dispatcher).await.unwrap();
    standalone_prepare(&dispatcher).await.unwrap();
    *hooks.blocked_plan.lock().unwrap() = PlanId::new(7, 1);
    tokio::time::sleep(Duration::from_millis(240)).await;
    // A fails release. The remaining spare slot still permits C.
    standalone_prepare(&dispatcher).await.unwrap();
    assert_eq!(hooks.release.calls.load(SeqCst), 1);
    // B is next in sequence. Its release permits D without forgetting A.
    standalone_prepare(&dispatcher).await.unwrap();
    assert_eq!(hooks.release.calls.load(SeqCst), 2);
    assert!(matches!(
        standalone_prepare(&dispatcher).await,
        Err(Fault::Unavailable)
    ));
    assert_eq!(hooks.prepare.calls.load(SeqCst), 4);
    assert_eq!(dispatcher.shutdown().await, Err(Fault::Unavailable));
    assert_eq!(hooks.release.calls.load(SeqCst), 6);
    *hooks.blocked_plan.lock().unwrap() = None;
    dispatcher.shutdown().await.unwrap();
    assert_eq!(hooks.release.calls.load(SeqCst), 7);
}
