//! Downstream contract checks for the cluster primitives. The test-only
//! authority observes data only while its shard transaction is held.

#[path = "cluster/admission.rs"]
mod admission;
#[path = "cluster/model.rs"]
mod model;
#[path = "cluster/ownership.rs"]
mod ownership;
#[path = "cluster/participant.rs"]
mod participant;
#[path = "cluster/projection.rs"]
mod projection;
#[path = "cluster/receipts.rs"]
mod receipts;
#[path = "cluster/replay.rs"]
mod replay;

use std::num::NonZeroU64;

use sparsekv::Error;
use sparsekv::cluster::{Fault, Owner, Router};

use model::{KEY, node, router, tenant};

#[test]
fn portable_version_one_vectors_cover_tenant_width_order_and_trailing_zeroes() {
    let routing = router(16);
    assert_eq!(Router::VERSION, 1);
    let vectors: &[(u128, &[u8], u64, u16)] = &[
        (1, b"\0", 0x5a93_2498_a40b_20d6, 6),
        (1, KEY, 0xc5cf_378e_597b_d348, 8),
        (2, KEY, 0xbbf8_ddfc_dfaa_84a7, 7),
        ((1 << 124) | 1, KEY, 0xe70d_492e_a515_f81b, 11),
        (1, b"\0\xff\x80\0", 0x49cf_f78a_2bb7_9851, 1),
        (1, b"\xff\0\x80", 0xa860_1886_2622_ec7d, 13),
    ];
    for &(namespace, key, hash, ordinal) in vectors {
        assert_eq!(routing.hash(tenant(namespace), key), Ok(hash));
        assert_eq!(routing.shard(tenant(namespace), key), Ok(ordinal));
    }
    assert_eq!(
        routing.shard(tenant(1), b""),
        Err(Fault::Store(Error::EmptyKey))
    );
    assert_eq!(
        routing.shard(tenant(1), &[0; 65]),
        Err(Fault::Store(Error::KeyTooLarge {
            actual: 65,
            limit: 64
        }))
    );
}

#[test]
fn only_reassigned_keys_move_and_uniform_skew_is_reported_separately() {
    let routing = router(16);
    let original: [Owner; 16] = std::array::from_fn(|ordinal| {
        let id = 1 + (ordinal % 2) as u64;
        Owner {
            node: node(id, id),
            epoch: NonZeroU64::MIN,
        }
    });
    let mut expanded = original;
    for (ordinal, slot) in expanded.iter_mut().enumerate().skip(8) {
        let id = 3 + (ordinal % 2) as u64;
        *slot = Owner {
            node: node(id, id),
            epoch: NonZeroU64::new(2).unwrap(),
        };
    }
    assert_eq!(
        original
            .iter()
            .zip(&expanded)
            .filter(|(old, new)| old != new)
            .count(),
        8
    );
    assert_eq!(
        routing.route(tenant(1), KEY, &original[..15]),
        Err(Fault::Placement)
    );
    assert_eq!(
        routing.route(tenant(1), KEY, &[original[0]; 17]),
        Err(Fault::Placement)
    );

    const SAMPLE: u32 = 16_384;
    let mut counts = [0_u32; 16];
    let mut moved = 0;
    for id in 0..SAMPLE {
        let key = id.to_be_bytes();
        let old = routing.route(tenant(1), &key, &original).unwrap();
        let new = routing.route(tenant(1), &key, &expanded).unwrap();
        assert_eq!(old.shard, new.shard);
        assert_eq!(old.owner.node != new.owner.node, old.shard >= 8);
        counts[usize::from(old.shard)] += 1;
        moved += u32::from(old.owner.node != new.owner.node);
    }
    let busiest = *counts.iter().max().unwrap();
    let mean = SAMPLE / 16;
    eprintln!(
        "distinct={SAMPLE} moved={moved} counts={counts:?} busiest={busiest} mean={mean} skew={:.4}",
        f64::from(busiest) / f64::from(mean)
    );
    assert!(counts.iter().all(|&count| count > 0));
    assert!(busiest * 10 <= mean * 13);
    assert_eq!(moved, counts[8..].iter().sum::<u32>());
}
