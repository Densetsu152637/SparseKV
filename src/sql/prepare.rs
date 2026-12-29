use std::collections::VecDeque;
use std::mem::size_of;
use std::sync::atomic::{AtomicU64, Ordering};

use crate::catalog::{Catalog, LogicalType, Projection, Value};

use super::api::{
    PlanId, PreparedRead, ReadError, ReadMetrics, ReadOptions, ReadPlan, ReadResource, ReadResult,
};
use super::budget::ReadBatch;
use super::parser::{Selection, parse};

/// A keyed source for a [`Reader`]. Expose only columns the source can supply.
pub trait ReadSource {
    /// The current relation. Change its version when column meaning changes.
    fn catalog(&self) -> &Catalog;

    /// Read all validated keys in order against one consistent view.
    ///
    /// Stage projected rows in the supplied batch, skipping misses and expired
    /// records. Charge each visit, including view acquisition, and meter all
    /// source scratch with [`ReadBatch::scratch`]. The supplied limits already
    /// reserve the key references. Check tighter store limits before lookup.
    /// On failure drop the entire batch and view and return the error.
    fn read<'a>(
        &mut self,
        projection: &'a Projection,
        keys: &[&[u8]],
        options: ReadOptions<'a>,
        batch: ReadBatch<'a>,
    ) -> Result<ReadBatch<'a>, ReadError>;
}

/// Owned metadata from a [`Reader`]. Copies share one live identity.
#[derive(Clone, Debug)]
pub struct Plan {
    id: PlanId,
    slot: usize,
    projection: Projection,
    metrics: ReadMetrics,
}

impl ReadPlan for Plan {
    fn id(&self) -> PlanId {
        self.id
    }

    fn projection(&self) -> &Projection {
        &self.projection
    }

    fn metrics(&self) -> ReadMetrics {
        self.metrics
    }
}

/// Live plan charges and high-water marks for one reader lifetime.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CacheUsage {
    /// Currently retained plans.
    pub plans: usize,
    /// Currently retained bytes, summed from each plan's preparation metrics.
    pub bytes: usize,
    /// Largest simultaneous plan count.
    pub peak_plans: usize,
    /// Largest simultaneous plan charge in bytes.
    pub peak_bytes: usize,
}

struct Entry {
    id: PlanId,
    bytes: usize,
    script_bytes: usize,
    bindings: Box<[LogicalType]>,
}

// One slot in each index per plan, plus the returned handle. The projection
// positions and one binding descriptor per statement are charged separately.
const METADATA: usize = size_of::<Plan>() + size_of::<Option<Entry>>() + 2 * size_of::<usize>();
const MIN_PLAN: usize = METADATA + size_of::<usize>() + size_of::<LogicalType>();
const PLAN_LIMIT: ReadError = ReadError::Limit(ReadResource::PlanBytes);
const OWNED_LIMIT: ReadError = ReadError::Limit(ReadResource::OwnedBytes);

static NEXT_INSTANCE: AtomicU64 = AtomicU64::new(1);

/// Prepare keyed reads against a source with a bounded, first-in first-out cache.
///
/// A fresh instance invalidates all earlier handles. Each successful preparation
/// issues a distinct handle, including repeated preparations of identical text.
/// Use [`PreparedRead::release`] to reclaim an entry explicitly.
///
/// ```
/// use sparsekv::catalog::Value;
/// use sparsekv::sql::{PreparedRead, ReadError, ReadOptions, ReadResult, ReadSource, Reader};
///
/// fn lookup_pair(
///     source: impl ReadSource,
///     keys: [Vec<u8>; 2],
///     options: ReadOptions<'_>,
/// ) -> Result<ReadResult, ReadError> {
///     let mut reader = Reader::new(source, 8, 16 * 1024)?;
///     let plan = reader.prepare(
///         "SELECT key, payload FROM records WHERE key = ?;
///          SELECT key, payload FROM records WHERE key = ?",
///         options,
///     )?;
///     let result = reader.execute(&plan, &keys.map(Value::Binary), options);
///     reader.release(&plan)?;
///     result
/// }
/// ```
pub struct Reader<S> {
    source: S,
    instance: u64,
    sequence: u64,
    max_plan_bytes: usize,
    slots: Vec<Option<Entry>>,
    free: Vec<usize>,
    order: VecDeque<usize>,
    usage: CacheUsage,
}

impl<S: ReadSource> Reader<S> {
    /// Reserve the cache indexes. Both ceilings are inclusive. Zero disables
    /// admission. Exhausted identities or failed reservations return Backend.
    pub fn new(source: S, max_plans: usize, max_plan_bytes: usize) -> Result<Self, ReadError> {
        let capacity = max_plans.min(max_plan_bytes / MIN_PLAN);
        let mut slots = Vec::new();
        let mut order = VecDeque::new();
        let mut free = Vec::new();
        slots
            .try_reserve_exact(capacity)
            .map_err(|_| ReadError::Backend)?;
        order
            .try_reserve_exact(capacity)
            .map_err(|_| ReadError::Backend)?;
        free.try_reserve_exact(capacity)
            .map_err(|_| ReadError::Backend)?;
        slots.resize_with(capacity, || None);
        free.extend((0..capacity).rev());
        let instance = NEXT_INSTANCE
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_add(1))
            .map_err(|_| ReadError::Backend)?;
        Ok(Self {
            source,
            instance,
            sequence: 0,
            max_plan_bytes,
            slots,
            free,
            order,
            usage: CacheUsage::default(),
        })
    }

    /// Access the source, for example to install a new catalog. Create a new
    /// reader when restarting the source to invalidate all old handles.
    pub fn source_mut(&mut self) -> &mut S {
        &mut self.source
    }

    /// Inspect the local cache independently of per-operation limits.
    pub fn cache_usage(&self) -> CacheUsage {
        self.usage
    }

    fn active(&self, plan: &Plan) -> Result<&Entry, ReadError> {
        let entry = self.slots.get(plan.slot).and_then(Option::as_ref);
        plan.id.check(self.instance, entry.map(|entry| entry.id))?;
        entry.ok_or(ReadError::ReleasedPlan)
    }

    fn retire(&mut self, slot: usize) {
        let old = self.slots[slot]
            .take()
            .expect("only occupied slots enter the queue");
        self.usage.bytes -= old.bytes;
        self.usage.plans -= 1;
        self.free.push(slot);
    }

    // After the final cancellation check the indexes need no more allocations.
    // No live entry is displaced until the entire candidate has been checked.
    fn install(&mut self, entry: Entry) -> usize {
        while self.free.is_empty() || self.usage.bytes > self.max_plan_bytes - entry.bytes {
            let oldest = self
                .order
                .pop_front()
                .expect("the candidate fits an empty cache");
            self.retire(oldest);
        }
        let slot = self.free.pop().expect("eviction guarantees a free slot");
        self.usage.plans += 1;
        self.usage.bytes += entry.bytes;
        self.usage.peak_plans = self.usage.peak_plans.max(self.usage.plans);
        self.usage.peak_bytes = self.usage.peak_bytes.max(self.usage.bytes);
        self.slots[slot] = Some(entry);
        self.order.push_back(slot);
        slot
    }
}

impl<S: ReadSource> PreparedRead for Reader<S> {
    type Plan = Plan;

    fn prepare(&mut self, script: &str, options: ReadOptions<'_>) -> Result<Plan, ReadError> {
        options.check_script(script)?;
        let catalog = self.source.catalog();
        let selection = parse(script, catalog, options)?;
        // The grammar bounds both multipliers to 32.
        let bytes = METADATA
            + selection.names().len() * size_of::<usize>()
            + selection.statements * size_of::<LogicalType>();
        if self.slots.is_empty() || bytes > self.max_plan_bytes {
            return Err(PLAN_LIMIT);
        }
        let metrics = options.prepared(script, bytes, bytes + size_of::<Selection>())?;
        let sequence = self.sequence.checked_add(1).ok_or(ReadError::Backend)?;
        let id = PlanId::new(self.instance, sequence).ok_or(ReadError::Backend)?;
        let projection = catalog.bounded_projection(selection.names())?;
        let entry = Entry {
            id,
            bytes,
            script_bytes: script.len(),
            bindings: vec![LogicalType::Binary; selection.statements].into_boxed_slice(),
        };
        options.check()?;
        let slot = self.install(entry);
        self.sequence = sequence;
        Ok(Plan {
            id,
            slot,
            projection,
            metrics,
        })
    }

    fn execute(
        &mut self,
        plan: &Plan,
        bindings: &[Value],
        mut options: ReadOptions<'_>,
    ) -> Result<ReadResult, ReadError> {
        let entry = self.active(plan)?;
        options.check()?;
        if entry.script_bytes > options.limits.max_script_bytes {
            return Err(ReadError::Limit(ReadResource::ScriptBytes));
        }
        if bindings.len() != entry.bindings.len() {
            return Err(ReadError::InvalidBinding);
        }
        // Reserve the references separately so that updates to the source's
        // scratch charge cannot erase the cost of the live key list.
        let reserved = entry.bindings.len() * size_of::<&[u8]>();
        options.limits.max_owned_bytes = options
            .limits
            .max_owned_bytes
            .checked_sub(reserved)
            .ok_or(OWNED_LIMIT)?;
        let batch = ReadBatch::new(plan, self.source.catalog(), options)?;
        let keys = bind(&entry.bindings, bindings, options)?;
        options.check()?;
        let mut result = self
            .source
            .read(&plan.projection, &keys, options, batch)?
            .finish()?;
        // The reduced ceiling above guarantees this sum fits.
        result.metrics.peak_owned_bytes += reserved;
        Ok(result)
    }

    fn release(&mut self, plan: &Plan) -> Result<(), ReadError> {
        self.active(plan)?;
        let index = self
            .order
            .iter()
            .position(|&slot| slot == plan.slot)
            .expect("every occupied slot is queued");
        self.order.remove(index);
        self.retire(plan.slot);
        Ok(())
    }
}

fn bind<'a>(
    types: &[LogicalType],
    bindings: &'a [Value],
    options: ReadOptions<'_>,
) -> Result<Vec<&'a [u8]>, ReadError> {
    let mut remaining = options.limits.max_binding_bytes;
    let mut keys = Vec::with_capacity(bindings.len());
    for (kind, value) in types.iter().zip(bindings) {
        if value.logical_type() != *kind {
            return Err(ReadError::InvalidBinding);
        }
        let key = options.bind_key(std::slice::from_ref(value))?;
        remaining = remaining
            .checked_sub(key.len())
            .ok_or(ReadError::Limit(ReadResource::BindingBytes))?;
        keys.push(key);
    }
    Ok(keys)
}
