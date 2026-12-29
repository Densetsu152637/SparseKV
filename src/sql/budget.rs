use std::mem::size_of;
use std::sync::atomic::Ordering;
use std::time::Instant;

use crate::catalog::{Catalog, CatalogError, Projection, Value};

use super::api::{ReadError, ReadMetrics, ReadOptions, ReadPlan, ReadResource, ReadResult};

fn check_bytes(bytes: usize, limit: usize, resource: ReadResource) -> Result<(), ReadError> {
    if bytes > limit {
        return Err(ReadError::Limit(resource));
    }
    Ok(())
}

impl ReadOptions<'_> {
    /// Check before admission, at bounded intervals during work, and before
    /// publishing. If both controls have fired, cancellation takes priority.
    pub fn check(self) -> Result<(), ReadError> {
        if self.cancelled.load(Ordering::Acquire) {
            return Err(ReadError::Cancelled);
        }
        if Instant::now() >= self.deadline {
            return Err(ReadError::DeadlineExceeded);
        }
        Ok(())
    }

    /// Reject oversize scripts before parsing or copying any text.
    pub fn check_script(self, script: &str) -> Result<(), ReadError> {
        self.check()?;
        check_bytes(
            script.len(),
            self.limits.max_script_bytes,
            ReadResource::ScriptBytes,
        )
    }

    /// Check the plan and its peak simultaneous storage before allocating
    /// either the plan or any scratch. Check again before installation if
    /// the size changes. Preparing a read must not visit records.
    pub fn prepared(
        self,
        script: &str,
        plan_bytes: usize,
        peak_owned_bytes: usize,
    ) -> Result<ReadMetrics, ReadError> {
        self.check_script(script)?;
        check_bytes(
            plan_bytes,
            self.limits.max_plan_bytes,
            ReadResource::PlanBytes,
        )?;
        let peak_owned_bytes = peak_owned_bytes.max(plan_bytes);
        check_bytes(
            peak_owned_bytes,
            self.limits.max_owned_bytes,
            ReadResource::OwnedBytes,
        )?;
        Ok(ReadMetrics {
            visits: 0,
            peak_owned_bytes,
            plan_bytes,
            output_bytes: 0,
        })
    }

    /// Borrow exactly one present, nonempty binary key without copying it.
    /// Check any tighter store limit before visiting records.
    pub fn bind_key(self, bindings: &[Value]) -> Result<&[u8], ReadError> {
        self.check()?;
        let [Value::Binary(key)] = bindings else {
            return Err(ReadError::InvalidBinding);
        };
        if key.is_empty() {
            return Err(ReadError::InvalidBinding);
        }
        check_bytes(
            key.len(),
            self.limits.max_binding_bytes,
            ReadResource::BindingBytes,
        )?;
        Ok(key)
    }
}

/// Private staging for a complete execution. Each step consumes the previous
/// state, so a failed step drops all accumulated rows. Count visits before
/// lookup, including misses. Report live scratch before allocating it.
#[must_use]
pub struct ReadBatch<'a> {
    options: ReadOptions<'a>,
    projection: &'a Projection,
    rows: Vec<Vec<Value>>,
    metrics: ReadMetrics,
    row_bytes: usize,
    scratch_bytes: usize,
}

impl<'a> ReadBatch<'a> {
    /// After [`super::PlanId::check`], reject a changed catalog or an oversized
    /// plan before taking a view. Each execution starts with fresh counters.
    pub fn new(
        plan: &'a (impl ReadPlan + ?Sized),
        catalog: &Catalog,
        options: ReadOptions<'a>,
    ) -> Result<Self, ReadError> {
        options.check()?;
        let projection = plan.projection();
        if projection.catalog_id() != &catalog.identity() {
            return Err(CatalogError::StaleCatalog.into());
        }
        check_bytes(
            plan.metrics().plan_bytes,
            options.limits.max_plan_bytes,
            ReadResource::PlanBytes,
        )?;
        Ok(Self {
            options,
            projection,
            rows: Vec::new(),
            metrics: ReadMetrics {
                visits: 0,
                peak_owned_bytes: 0,
                plan_bytes: 0,
                output_bytes: 0,
            },
            row_bytes: 0,
            scratch_bytes: 0,
        })
    }

    /// Charge the next bounded unit of work before it begins. Check the
    /// deadline and cancellation even if the count is zero.
    pub fn visit(mut self, count: u64) -> Result<Self, ReadError> {
        self.options.check()?;
        self.metrics.visits = self
            .metrics
            .visits
            .checked_add(count)
            .filter(|&total| total <= self.options.limits.max_visits)
            .ok_or(ReadError::Limit(ReadResource::Visits))?;
        Ok(self)
    }

    /// Set the simultaneous bytes held outside the batch. Include the view,
    /// scratch and other temporary storage. Lower the total when freed.
    pub fn scratch(mut self, bytes: usize) -> Result<Self, ReadError> {
        self.options.check()?;
        self.scratch_bytes = bytes;
        self.observe_owned(self.rows.capacity())?;
        Ok(self)
    }

    /// Check a prospective row before allocating it. Supply the total logical
    /// data bytes excluding type tags, and the combined capacity of binary
    /// and text buffers. Allocate exactly one cell per projected column.
    /// Includes existing rows, live scratch and the next outer vector slot.
    /// No bytes are charged until [`Self::push`] checks the actual buffers.
    pub fn check_row(self, data_bytes: usize, buffer_capacity: usize) -> Result<Self, ReadError> {
        let slots = self.next_slots()?;
        let width = self.projection.columns().len();
        self.output_with(width, data_bytes)?;
        let bytes = buffer_bytes::<Value>(width)?
            .checked_add(buffer_capacity)
            .ok_or(ReadError::Limit(ReadResource::OwnedBytes))?;
        self.owned_with(slots, bytes)?;
        Ok(self)
    }

    /// Stage one owned row. Validate every column and both logical and owned
    /// sizes. Account for buffer capacity even when a value is empty.
    pub fn push(mut self, row: Vec<Value>) -> Result<Self, ReadError> {
        let slots = self.next_slots()?;
        let projection = self.projection;
        let columns = projection.columns();
        if row.len() != columns.len() {
            return Err(ReadError::InvalidRow);
        }
        self.charge_row_bytes(buffer_bytes::<Value>(row.capacity())?)?;
        for (column, value) in columns.zip(&row) {
            self.options.check()?;
            column.validate(value)?;
            let (data_bytes, capacity) = cell_bytes(value);
            self.metrics.output_bytes = self.output_with(1, data_bytes)?;
            self.charge_row_bytes(capacity)?;
        }

        // Check the minimum before growing. Account for any spare slots the
        // allocator actually grants before committing the row.
        self.observe_owned(slots)?;
        self.rows
            .try_reserve_exact(1)
            .map_err(|_| ReadError::Backend)?;
        self.observe_owned(self.rows.capacity())?;
        self.rows.push(row);
        Ok(self)
    }

    /// Publish all validated rows together, unless cancelled or out of time.
    pub fn finish(self) -> Result<ReadResult, ReadError> {
        self.options.check()?;
        Ok(ReadResult {
            rows: self.rows,
            metrics: self.metrics,
        })
    }

    fn next_slots(&self) -> Result<usize, ReadError> {
        self.options.check()?;
        let next_len = self
            .rows
            .len()
            .checked_add(1)
            .filter(|&len| len <= self.options.limits.max_rows)
            .ok_or(ReadError::Limit(ReadResource::Rows))?;
        Ok(next_len.max(self.rows.capacity()))
    }

    fn output_with(&self, tags: usize, data_bytes: usize) -> Result<usize, ReadError> {
        self.metrics
            .output_bytes
            .checked_add(tags)
            .and_then(|total| total.checked_add(data_bytes))
            .filter(|&total| total <= self.options.limits.max_output_bytes)
            .ok_or(ReadError::Limit(ReadResource::OutputBytes))
    }

    fn charge_row_bytes(&mut self, bytes: usize) -> Result<(), ReadError> {
        self.row_bytes = self
            .row_bytes
            .checked_add(bytes)
            .ok_or(ReadError::Limit(ReadResource::OwnedBytes))?;
        Ok(())
    }

    fn owned_with(&self, slots: usize, additional: usize) -> Result<usize, ReadError> {
        buffer_bytes::<Vec<Value>>(slots)?
            .checked_add(self.row_bytes)
            .and_then(|bytes| bytes.checked_add(self.scratch_bytes))
            .and_then(|bytes| bytes.checked_add(additional))
            .filter(|&total| total <= self.options.limits.max_owned_bytes)
            .ok_or(ReadError::Limit(ReadResource::OwnedBytes))
    }

    fn observe_owned(&mut self, slots: usize) -> Result<(), ReadError> {
        let owned = self.owned_with(slots, 0)?;
        self.metrics.peak_owned_bytes = self.metrics.peak_owned_bytes.max(owned);
        Ok(())
    }
}

fn buffer_bytes<T>(capacity: usize) -> Result<usize, ReadError> {
    capacity
        .checked_mul(size_of::<T>())
        .ok_or(ReadError::Limit(ReadResource::OwnedBytes))
}

fn cell_bytes(value: &Value) -> (usize, usize) {
    match value {
        Value::Null(_) => (0, 0),
        Value::Binary(bytes) => (bytes.len(), bytes.capacity()),
        Value::Text(text) => (text.len(), text.capacity()),
        Value::Boolean(_) => (1, 0),
        Value::Revision(_) => (16, 0),
        Value::Deadline(_) | Value::Int64(_) | Value::UInt64(_) => (8, 0),
    }
}
