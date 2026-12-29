//! Run the real SQL parser and typed point binder against a borrowed shard view.
use super::participant::Data;
use sparsekv::{
    catalog::{Catalog, ComponentId, LogicalType, Projection, Value},
    cluster::{Clock, Tenant},
    sql::{
        PreparedRead, ReadBatch, ReadError, ReadOptions, ReadPlan, ReadResult, ReadSource, Reader,
    },
};

pub struct View<'a> {
    pub data: &'a Data,
    pub tenant: Tenant,
    pub now: Clock,
}

struct Source<'a> {
    catalog: Catalog,
    view: Option<View<'a>>,
    plan_bytes: usize,
}

fn reader(view: Option<View<'_>>, limit: usize) -> Result<Reader<Source<'_>>, ReadError> {
    Reader::new(
        Source {
            catalog: Catalog::records(),
            view,
            plan_bytes: 0,
        },
        1,
        limit,
    )
}

pub fn validate(script: &str, options: ReadOptions<'_>) -> Result<(), ReadError> {
    let mut parser = reader(None, options.limits.max_plan_bytes)?;
    let plan = parser.prepare(script, options)?;
    parser.release(&plan)
}

pub fn execute(
    view: View<'_>,
    script: &str,
    bindings: &[Value],
    options: ReadOptions<'_>,
) -> Result<ReadResult, ReadError> {
    let mut local = reader(Some(view), options.limits.max_plan_bytes)?;
    let plan = local.prepare(script, options)?;
    local.source_mut().plan_bytes = plan.metrics().plan_bytes;
    let result = local.execute(&plan, bindings, options);
    local.release(&plan)?;
    result
}

impl ReadSource for Source<'_> {
    fn catalog(&self) -> &Catalog {
        &self.catalog
    }

    fn read<'a>(
        &mut self,
        projection: &'a Projection,
        keys: &[&[u8]],
        options: ReadOptions<'a>,
        batch: ReadBatch<'a>,
    ) -> Result<ReadBatch<'a>, ReadError> {
        let &[key] = keys else {
            return Err(ReadError::InvalidBinding);
        };
        let view = self.view.as_ref().ok_or(ReadError::Backend)?;
        let batch = batch.scratch(self.plan_bytes)?.visit(1)?;
        options.check()?;
        let Some(row) = view.data.lookup(view.tenant, key, view.now, false) else {
            return Ok(batch);
        };
        let mut buffers = 0;
        let mut scalars = 0;
        for column in projection.columns() {
            match column.component {
                ComponentId::KEY => buffers += key.len(),
                ComponentId::PAYLOAD => buffers += row.value.len(),
                ComponentId::REVISION => scalars += 16,
                ComponentId::EXPIRES_AT => scalars += 8 * usize::from(row.expires_at.is_some()),
                _ => return Err(ReadError::InvalidRow),
            }
        }
        let batch = batch.check_row(buffers + scalars, buffers)?;
        let values = projection.project(&self.catalog, |component| {
            Some(match component {
                ComponentId::KEY => Value::Binary(key.to_vec()),
                ComponentId::PAYLOAD => Value::Binary(row.value.clone()),
                ComponentId::REVISION => Value::Revision(row.revision),
                ComponentId::EXPIRES_AT => row
                    .expires_at
                    .map_or(Value::Null(LogicalType::Deadline), Value::Deadline),
                _ => return None,
            })
        })?;
        batch.push(values)
    }
}
