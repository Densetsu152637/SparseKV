//! Point reads borrow the private world for the entire ordered batch.

use std::mem::size_of;

use sparsekv::catalog::{Catalog, CatalogError, ComponentId, LogicalType, Projection, Value};
use sparsekv::sql::{ReadBatch, ReadError, ReadOptions, ReadResource, ReadSource};

use super::{Error, Row, Store};

// One logical timestamp and a single reusable lookup slot. The key allocation
// and payload buffer belong to the store. Reader reserves the binding references.
const VIEW_BYTES: usize = size_of::<u64>() + size_of::<Option<Row>>();

impl<C: Fn() -> u64> ReadSource for Store<C> {
    fn catalog(&self) -> &Catalog {
        &self.catalog
    }

    fn read<'a>(
        &mut self,
        projection: &'a Projection,
        keys: &[&[u8]],
        options: ReadOptions<'a>,
        mut batch: ReadBatch<'a>,
    ) -> Result<ReadBatch<'a>, ReadError> {
        options.check()?;
        if projection.catalog_id() != &self.catalog.identity() {
            return Err(CatalogError::StaleCatalog.into());
        }
        for &key in keys {
            options.check()?;
            self.limits.validate_key(key).map_err(|error| match error {
                Error::KeyTooLarge { .. } => ReadError::Limit(ReadResource::BindingBytes),
                _ => ReadError::InvalidBinding,
            })?;
        }

        batch = batch.visit(1)?.scratch(VIEW_BYTES)?;
        let now = self.now().map_err(|_| ReadError::Backend)?;
        for &key in keys {
            batch = batch.visit(1)?;
            let Some(row) = self.lookup(key).map_err(|_| ReadError::Backend)? else {
                continue;
            };
            if row.live(now) {
                batch = stage(self, batch, projection, &row)?;
            }
        }
        batch.scratch(0)
    }
}

// Measure only the selected cells. No buffer is copied until the whole row
// fits alongside earlier rows and the live view.
fn stage<'a>(
    store: &Store<impl Fn() -> u64>,
    batch: ReadBatch<'a>,
    projection: &Projection,
    row: &Row,
) -> Result<ReadBatch<'a>, ReadError> {
    let payload = store
        .required::<Vec<u8>>(row.entity, store.pools.value)
        .map_err(|_| ReadError::Backend)?;
    let mut buffers = 0usize;
    let mut scalars = 0usize;
    // The catalog permits each field once. lookup() already checked that
    // the combined key and payload lengths are representable.
    for column in projection.columns() {
        match column.component {
            ComponentId::KEY => buffers += row.key.len(),
            ComponentId::PAYLOAD => buffers += payload.len(),
            ComponentId::REVISION => scalars += 16,
            ComponentId::EXPIRES_AT => scalars += if row.expiry.is_some() { 8 } else { 0 },
            _ => return Err(ReadError::InvalidRow),
        }
    }
    let data = buffers
        .checked_add(scalars)
        .ok_or(ReadError::Limit(ReadResource::OutputBytes))?;
    let batch = batch.check_row(data, buffers)?;

    let mut cells = Vec::with_capacity(projection.columns().len());
    #[cfg(test)]
    store.projected_rows.set(store.projected_rows.get() + 1);
    for column in projection.columns() {
        cells.push(match column.component {
            ComponentId::KEY => Value::Binary(row.key.to_vec()),
            ComponentId::PAYLOAD => Value::Binary(payload.clone()),
            ComponentId::REVISION => Value::Revision(row.revision),
            ComponentId::EXPIRES_AT => row
                .expiry
                .map_or(Value::Null(LogicalType::Deadline), Value::Deadline),
            _ => return Err(ReadError::InvalidRow),
        });
    }
    batch.push(cells)
}

#[cfg(test)]
impl<C> Store<C> {
    /// Expected scratch for two bindings, independent of the read path's accounting.
    pub(crate) const TWO_KEY_SCRATCH_BYTES: usize =
        2 * size_of::<&[u8]>() + size_of::<u64>() + size_of::<Option<Row>>();

    /// Count row vectors actually allocated by this store since the last observation.
    pub(crate) fn take_projected_rows(&self) -> usize {
        self.projected_rows.take()
    }

    /// Substitute an invalid mapping, then return the prior handle for restoration.
    pub(crate) fn swap_index_target(
        &mut self,
        key: &[u8],
        target: farwake_ecs::Entity,
    ) -> farwake_ecs::Entity {
        std::mem::replace(self.index.get_mut(key).unwrap(), target)
    }
}
