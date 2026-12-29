//! Typed columns for a read-only relation.
//!
//! Resolve names once. A [`Projection`] keeps the full catalog identity and
//! only asks for selected components, in the order the caller requested.
//!
//! ```
//! use sparsekv::catalog::{Catalog, CatalogError, ComponentId, LogicalType, Value};
//!
//! let catalog = Catalog::records();
//! let selection = catalog.projection(&["expires_at", "payload"])?;
//! let row = selection.project(&catalog, |id| match id {
//!     ComponentId::EXPIRES_AT => None,
//!     ComponentId::PAYLOAD => Some(Value::Binary(Vec::new())),
//!     _ => unreachable!(),
//! })?;
//! assert_eq!(row, [Value::Null(LogicalType::Deadline), Value::Binary(Vec::new())]);
//! # Ok::<(), CatalogError>(())
//! ```

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::sync::Arc;

use crate::{Deadline, Revision};

/// Logical column types. Numeric types never coerce to one another.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum LogicalType {
    /// Arbitrary bytes.
    Binary,
    /// A write token, including both 64-bit halves.
    Revision,
    /// Absolute milliseconds on the store clock.
    Deadline,
    /// Signed 64-bit integer.
    Int64,
    /// Unsigned 64-bit integer.
    UInt64,
    /// True or false.
    Boolean,
    /// UTF-8 text.
    Text,
}

/// An owned cell. A null retains its column type. Debug output omits data.
#[derive(Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum Value {
    /// An absent optional component.
    Null(LogicalType),
    /// Binary data, including a present empty buffer.
    Binary(Vec<u8>),
    /// An opaque write token. Only equality is meaningful.
    Revision(Revision),
    /// The first invisible millisecond.
    Deadline(Deadline),
    /// A signed integer.
    Int64(i64),
    /// An unsigned integer.
    UInt64(u64),
    /// A truth value.
    Boolean(bool),
    /// A string, including a present empty string.
    Text(String),
}

impl Value {
    /// Return the declared type for null or the exact type for a present value.
    pub const fn logical_type(&self) -> LogicalType {
        match self {
            Self::Null(kind) => *kind,
            Self::Binary(_) => LogicalType::Binary,
            Self::Revision(_) => LogicalType::Revision,
            Self::Deadline(_) => LogicalType::Deadline,
            Self::Int64(_) => LogicalType::Int64,
            Self::UInt64(_) => LogicalType::UInt64,
            Self::Boolean(_) => LogicalType::Boolean,
            Self::Text(_) => LogicalType::Text,
        }
    }
}

impl fmt::Debug for Value {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Null(kind) => f.debug_tuple("Null").field(kind).finish(),
            _ => write!(f, "{:?}(..)", self.logical_type()),
        }
    }
}

/// A stable logical binding scoped to a relation. The constants belong to
/// [`Catalog::records`]. Other schemas assign their own identifiers.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ComponentId(u32);

impl ComponentId {
    /// Binary lookup key.
    pub const KEY: Self = Self(1);
    /// Binary value.
    pub const PAYLOAD: Self = Self(2);
    /// Write token.
    pub const REVISION: Self = Self(3);
    /// Optional absolute expiry.
    pub const EXPIRES_AT: Self = Self(4);

    /// Assign a logical identifier. Keep it stable across schema versions.
    pub const fn new(id: u32) -> Self {
        Self(id)
    }

    /// Return the numeric binding within this relation.
    pub const fn get(self) -> u32 {
        self.0
    }
}

/// An input declaration. [`Catalog::new`] checks names and binding uniqueness
/// and exposes the installed columns through shared references.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Column {
    /// Public name used for selection.
    pub name: String,
    /// Logical component read for this column.
    pub component: ComponentId,
    /// Exact type, including for nulls.
    pub logical_type: LogicalType,
    /// Whether this component can be absent from an existing row.
    pub nullable: bool,
}

impl Column {
    /// Declare a component present in every row.
    pub fn required(name: impl Into<String>, component: ComponentId, kind: LogicalType) -> Self {
        Self {
            name: name.into(),
            component,
            logical_type: kind,
            nullable: false,
        }
    }

    /// Declare a component whose absence yields a typed null.
    pub fn optional(name: impl Into<String>, component: ComponentId, kind: LogicalType) -> Self {
        Self {
            nullable: true,
            ..Self::required(name, component, kind)
        }
    }

    /// Reject a mismatched type or a null in a required column.
    pub fn validate(&self, value: &Value) -> Result<(), CatalogError> {
        let actual = value.logical_type();
        if actual != self.logical_type {
            return Err(CatalogError::TypeMismatch {
                component: self.component,
                expected: self.logical_type,
                actual,
            });
        }
        if !self.nullable && matches!(value, Value::Null(_)) {
            return Err(CatalogError::MissingRequired(self.component));
        }
        Ok(())
    }
}

/// Structural identity of a relation, its version and all ordered declarations.
/// Compare identities directly. Cloning shares immutable schema metadata.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct CatalogId {
    relation: Arc<str>,
    version: u64,
    columns: Arc<[Column]>,
}

/// The complete allow-list for one relation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Catalog {
    identity: CatalogId,
    positions: BTreeMap<String, usize>,
}

fn validate_identifier(name: &str) -> Result<(), CatalogError> {
    let mut bytes = name.bytes();
    if !matches!(bytes.next(), Some(b'a'..=b'z' | b'_'))
        || !bytes.all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'_')
    {
        return Err(CatalogError::InvalidIdentifier);
    }
    Ok(())
}

impl Catalog {
    /// Build a nonempty relation. Relation and column names must match
    /// `[a-z_][a-z0-9_]*`. Reject duplicate names and multiple names for a
    /// single component. Any version is valid, including zero.
    pub fn new(
        relation: impl Into<Arc<str>>,
        version: u64,
        columns: impl IntoIterator<Item = Column>,
    ) -> Result<Self, CatalogError> {
        let relation = relation.into();
        validate_identifier(&relation)?;
        let columns: Arc<[Column]> = columns.into_iter().collect();
        if columns.is_empty() {
            return Err(CatalogError::EmptyCatalog);
        }
        let mut positions = BTreeMap::new();
        let mut bindings = BTreeSet::new();
        for (position, column) in columns.iter().enumerate() {
            validate_identifier(&column.name)?;
            if positions.insert(column.name.clone(), position).is_some() {
                return Err(CatalogError::DuplicateName);
            }
            if !bindings.insert(column.component) {
                return Err(CatalogError::DuplicateBinding(column.component));
            }
        }
        Ok(Self {
            identity: CatalogId {
                relation,
                version,
                columns,
            },
            positions,
        })
    }

    /// Version 1 of `records`. One live key and its [`crate::Record`] form a row.
    pub fn records() -> Self {
        Self::new(
            "records",
            1,
            [
                Column::required("key", ComponentId::KEY, LogicalType::Binary),
                Column::required("payload", ComponentId::PAYLOAD, LogicalType::Binary),
                Column::required("revision", ComponentId::REVISION, LogicalType::Revision),
                Column::optional("expires_at", ComponentId::EXPIRES_AT, LogicalType::Deadline),
            ],
        )
        .expect("the built-in records schema has distinct valid names and bindings")
    }

    /// Exact relation name to match before resolving column names.
    pub fn relation(&self) -> &str {
        &self.identity.relation
    }

    /// Caller-assigned version. Use [`Self::identity`] for compatibility checks.
    pub fn version(&self) -> u64 {
        self.identity.version
    }

    /// Capture the schema for later comparison with another catalog.
    pub fn identity(&self) -> CatalogId {
        self.identity.clone()
    }

    /// Installed columns in declaration order.
    pub fn columns(&self) -> &[Column] {
        &self.identity.columns
    }

    fn position(&self, name: &str) -> Result<usize, CatalogError> {
        validate_identifier(name)?;
        self.positions
            .get(name)
            .copied()
            .ok_or(CatalogError::UnknownColumn)
    }

    /// Look up a single declared column, rejecting invalid or unknown names.
    pub fn column(&self, name: &str) -> Result<&Column, CatalogError> {
        Ok(&self.columns()[self.position(name)?])
    }

    /// Resolve a nonempty selection of distinct declared names in caller order.
    /// An invalid, unknown or duplicate name rejects the entire selection.
    pub fn projection(&self, names: &[&str]) -> Result<Projection, CatalogError> {
        let mut seen = BTreeSet::new();
        self.resolve_projection(names, |_, index| !seen.insert(index))
    }

    // A bounded caller can check the already charged positions directly and
    // avoid allocating a second collection while resolving the projection.
    pub(crate) fn bounded_projection(&self, names: &[&str]) -> Result<Projection, CatalogError> {
        self.resolve_projection(names, |positions, index| positions.contains(&index))
    }

    fn resolve_projection(
        &self,
        names: &[&str],
        mut duplicate: impl FnMut(&[usize], usize) -> bool,
    ) -> Result<Projection, CatalogError> {
        if names.is_empty() {
            return Err(CatalogError::EmptyProjection);
        }
        let mut positions = Vec::with_capacity(names.len().min(self.columns().len()));
        for name in names {
            let position = self.position(name)?;
            if duplicate(&positions, position) {
                return Err(CatalogError::DuplicateName);
            }
            positions.push(position);
        }
        Ok(Projection {
            catalog: self.identity(),
            positions: positions.into_boxed_slice(),
        })
    }
}

/// A checked selection tied to one complete catalog identity.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Projection {
    catalog: CatalogId,
    positions: Box<[usize]>,
}

impl Projection {
    /// Identity at resolution time, including unselected columns.
    pub fn catalog_id(&self) -> &CatalogId {
        &self.catalog
    }

    /// Selected columns in request order.
    pub fn columns(&self) -> impl ExactSizeIterator<Item = &Column> {
        self.positions
            .iter()
            .map(move |&index| &self.catalog.columns[index])
    }

    /// Materialize one existing row. A stale catalog fails before any lookup.
    /// The callback runs once per requested component. Use `None` for an absent
    /// component. A missing row or a failed read must be handled separately.
    /// A nullability or type error stops lookup and discards the partial row.
    pub fn project(
        &self,
        catalog: &Catalog,
        mut lookup: impl FnMut(ComponentId) -> Option<Value>,
    ) -> Result<Vec<Value>, CatalogError> {
        if self.catalog != catalog.identity {
            return Err(CatalogError::StaleCatalog);
        }
        self.columns()
            .map(|column| {
                let cell = lookup(column.component).unwrap_or(Value::Null(column.logical_type));
                column.validate(&cell)?;
                Ok(cell)
            })
            .collect()
    }
}

/// A rejected declaration, selection or row. Diagnostics exclude input data.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum CatalogError {
    /// A relation or column name violates the identifier grammar.
    InvalidIdentifier,
    /// A relation needs at least one column.
    EmptyCatalog,
    /// A column was declared or requested twice.
    DuplicateName,
    /// More than one column refers to the same component.
    DuplicateBinding(ComponentId),
    /// A projection needs at least one column.
    EmptyProjection,
    /// A requested column is absent from the catalog.
    UnknownColumn,
    /// Selection and current schema have different identities.
    StaleCatalog,
    /// A required component was absent or explicitly null.
    MissingRequired(ComponentId),
    /// A component supplied an incompatible value or typed null.
    TypeMismatch {
        /// Component that supplied the value.
        component: ComponentId,
        /// Declared column type.
        expected: LogicalType,
        /// Supplied value's type.
        actual: LogicalType,
    },
}

impl fmt::Display for CatalogError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidIdentifier => f.write_str("invalid catalog identifier"),
            Self::EmptyCatalog => f.write_str("a catalog requires a column"),
            Self::DuplicateName => f.write_str("duplicate column name"),
            Self::DuplicateBinding(id) => write!(f, "duplicate binding for component {}", id.get()),
            Self::EmptyProjection => f.write_str("a projection requires a column"),
            Self::UnknownColumn => f.write_str("column is absent from the catalog"),
            Self::StaleCatalog => f.write_str("catalog changed since projection was resolved"),
            Self::MissingRequired(id) => write!(f, "missing required component {}", id.get()),
            Self::TypeMismatch {
                component,
                expected,
                actual,
            } => {
                write!(
                    f,
                    "component {} requires {expected:?}, received {actual:?}",
                    component.get()
                )
            }
        }
    }
}

impl std::error::Error for CatalogError {}
