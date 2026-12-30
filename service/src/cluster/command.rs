//! Normalize only the supported point operations. In particular, a local
//! publication or fill handle is never an authority mutation or recovery.
use crate::protocol::{CacheOp, Fault, Handle, Operation, SourceMode};
use sparsekv::{
    Delete, Get, Put,
    catalog::Value,
    cluster::{Mode, Mutation, Read},
    sql::ReadOptions,
};

#[derive(Clone, Copy)]
pub(super) enum Command<'a> {
    Raw(Get<'a>),
    Cache(Get<'a>),
    Select(Handle, &'a [Value]),
    Apply(Mutation<'a>),
    Prepare(&'a str),
    Release(Handle),
}

fn mode(source: SourceMode) -> Mode {
    match source {
        SourceMode::Aside => Mode::WriteAside,
        SourceMode::Through => Mode::WriteThrough,
    }
}

impl<'a> Command<'a> {
    pub(super) fn parse(op: &'a Operation) -> Result<Self, Fault> {
        use CacheOp::{FencedDelete, FencedPut};
        Ok(match op {
            Operation::Get(key) => Self::Raw(Get::new(key)),
            Operation::Cache(CacheOp::Get(key)) => Self::Cache(Get::new(key)),
            Operation::Put(key, value, condition, expiry) => Self::Apply(Mutation::Put(
                Mode::Raw,
                Put::new(key, value)
                    .with_condition(*condition)
                    .with_expiry(*expiry),
            )),
            Operation::Delete(key, condition) => Self::Apply(Mutation::Delete(
                Mode::Raw,
                Delete::new(key).with_condition(*condition),
            )),
            Operation::Cache(FencedPut(source, key, value, condition, expiry)) => {
                Self::Apply(Mutation::Put(
                    mode(*source),
                    Put::new(key, value)
                        .with_condition(*condition)
                        .with_expiry(*expiry),
                ))
            }
            Operation::Cache(FencedDelete(source, key, condition)) => Self::Apply(
                Mutation::Delete(mode(*source), Delete::new(key).with_condition(*condition)),
            ),
            Operation::Cache(_) => return Err(Fault::Unsupported),
            Operation::Prepare(script) => Self::Prepare(script),
            Operation::Execute(handle, bindings) => Self::Select(*handle, bindings),
            Operation::Release(handle) => Self::Release(*handle),
        })
    }

    pub(super) fn key(self) -> Result<Option<&'a [u8]>, Fault> {
        Ok(match self {
            Self::Apply(mutation) => Some(mutation.key()),
            Self::Raw(get) | Self::Cache(get) => Some(get.key),
            Self::Select(_, [Value::Binary(key)]) => Some(key.as_slice()),
            Self::Select(..) => return Err(Fault::Binding),
            Self::Prepare(_) | Self::Release(_) => None,
        })
    }

    pub(super) fn read(self, options: ReadOptions<'a>) -> Result<Read<'a>, Fault> {
        match self {
            Self::Raw(get) => Ok(Read::Raw(get)),
            Self::Cache(get) => Ok(Read::Cache(get)),
            Self::Select(_, bindings) => Ok(Read::Typed { bindings, options }),
            _ => Err(Fault::Malformed),
        }
    }
}
