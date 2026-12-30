use super::{Fault, Reply, VERSION};
use crate::Limits;
use minicbor::{Encoder, encode::Write};
use sparsekv::{
    DeleteOutcome, Lookup, PutOutcome,
    catalog::{LogicalType, Value},
};

struct Buffer {
    bytes: Vec<u8>,
    limit: usize,
}

impl Write for Buffer {
    type Error = ();
    fn write_all(&mut self, chunk: &[u8]) -> Result<(), ()> {
        if chunk.len() > self.limit.saturating_sub(self.bytes.len()) {
            return Err(());
        }
        self.bytes.extend_from_slice(chunk);
        Ok(())
    }
}

impl From<minicbor::encode::Error<()>> for Fault {
    fn from(_: minicbor::encode::Error<()>) -> Self {
        Self::ResponseLimit
    }
}

type Output = Encoder<Buffer>;

/// Encode one complete result or a fixed error. A size failure discards all bytes.
pub fn encode(id: u64, result: Result<&Reply, Fault>, limits: &Limits) -> Result<Vec<u8>, Fault> {
    let mut out = Encoder::new(Buffer {
        bytes: Vec::new(),
        limit: limits.response_bytes,
    });
    out.array(4)?.u8(VERSION)?.u64(id)?;
    match result {
        Ok(response) => {
            out.u8(0)?;
            payload(&mut out, response)?;
        }
        Err(fault) => {
            out.u8(fault as u8)?.null()?;
        }
    }
    Ok(out.into_writer().bytes)
}

fn payload(out: &mut Output, reply: &Reply) -> Result<(), Fault> {
    match reply {
        Reply::Done | Reply::Put(PutOutcome::Conflict) => {
            out.null()?;
        }
        Reply::Lookup(result) => lookup(out, result)?,
        Reply::Put(PutOutcome::Stored(rev)) => {
            out.bytes(&rev.to_u128().to_be_bytes())?;
        }
        Reply::Delete(result) => {
            out.u8(match result {
                DeleteOutcome::Missing => 0,
                DeleteOutcome::Deleted => 1,
                DeleteOutcome::Conflict => 2,
            })?;
        }
        Reply::Handle(handle) => {
            out.bytes(&handle.encoded().to_be_bytes())?;
        }
        Reply::Fill(handle, result) => {
            out.array(2)?.bytes(&handle.encoded().to_be_bytes())?;
            lookup(out, result)?;
        }
        Reply::Rows(result) => rows(out, result.rows())?,
    }
    Ok(())
}

fn lookup(out: &mut Output, result: &Lookup) -> Result<(), Fault> {
    match result {
        Lookup::Missing => {
            out.null()?;
        }
        Lookup::Found(record) => {
            out.array(3)?
                .bytes(&record.value)?
                .bytes(&record.revision.to_u128().to_be_bytes())?;
            if let Some(end) = record.expires_at {
                out.u64(end.as_millis())?;
            } else {
                out.null()?;
            }
        }
    }
    Ok(())
}

fn rows(out: &mut Output, rows: &[Vec<Value>]) -> Result<(), Fault> {
    out.array(rows.len() as u64)?;
    for row in rows {
        out.array(row.len() as u64)?;
        for cell in row {
            write_cell(out, cell)?;
        }
    }
    Ok(())
}

fn write_cell(out: &mut Output, cell: &Value) -> Result<(), Fault> {
    let tag = match cell.logical_type() {
        LogicalType::Binary => 1,
        LogicalType::Revision => 2,
        LogicalType::Deadline => 3,
        LogicalType::Int64 => 4,
        LogicalType::UInt64 => 5,
        LogicalType::Boolean => 6,
        LogicalType::Text => 7,
        _ => return Err(Fault::Catalog),
    };
    out.array(2)?.u8(tag)?;
    match cell {
        Value::Null(_) => out.null()?,
        Value::Binary(bytes) => out.bytes(bytes)?,
        Value::Revision(revision) => out.bytes(&revision.to_u128().to_be_bytes())?,
        Value::Deadline(end) => out.u64(end.as_millis())?,
        Value::Int64(number) => out.i64(*number)?,
        Value::UInt64(number) => out.u64(*number)?,
        Value::Boolean(value) => out.bool(*value)?,
        Value::Text(text) => out.str(text)?,
        _ => return Err(Fault::Catalog),
    };
    Ok(())
}
