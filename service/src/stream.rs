//! One definite CBOR envelope per binary message. A transfer carries the
//! complete v1 byte string, so the operation codec remains transport-neutral.
use crate::{
    Limits,
    protocol::{self, Fault, Request, VERSION},
};
use minicbor::{Decoder, Encoder};
use std::{collections::VecDeque, time::Instant};

const CHUNK_BYTES: usize = 16 * 1024;
pub(crate) const FRAME_BYTES: usize = CHUNK_BYTES + 64;
const MAX_CREDIT: u8 = 8;
pub(crate) const MAX_STREAMS: usize = 4;

fn max_chunks(limits: &Limits) -> usize {
    limits.request_bytes.div_ceil(4096).max(16)
}

pub(crate) struct Input<'a> {
    pub(crate) id: u64,
    pub(crate) command: Command<'a>,
}

pub(crate) enum Command<'a> {
    Data(u32, &'a [u8]),
    End(u32),
    Cancel,
    Next(u32, u8),
}

pub(crate) fn decode(bytes: &[u8]) -> Result<Input<'_>, Fault> {
    let mut decoder = Decoder::new(bytes);
    if decoder.array()? != Some(5) {
        return Err(Fault::Malformed);
    }
    if decoder.u8()? != VERSION {
        return Err(Fault::Version);
    }
    let id = decoder.u64()?;
    let kind = decoder.u8()?;
    let sequence = decoder.u32()?;
    let payload = decoder.bytes()?;
    if id == 0 || decoder.position() != bytes.len() {
        return Err(Fault::Malformed);
    }
    if payload.len() > CHUNK_BYTES {
        return Err(Fault::TooLarge);
    }
    let command = match (kind, sequence, payload) {
        (0, seq, data) if !data.is_empty() => Command::Data(seq, data),
        (1, seq, []) => Command::End(seq),
        (2, 0, []) => Command::Cancel,
        (3, seq, [credit @ 1..=MAX_CREDIT]) => Command::Next(seq, *credit),
        _ => return Err(Fault::Malformed),
    };
    Ok(Input { id, command })
}

pub(crate) enum Kind {
    Chunk = 4,
    Done = 5,
    Abort = 6,
}

pub(crate) fn encode(id: u64, kind: Kind, seq: u32, body: &[u8]) -> Result<Vec<u8>, Fault> {
    let mut enc = Encoder::new(Vec::with_capacity(body.len() + 32));
    enc.array(5)
        .and_then(|e| e.u8(VERSION))
        .and_then(|e| e.u64(id))
        .and_then(|e| e.u8(kind as u8))
        .and_then(|e| e.u32(seq))
        .and_then(|e| e.bytes(body))
        .map_err(|_| Fault::ResponseLimit)?;
    Ok(enc.into_writer())
}

// A sender may have pipelined more chunks and End before observing a refusal.
// Retain only a bounded discard allowance, never the rejected bytes or a slot.
#[derive(Default)]
pub(crate) struct Rejected(VecDeque<Tail>);

struct Tail {
    id: u64,
    until: Instant,
    remaining: Remainder,
}

enum Remainder {
    Data(usize),
    Credit(usize),
}

impl Rejected {
    pub(crate) fn upload(&mut self, id: u64, now: Instant, limits: &Limits) {
        self.remember(
            id,
            now + limits.io_timeout,
            Remainder::Data(max_chunks(limits)),
        );
    }

    pub(crate) fn download(&mut self, id: u64, now: Instant, limits: &Limits) {
        let count = limits.response_bytes.div_ceil(CHUNK_BYTES);
        self.remember(id, now + limits.io_timeout, Remainder::Credit(count));
    }

    fn remember(&mut self, id: u64, until: Instant, remaining: Remainder) {
        if self.0.len() == MAX_STREAMS {
            self.0.pop_front();
        }
        self.0.push_back(Tail {
            id,
            until,
            remaining,
        });
    }

    pub(crate) fn discard(&mut self, input: &Input<'_>, now: Instant) -> Result<bool, Fault> {
        self.0.retain(|tail| tail.until > now);
        let Some(index) = self.0.iter().position(|tail| tail.id == input.id) else {
            return Ok(false);
        };
        match (&input.command, &mut self.0[index].remaining) {
            (Command::Data(seq, _), Remainder::Data(left))
            | (Command::Next(seq, _), Remainder::Credit(left))
                if *seq > 0 && *left > 0 =>
            {
                *left -= 1;
            }
            (Command::End(_), Remainder::Data(_)) | (Command::Cancel, _) => {
                self.0.remove(index);
            }
            _ => return Err(Fault::Malformed),
        }
        Ok(true)
    }
}

pub(crate) struct Upload {
    started: Instant,
    next: u32,
    bytes: Vec<u8>,
}

impl Upload {
    pub(crate) fn new(started: Instant) -> Self {
        Self {
            started,
            next: 0,
            bytes: Vec::new(),
        }
    }

    pub(crate) fn deadline(&self, limits: &Limits) -> Instant {
        self.started + limits.io_timeout
    }

    pub(crate) fn len(&self) -> usize {
        self.bytes.len()
    }

    pub(crate) fn push(&mut self, seq: u32, bytes: &[u8], limits: &Limits) -> Result<(), Fault> {
        if seq != self.next {
            return Err(Fault::Malformed);
        }
        // Bound packet work as well as bytes, even for single-byte uploads.
        if seq as usize >= max_chunks(limits)
            || bytes.len() > limits.request_bytes.saturating_sub(self.bytes.len())
        {
            return Err(Fault::TooLarge);
        }
        self.bytes.extend_from_slice(bytes);
        self.next += 1;
        Ok(())
    }

    pub(crate) fn finish(
        self,
        id: u64,
        seq: u32,
        limits: &Limits,
    ) -> Result<(Instant, Request), Fault> {
        if seq != self.next {
            return Err(Fault::Malformed);
        }
        let request = protocol::decode(&self.bytes, limits).map_err(|failure| failure.fault)?;
        if request.id() != id {
            return Err(Fault::Malformed);
        }
        Ok((self.started, request))
    }
}

pub(crate) struct Download {
    bytes: Vec<u8>,
    offset: usize,
    pub(crate) next: u32,
    pub(crate) deadline: Instant,
    pub(crate) mutation: bool,
}

impl Download {
    pub(crate) fn new(bytes: Vec<u8>, deadline: Instant, mutation: bool) -> Self {
        Self {
            bytes,
            offset: 0,
            next: 0,
            deadline,
            mutation,
        }
    }

    pub(crate) fn chunk(&mut self, id: u64) -> Result<Vec<u8>, Fault> {
        let end = self.bytes.len().min(self.offset + CHUNK_BYTES);
        // A full-size last chunk must never solicit an extra credit.
        let kind = if end == self.bytes.len() {
            Kind::Done
        } else {
            Kind::Chunk
        };
        let frame = encode(id, kind, self.next, &self.bytes[self.offset..end])?;
        self.offset = end;
        self.next += 1;
        Ok(frame)
    }

    pub(crate) fn done(&self) -> bool {
        self.offset == self.bytes.len()
    }
}
