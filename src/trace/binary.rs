//! Sorted, self-contained blocks. Numeric fields are unsigned varints.
//! Names are defined inline on their first use per block, so readers can
//! skip unrelated blocks without loading a global dictionary or the model.
use super::{Error, EventId, Filter, Overflow, Record};
use std::{
    borrow::Cow,
    collections::BTreeMap,
    fs::File,
    io::{Read, Seek, SeekFrom, Write},
    path::Path,
    sync::mpsc::{self, SyncSender, TrySendError},
    thread::{self, JoinHandle},
};

const MAGIC: &[u8; 8] = b"GEMNTR01";
const MAX_BYTES: u64 = 64 * 1024 * 1024;
const MAX_NAME: usize = 4096;
pub(super) fn failure(e: std::io::Error) -> Error {
    Error::Worker(format!("trace I/O: {e}"))
}
fn invalid() -> Error {
    Error::Invalid("truncated, invalid or uncommitted GemN trace".into())
}

fn uint(out: &mut Vec<u8>, mut n: u64) {
    while n >= 128 {
        out.push((n as u8) | 128);
        n >>= 7;
    }
    out.push(n as u8);
}
fn id(out: &mut Vec<u8>, event: EventId) -> Result<(), Error> {
    let src = match event.src {
        None => 0,
        Some(src) => (src as u64).checked_add(1).ok_or(Error::Overflow)?,
    };
    uint(out, src);
    uint(out, event.seq);
    Ok(())
}
fn symbol<'a>(
    out: &mut Vec<u8>,
    table: &mut BTreeMap<&'a str, u64>,
    name: &'a str,
) -> Result<(), Error> {
    if let Some(i) = table.get(name) {
        uint(out, *i);
        return Ok(());
    }
    if name.len() > MAX_NAME {
        return Err(Error::Invalid("trace name exceeds 4096 bytes".into()));
    }
    let i = table.len() as u64;
    table.insert(name, i);
    uint(out, i);
    uint(out, name.len() as u64);
    out.extend_from_slice(name.as_bytes());
    Ok(())
}

// False positives are possible; the exact filter always runs after decoding.
fn node_bit(node: usize) -> u64 {
    1 << (node % 64)
}
fn kind_bit(name: &str) -> u64 {
    let slot = name
        .bytes()
        .fold(0u8, |acc, b| acc.wrapping_mul(31).wrapping_add(b));
    1 << (slot % 64)
}

struct Stream {
    file: File,
    bytes: Vec<u8>,
}
impl Stream {
    fn block(&mut self, rows: &mut [Record]) -> Result<(), Error> {
        rows.sort_by_key(Record::key);
        let (lo, hi) = (rows[0].now, rows[rows.len() - 1].now);
        let (mut nodes, mut kinds) = (0, 0);
        let mut symbols = BTreeMap::new();
        let bytes = &mut self.bytes;
        bytes.clear();
        bytes.reserve(rows.len() * 24);
        for r in rows.iter() {
            nodes |= node_bit(r.node);
            kinds |= kind_bit(&r.kind);
            for n in [
                r.now - lo,
                r.at,
                r.node as u64,
                r.order,
                r.round as u64,
                r.dst as u64,
                r.out as u64,
                r.input as u64,
            ] {
                uint(bytes, n);
            }
            symbol(bytes, &mut symbols, &r.kind)?;
            uint(
                bytes,
                r.event.is_some() as u64 | (r.transaction.is_some() as u64) << 1,
            );
            if let Some(e) = r.event {
                id(bytes, e)?;
            }
            if let Some(e) = r.transaction {
                id(bytes, e)?;
            }
            uint(bytes, r.parents.len() as u64);
            for &parent in &r.parents {
                id(bytes, parent)?;
            }
            uint(bytes, r.fields.len() as u64);
            for (k, v) in &r.fields {
                symbol(bytes, &mut symbols, k)?;
                uint(bytes, *v);
            }
            if bytes.len() as u64 > MAX_BYTES {
                return Err(Error::Invalid(
                    "trace block exceeds 64 MiB, reduce block_records".into(),
                ));
            }
        }
        let mut header = [0u8; 48];
        for (word, n) in header.as_chunks_mut::<8>().0.iter_mut().zip([
            bytes.len() as u64,
            rows.len() as u64,
            lo,
            hi,
            nodes,
            kinds,
        ]) {
            word.copy_from_slice(&n.to_le_bytes());
        }
        self.file
            .write_all(&header)
            .and_then(|()| self.file.write_all(bytes))
            .map_err(failure)
    }
    fn flush(&mut self) -> Result<(), Error> {
        // A cut at an exact block boundary must not masquerade as a complete file.
        let end = self.file.stream_position().map_err(failure)?;
        self.file.seek(SeekFrom::Start(8)).map_err(failure)?;
        self.file.write_all(&end.to_le_bytes()).map_err(failure)?;
        self.file.seek(SeekFrom::Start(end)).map_err(failure)?;
        self.file.flush().map_err(failure)
    }
}

enum Work {
    Block(Vec<Record>),
    Flush(mpsc::Sender<Result<(), Error>>),
    Stop,
}

pub(super) struct Writer(Backend);
enum Backend {
    Sync(Stream),
    Async {
        tx: SyncSender<Work>,
        recycle: mpsc::Receiver<Vec<Record>>,
        task: Option<JoinHandle<Result<(), Error>>>,
    },
}
fn disconnected(task: &mut Option<JoinHandle<Result<(), Error>>>) -> Error {
    // Recover the actual encoding / I/O error if the writer already exited.
    task.take()
        .and_then(|t| t.join().ok()?.err())
        .unwrap_or_else(|| Error::Worker("trace writer stopped".into()))
}
impl Writer {
    pub(super) fn create(path: &Path, queue: usize) -> Result<Self, Error> {
        let file = File::create_new(path).map_err(failure)?;
        Self::open(file, queue).inspect_err(|_| {
            // A header write or thread startup failed after exclusive creation.
            let _ = std::fs::remove_file(path);
        })
    }
    fn open(mut file: File, queue: usize) -> Result<Self, Error> {
        file.write_all(MAGIC)
            .and_then(|()| file.write_all(&0u64.to_le_bytes()))
            .map_err(failure)?;
        let mut stream = Stream {
            file,
            bytes: Vec::new(),
        };
        if queue == 0 {
            return Ok(Self(Backend::Sync(stream)));
        }
        let (tx, rx) = mpsc::sync_channel(queue);
        // Returning an empty allocation must never stall the writer.
        let (spare, recycle) = mpsc::sync_channel(1);
        let task = thread::Builder::new()
            .name("gemn-trace".into())
            .spawn(move || {
                while let Ok(work) = rx.recv() {
                    match work {
                        Work::Block(mut rows) => {
                            stream.block(&mut rows)?;
                            rows.clear();
                            let _ = spare.try_send(rows);
                        }
                        Work::Flush(reply) => {
                            let status = stream.flush();
                            let _ = reply.send(status.clone());
                            status?;
                        }
                        Work::Stop => break,
                    }
                }
                Ok(())
            })
            .map_err(failure)?;
        Ok(Self(Backend::Async {
            tx,
            recycle,
            task: Some(task),
        }))
    }
    /// Keep capacity on the direct path. Only leave rejected records in the
    /// input if the caller explicitly permitted loss on a full async queue.
    pub(super) fn write_block(
        &mut self,
        rows: &mut Vec<Record>,
        mode: Overflow,
    ) -> Result<(), Error> {
        match &mut self.0 {
            Backend::Sync(stream) => {
                stream.block(rows)?;
                rows.clear();
            }
            Backend::Async { tx, recycle, task } => {
                let batch = Work::Block(std::mem::take(rows));
                if mode == Overflow::Block {
                    tx.send(batch).map_err(|_| disconnected(task))?;
                } else {
                    match tx.try_send(batch) {
                        Ok(()) => {}
                        Err(TrySendError::Full(Work::Block(rejected))) => *rows = rejected,
                        Err(_) => return Err(disconnected(task)),
                    }
                }
                if rows.is_empty()
                    && let Ok(spare) = recycle.try_recv()
                {
                    *rows = spare;
                }
            }
        }
        Ok(())
    }
    pub(super) fn flush(&mut self) -> Result<(), Error> {
        match &mut self.0 {
            Backend::Sync(stream) => stream.flush(),
            Backend::Async { tx, task, .. } => {
                let (reply, ack) = mpsc::channel();
                tx.send(Work::Flush(reply))
                    .map_err(|_| disconnected(task))?;
                ack.recv().map_err(|_| disconnected(task))?
            }
        }
    }
}
impl Drop for Writer {
    fn drop(&mut self) {
        if let Backend::Async { tx, task, .. } = &mut self.0 {
            let _ = tx.send(Work::Stop);
            if let Some(task) = task.take() {
                let _ = task.join();
            }
        }
    }
}

struct Decoder<'a> {
    bytes: &'a [u8],
    names: Vec<&'a str>,
}
impl Decoder<'_> {
    fn uint(&mut self) -> Result<u64, Error> {
        let mut n = 0;
        for shift in (0..64).step_by(7) {
            let (&b, tail) = self.bytes.split_first().ok_or_else(invalid)?;
            self.bytes = tail;
            if shift == 63 && b > 1 {
                return Err(invalid());
            }
            n |= u64::from(b & 127) << shift;
            if b < 128 {
                return Ok(n);
            }
        }
        Err(invalid())
    }
    fn index(&mut self) -> Result<usize, Error> {
        self.uint()?.try_into().map_err(|_| invalid())
    }
    fn id(&mut self) -> Result<EventId, Error> {
        Ok(EventId {
            src: self.index()?.checked_sub(1),
            seq: self.uint()?,
        })
    }
    fn symbol(&mut self) -> Result<Cow<'static, str>, Error> {
        let index = self.index()?;
        if index == self.names.len() {
            let len = self.index()?;
            if len > MAX_NAME || len > self.bytes.len() {
                return Err(invalid());
            }
            let (name, tail) = self.bytes.split_at(len);
            self.names
                .push(std::str::from_utf8(name).map_err(|_| invalid())?);
            self.bytes = tail;
        }
        Ok(Cow::Owned(
            self.names.get(index).ok_or_else(invalid)?.to_string(),
        ))
    }
    fn row(&mut self, lo: u64) -> Result<Record, Error> {
        let now = self.uint()?.checked_add(lo).ok_or_else(invalid)?;
        let at = self.uint()?;
        let node = self.index()?;
        let order = self.uint()?;
        let round = self.uint()?.try_into().map_err(|_| invalid())?;
        let dst = self.index()?;
        let out = self.uint()?.try_into().map_err(|_| invalid())?;
        let input = self.uint()?.try_into().map_err(|_| invalid())?;
        let kind = self.symbol()?;
        let mask = self.uint()?;
        if mask > 3 {
            return Err(invalid());
        }
        let event = if mask & 1 != 0 {
            Some(self.id()?)
        } else {
            None
        };
        let transaction = if mask & 2 != 0 {
            Some(self.id()?)
        } else {
            None
        };
        let mut parents = Vec::new();
        for _ in 0..self.index()? {
            parents.push(self.id()?);
        }
        let mut fields = Vec::new();
        for _ in 0..self.index()? {
            fields.push((self.symbol()?, self.uint()?));
        }
        Ok(Record {
            now,
            at,
            node,
            order,
            round,
            dst,
            out,
            input,
            kind,
            event,
            transaction,
            parents,
            fields,
        })
    }
}

/// The directory of block ranges is embedded into the file. Read only the
/// index words for misses. Rows within a matching block are already sorted.
pub(super) fn read(
    path: &Path,
    filter: &Filter,
    out: &mut Vec<std::vec::IntoIter<Record>>,
) -> Result<(), Error> {
    let mut file = File::open(path).map_err(failure)?;
    let end = file.metadata().map_err(failure)?.len();
    let mut header = [0u8; 16];
    file.read_exact(&mut header).map_err(failure)?;
    if &header[..8] != MAGIC || header[8..] != end.to_le_bytes() {
        return Err(invalid());
    }
    let mut offset = 16;
    let mut bytes = Vec::new();
    while offset < end {
        let mut index = [0u8; 48];
        file.read_exact(&mut index).map_err(failure)?;
        let word = |n: usize| u64::from_le_bytes(index[n * 8..n * 8 + 8].try_into().unwrap());
        let (size, count, lo, hi, nodes, kinds) =
            (word(0), word(1), word(2), word(3), word(4), word(5));
        offset = offset
            .checked_add(48 + size.min(MAX_BYTES))
            .ok_or_else(invalid)?;
        // A nonempty block must set at least one bit in each bitmap.
        // Reject impossible headers before deciding to skip the payload.
        if size > MAX_BYTES
            || offset > end
            || count == 0
            || count > size / 12
            || lo > hi
            || nodes == 0
            || kinds == 0
        {
            return Err(invalid());
        }
        if hi < filter.start
            || filter.end.is_some_and(|e| lo >= e)
            || (!filter.nodes.is_empty()
                && !filter.nodes.iter().any(|&id| nodes & node_bit(id) != 0))
            || (!filter.kinds.is_empty() && !filter.kinds.iter().any(|k| kinds & kind_bit(k) != 0))
        {
            file.seek(SeekFrom::Start(offset)).map_err(failure)?;
            continue;
        }
        bytes.resize(size as usize, 0);
        file.read_exact(&mut bytes).map_err(failure)?;
        let mut dec = Decoder {
            bytes: &bytes,
            names: Vec::new(),
        };
        let mut rows = Vec::new();
        let mut previous = None;
        for i in 0..count {
            let r = dec.row(lo)?;
            if (i == 0 && r.now != lo)
                || (i + 1 == count && r.now != hi)
                || previous.is_some_and(|key| r.key() < key)
            {
                return Err(invalid());
            }
            previous = Some(r.key());
            if filter.matches(&r) {
                rows.push(r);
            }
        }
        if !dec.bytes.is_empty() {
            return Err(invalid());
        }
        if !rows.is_empty() {
            out.push(rows.into_iter());
        }
    }
    Ok(())
}
