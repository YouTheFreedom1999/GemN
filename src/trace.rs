//! Opt-in observations. A recorder has a single worker owner. No event payload
//! needs Clone, serialization, or a run-global ID generator.
mod binary;

use crate::{Error, Event, NodeId, Plan, Port, Tick};
use std::{
    borrow::Cow,
    cmp::Reverse,
    collections::{BTreeMap, BinaryHeap, VecDeque},
    path::{Path, PathBuf},
};

/// Initial stimuli use src=None. Locally generated events are unique per source.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct EventId {
    pub src: Option<NodeId>,
    pub seq: u64,
}
impl<M> From<&Event<M>> for EventId {
    fn from(e: &Event<M>) -> Self {
        Self {
            src: e.src,
            seq: e.seq,
        }
    }
}

/// For a link, now is the observation time and at is the scheduled arrival.
/// Data fields and causal edges are optional. Delivery-only tracing uses no
/// per-event heap allocation until an application attaches its own fields.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Record {
    pub now: Tick,
    pub at: Tick,
    pub round: u32,
    pub node: NodeId,
    pub order: u64,
    pub kind: Cow<'static, str>,
    pub dst: NodeId,
    pub out: Port,
    pub input: Port,
    pub event: Option<EventId>,
    pub transaction: Option<EventId>,
    pub parents: Vec<EventId>,
    pub fields: Vec<(Cow<'static, str>, u64)>,
}
impl Record {
    pub fn new(node: NodeId, now: Tick, kind: &'static str) -> Self {
        Self {
            now,
            at: now,
            round: 0,
            node,
            order: 0,
            kind: Cow::Borrowed(kind),
            dst: node,
            out: 0,
            input: 0,
            event: None,
            transaction: None,
            parents: Vec::new(),
            fields: Vec::new(),
        }
    }
    pub fn delivery<M>(now: Tick, e: &Event<M>) -> Self {
        Self {
            at: e.at,
            round: e.round,
            out: e.out,
            input: e.input,
            event: Some(EventId::from(e)),
            transaction: e.transaction,
            ..Self::new(e.dst, now, "delivery")
        }
    }
    /// A self-addressed event is considered a timer unless the caller
    /// explicitly overrides kind (a self-link can have the same endpoint).
    pub fn send<M>(now: Tick, e: &Event<M>) -> Self {
        let node = e.src.unwrap_or(e.dst);
        Self {
            node,
            kind: Cow::Borrowed(if node == e.dst { "timer" } else { "send" }),
            ..Self::delivery(now, e)
        }
    }
    pub fn state(node: NodeId, now: Tick, name: &str, value: u64) -> Self {
        Self::new(node, now, "state").field(name.to_owned(), value)
    }
    pub fn field(mut self, name: impl Into<Cow<'static, str>>, value: u64) -> Self {
        self.fields.push((name.into(), value));
        self
    }
    fn key(&self) -> (Tick, NodeId, u64) {
        (self.now, self.node, self.order)
    }
}

/// All specified conditions must hold. The time range is [start, end), in
/// execution ticks. An omitted end includes the last representable tick.
#[derive(Debug, Default, Clone)]
pub struct Filter {
    pub nodes: Vec<NodeId>,
    pub kinds: Vec<String>,
    pub start: Tick,
    pub end: Option<Tick>,
    pub transaction: Option<EventId>,
    pub fields: Vec<(String, u64)>,
}
impl Filter {
    /// Resolve a dotted module path once. An unmatched prefix must never act
    /// like an empty node filter, which would select every module.
    pub fn subtree(plan: &Plan, prefix: &str) -> Result<Self, Error> {
        let nodes: Vec<_> = plan
            .names
            .iter()
            .enumerate()
            .filter(|(_, name)| {
                name.as_str() == prefix
                    || name
                        .strip_prefix(prefix)
                        .is_some_and(|tail| tail.starts_with('.'))
            })
            .map(|(id, _)| id)
            .collect();
        if prefix.is_empty() || nodes.is_empty() {
            return Err(Error::Invalid(format!("unknown trace subtree {prefix:?}")));
        }
        Ok(Self {
            nodes,
            ..Self::default()
        })
    }
    pub fn enabled(&self, node: NodeId, now: Tick, kind: &str) -> bool {
        now >= self.start
            && self.end.is_none_or(|e| now < e)
            && (self.nodes.is_empty() || self.nodes.contains(&node))
            && (self.kinds.is_empty() || self.kinds.iter().any(|k| k == kind))
    }
    pub fn matches(&self, r: &Record) -> bool {
        self.enabled(r.node, r.now, &r.kind)
            && self.transaction.is_none_or(|id| r.transaction == Some(id))
            && self
                .fields
                .iter()
                .all(|(key, value)| r.fields.iter().any(|(k, v)| k == key && v == value))
    }
}

#[derive(Clone, Debug)]
pub enum Sink {
    Memory,
    Stats,
    Ring {
        capacity: usize,
    },
    /// queue_blocks=0 writes synchronously.
    File {
        directory: PathBuf,
        block_records: usize,
        queue_blocks: usize,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Overflow {
    Block,
    Drop,
    Overwrite,
    Aggregate,
}

#[derive(Clone, Debug)]
pub struct TraceConfig {
    pub sink: Sink,
    pub overflow: Overflow,
    pub filter: Filter,
    /// Include custom events at this level or below. Built-in events use zero.
    pub max_level: u8,
    /// Reject configurations that could silently lose observations.
    pub verify: bool,
}
impl TraceConfig {
    pub fn memory() -> Self {
        Self {
            sink: Sink::Memory,
            overflow: Overflow::Block,
            filter: Filter::default(),
            max_level: u8::MAX,
            verify: false,
        }
    }
    pub fn stats() -> Self {
        Self {
            sink: Sink::Stats,
            overflow: Overflow::Aggregate,
            ..Self::memory()
        }
    }
    pub fn ring(capacity: usize) -> Self {
        Self {
            sink: Sink::Ring { capacity },
            overflow: Overflow::Overwrite,
            ..Self::memory()
        }
    }
    pub fn file(directory: impl Into<PathBuf>, block_records: usize) -> Self {
        Self::async_file(directory, block_records, 0)
    }
    pub fn async_file(
        directory: impl Into<PathBuf>,
        block_records: usize,
        queue_blocks: usize,
    ) -> Self {
        Self {
            sink: Sink::File {
                directory: directory.into(),
                block_records,
                queue_blocks,
            },
            ..Self::memory()
        }
    }
    pub fn validate(&self) -> Result<(), Error> {
        use Overflow::*;
        if self.filter.end.is_some_and(|e| e < self.filter.start) {
            return Err(Error::Invalid("trace time range is reversed".into()));
        }
        if self.verify && self.overflow != Block {
            return Err(Error::Invalid(
                "verification requires lossless recording".into(),
            ));
        }
        let valid = match (&self.sink, self.overflow) {
            (Sink::Memory, Block) | (Sink::Stats, Aggregate) => true,
            (Sink::Ring { capacity }, Overwrite | Drop | Aggregate) => *capacity > 0,
            (
                Sink::File {
                    block_records,
                    queue_blocks,
                    ..
                },
                mode,
            ) => {
                (1..=1_048_576).contains(block_records)
                    && *queue_blocks <= 4096
                    && (mode == Block || (*queue_blocks > 0 && matches!(mode, Drop | Aggregate)))
            }
            _ => false,
        };
        if !valid {
            return Err(Error::Invalid(
                "incompatible trace capacity or overflow policy".into(),
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct TraceStats {
    /// Matching observations, including dropped and overwritten records.
    pub accepted: u64,
    pub dropped: u64,
    pub overwritten: u64,
    pub loss_range: Option<(Tick, Tick)>,
    /// Per node and kind. Populated by stats mode and aggregated overflow.
    pub counts: BTreeMap<(NodeId, Cow<'static, str>), u64>,
}
impl TraceStats {
    fn include_loss(&mut self, at: Tick) {
        let (start, end) = self.loss_range.get_or_insert((at, at));
        *start = (*start).min(at);
        *end = (*end).max(at);
    }
    fn count(&mut self, row: Record) {
        *self.counts.entry((row.node, row.kind)).or_default() += 1;
    }
    fn drop_row(&mut self, row: Record, mode: Overflow) {
        self.dropped += 1;
        self.include_loss(row.now);
        if mode == Overflow::Aggregate {
            self.count(row);
        }
    }
}

#[derive(Default, Clone, Debug)]
pub struct TraceOutput {
    pub records: Vec<Record>,
    pub files: Vec<PathBuf>,
    pub stats: TraceStats,
}
impl TraceOutput {
    pub fn merge(&mut self, other: Self) {
        self.records.extend(other.records);
        self.files.extend(other.files);
        self.stats.accepted += other.stats.accepted;
        self.stats.dropped += other.stats.dropped;
        self.stats.overwritten += other.stats.overwritten;
        if let Some((lo, hi)) = other.stats.loss_range {
            self.stats.include_loss(lo);
            self.stats.include_loss(hi);
        }
        for (key, n) in other.stats.counts {
            *self.stats.counts.entry(key).or_default() += n;
        }
    }
    /// Read only blocks overlapping the filter. Return matching rows ordered
    /// by execution tick, node and the per-node ordinal, independently of shard.
    pub fn query(&self, filter: &Filter) -> Result<Vec<Record>, Error> {
        let mut blocks = Vec::new();
        let mut rows: Vec<_> = self
            .records
            .iter()
            .filter(|r| filter.matches(r))
            .cloned()
            .collect();
        if !rows.is_empty() {
            rows.sort_by_key(Record::key);
            blocks.push(rows.into_iter());
        }
        for file in &self.files {
            binary::read(file, filter, &mut blocks)?;
        }
        let mut ready = BinaryHeap::new();
        for (index, rows) in blocks.iter().enumerate() {
            if let Some(r) = rows.as_slice().first() {
                ready.push(Reverse((r.key(), index)));
            }
        }
        let mut out = Vec::with_capacity(blocks.iter().map(ExactSizeIterator::len).sum());
        while let Some(Reverse((_, i))) = ready.pop() {
            out.push(blocks[i].next().unwrap());
            if let Some(r) = blocks[i].as_slice().first() {
                ready.push(Reverse((r.key(), i)));
            }
        }
        Ok(out)
    }
    pub fn dump(&self, path: impl AsRef<Path>) -> Result<(), Error> {
        let mut rows = self.query(&Filter::default())?;
        let mut file = binary::Writer::create(path.as_ref(), 0)?;
        for part in rows.chunks_mut(4096) {
            file.write_block(&mut part.to_vec(), Overflow::Block)?;
        }
        file.flush()
    }
}

enum Storage {
    Stats,
    Rows {
        limit: usize,
        data: VecDeque<Record>,
    },
    Stream {
        path: PathBuf,
        size: usize,
        data: Vec<Record>,
        writer: binary::Writer,
    },
}

/// Worker-private. Use flush() before taking a snapshot of a live file.
/// Finish explicitly to surface pending file/worker errors.
pub struct Recorder {
    store: Storage,
    filter: Filter,
    pub(crate) max_level: u8,
    overflow: Overflow,
    stats: TraceStats,
}
impl Recorder {
    pub fn new(config: TraceConfig, shard: usize) -> Result<Self, Error> {
        config.validate()?;
        let store = match config.sink {
            Sink::Memory => Storage::Rows {
                limit: usize::MAX,
                data: VecDeque::new(),
            },
            Sink::Ring { capacity } => Storage::Rows {
                limit: capacity,
                data: VecDeque::new(),
            },
            Sink::Stats => Storage::Stats,
            Sink::File {
                directory,
                block_records,
                queue_blocks,
            } => {
                std::fs::create_dir_all(&directory).map_err(binary::failure)?;
                let path = directory.join(format!("trace-{shard}.gnt"));
                let writer = binary::Writer::create(&path, queue_blocks)?;
                Storage::Stream {
                    path,
                    size: block_records,
                    data: Vec::new(),
                    writer,
                }
            }
        };
        Ok(Self {
            store,
            overflow: config.overflow,
            filter: config.filter,
            max_level: config.max_level,
            stats: TraceStats::default(),
        })
    }
    // Only called on a fresh, unpublished recorder owned by PendingShards.
    pub(crate) fn discard_unstarted(self) {
        if let Storage::Stream { writer, path, .. } = self.store {
            drop(writer); // Stop and join any async writer before removing its file.
            let _ = std::fs::remove_file(path);
        }
    }
    pub fn enabled(&self, node: NodeId, now: Tick, kind: &str) -> bool {
        self.filter.enabled(node, now, kind)
    }
    pub fn record(&mut self, row: Record) -> Result<(), Error> {
        if !self.filter.matches(&row) {
            return Ok(());
        }
        self.stats.accepted += 1;
        match &mut self.store {
            Storage::Stats => self.stats.count(row),
            Storage::Rows { limit, data } => {
                if data.len() == *limit {
                    if self.overflow != Overflow::Overwrite {
                        self.stats.drop_row(row, self.overflow);
                        return Ok(());
                    }
                    self.stats.overwritten += 1;
                    self.stats.include_loss(data.pop_front().unwrap().now);
                }
                data.push_back(row);
            }
            Storage::Stream {
                size, data, writer, ..
            } => {
                if data.capacity() == 0 {
                    data.reserve((*size).min(4096));
                }
                data.push(row);
                if data.len() == *size {
                    writer.write_block(data, self.overflow)?;
                    for lost in data.drain(..) {
                        self.stats.drop_row(lost, self.overflow);
                    }
                }
            }
        }
        Ok(())
    }
    pub fn flush(&mut self) -> Result<(), Error> {
        if let Storage::Stream { data, writer, .. } = &mut self.store {
            if !data.is_empty() {
                writer.write_block(data, Overflow::Block)?;
            }
            writer.flush()?;
        }
        Ok(())
    }
    pub fn snapshot(&self) -> TraceOutput {
        let mut result = TraceOutput {
            stats: self.stats.clone(),
            ..TraceOutput::default()
        };
        match &self.store {
            Storage::Stats => {}
            Storage::Rows { data, .. } => result.records.extend(data.iter().cloned()),
            Storage::Stream { path, .. } => result.files.push(path.clone()),
        }
        result
    }
    pub fn dump(&mut self, path: impl AsRef<Path>) -> Result<(), Error> {
        self.flush()?;
        self.snapshot().dump(path)
    }
    pub fn finish(mut self) -> Result<TraceOutput, Error> {
        self.flush()?;
        let mut result = TraceOutput {
            stats: self.stats,
            ..TraceOutput::default()
        };
        match self.store {
            Storage::Stats => {}
            Storage::Rows { data, .. } => result.records = data.into(),
            Storage::Stream { path, .. } => result.files.push(path),
        }
        Ok(result)
    }
}
