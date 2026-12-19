//! Worker-local probes. All state that must survive a remap moves with the node.
use crate::trace::{EventId, Record, Recorder, TraceConfig, TraceOutput};
use crate::{Context, Error, Event, Node, NodeId, Session, Tick};
use std::{borrow::Cow, collections::BTreeMap};

/// Event schema. Values are emitted lazily as named unsigned words.
pub trait Trace {
    const KIND: &'static str;
    fn encode(&self, row: &mut Record);
}

#[macro_export]
macro_rules! trace_define {
    ($($vis:vis $name:ident { $($k:ident : $ty:ty),* $(,)? })+) => {$(
        #[derive($crate::Trace)]
        $vis struct $name {$(pub $k:$ty),*}
    )+};
}
/// Filtering precedes evaluation of field expressions.
#[macro_export]
macro_rules! trace {
    ($ctx:expr, $ty:ident { $($tokens:tt)* }) => {
        $crate::trace!($ctx, 0, $ty { $($tokens)* })
    };
    ($ctx:expr, $level:expr, $ty:ident { $($tokens:tt)* }) => {{
        let level = $level;
        if $ctx.trace_enabled_at(level, <$ty as $crate::Trace>::KIND) {
            $ctx.trace_at(level, $ty { $($tokens)* })
        } else {
            Ok::<(), $crate::Error>(())
        }
    }};
}

#[derive(Default)]
pub(crate) struct Recording {
    configs: Vec<TraceConfig>,
    next: usize,
    // Reuse retired shards on subsequent expansion. A ring's total capacity
    // depends on peak parallelism, not the number of resize operations.
    spares: Vec<Vec<Recorder>>,
    pub output: TraceOutput,
}

// Only publish shard numbers, files and workers once the entire replacement
// is ready. Neither a failed resize nor a failed channel change owns old files.
struct PendingShards {
    next: usize,
    groups: Vec<Vec<Recorder>>,
}

impl PendingShards {
    fn new(next: usize, configs: &[TraceConfig], count: usize) -> Result<Self, Error> {
        let mut batch = Self {
            next,
            groups: (0..count)
                .map(|_| Vec::with_capacity(configs.len()))
                .collect(),
        };
        for group in &mut batch.groups {
            for config in configs {
                let shard = batch.next;
                batch.next = shard.checked_add(1).ok_or(Error::Overflow)?;
                group.push(Recorder::new(config.clone(), shard)?);
            }
        }
        Ok(batch)
    }

    fn commit(mut self, recording: &mut Recording) -> Vec<Vec<Recorder>> {
        recording.next = self.next;
        std::mem::take(&mut self.groups)
    }
}

impl Drop for PendingShards {
    fn drop(&mut self) {
        for recorder in self.groups.drain(..).flatten() {
            recorder.discard_unstarted();
        }
    }
}

impl<M: Send> Session<M> {
    pub fn set_trace(&mut self, config: TraceConfig) -> Result<(), Error> {
        self.set_traces(vec![config])
    }

    /// Replace channels only at a safe boundary. Each channel owns its filter
    /// and overflow policy. Multiple matches deliberately produce multiple rows.
    pub fn set_traces(&mut self, configs: Vec<TraceConfig>) -> Result<(), Error> {
        self.check_ready()?;
        for c in &configs {
            c.validate()?;
            if c.filter.nodes.iter().any(|&n| n >= self.plan().names.len()) {
                return Err(Error::Invalid(
                    "trace filter references an unknown node".into(),
                ));
            }
        }
        let pending = PendingShards::new(self.recording.next, &configs, self.workers.len())?;
        self.close_trace()?;
        let shards = pending.commit(&mut self.recording);
        self.recording.configs = configs;
        for (worker, shard) in self.workers.iter_mut().zip(shards) {
            worker.recorder = shard;
        }
        if !self.recording.configs.is_empty() {
            for id in 0..self.plan().names.len() {
                let observer = self
                    .node_mut(id)
                    .unwrap()
                    .observer
                    .get_or_insert_with(Default::default);
                observer.last.clear();
            }
        }
        Ok(())
    }

    pub(crate) fn prepare_shards(&mut self, count: usize) -> Result<(), Error> {
        if self.recording.configs.is_empty() {
            return Ok(());
        }
        let extra = count.saturating_sub(self.workers.len() + self.recording.spares.len());
        let pending = PendingShards::new(self.recording.next, &self.recording.configs, extra)?;
        let shards = pending.commit(&mut self.recording);
        self.recording.spares.extend(shards);
        for worker in self.workers.iter_mut().rev() {
            self.recording
                .spares
                .push(std::mem::take(&mut worker.recorder));
        }
        Ok(())
    }

    pub(crate) fn restore_shards(&mut self) {
        if !self.recording.configs.is_empty() {
            for worker in &mut self.workers {
                worker.recorder = self.recording.spares.pop().unwrap();
            }
        }
    }

    /// Flush all shards, join async writers and release their files.
    pub fn close_trace(&mut self) -> Result<(), Error> {
        self.recording.configs.clear();
        let mut failure = None;
        let shards = self
            .workers
            .iter_mut()
            .map(|w| std::mem::take(&mut w.recorder))
            .chain(self.recording.spares.drain(..));
        for recorder in shards.flatten() {
            match recorder.finish() {
                Ok(out) => self.recording.output.merge(out),
                Err(e) => failure = Some(e),
            }
        }
        if let Some(e) = failure {
            return Err(e);
        }
        Ok(())
    }

    /// Flush the writers and snapshot the retained metadata. The file paths
    /// refer to live shards until close_trace() or resume().
    pub fn trace_snapshot(&mut self) -> Result<TraceOutput, Error> {
        let mut out = self.recording.output.clone();
        for rec in self
            .workers
            .iter_mut()
            .flat_map(|w| &mut w.recorder)
            .chain(self.recording.spares.iter_mut().flatten())
        {
            rec.flush()?;
            out.merge(rec.snapshot());
        }
        Ok(out)
    }
}

#[derive(Default)]
pub(crate) struct Observer {
    order: u64,
    last: Vec<BTreeMap<String, u64>>,
    pub watch: Option<Watch>,
}

/// Lossless stream for a single armed trigger, independent of user sinks.
#[derive(Default)]
pub(crate) struct Watch {
    pub kinds: Vec<String>,
    pub rows: Vec<Record>,
    pub last: BTreeMap<String, u64>,
}

pub(crate) struct Probe<'a> {
    state: &'a mut Observer,
    channels: &'a mut [Recorder],
    id: NodeId,
    now: Tick,
    transaction: Option<EventId>,
    origin: Option<EventId>,
    parents: Vec<EventId>,
}

impl<'a> Probe<'a> {
    fn new(state: &'a mut Observer, channels: &'a mut [Recorder], id: NodeId, now: Tick) -> Self {
        Self {
            state,
            channels,
            id,
            now,
            transaction: None,
            origin: None,
            parents: vec![],
        }
    }

    fn interested(&self, kind: &str) -> bool {
        self.state
            .watch
            .as_ref()
            .is_some_and(|w| w.kinds.iter().any(|k| k == kind))
    }
    fn enabled(&self, kind: &str) -> bool {
        self.enabled_at(0, kind)
    }
    fn enabled_at(&self, level: u8, kind: &str) -> bool {
        self.interested(kind) || self.exports(level, kind)
    }
    fn exports(&self, level: u8, kind: &str) -> bool {
        self.channels
            .iter()
            .any(|r| level <= r.max_level && r.enabled(self.id, self.now, kind))
    }
    fn emit(&mut self, row: Record) -> Result<(), Error> {
        self.emit_at(0, row)
    }
    fn emit_at(&mut self, level: u8, mut row: Record) -> Result<(), Error> {
        if self.interested(&row.kind) {
            // A private subscription must not consume public trace ordinals.
            let export = self.exports(level, &row.kind);
            let rows = &mut self.state.watch.as_mut().unwrap().rows;
            row.order = rows.len() as u64;
            if !export {
                rows.push(row);
                return Ok(());
            }
            rows.push(row.clone());
        }
        row.order = self.state.order;
        self.state.order = self.state.order.checked_add(1).ok_or(Error::Overflow)?;
        if let Some((last, rest)) = self.channels.split_last_mut() {
            for c in rest.iter_mut() {
                if level <= c.max_level && c.enabled(self.id, self.now, &row.kind) {
                    c.record(row.clone())?;
                }
            }
            if level <= last.max_level {
                last.record(row)?;
            }
        }
        Ok(())
    }

    pub(crate) fn begin<M>(
        state: Option<&'a mut Box<Observer>>,
        channels: &'a mut [Recorder],
        id: NodeId,
        now: Tick,
        batch: &[Event<M>],
        clocked: bool,
    ) -> Result<Option<Self>, Error> {
        let Some(state) = state else { return Ok(None) };
        if channels.is_empty() && state.watch.is_none() {
            return Ok(None);
        }
        let mut p = Self::new(state, channels, id, now);
        if let [e] = batch {
            p.origin = Some(e.into());
            p.transaction = e.transaction.or(p.origin);
        }
        if p.enabled("delivery") {
            for e in batch {
                let mut r = Record::delivery(now, e);
                r.transaction = e.transaction.or(r.event);
                p.emit(r)?;
            }
        }
        if clocked && p.enabled("tick") {
            p.emit(Record::new(id, now, "tick").field("batch", batch.len() as u64))?;
        }
        Ok(Some(p))
    }

    pub(crate) fn busy(
        &mut self,
        out: u16,
        dst: NodeId,
        input: u16,
        round: u32,
        until: Tick,
    ) -> Result<(), Error> {
        if self.enabled("busy") {
            let mut r = Record::new(self.id, self.now, "busy").field("until", until);
            r.out = out;
            r.dst = dst;
            r.input = input;
            r.round = round;
            self.tag(&mut r);
            self.emit(r)?;
        }
        Ok(())
    }
    fn tag(&self, r: &mut Record) {
        r.transaction = self.transaction.or(r.event);
        if let Some(id) = self.origin {
            r.parents.push(id);
        }
        r.parents.extend_from_slice(&self.parents);
    }
    pub(crate) fn sent<M>(&mut self, event: &Event<M>, timer: bool) -> Result<(), Error> {
        let kind = if timer { "timer" } else { "send" };
        if self.enabled(kind) {
            let mut r = Record::send(self.now, event);
            r.kind = Cow::Borrowed(kind);
            self.tag(&mut r);
            self.emit(r)?;
        }
        Ok(())
    }
}

pub(crate) fn samples_state<M>(
    node: &Node<M>,
    channels: &[Recorder],
    id: NodeId,
    now: Tick,
) -> bool {
    node.observer.as_ref().is_some_and(|o| {
        o.watch
            .as_ref()
            .is_some_and(|w| w.kinds.iter().any(|k| k == "state"))
            || channels.iter().any(|r| r.enabled(id, now, "state"))
    })
}

pub(crate) fn sample<M>(
    node: &mut Node<M>,
    channels: &mut [Recorder],
    id: NodeId,
    now: Tick,
) -> Result<(), Error> {
    let Some(state) = &mut node.observer else {
        return Ok(());
    };
    let p = Probe::new(state, channels, id, now);
    let watched = p.interested("state");
    let export = p.channels.iter().any(|r| r.enabled(id, now, "state"));
    if !watched && !export {
        return Ok(());
    }
    let mut result = Ok(());
    node.model.inspect(&mut |name, value, _| {
        if result.is_err() {
            return;
        }
        // The trigger baseline starts at arm time. A time-filtered recorder
        // must still see its first sample even if the watch started earlier.
        if watched {
            let w = p.state.watch.as_mut().unwrap();
            if w.last.get(name) != Some(&value) {
                w.last.insert(name.to_owned(), value);
                w.rows.push(Record::state(id, now, name, value));
            }
        }
        if export {
            p.state.last.resize_with(p.channels.len(), BTreeMap::new);
            let order = p.state.order;
            for (rec, last) in p.channels.iter_mut().zip(&mut p.state.last) {
                if !rec.enabled(id, now, "state") || last.get(name) == Some(&value) {
                    continue;
                }
                let Some(next) = order.checked_add(1) else {
                    result = Err(Error::Overflow);
                    return;
                };
                p.state.order = next;
                last.insert(name.to_owned(), value);
                let mut row = Record::state(id, now, name, value);
                row.order = order;
                result = rec.record(row);
                if result.is_err() {
                    return;
                }
            }
        }
    });
    result
}

impl<M> Context<'_, M> {
    pub fn trace_enabled(&self, kind: &str) -> bool {
        self.trace_enabled_at(0, kind)
    }
    pub fn trace_enabled_at(&self, level: u8, kind: &str) -> bool {
        self.probe
            .as_ref()
            .is_some_and(|p| p.enabled_at(level, kind))
    }
    pub fn trace_lazy<T: Trace>(&mut self, make: impl FnOnce() -> T) -> Result<(), Error> {
        if self.trace_enabled(T::KIND) {
            self.trace(make())?;
        }
        Ok(())
    }
    pub fn trace<T: Trace>(&mut self, event: T) -> Result<(), Error> {
        self.trace_at(0, event)
    }
    pub fn trace_at<T: Trace>(&mut self, level: u8, event: T) -> Result<(), Error> {
        if let Some(p) = &mut self.probe
            && p.enabled_at(level, T::KIND)
        {
            if matches!(
                T::KIND,
                "" | "send" | "timer" | "busy" | "state" | "tick" | "delivery"
            ) {
                return Err(Error::Invalid("empty or reserved trace event name".into()));
            }
            let mut row = Record::new(self.id, self.now, T::KIND);
            row.round = self.round;
            event.encode(&mut row);
            p.tag(&mut row);
            p.emit_at(level, row)?;
        }
        Ok(())
    }
    /// Override the cause of subsequent sends and custom rows in this callback.
    /// Use for batching, queued forwarding, multicast and many-to-one joins.
    pub fn trace_cause(&mut self, transaction: EventId, parents: &[EventId]) {
        self.transaction = Some(transaction);
        if let Some(p) = &mut self.probe {
            p.transaction = Some(transaction);
            p.origin = None;
            p.parents.clear();
            p.parents.extend_from_slice(parents);
        }
    }
}
