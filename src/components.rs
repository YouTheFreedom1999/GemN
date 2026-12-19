//! Small, optional building blocks for GemN models.
//!
//! Inspect the current outputs, compute requests, then call `step` once at
//! the owning model's clock edge. State is local to the component. These
//! methods do not schedule events or register implicit kernel callbacks.
use crate::{Error, Tick};
use std::collections::VecDeque;

fn nonzero(n: usize, name: &str) -> Result<(), Error> {
    if n == 0 {
        return Err(Error::Invalid(format!("{name} must be positive")));
    }
    Ok(())
}

/// Bounded FIFO, no fall-through when empty.
#[derive(Clone, Debug)]
pub struct Fifo<T> {
    items: VecDeque<T>,
    depth: usize,
}

impl<T> Fifo<T> {
    pub fn new(depth: usize) -> Result<Self, Error> {
        nonzero(depth, "FIFO depth")?;
        Ok(Self {
            items: VecDeque::new(),
            depth,
        })
    }

    pub fn len(&self) -> usize {
        self.items.len()
    }
    pub fn is_empty(&self) -> bool {
        self.items.is_empty()
    }
    pub fn is_full(&self) -> bool {
        self.len() == self.depth
    }
    pub fn front(&self) -> Option<&T> {
        self.items.front()
    }

    /// Perform both operations atomically, returning the old head if popped.
    /// A full FIFO can accept a replacement when the head leaves this cycle.
    /// On a protocol violation the existing contents are unchanged.
    pub fn step(&mut self, pop: bool, push: Option<T>) -> Result<Option<T>, Error> {
        if pop && self.is_empty() {
            return Err(Error::Model("FIFO underflow".into()));
        }
        if push.is_some() && self.is_full() && !pop {
            return Err(Error::Model("FIFO overflow".into()));
        }
        let head = if pop { self.pop() } else { None };
        if let Some(item) = push {
            self.items.push_back(item);
        }
        Ok(head)
    }

    pub fn push(&mut self, item: T) -> Result<(), Error> {
        self.step(false, Some(item)).map(|_| ())
    }
    pub fn pop(&mut self) -> Option<T> {
        self.items.pop_front()
    }
}

/// Local ledger of capacity reserved for this sender. A returned slot may
/// be reused immediately. Deciding when to consume or restore is model policy.
#[derive(Clone, Debug)]
pub struct Credit {
    capacity: usize,
    balance: usize,
}

impl Credit {
    pub fn new(capacity: usize) -> Result<Self, Error> {
        Self::with_balance(capacity, capacity)
    }

    pub fn with_balance(capacity: usize, balance: usize) -> Result<Self, Error> {
        nonzero(capacity, "credit capacity")?;
        if balance > capacity {
            return Err(Error::Invalid("credits exceed capacity".into()));
        }
        Ok(Self { capacity, balance })
    }

    pub fn available(&self) -> bool {
        self.balance > 0
    }
    pub fn balance(&self) -> usize {
        self.balance
    }

    /// Reject excess returns *before* deducting a simultaneous spend, so a
    /// duplicate return cannot be masked by a send in the same cycle.
    pub fn step(&mut self, returned: usize, spent: usize) -> Result<(), Error> {
        if returned > self.capacity - self.balance {
            return Err(Error::Model("credit overflow".into()));
        }
        self.balance = (self.balance + returned)
            .checked_sub(spent)
            .ok_or_else(|| Error::Model("credit underflow".into()))?;
        Ok(())
    }
    pub fn consume(&mut self, n: usize) -> Result<(), Error> {
        self.step(0, n)
    }
    pub fn restore(&mut self, n: usize) -> Result<(), Error> {
        self.step(n, 0)
    }
}

/// Source-side ready/valid interface. The outstanding payload stays stable
/// until handshake. Its owner decides when to drive ready.
#[derive(Clone, Debug)]
pub struct ReadyValid<T>(Option<T>);

impl<T> Default for ReadyValid<T> {
    fn default() -> Self {
        Self(None)
    }
}

impl<T> ReadyValid<T> {
    pub fn valid(&self) -> bool {
        self.0.is_some()
    }
    pub fn payload(&self) -> Option<&T> {
        self.0.as_ref()
    }

    /// The sender keeps ownership of a rejected offer.
    pub fn offer(&mut self, item: T) -> Result<(), T> {
        if self.valid() {
            return Err(item);
        }
        self.0 = Some(item);
        Ok(())
    }

    pub fn transfer(&mut self, ready: bool) -> Option<T> {
        if ready { self.0.take() } else { None }
    }
}

/// Fixed-latency pipeline with a global stall when its output is blocked.
/// A bubble is represented by None. One step advances all stages together.
#[derive(Clone, Debug)]
pub struct Pipeline<T> {
    stages: VecDeque<Option<T>>,
    count: usize,
}

impl<T> Pipeline<T> {
    pub fn new(depth: usize) -> Result<Self, Error> {
        nonzero(depth, "pipeline depth")?;
        let mut stages = VecDeque::new();
        stages.try_reserve_exact(depth).map_err(|err| {
            Error::Invalid(format!("cannot allocate pipeline depth {depth}: {err}"))
        })?;
        stages.resize_with(depth, || None);
        Ok(Self { stages, count: 0 })
    }

    pub fn output(&self) -> Option<&T> {
        self.stages.front().and_then(Option::as_ref)
    }
    pub fn is_empty(&self) -> bool {
        self.count == 0
    }
    pub fn input_ready(&self, output_ready: bool) -> bool {
        output_ready || self.output().is_none()
    }

    /// Returns the payload leaving this edge, or None on a bubble or stall.
    /// Err(item) gives the unaccepted input back to its owner during a stall.
    pub fn step(&mut self, input: Option<T>, output_ready: bool) -> Result<Option<T>, T> {
        if !self.input_ready(output_ready) {
            return match input {
                Some(value) => Err(value),
                None => Ok(None),
            };
        }
        let outgoing = self.stages.pop_front().flatten();
        self.count -= usize::from(outgoing.is_some());
        self.count += usize::from(input.is_some());
        self.stages.push_back(input);
        Ok(outgoing)
    }
}

/// One synchronous read port and one write port. An address collision reads
/// the pre-write word. A cycle without a read clears the output valid bit.
#[derive(Clone, Debug)]
pub struct Sram<T> {
    cells: Vec<T>,
    output: Option<T>,
}

impl<T: Clone> Sram<T> {
    pub fn new(words: usize, initial: T) -> Result<Self, Error> {
        nonzero(words, "SRAM size")?;
        let mut cells = Vec::new();
        cells.try_reserve_exact(words).map_err(|err| {
            Error::Invalid(format!("cannot allocate SRAM of {words} words: {err}"))
        })?;
        cells.resize(words, initial);
        Ok(Self {
            cells,
            output: None,
        })
    }

    pub fn output(&self) -> Option<&T> {
        self.output.as_ref()
    }
    pub fn step(&mut self, read: Option<usize>, write: Option<(usize, T)>) -> Result<(), Error> {
        let size = self.cells.len();
        if read.is_some_and(|i| i >= size) || write.as_ref().is_some_and(|(i, _)| *i >= size) {
            return Err(Error::Model(format!(
                "SRAM address out of range (size {size})"
            )));
        }
        self.output = read.map(|i| self.cells[i].clone());
        if let Some((i, value)) = write {
            self.cells[i] = value;
        }
        Ok(())
    }
}

#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub enum Policy {
    Fixed,
    RoundRobin,
}

/// Single-output arbiter. For multi-output grants, test *all* required
/// resources before committing any selection.
#[derive(Clone, Debug)]
pub struct Arbiter {
    policy: Policy,
    inputs: usize,
    first: usize,
}

impl Arbiter {
    pub fn new(inputs: usize, policy: Policy) -> Result<Self, Error> {
        nonzero(inputs, "arbiter input count")?;
        Ok(Self {
            policy,
            inputs,
            first: 0,
        })
    }
    /// A combinational read, safe to call repeatedly before committing.
    pub fn select(&self, requests: &[bool]) -> Result<Option<usize>, Error> {
        if requests.len() != self.inputs {
            return Err(Error::Model("arbiter input count mismatch".into()));
        }
        Ok((self.first..self.inputs)
            .chain(0..self.first)
            .find(|&i| requests[i]))
    }

    /// Move priority only on an accepted grant.
    pub fn step(&mut self, requests: &[bool], ready: bool) -> Result<Option<usize>, Error> {
        let selected = self.select(requests)?.filter(|_| ready);
        if let Some(winner) = selected
            && self.policy == Policy::RoundRobin
        {
            self.first = (winner + 1) % self.inputs;
        }
        Ok(selected)
    }
}

/// A one-shot local deadline. Schedule a matching notification through Context.
/// Re-arming or cancelling leaves old notifications harmless.
#[derive(Clone, Debug, Default)]
pub struct Timer(Option<Tick>);

impl Timer {
    pub fn deadline(&self) -> Option<Tick> {
        self.0
    }
    pub fn at(&mut self, at: Tick) {
        self.0 = Some(at);
    }
    pub fn after(&mut self, now: Tick, delay: Tick) -> Result<Tick, Error> {
        let at = now.checked_add(delay).ok_or(Error::Overflow)?;
        self.at(at);
        Ok(at)
    }
    pub fn cancel(&mut self) {
        self.0 = None;
    }
    pub fn fire(&mut self, now: Tick) -> bool {
        if self.0.is_some_and(|due| due <= now) {
            self.cancel();
            return true;
        }
        false
    }
}

// Component views are read-only to keep the queue, credit and arbitration
// invariants inside their owners. Do not require Debug/Clone on payloads.
macro_rules! component_view {
    ($name:ident $(<$t:ident>)?, $this:ident, $( $field:literal => $value:expr ),+ $(,)?) => {
        impl $(<$t>)? crate::debug::Inspect for $name $(<$t>)? {
            fn visit(&self,name:&str, out:&mut dyn FnMut(&str,u64,bool)){
                let $this=self;
                $(out(&format!("{}.{}",name,$field),$value as u64,false);)+
            }
        }
    };
}
component_view!(Fifo<T>,q,"depth"=>q.len(),"capacity"=>q.depth,"full"=>q.is_full());
component_view!(Credit,c,"balance"=>c.balance(),"capacity"=>c.capacity);
component_view!(ReadyValid<T>,x,"valid"=>x.valid());
component_view!(Pipeline<T>,p,"count"=>p.count,"capacity"=>p.stages.len());
component_view!(Sram<T>,s,"words"=>s.cells.len(),"valid"=>s.output.is_some());
component_view!(Arbiter,a,"first"=>a.first);
component_view!(Timer,t,"armed"=>t.0.is_some(),"deadline"=>t.0.unwrap_or_default());
