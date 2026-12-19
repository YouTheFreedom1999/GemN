use crate::{Error, Event, NodeId, Port, Tick};
use std::collections::BTreeMap;

/// A directed link. Latency is propagation time, excluding serialization.
#[derive(Debug, Copy, Clone)]
pub struct Link {
    latency: Tick,
    rate: Option<u64>,
}
impl Link {
    pub const fn new(latency: Tick) -> Self {
        Self {
            latency,
            rate: None,
        }
    }
    pub const fn limited(latency: Tick, bytes_per_tick: u64) -> Self {
        Self {
            latency,
            rate: Some(bytes_per_tick),
        }
    }
}

// Owned by the sending model's domain. Serialization state is never shared
// with a receiving worker, even for a local connection.
pub(super) struct Route {
    pub dst: NodeId,
    pub input: Port,
    link: Link,
    free_at: Tick,
}
impl Route {
    pub fn new(dst: NodeId, input: Port, link: Link) -> Result<Self, Error> {
        if link.rate == Some(0) {
            return Err(Error::Invalid("link bandwidth cannot be zero".into()));
        }
        link.latency
            .checked_add(u64::from(link.rate.is_some()))
            .ok_or(Error::Overflow)?;
        Ok(Self {
            dst,
            input,
            link,
            free_at: 0,
        })
    }
    pub fn minimum(&self) -> Tick {
        self.link.latency + u64::from(self.link.rate.is_some())
    }

    fn reserve(&mut self, now: Tick, bytes: u64) -> Result<Tick, Error> {
        if bytes == 0 {
            return Err(Error::Invalid("send_bytes needs at least one byte".into()));
        }
        let duration = self.link.rate.map_or(0, |rate| bytes.div_ceil(rate));
        let end = now
            .max(self.free_at)
            .checked_add(duration)
            .ok_or(Error::Overflow)?;
        let arrival = end.checked_add(self.link.latency).ok_or(Error::Overflow)?;
        self.free_at = end;
        Ok(arrival)
    }
}

/// Borrowed only for a single callback. A zero-delay event is never recursive.
pub struct Context<'a, M> {
    pub(super) now: Tick,
    pub(super) round: u32,
    pub(super) id: NodeId,
    pub(super) seq: &'a mut u64,
    pub(super) outputs: &'a mut BTreeMap<Port, Route>,
    pub(super) pending: &'a mut Vec<Event<M>>,
}
impl<M> Context<'_, M> {
    pub fn id(&self) -> NodeId {
        self.id
    }
    pub fn now(&self) -> Tick {
        self.now
    }
    pub fn round(&self) -> u32 {
        self.round
    }

    pub fn send(&mut self, out: Port, payload: M) -> Result<(), Error> {
        self.send_bytes(out, 1, payload)
    }
    pub fn send_bytes(&mut self, out: Port, bytes: u64, payload: M) -> Result<(), Error> {
        let r = self
            .outputs
            .get_mut(&out)
            .ok_or_else(|| Error::Invalid(format!("{}:{out} is not connected", self.id)))?;
        let at = r.reserve(self.now, bytes)?;
        let (dst, input) = (r.dst, r.input);
        self.schedule(at, dst, input, out, payload)
    }
    /// Schedule an event on this node's input without consuming link bandwidth.
    pub fn after(&mut self, delay: Tick, input: Port, payload: M) -> Result<(), Error> {
        let at = self.now.checked_add(delay).ok_or(Error::Overflow)?;
        self.schedule(at, self.id, input, input, payload)
    }

    fn schedule(
        &mut self,
        at: Tick,
        dst: NodeId,
        input: Port,
        out: Port,
        payload: M,
    ) -> Result<(), Error> {
        let round = if at == self.now {
            self.round.checked_add(1).ok_or(Error::Overflow)?
        } else {
            0
        };
        let seq = *self.seq;
        *self.seq = seq.checked_add(1).ok_or(Error::Overflow)?;
        self.pending.push(Event {
            at,
            round,
            src: Some(self.id),
            dst,
            input,
            out,
            seq,
            payload,
        });
        Ok(())
    }
}
