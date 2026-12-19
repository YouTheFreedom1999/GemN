use crate::{Error, Event, NodeId, Port, Setup, Tick};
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
    last_edge: Tick,
    free_at: Tick,
}
impl Route {
    pub fn new(
        dst: NodeId,
        input: Port,
        link: Link,
        dst_period: Option<Tick>,
    ) -> Result<Self, Error> {
        if link.rate == Some(0) {
            return Err(Error::Invalid("link bandwidth cannot be zero".into()));
        }
        link.latency
            .checked_add(u64::from(link.rate.is_some()))
            .ok_or(Error::Overflow)?;
        // Reject unsampleable arrivals on the sender, before consuming a
        // sequence number or bandwidth. Zero periods fail topology validation.
        let last_edge = match dst_period {
            None | Some(0) => Tick::MAX,
            Some(period) => Tick::MAX - Tick::MAX % period,
        };
        Ok(Self {
            dst,
            input,
            link,
            last_edge,
            free_at: 0,
        })
    }
    pub fn minimum(&self) -> Tick {
        self.link.latency + u64::from(self.link.rate.is_some())
    }

    fn timing(&self, now: Tick, bytes: u64) -> Result<(Tick, Tick), Error> {
        let duration = self.link.rate.map_or(0, |rate| bytes.div_ceil(rate));
        let end = now.checked_add(duration).ok_or(Error::Overflow)?;
        let arrival = end.checked_add(self.link.latency).ok_or(Error::Overflow)?;
        if arrival > self.last_edge {
            return Err(Error::Overflow);
        }
        Ok((end, arrival))
    }
}

/// Borrowed only for a single callback. A zero-delay event is never recursive.
pub struct Context<'a, M> {
    pub(super) now: Tick,
    #[cfg(feature = "trace")]
    pub(crate) transaction: Option<crate::trace::EventId>,
    #[cfg(feature = "trace")]
    pub(crate) probe: Option<crate::observe::Probe<'a>>,
    pub(super) round: u32,
    pub(super) id: NodeId,
    pub(super) seq: &'a mut u64,
    pub(super) outputs: &'a mut BTreeMap<Port, Route>,
    pub(super) setup: &'a Setup,
    pub(super) pins: &'a BTreeMap<Port, u64>,
    pub(super) wake: &'a mut Vec<Tick>,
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

    pub fn pin(&self, input: Port) -> Result<u64, Error> {
        self.pins
            .get(&input)
            .copied()
            .ok_or_else(|| Error::Invalid(format!("missing wire input {}:{input}", self.id)))
    }
    pub fn period(&self) -> Tick {
        self.setup.period.unwrap_or(1)
    }
    /// Request another tick without constructing a message.
    pub fn keep_active(&mut self) -> Result<(), Error> {
        let period = self
            .setup
            .period
            .ok_or_else(|| Error::Invalid("keep_active requires a clock".into()))?;
        self.wake
            .push(self.now.checked_add(period).ok_or(Error::Overflow)?);
        Ok(())
    }
    pub fn ready_at(&self, out: Port) -> Result<Tick, Error> {
        self.outputs
            .get(&out)
            .map(|r| r.free_at.max(self.now))
            .ok_or_else(|| Error::Invalid(format!("{}:{out} is not connected", self.id)))
    }
    pub fn ready(&self, out: Port) -> Result<bool, Error> {
        Ok(self.ready_at(out)? == self.now)
    }

    pub fn send(&mut self, out: Port, payload: M) -> Result<(), Error> {
        self.send_bytes(out, 1, payload)
    }

    /// A busy link is a model error for an unconditional send. Use
    /// try_send_bytes to retain ownership and retry under backpressure.
    pub fn send_bytes(&mut self, out: Port, bytes: u64, payload: M) -> Result<(), Error> {
        match self.try_send_bytes(out, bytes, payload)? {
            Ok(()) => Ok(()),
            Err(_) => Err(Error::Busy {
                node: self.id,
                out,
                until: self.ready_at(out)?,
            }),
        }
    }

    /// Ok(Err(payload)) returns the unmodified message when the link is busy.
    /// No event, reservation or sequence number is consumed on refusal.
    pub fn try_send_bytes(
        &mut self,
        out: Port,
        bytes: u64,
        payload: M,
    ) -> Result<Result<(), M>, Error> {
        let route = self
            .outputs
            .get_mut(&out)
            .ok_or_else(|| Error::Invalid(format!("{}:{out} is not connected", self.id)))?;
        if bytes == 0 {
            return Err(Error::Invalid("send_bytes needs at least one byte".into()));
        }
        if route.free_at > self.now {
            #[cfg(feature = "trace")]
            if let Some(p) = &mut self.probe {
                p.busy(out, route.dst, route.input, self.round, route.free_at)?;
            }
            return Ok(Err(payload));
        }
        // Validate *all* deadlines before committing bandwidth. A caller can
        // handle a failed send without observing a phantom reservation.
        let (end, at) = route.timing(self.now, bytes)?;
        let wake = if end > self.now && self.setup.watch.contains(&out) {
            Some(crate::clock::edge(end, self.setup.period.unwrap())?)
        } else {
            None
        };
        let (dst, input) = (route.dst, route.input);
        self.schedule(at, dst, input, out, payload, false)?;
        self.outputs.get_mut(&out).unwrap().free_at = end;
        if let Some(t) = wake {
            self.wake.push(t);
        }
        Ok(Ok(()))
    }
    /// Timer on input zero in units of the local clock.
    pub fn after_cycles(&mut self, cycles: Tick, payload: M) -> Result<(), Error> {
        self.after(
            cycles.checked_mul(self.period()).ok_or(Error::Overflow)?,
            0,
            payload,
        )
    }
    /// Absolute simulation timestamp on input zero.
    pub fn at(&mut self, at: Tick, payload: M) -> Result<(), Error> {
        self.schedule(at, self.id, 0, 0, payload, true)
    }
    /// Schedule an event on this node's input without consuming link bandwidth.
    pub fn after(&mut self, delay: Tick, input: Port, payload: M) -> Result<(), Error> {
        let at = self.now.checked_add(delay).ok_or(Error::Overflow)?;
        self.schedule(at, self.id, input, input, payload, true)
    }

    fn schedule(
        &mut self,
        at: Tick,
        dst: NodeId,
        input: Port,
        out: Port,
        payload: M,
        _timer: bool,
    ) -> Result<(), Error> {
        if at < self.now || (at == self.now && self.setup.period.is_some()) {
            return Err(Error::Invalid(format!(
                "invalid deadline {at} from {} at tick {}",
                self.id, self.now
            )));
        }
        // A local timer must be representable on its sampling edge.
        if dst == self.id
            && let Some(period) = self.setup.period
        {
            crate::clock::edge(at, period)?;
        }
        let round = if at == self.now {
            self.round.checked_add(1).ok_or(Error::Overflow)?
        } else {
            0
        };
        let seq = *self.seq;
        let next = seq.checked_add(1).ok_or(Error::Overflow)?;
        let event = Event {
            at,
            round,
            src: Some(self.id),
            dst,
            input,
            out,
            seq,
            payload,
            #[cfg(feature = "trace")]
            transaction: self.transaction.or(Some(crate::trace::EventId {
                src: Some(self.id),
                seq,
            })),
        };
        #[cfg(feature = "trace")]
        if let Some(p) = &mut self.probe {
            p.sent(&event, _timer)?;
        }
        *self.seq = next;
        self.pending.push(event);
        Ok(())
    }
}
