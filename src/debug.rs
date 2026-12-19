//! Explicit paused-state inspection. No raw pointers or host-thread order in the API.
use crate::{Error, NodeId, Reg, Session, Tick};
use std::collections::BTreeMap;
use std::panic::{AssertUnwindSafe, catch_unwind};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Field {
    pub value: u64,
    pub writable: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Edit {
    pub tick: Tick,
    pub node: NodeId,
    pub field: String,
    pub before: u64,
    pub after: u64,
}

#[derive(Default)]
pub(crate) struct DebugState {
    edits: Vec<Edit>,
}

impl<M: Send> Session<M> {
    pub fn inspect(&self, id: NodeId) -> Result<BTreeMap<String, Field>, Error> {
        let node = self
            .node(id)
            .ok_or_else(|| Error::Invalid(format!("unknown model {id}")))?;
        let mut fields = BTreeMap::new();
        let mut duplicate = false;
        catch_unwind(AssertUnwindSafe(|| {
            node.model.inspect(&mut |name, value, writable| {
                duplicate |= fields
                    .insert(name.to_owned(), Field { value, writable })
                    .is_some();
            });
        }))
        .map_err(|_| Error::Model(format!("inspect panicked for model {id}")))?;
        if duplicate {
            return Err(Error::Invalid("duplicate inspect field".into()));
        }
        Ok(fields)
    }

    /// Apply one validated edit between ticks and schedule the next legal edge.
    pub fn modify(&mut self, id: NodeId, field: &str, value: u64) -> Result<(), Error> {
        self.check_ready()?;
        let before = self
            .inspect(id)?
            .get(field)
            .filter(|f| f.writable)
            .ok_or_else(|| Error::Invalid(format!("unknown or read-only field {field}")))?
            .value;
        let tick = self.now();
        let node = self.node_mut(id).unwrap();
        if let Some(period) = node.setup.period {
            crate::clock::edge(tick, period)?;
        }
        // A validation error precedes mutation by contract. A panic can leave
        // partial state, so only allow inspection after an interrupted write.
        match catch_unwind(AssertUnwindSafe(|| node.model.debug_write(field, value))) {
            Ok(result) => result?,
            Err(_) => {
                self.poisoned = true;
                return Err(Error::Model(format!("debug_write panicked for model {id}")));
            }
        }
        // A hand-written register can mask or clear bits on write. Keep the
        // session stopped if the committed value cannot be read back.
        self.poisoned = true;
        let after = self
            .inspect(id)?
            .get(field)
            .ok_or_else(|| Error::Model(format!("field {field} disappeared after write")))?
            .value;
        self.poisoned = false;
        self.wake_after_write(id)?;
        self.debug.edits.push(Edit {
            tick,
            node: id,
            field: field.into(),
            before,
            after,
        });
        Ok(())
    }
    pub fn edits(&self) -> &[Edit] {
        &self.debug.edits
    }

    #[cfg(not(feature = "trace"))]
    pub fn close_trace(&mut self) -> Result<(), Error> {
        Ok(())
    }
}

/// Value representation for scalar state, including booleans and registers.
pub trait Value {
    fn bits(&self) -> u64;
}
pub trait Writable: Value {
    fn set(&mut self, value: u64) -> Result<(), Error>;
}
macro_rules! scalars {
    ($($t:ty),*) => {$(
        impl Value for $t {fn bits(&self)->u64{*self as u64}}
        impl Writable for $t {
            fn set(&mut self, value:u64)->Result<(),Error>{
                *self=Self::try_from(value).map_err(|_| Error::Overflow)?;
                Ok(())
            }
        }
    )*};
}
scalars!(u8, u16, u32, u64, usize);
impl Value for bool {
    fn bits(&self) -> u64 {
        u64::from(*self)
    }
}
impl Writable for bool {
    fn set(&mut self, value: u64) -> Result<(), Error> {
        *self = match value {
            0 => false,
            1 => true,
            _ => return Err(Error::Invalid("expected 0 or 1".into())),
        };
        Ok(())
    }
}
impl<T: Value> Value for Reg<T> {
    fn bits(&self) -> u64 {
        self.get().bits()
    }
}
impl<T: Writable + Clone> Writable for Reg<T> {
    fn set(&mut self, value: u64) -> Result<(), Error> {
        let mut v = self.get().clone();
        v.set(value)?;
        *self = Reg::new(v);
        Ok(())
    }
}

pub trait Inspect {
    fn visit(&self, name: &str, out: &mut dyn FnMut(&str, u64, bool));
}
impl<T: Value> Inspect for T {
    fn visit(&self, name: &str, out: &mut dyn FnMut(&str, u64, bool)) {
        out(name, self.bits(), false)
    }
}
impl<T: Inspect, const N: usize> Inspect for [T; N] {
    fn visit(&self, name: &str, out: &mut dyn FnMut(&str, u64, bool)) {
        for (i, x) in self.iter().enumerate() {
            x.visit(&format!("{name}[{i}]"), out);
        }
    }
}
pub trait Schema {
    fn fields(&self, out: &mut dyn FnMut(&str, u64, bool));
    fn change(&mut self, name: &str, value: u64) -> Result<(), Error>;
}

/// Forward a derived schema from an existing Model implementation.
#[macro_export]
macro_rules! schema {
    () => {
        fn inspect(&self, visit: &mut dyn FnMut(&str, u64, bool)) {
            $crate::debug::Schema::fields(self, visit)
        }
        fn debug_write(&mut self, name: &str, value: u64) -> Result<(), $crate::Error> {
            $crate::debug::Schema::change(self, name, value)
        }
    };
}
