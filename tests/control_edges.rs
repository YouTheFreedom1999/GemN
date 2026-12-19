use gemn::{Error, Model, Options, Placement, Session, Simulation};

// Model a clear-on-write status register, including faults in hand-written callbacks.
struct Status(u64);
impl Model<u8> for Status {
    fn inspect(&self, out: &mut dyn FnMut(&str, u64, bool)) {
        assert_ne!(self.0, 0, "failed readback");
        out("status", self.0, true);
    }
    fn debug_write(&mut self, _: &str, mask: u64) -> Result<(), Error> {
        if mask > 0xff {
            return Err(Error::Invalid("mask too wide".into()));
        }
        self.0 &= !mask;
        assert_ne!(mask, 1, "write interrupted after changing state");
        Ok(())
    }
}

fn session() -> Session<u8> {
    let mut sim = Simulation::new();
    sim.add("status", Placement::new(0, 0), Status(0xff));
    sim.start(Options::default()).unwrap()
}

#[test]
fn edit_history_matches_register_readback() {
    let mut s = session();
    assert!(s.modify(0, "status", 0x100).is_err());
    assert!(s.edits().is_empty());
    s.modify(0, "status", 0x0f).unwrap();
    assert_eq!(s.edits()[0].before, 0xff);
    assert_eq!(s.edits()[0].after, s.inspect(0).unwrap()["status"].value);
    s.step().unwrap();
}

#[test]
fn interrupted_write_cannot_resume_partial_state() {
    let mut s = session();
    assert!(s.modify(0, "status", 1).is_err());
    assert_eq!(s.inspect(0).unwrap()["status"].value, 0xfe);
    assert!(s.edits().is_empty());
    assert!(s.step().is_err());
}

#[test]
fn failed_readback_cannot_resume_partial_state() {
    let mut s = session();
    assert!(s.modify(0, "status", 0xff).is_err());
    assert!(s.inspect(0).is_err());
    assert!(s.edits().is_empty());
    assert!(s.step().is_err());
}
