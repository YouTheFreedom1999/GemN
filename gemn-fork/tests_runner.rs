//! A standalone executable, not a libtest worker. Run via
//! cargo test --locked --features fork --test checkpoint_runner

#[cfg(not(target_os = "linux"))]
fn main() {
    assert_eq!(
        gemn::checkpoint::check_process().unwrap_err().kind(),
        std::io::ErrorKind::Unsupported
    );
    println!("fork runner: platform guard passed, Linux test not run");
}

#[cfg(target_os = "linux")]
fn main() -> Result<(), gemn::Error> {
    use gemn::{
        Context, Error, Event, Link, Model, Options, Placement, Simulation,
        checkpoint::{Checkpoints, Reservation, check_process, fork},
    };

    // The guard must reject an extra live thread before any fork syscall.
    std::thread::scope(|scope| {
        let (tx, rx) = std::sync::mpsc::channel::<()>();
        scope.spawn(move || rx.recv());
        assert!(check_process().is_err());
        drop(tx);
    });

    // Even a partially prepared, rejected resource must be reattached.
    struct Refuse(bool);
    impl Model<u64> for Refuse {
        fn prepare_checkpoint(&mut self) -> Result<(), Error> {
            Err(Error::Model("cannot release live device".into()))
        }
        fn after_checkpoint(&mut self) -> Result<(), Error> {
            if self.0 {
                return Err(Error::Model("cannot reopen".into()));
            }
            Ok(())
        }
    }
    for fail in [false, true] {
        let mut s = Simulation::new();
        s.add("refuse", Placement::new(0, 0), Refuse(fail));
        let mut s = s.start(Options::default())?;
        let mut images = Checkpoints::new(1, None)?;
        assert!(
            images
                .save(
                    &mut s,
                    Reservation::default(),
                    || panic!("must not fork"),
                    |_, _| Ok(())
                )
                .is_err()
        );
        assert_eq!(images.list().count(), 0);
        assert_eq!(s.step().is_err(), fail);
    }
    struct Send;
    impl Model<u64> for Send {
        fn on_event(&mut self, ctx: &mut Context<u64>, batch: &[Event<u64>]) -> Result<(), Error> {
            ctx.send(0, batch[0].payload)
        }
    }

    struct Counter {
        value: u64,
        external: u64,
    }
    impl Model<u64> for Counter {
        fn on_event(&mut self, _: &mut Context<u64>, batch: &[Event<u64>]) -> Result<(), Error> {
            assert_ne!(self.external, 0);
            self.value += batch.iter().map(|e| e.payload).sum::<u64>();
            Ok(())
        }
        fn prepare_checkpoint(&mut self) -> Result<(), Error> {
            assert_eq!(self.external, 1);
            self.external = 0;
            Ok(())
        }
        fn after_checkpoint(&mut self) -> Result<(), Error> {
            assert_eq!(self.external, 0);
            self.external = 1;
            Ok(())
        }
        fn after_restore(&mut self) -> Result<(), Error> {
            assert_eq!(self.external, 0);
            self.external = 2;
            Ok(())
        }
        fn inspect(&self, visit: &mut dyn FnMut(&str, u64, bool)) {
            visit("value", self.value, false);
            visit("external", self.external, false);
        }
    }

    let mut sim = Simulation::new();
    let src = sim.add("src", Placement::new(0, 0), Send);
    let dst = sim.add(
        "dst",
        Placement::new(1, 0),
        Counter {
            value: 0,
            external: 1,
        },
    );
    sim.connect(src, 0, dst, 0, Link::new(5))?;
    sim.inject(src, 0, 0, 11)?;
    let mut session = sim.start(Options {
        workers: 2,
        ..Options::default()
    })?;
    let mut snapshots = Checkpoints::new(2, None)?;
    // A live service must block capture even after successful model preparation.
    std::thread::scope(|scope| {
        let (tx, rx) = std::sync::mpsc::channel::<()>();
        scope.spawn(move || rx.recv());
        let result = snapshots.save(
            &mut session,
            Reservation::default(),
            || panic!("thread gate was bypassed"),
            |_, _| Ok(()),
        );
        assert!(matches!(result, Err(Error::Worker(_))));
        drop(tx);
    });
    assert_eq!(session.inspect(dst)?["external"].value, 1);
    assert_eq!(snapshots.list().count(), 0);
    #[cfg(feature = "trace")]
    let directory = {
        let directory = std::env::temp_dir().join(format!(
            "gemn-fork-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir(&directory).unwrap();
        session.set_trace(gemn::trace::TraceConfig::async_file(&directory, 16, 2))?;
        directory
    };
    let mut ids = Vec::new();
    for boundary in [3, 6] {
        session.run_until(boundary)?;
        let original = if boundary == 3 { 0 } else { 11 };
        assert_eq!(session.inspect(dst)?["value"].value, original);
        let id = snapshots.save(
            &mut session,
            Reservation::default(),
            // SAFETY: this minimal executable owns its process and children.
            // Workers are joined, no background services or foreign state.
            || unsafe { fork() },
            move |branch, request| {
                assert_eq!(branch.now(), boundary);
                assert_eq!(branch.inspect(dst)?["external"].value, 2);
                assert_eq!(branch.inspect(dst)?["value"].value, original);
                branch.resize(1 + request as usize % 2)?;
                branch.inject(dst, 0, 6, request)?;
                branch.run_until(7)?;
                assert_eq!(branch.inspect(dst)?["value"].value, 11 + request);
                if request == 13 {
                    return Err(Error::Model("expected branch failure".into()));
                }
                Ok(())
            },
        )?;
        ids.push(id);
        assert_eq!(session.inspect(dst)?["external"].value, 1);
    }
    snapshots.replay(ids[0], 1)?;
    assert!(snapshots.replay(ids[0], 13).is_err());
    snapshots.replay(ids[0], 2)?;
    // The newer image holds a duplicate of the older control descriptor.
    snapshots.remove(ids[0])?;
    snapshots.replay(ids[1], 3)?;
    drop(snapshots);
    if let Ok(children) = std::fs::read_to_string("/proc/thread-self/children") {
        assert!(children.trim().is_empty(), "unreaped child: {children}");
    }
    assert_eq!(session.inspect(dst)?["value"].value, 11);
    assert_eq!(session.resume()?.events, 2);
    #[cfg(feature = "trace")]
    {
        assert!(directory.read_dir().unwrap().next().is_some());
        std::fs::remove_dir_all(directory).unwrap();
    }
    println!(
        "fork runner passed: two images, three replays, one intentional failure, parent isolated"
    );
    Ok(())
}
