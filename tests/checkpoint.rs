use gemn::{
    Error,
    checkpoint::{Catalog, Reservation},
};

#[test]
fn admission_rejects_overcommit_before_starting_work() {
    assert!(Catalog::<()>::new(0, None).is_err());
    assert!(Catalog::<()>::new(1, Some(0)).is_err());
    let mut slots = Catalog::new(3, Some(50)).unwrap();
    let mut reserve = Reservation {
        pinned: true,
        bytes: 20,
    };
    let pinned = slots.save_with(5, reserve, || Ok("boot")).unwrap();
    reserve.pinned = false;
    let other = slots.save_with(6, reserve, || Ok("old")).unwrap();
    assert_eq!(slots.before_or_at(4), None);
    assert_eq!(*slots.before_or_at(5).unwrap().1, "boot");
    assert_eq!(*slots.before_or_at(6).unwrap().1, "old");

    reserve.bytes = 31;
    assert!(matches!(
        slots.save_with(7, reserve, || panic!("budget not enforced")),
        Err(Error::Limit(_))
    ));
    assert!(
        slots
            .save_with(8, Reservation::default(), || panic!("missing estimate"))
            .is_err()
    );
    reserve.bytes = 25;
    assert!(
        slots
            .save_with(9, reserve, || Err(Error::Worker("backend fault".into())))
            .is_err()
    );
    assert_eq!(
        slots.list().map(|s| s.id).collect::<Vec<_>>(),
        [pinned, other]
    );
    let replacement = slots.save_with(10, reserve, || Ok("new")).unwrap();
    assert_eq!(
        slots.list().map(|s| s.id).collect::<Vec<_>>(),
        [pinned, replacement]
    );
    slots.pin(replacement, true).unwrap();
    assert!(
        slots
            .save_with(11, reserve, || panic!("all pinned"))
            .is_err()
    );
    slots.pin(pinned, false).unwrap();
    slots.save_with(11, reserve, || Ok("newer")).unwrap();
    assert!(slots.remove(pinned).is_err());
    assert!(slots.pin(pinned, true).is_err());
    slots.remove(replacement).unwrap();
    assert_eq!(slots.list().count(), 1);
}

#[test]
fn tiered_retention_keeps_distinct_ages_and_latest_tie() {
    let mut slots = Catalog::new(4, None).unwrap();
    for t in [1, 60, 61, 90, 100] {
        slots
            .save_with(t, Reservation::default(), || Ok(t))
            .unwrap();
    }
    // Age 99 and 10 are unique. Age 40 shares its bucket with age 39.
    assert_eq!(
        slots.list().map(|e| e.tick).collect::<Vec<_>>(),
        [1, 61, 90, 100]
    );
    let newest = slots
        .save_with(100, Reservation::default(), || Ok(101))
        .unwrap();
    let (info, value) = slots.before_or_at(100).unwrap();
    assert_eq!(info.id, newest);
    assert_eq!(*value, 101);
}

#[test]
fn same_tick_replacement_preserves_the_only_earlier_recovery_point() -> Result<(), Error> {
    let mut slots = Catalog::new(2, None)?;
    let boot = slots.save_with(0, Reservation::default(), || Ok("boot"))?;
    slots.save_with(10, Reservation::default(), || Ok("before edit"))?;
    let edited = slots.save_with(10, Reservation::default(), || Ok("after edit"))?;

    assert_eq!(slots.before_or_at(9).map(|(info, _)| info.id), Some(boot));
    assert_eq!(slots.before_or_at(10).unwrap().0.id, edited);
    Ok(())
}

#[test]
fn multi_eviction_releases_resources_only_after_a_successful_retry() -> Result<(), Error> {
    use std::rc::Rc;

    let mut slots = Catalog::new(3, Some(u64::MAX))?;
    let one = Reservation {
        bytes: 1,
        pinned: false,
    };
    let pinned = slots.save_with(0, one, || Ok(Rc::new(())))?;
    slots.pin(pinned, true)?;
    let mut old = Vec::new();
    for tick in [1, 2] {
        let image = Rc::new(());
        old.push(Rc::downgrade(&image));
        slots.save_with(tick, one, || Ok(image))?;
    }
    // The transient sum exceeds u64::MAX. Both unpinned images must go.
    let large = Reservation {
        bytes: u64::MAX - 1,
        ..one
    };
    let failed = slots.save_with(3, large, || Err(Error::Worker("capture failed".into())));
    assert!(matches!(failed, Err(Error::Worker(_))));
    assert!(old.iter().all(|image| image.upgrade().is_some()));
    let id = slots.save_with(3, large, || {
        assert!(old.iter().all(|image| image.upgrade().is_some()));
        Ok(Rc::new(()))
    })?;
    assert_eq!(id, 4);
    assert_eq!(slots.list().map(|s| s.id).collect::<Vec<_>>(), [pinned, id]);
    assert!(old.iter().all(|image| image.upgrade().is_none()));
    Ok(())
}

#[test]
fn platform_and_live_thread_guards() {
    #[cfg(not(all(feature = "fork", target_os = "linux")))]
    assert_eq!(
        gemn::checkpoint::check_process().unwrap_err().kind(),
        std::io::ErrorKind::Unsupported
    );
    #[cfg(all(feature = "fork", target_os = "linux"))]
    std::thread::scope(|scope| {
        let (tx, rx) = std::sync::mpsc::channel::<()>();
        scope.spawn(move || rx.recv());
        assert!(gemn::checkpoint::check_process().is_err());
        drop(tx);
    });
}
