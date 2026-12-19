//! Fork is an opt-in boundary in a dedicated, single-threaded Linux process.
//! The unsafe entry point is intentionally left to the executable, never the
//! simulator library. The parked process never executes model/user callbacks.

use std::io;

/// Reject unsupported OSes, unknown thread counts and active thread pools.
pub fn check_process() -> io::Result<()> {
    if !cfg!(target_os = "linux") {
        return Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "fork checkpoints require Linux",
        ));
    }
    let tasks = std::fs::read_dir("/proc/self/task")?.collect::<io::Result<Vec<_>>>()?;
    if tasks.len() != 1 {
        return Err(io::Error::other(
            "fork checkpoints require exactly one live thread",
        ));
    }
    Ok(())
}

#[cfg(unix)]
pub use unix::{Capture, Snapshot, fork};

#[cfg(unix)]
mod unix {
    use super::*;
    use std::{
        io::{Read, Write},
        net::Shutdown,
        os::raw::c_int,
        os::unix::{net::UnixStream, process::ExitStatusExt},
        panic::{AssertUnwindSafe, catch_unwind},
        process::ExitStatus,
    };

    unsafe extern "C" {
        #[link_name = "fork"]
        fn sys_fork() -> c_int;
        fn waitpid(pid: c_int, status: *mut c_int, options: c_int) -> c_int;
        fn _exit(status: c_int) -> !;
    }

    fn wait(pid: c_int) -> io::Result<ExitStatus> {
        loop {
            let mut status = 0;
            // SAFETY: pid identifies our child. The status pointer remains valid.
            if unsafe { waitpid(pid, &mut status, 0) } == pid {
                return Ok(ExitStatus::from_raw(status));
            }
            let error = io::Error::last_os_error();
            if error.kind() != io::ErrorKind::Interrupted {
                return Err(error);
            }
        }
    }

    fn finish(status: i32) -> ! {
        // SAFETY: terminate a private child without running inherited exit hooks.
        unsafe { _exit(status) }
    }

    /// Only the creating process is allowed to send commands and reap this PID.
    #[derive(Debug)]
    pub struct Snapshot {
        owner: u32,
        pid: c_int,
        control: UnixStream,
    }

    impl Snapshot {
        /// Fork from the frozen image and wait for completion. Runs are serial.
        pub fn replay(&mut self, branch: u64) -> io::Result<ExitStatus> {
            if self.owner != std::process::id() {
                return Err(io::Error::other("inherited snapshot cannot be controlled"));
            }
            self.control.write_all(&branch.to_le_bytes())?;
            let mut raw = [0; 4];
            self.control.read_exact(&mut raw)?;
            let status = i32::from_le_bytes(raw);
            if status < 0 {
                return Err(io::Error::from_raw_os_error(-status));
            }
            Ok(ExitStatus::from_raw(status))
        }
    }

    impl Drop for Snapshot {
        fn drop(&mut self) {
            if self.owner == std::process::id() {
                // Later snapshots can hold duplicate descriptors. A mere close
                // would not signal EOF until all those snapshots had exited.
                let _ = self.control.shutdown(Shutdown::Both);
                let _ = wait(self.pid);
            }
        }
    }

    enum Role {
        Parent(Snapshot),
        Replay(u64),
    }

    #[must_use = "call on_replay immediately to isolate the replay control flow"]
    pub struct Capture(Role);

    impl Capture {
        pub fn on_replay(self, body: impl FnOnce(u64) -> bool) -> Snapshot {
            match self.0 {
                Role::Parent(image) => image,
                Role::Replay(id) => {
                    let result = catch_unwind(AssertUnwindSafe(|| body(id)));
                    finish(match result {
                        Ok(true) => 0,
                        Ok(false) => 1,
                        Err(_) => 101,
                    })
                }
            }
        }
    }

    /// Capture a private in-memory image and park it until replayed or dropped.
    /// On replay a grandchild returns here. Call Capture::on_replay immediately.
    ///
    /// # Safety
    /// The caller must own an isolated, single-threaded Linux runner. No other
    /// thread may start while forking, including from native libraries or signal
    /// handlers. No fork-sensitive runtime, locks, external I/O, shared mutable
    /// mappings or custom allocator state may require a vanished worker. The
    /// runner must own child reaping, with SIGCHLD at its default disposition.
    /// Callbacks must reopen external resources privately for each branch.
    /// The /proc guard rejects obvious misuse but cannot rule out races.
    pub unsafe fn fork() -> io::Result<Capture> {
        let owner = std::process::id();
        let (parent, mut server) = UnixStream::pair()?;
        check_process()?;
        // SAFETY: the caller supplies the process-wide guarantees above.
        match unsafe { sys_fork() } {
            -1 => return Err(io::Error::last_os_error()),
            0 => drop(parent),
            pid => {
                return Ok(Capture(Role::Parent(Snapshot {
                    owner,
                    pid,
                    control: parent,
                })));
            }
        }
        loop {
            let mut bytes = [0; 8];
            if server.read_exact(&mut bytes).is_err() {
                finish(0);
            }
            // SAFETY: this private process only reads commands, forks and
            // waits. No worker, user callback or background thread starts here.
            let status = match unsafe { sys_fork() } {
                0 => return Ok(Capture(Role::Replay(u64::from_le_bytes(bytes)))),
                -1 => -io::Error::last_os_error().raw_os_error().unwrap_or(5),
                pid => match wait(pid) {
                    Ok(status) => status.into_raw(),
                    Err(e) => -e.raw_os_error().unwrap_or(5),
                },
            };
            if server.write_all(&status.to_le_bytes()).is_err() {
                finish(0);
            }
        }
    }
}
