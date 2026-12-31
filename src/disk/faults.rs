//! Makes changes that go through [`disk`](super) fail, like a full or broken disk would.
//!
//! Only compiled for tests. Like the recorder, it only affects the thread that asked for it.
//!
//! A failed change can still have reached the disk, so there are three ways to fail:
//!
//! ```text
//! NotDone     nothing changed
//! HalfDone    half of a write happened. only writes can do this
//! Done        all of it happened, but the caller still gets an error
//! ```

use std::cell::Cell;
use std::io::{Error, ErrorKind, Result};

/// How much of a failed change still happens
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Fault {
    NotDone,
    HalfDone,
    Done,
}

/// Which changes fail
#[derive(Clone, Copy)]
struct Plan {
    /// How many more changes work before the first one fails
    working: usize,
    fault: Fault,
    /// Whether every change after the first failed one fails too
    lasting: bool,
}

thread_local! {
    /// `None` while the disk works
    static PLAN: Cell<Option<Plan>> = const { Cell::new(None) };
}

/// Lets `working` more changes through and fails the next one, or every later one if it's `lasting`
pub(crate) fn break_disk(working: usize, fault: Fault, lasting: bool) {
    PLAN.set(Some(Plan {
        working,
        fault,
        lasting,
    }));
}

/// Makes every change work again
pub(crate) fn fix_disk() {
    PLAN.set(None);
}

/// Whether a change still has to fail, or keeps failing
pub(crate) fn is_waiting() -> bool {
    PLAN.get().is_some_and(|plan| plan.working > 0)
}

/// Decides how the next change goes. Every change calls this before it does anything
///
/// Returns an error if nothing should happen. Otherwise the change goes ahead, and passes the
/// result on to [`Planned::finish`] once it's done
pub(super) fn start() -> Result<Planned> {
    let Some(mut plan) = PLAN.get() else {
        return Ok(Planned(None));
    };
    if plan.working > 0 {
        plan.working -= 1;
        PLAN.set(Some(plan));
        return Ok(Planned(None));
    }
    if !plan.lasting {
        fix_disk();
    }
    match plan.fault {
        Fault::NotDone => Err(error()),
        fault => Ok(Planned(Some(fault))),
    }
}

/// What [`start`] decided for one change
pub(super) struct Planned(Option<Fault>);

impl Planned {
    /// The part of `bytes` that a write should really write
    pub(super) fn cut<'a>(&self, bytes: &'a [u8]) -> &'a [u8] {
        match self.0 {
            Some(Fault::HalfDone) => &bytes[..bytes.len() / 2],
            _ => bytes,
        }
    }

    /// Fails if [`start`] decided that this change should
    pub(super) fn finish(self) -> Result<()> {
        match self.0 {
            Some(_) => Err(error()),
            None => Ok(()),
        }
    }
}

fn error() -> Error {
    Error::new(ErrorKind::StorageFull, "made to fail by a test")
}
