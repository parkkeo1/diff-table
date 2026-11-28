//! The fault of one view on one worker.
//!
//! The row logic of a view runs inside [`Fault::run`]. A panic there marks the view as failed,
//! and its worker reports it, so the coordinator drops the view on all workers. Only the row
//! logic runs inside it, never the parts of an operator that hold capabilities or keep state
//! for progress. So a failed view still passes each tick, and the other views, on this worker
//! and on the others, do not wait for it.

use std::cell::RefCell;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::rc::Rc;

/// The fault of one view on one worker. Its clones share it.
///
/// All the operators of a view on one worker share the fault, and they all run on the thread
/// of that worker, so an `Rc<RefCell<_>>` is enough.
#[derive(Debug, Clone, Default)]
pub(crate) struct Fault(Rc<RefCell<Option<String>>>);

impl Fault {
    /// Runs `f`, unless the view has failed. Returns `None` if the view has failed, or if `f`
    /// panics, which marks the view as failed. Then the caller sends no output for the input.
    pub(crate) fn run<T>(&self, f: impl FnOnce() -> T) -> Option<T> {
        if self.0.borrow().is_some() {
            return None;
        }
        match catch_unwind(AssertUnwindSafe(f)) {
            Ok(out) => Some(out),
            Err(panic) => {
                let text = panic
                    .downcast_ref::<&str>()
                    .map(ToString::to_string)
                    .or_else(|| panic.downcast_ref::<String>().cloned())
                    .unwrap_or_else(|| "a panic with no message".to_string());
                *self.0.borrow_mut() = Some(text);
                None
            }
        }
    }

    /// Marks the view as failed for `reason`, unless it failed already.
    pub(crate) fn fail(&self, reason: String) {
        let mut fault = self.0.borrow_mut();
        if fault.is_none() {
            *fault = Some(reason);
        }
    }

    /// Returns why the view failed, if it did.
    // The node host reads it when it reports faults.
    #[allow(dead_code)]
    pub(crate) fn reason(&self) -> Option<String> {
        self.0.borrow().clone()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_panic_marks_the_view_and_stops_later_runs() {
        let fault = Fault::default();
        assert_eq!(fault.run(|| 1), Some(1));
        let panicked: Option<()> = fault.run(|| panic!("bad row"));
        assert_eq!(panicked, None);
        assert_eq!(fault.reason().as_deref(), Some("bad row"));
        assert_eq!(fault.run(|| 2), None, "a failed view runs no more logic");
    }
}
