//! Thread-local handle to the active simulation on the current OS thread.
//!
//! `Sim::block_on` installs its [`Handle`] here for the duration of the call so
//! that free functions such as [`crate::spawn`] and [`crate::time::sleep`] can
//! find the running simulation. Library internals pass `Handle`s explicitly.

use std::cell::RefCell;
use std::marker::PhantomData;
use std::rc::Rc;

use crate::runtime::Handle;

thread_local! {
    static CURRENT: RefCell<Option<Handle>> = const { RefCell::new(None) };
}

/// Guard returned by [`enter`]. It clears the context when dropped, including
/// during unwinding.
pub(crate) struct Entered {
    _not_send: PhantomData<Rc<()>>,
}

/// Installs `handle` as the current simulation on this thread.
///
/// # Panics
///
/// Panics if a simulation is already running on this thread.
pub(crate) fn enter(handle: Handle) -> Entered {
    CURRENT.with(|current| {
        let mut current = current.borrow_mut();
        assert!(
            current.is_none(),
            "clockwork: a simulation is already running on this thread; nested block_on is not supported"
        );
        *current = Some(handle);
    });
    Entered {
        _not_send: PhantomData,
    }
}

impl Drop for Entered {
    fn drop(&mut self) {
        // Take the handle out first and drop it after the borrow is released.
        let previous = CURRENT.with(|current| current.borrow_mut().take());
        drop(previous);
    }
}

/// Returns the running simulation's handle, if any.
pub(crate) fn try_current() -> Option<Handle> {
    CURRENT.with(|current| current.borrow().clone())
}

/// Returns the running simulation's handle.
///
/// # Panics
///
/// Panics if called outside `Sim::block_on`.
pub(crate) fn current() -> Handle {
    try_current().expect(
        "clockwork: no simulation is running on this thread; call this from inside Sim::block_on",
    )
}
