//! A pause inside the hashtable's ADD, for the tests of crates built on it.
//!
//! An ADD (and a heap cache's create of a hash, list or set, which is one)
//! checks that its key is absent, publishes its entry, and then settles:
//! it withdraws its entry if another write published the key meanwhile
//! (see `MultiChoiceHashtable::settle_add`). A test installs a hook on the
//! thread that runs the ADD and runs other commands from it, at either
//! point, to put a race exactly where it happens.
//!
//! Only with the `test-hooks` feature, which a crate enables for its tests
//! through its dev-dependencies. Compiled out of loom and shuttle builds,
//! as `segment::interpose` is: a `std` thread-local is state the checker
//! cannot see.

use std::cell::RefCell;

/// Where an ADD calls the hook.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AddPhase {
    /// After the check that the key is absent, before the publish.
    AfterCheck,
    /// After the publish, before the settle.
    BeforeSettle,
}

type Hook = Box<dyn FnMut(AddPhase)>;

thread_local! {
    static HOOK: RefCell<Option<Hook>> = const { RefCell::new(None) };
}

/// Uninstalls the hook when dropped.
#[must_use = "the hook is uninstalled when this drops"]
pub struct Installed;

impl Drop for Installed {
    fn drop(&mut self) {
        HOOK.with(|h| *h.borrow_mut() = None);
    }
}

/// Install `hook` on this thread until the returned guard drops.
pub fn install(hook: impl FnMut(AddPhase) + 'static) -> Installed {
    HOOK.with(|h| *h.borrow_mut() = Some(Box::new(hook)));
    Installed
}

/// Run the installed hook, if any. It is taken out while it runs, so an
/// ADD the hook runs is not paused.
pub(crate) fn fire(phase: AddPhase) {
    let taken = HOOK.with(|h| h.borrow_mut().take());
    if let Some(mut hook) = taken {
        hook(phase);
        HOOK.with(|h| {
            let mut slot = h.borrow_mut();
            if slot.is_none() {
                *slot = Some(hook);
            }
        });
    }
}
