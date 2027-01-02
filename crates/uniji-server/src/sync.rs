//! Locks that outlive a panic.

use std::sync::{Mutex, MutexGuard, PoisonError};

/// The guard of `held`, even after a holder panicked.
pub fn locked<T: ?Sized>(held: &Mutex<T>) -> MutexGuard<'_, T> {
    held.lock().unwrap_or_else(PoisonError::into_inner)
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use super::locked;

    #[test]
    fn a_mutex_whose_holder_panicked_is_still_taken() {
        let held = Mutex::new(7);
        let panicked = std::thread::scope(|scope| {
            scope
                .spawn(|| {
                    let _guard = locked(&held);
                    panic!("while holding the lock");
                })
                .join()
        });
        assert!(panicked.is_err());
        assert!(held.is_poisoned());
        assert_eq!(*locked(&held), 7);
    }
}
