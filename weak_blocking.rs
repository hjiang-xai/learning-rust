// A better version of spawn_blocking, so referenced objects could be released right away after execution completion.
// Ref: o2

use std::sync::Arc;

use tokio::runtime::Handle;
use tokio::task::JoinError;

/// This function mirrors `tokio::task::spawn_blocking`, but only keeps a weak
/// reference to the closure passed to it. If the future resulting from this
/// function is dropped, the passed closure will be dropped immediately, and
/// the task will be "cancelled"
pub async fn spawn_blocking_weak<F, R>(f: F) -> Result<R, JoinError>
where
    F: FnOnce() -> R + Send + 'static,
    R: Send + 'static,
{
    let handle = Handle::current();
    spawn_blocking_weak_within(&handle, f).await
}

pub async fn spawn_blocking_weak_within<F, R>(handle: &Handle, f: F) -> Result<R, JoinError>
where
    F: FnOnce() -> R + Send + 'static,
    R: Send + 'static,
{
    // The spinlock is never contested
    let strong = Arc::new(spin::Mutex::new(Some(f)));
    let weak = Arc::downgrade(&strong);
    let res = handle
        .spawn_blocking(move || {
            let Some(spinlock) = weak.upgrade() else {
                // Request was cancelled before this blocking operation was scheduled
                // This can happen if the limit on the number of blocking threads was
                // reached, and the task needed to be queued for later execution
                //
                // By holding only a weak reference, we ensure that the given closure can
                // be dropped immediately upon cancellation, even while the task is queued
                return None;
            };
            let opt_func = {
                let mut func_guard = spinlock.lock();
                std::mem::take(&mut *func_guard)
            };
            drop(spinlock);
            let func = opt_func.expect("function should have been available");
            Some(func())
        })
        .await?
        .expect("weak upgrade succeeded because strong is not dropped");
    Ok(res)
}
