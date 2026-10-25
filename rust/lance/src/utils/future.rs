// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

use async_cell::sync::AsyncCell;
use datafusion::common::runtime::SpawnedTask;
use futures::Future;
use std::sync::Arc;
use tracing::Instrument;

/// An async background task whose output can be shared across threads (via cloning)
///
/// SharedPrerequisite is very similar to a shared future except:
///  * It must be created by spawning a new task (runs in the background)
///  * Shared future doesn't support Result.  This class handles errors by
///    serializing them to string.
///  * This class can optionally cache the output so that it can be accessed synchronously
///
/// Dropping the last shared owner requests cancellation of the background task.
/// This does not wait for cancellation or stop blocking work already in progress.
pub struct SharedPrerequisite<T: Clone> {
    cell: Arc<AsyncCell<std::result::Result<T, String>>>,
    _task: SpawnedTask<()>,
}

impl<T: Clone> SharedPrerequisite<T> {
    /// Synchronously get a cloned copy of the cached output
    ///
    /// Must be called after a call to `wait_ready`
    pub fn get_ready(&self) -> T {
        self.cell
            .try_get()
            // There was no call to wait_ready and the value was accessed to early
            .expect("SharedPrerequisite cached value accessed without call to wait_ready")
            // There was no call to wait_ready and the value was actually ready, but failed
            .expect("SharedPrerequisite cached value accessed without call to wait_ready")
    }

    /// Asynchronously wait for the output to be ready
    ///
    /// Must be called before `get_ready``
    pub async fn wait_ready(&self) -> crate::Result<()> {
        self.cell
            .get()
            .await
            .map(|_| ())
            .map_err(|err| crate::Error::prerequisite_failed(err))
    }

    /// Launch a background task (using tokio::spawn) and get a shareable handle to the eventual result
    pub fn spawn<F>(future: F) -> Arc<Self>
    where
        T: Clone + Send + 'static,
        F: Future<Output = crate::Result<T>> + Send + 'static,
    {
        let cell = AsyncCell::<std::result::Result<T, String>>::shared();
        let dst = cell.clone();
        let task = SpawnedTask::spawn(
            (async move {
                let res = future.await;
                dst.set(res.map_err(|err| err.to_string()));
            })
            .in_current_span(),
        );
        Arc::new(Self { cell, _task: task })
    }
}

#[cfg(test)]
mod tests {

    use std::future;
    use std::time::Duration;

    use rstest::rstest;
    use tokio::sync::oneshot;
    use tokio::time::timeout;

    use super::*;

    struct DropSignal(Option<oneshot::Sender<()>>);

    impl Drop for DropSignal {
        fn drop(&mut self) {
            if let Some(sender) = self.0.take() {
                let _ = sender.send(());
            }
        }
    }

    #[rstest]
    #[case::before_first_poll(false)]
    #[case::while_pending(true)]
    #[tokio::test]
    async fn test_drop_last_owner_cancels_task(#[case] wait_until_started: bool) {
        let (started_tx, started_rx) = oneshot::channel();
        let (dropped_tx, dropped_rx) = oneshot::channel();
        // Capture the guard before spawning so cancellation before the first poll is covered.
        let guard = DropSignal(Some(dropped_tx));
        let prereq = SharedPrerequisite::<u32>::spawn(async move {
            let _guard = guard;
            let _ = started_tx.send(());
            future::pending().await
        });
        if wait_until_started {
            timeout(Duration::from_secs(1), started_rx)
                .await
                .unwrap()
                .unwrap();
        }
        drop(prereq);
        timeout(Duration::from_secs(1), dropped_rx)
            .await
            .unwrap()
            .unwrap();
    }

    #[tokio::test]
    async fn test_drop_one_owner_preserves_shared_task() {
        let (started_tx, started_rx) = oneshot::channel();
        let (release_tx, release_rx) = oneshot::channel();
        let prereq = SharedPrerequisite::spawn(async move {
            let _ = started_tx.send(());
            release_rx.await.unwrap();
            Ok(7_u32)
        });
        let remaining = prereq.clone();
        timeout(Duration::from_secs(1), started_rx)
            .await
            .unwrap()
            .unwrap();
        drop(prereq);
        release_tx.send(()).unwrap();
        timeout(Duration::from_secs(1), remaining.wait_ready())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(remaining.get_ready(), 7);
    }

    #[tokio::test]
    async fn test_spawn_prereq() {
        // On success
        let fut = future::ready(crate::Result::Ok(7_u32));
        let prereq = SharedPrerequisite::spawn(fut);

        let mut tasks = Vec::with_capacity(10);
        for _ in 0..10 {
            let instance = prereq.clone();
            tasks.push(tokio::spawn(async move {
                instance.wait_ready().await.unwrap();
                assert_eq!(instance.get_ready(), 7_u32);
            }));
        }
        for task in tasks {
            task.await.unwrap();
        }

        // On error
        let fut = future::ready(crate::Result::Err(crate::Error::invalid_input("xyz")));
        let prereq = SharedPrerequisite::<u32>::spawn(fut);

        let mut tasks = Vec::with_capacity(10);
        for _ in 0..10 {
            let instance = prereq.clone();
            tasks.push(tokio::spawn(async move {
                let err = instance.wait_ready().await.unwrap_err();
                assert!(err.to_string().contains("xyz"));
                assert!(err.to_string().contains("task failed"));
            }));
        }
        for task in tasks {
            task.await.unwrap();
        }
    }
}
