use super::StoreError;
use std::{
    sync::Arc,
    thread,
    time::{Duration, Instant},
};
use tokio::sync::oneshot;

struct Job {
    run: Box<dyn FnOnce() + Send + 'static>,
}

/// A bounded set of dedicated blocking-I/O threads. Tokio workers only await oneshot replies.
#[derive(Clone)]
pub struct IoPool {
    sender: flume::Sender<Job>,
    threads: usize,
}

impl IoPool {
    pub fn new(threads: usize, queue: usize) -> Result<Self, StoreError> {
        if threads == 0 {
            return Err(StoreError::invalid("I/O pool needs at least one thread"));
        }
        let (sender, receiver) = flume::bounded::<Job>(queue.max(1));
        for index in 0..threads {
            let receiver = receiver.clone();
            thread::Builder::new()
                .name(format!("kb-store-io-{index}"))
                .spawn(move || {
                    while let Ok(job) = receiver.recv() {
                        (job.run)();
                    }
                })?;
        }
        Ok(Self { sender, threads })
    }

    pub const fn threads(&self) -> usize {
        self.threads
    }

    pub fn queued(&self) -> usize {
        self.sender.len()
    }

    pub async fn run<T, F>(&self, operation: F) -> Result<T, StoreError>
    where
        T: Send + 'static,
        F: FnOnce() -> Result<T, StoreError> + Send + 'static,
    {
        let (reply, response) = oneshot::channel();
        let queued_at = Instant::now();
        let job = Job {
            run: Box::new(move || {
                let result = if queued_at.elapsed() > Duration::from_secs(1) {
                    Err(StoreError::Unavailable { retry_after: 1 })
                } else {
                    operation()
                };
                let _ = reply.send(result);
            }),
        };
        match self.sender.try_send(job) {
            Ok(()) => {}
            Err(flume::TrySendError::Full(_)) => {
                return Err(StoreError::Unavailable { retry_after: 1 });
            }
            Err(flume::TrySendError::Disconnected(_)) => return Err(StoreError::PoolStopped),
        }
        response.await.map_err(|_| StoreError::PoolStopped)?
    }

    pub async fn run_arc<T, F>(self: &Arc<Self>, operation: F) -> Result<T, StoreError>
    where
        T: Send + 'static,
        F: FnOnce() -> Result<T, StoreError> + Send + 'static,
    {
        self.run(operation).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn replies_on_dedicated_threads() {
        let pool = IoPool::new(2, 4).unwrap();
        let caller = thread::current().id();
        let worker = pool.run(|| Ok(thread::current().id())).await.unwrap();
        assert_ne!(caller, worker);
        assert_eq!(pool.threads(), 2);
    }

    #[tokio::test]
    async fn full_queue_is_unavailable_not_unbounded() {
        let pool = Arc::new(IoPool::new(1, 1).unwrap());
        let (started_tx, mut started_rx) = tokio::sync::mpsc::channel(1);
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let first_pool = pool.clone();
        let first = tokio::spawn(async move {
            first_pool
                .run(move || {
                    started_tx.try_send(()).unwrap();
                    release_rx.recv().unwrap();
                    Ok(())
                })
                .await
        });
        started_rx.recv().await.unwrap();
        let second_pool = pool.clone();
        let second = tokio::spawn(async move { second_pool.run(|| Ok(())).await });
        while pool.queued() == 0 {
            tokio::task::yield_now().await;
        }
        assert!(matches!(
            pool.run(|| Ok(())).await,
            Err(StoreError::Unavailable { retry_after: 1 })
        ));
        release_tx.send(()).unwrap();
        first.await.unwrap().unwrap();
        second.await.unwrap().unwrap();
    }
}
