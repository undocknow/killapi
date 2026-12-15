use crate::adapter::{Activity, FeedAdapter};
use crate::config::FailoverConfig;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

const SUPERVISOR_TICK: Duration = Duration::from_millis(25);

#[derive(Clone, Copy, Debug)]
pub(crate) struct SupervisorSettings {
    pub(crate) dead_after_errors: Duration,
    pub(crate) dead_after_silent: Duration,
    pub(crate) probe_primary: Duration,
    pub(crate) min_dwell: Duration,
}

impl From<&FailoverConfig> for SupervisorSettings {
    fn from(config: &FailoverConfig) -> Self {
        Self {
            dead_after_errors: Duration::from_secs(config.dead_after_errors_secs),
            dead_after_silent: Duration::from_secs(config.dead_after_silent_secs),
            probe_primary: Duration::from_secs(config.probe_primary_secs),
            min_dwell: Duration::from_secs(config.min_dwell_secs),
        }
    }
}

struct RunningAdapter {
    position: usize,
    generation: u64,
    cancel: CancellationToken,
    task: JoinHandle<()>,
    activity: mpsc::UnboundedReceiver<Activity>,
    started: Instant,
    last_item: Instant,
    error_since: Option<Instant>,
}

struct ProbeReport {
    generation: u64,
    available: Option<usize>,
}

impl Drop for RunningAdapter {
    fn drop(&mut self) {
        self.cancel.cancel();
    }
}

pub(crate) struct Supervisor {
    feeds: Vec<Arc<dyn FeedAdapter>>,
    settings: SupervisorSettings,
}

impl Supervisor {
    pub(crate) fn new(feeds: Vec<Arc<dyn FeedAdapter>>, settings: SupervisorSettings) -> Self {
        Self { feeds, settings }
    }

    fn start(&self, position: usize, generation: u64) -> RunningAdapter {
        let adapter = self.feeds[position].clone();
        let source = adapter.kind();
        let cancel = CancellationToken::new();
        let task_cancel = cancel.clone();
        let (sender, receiver) = mpsc::unbounded_channel();
        let activity_sender = sender.clone();
        let task = tokio::spawn(async move {
            tokio::select! {
                _ = task_cancel.cancelled() => {}
                _ = adapter.run(activity_sender.clone()) => {}
            }
            adapter.flush().await;
            let _ = activity_sender.send(Activity::Ended);
        });
        let now = Instant::now();
        tracing::info!(source = source.as_str(), generation, "activate feed");
        RunningAdapter {
            position,
            generation,
            cancel,
            task,
            activity: receiver,
            started: now,
            last_item: now,
            error_since: None,
        }
    }

    async fn stop(active: &mut RunningAdapter) {
        active.cancel.cancel();
        if let Err(error) = (&mut active.task).await {
            tracing::warn!(%error, "feed task join");
        }
    }

    async fn change(
        &self,
        active: &mut RunningAdapter,
        position: usize,
        probe: &mut Option<JoinHandle<()>>,
        next_probe: &mut Instant,
    ) {
        Self::stop(active).await;
        if let Some(task) = probe.take() {
            task.abort();
            let _ = task.await;
        }
        let generation = active.generation.wrapping_add(1);
        *active = self.start(position, generation);
        *next_probe = Instant::now() + self.settings.probe_primary;
    }

    fn spawn_probe(
        &self,
        active: &RunningAdapter,
        sender: mpsc::UnboundedSender<ProbeReport>,
    ) -> JoinHandle<()> {
        let feeds = self.feeds.clone();
        let position = active.position;
        let generation = active.generation;
        tokio::spawn(async move {
            let mut available = None;
            for candidate in 0..position {
                if feeds[candidate].probe().await.is_ok() {
                    available = Some(candidate);
                    break;
                }
            }
            let _ = sender.send(ProbeReport {
                generation,
                available,
            });
        })
    }

    pub(crate) async fn run(self, shutdown: CancellationToken) {
        if self.feeds.is_empty() {
            shutdown.cancelled().await;
            return;
        }
        let (probe_sender, mut probe_receiver) = mpsc::unbounded_channel::<ProbeReport>();
        let mut active = self.start(0, 1);
        let mut probe_task: Option<JoinHandle<()>> = None;
        let mut next_probe = Instant::now() + self.settings.probe_primary;
        let mut pending_failback = None;
        let mut ticks = tokio::time::interval(SUPERVISOR_TICK);
        ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                _ = shutdown.cancelled() => break,
                activity = active.activity.recv() => {
                    match activity {
                        Some(Activity::Success) => active.error_since = None,
                        Some(Activity::Items(count)) => {
                            if count > 0 {
                                active.last_item = Instant::now();
                            }
                            active.error_since = None;
                        }
                        Some(Activity::Error | Activity::Ended) => {
                            active.error_since.get_or_insert_with(Instant::now);
                        }
                        None => {
                            active.error_since.get_or_insert_with(Instant::now);
                        }
                    };
                }
                report = probe_receiver.recv(), if probe_task.is_some() => {
                    probe_task.take().expect("probe is present").await.ok();
                    if let Some(report) = report {
                        if report.generation == active.generation {
                            if let Some(position) = report.available {
                                if active.started.elapsed() >= self.settings.min_dwell {
                                    self.change(&mut active, position, &mut probe_task, &mut next_probe).await;
                                    pending_failback = None;
                                } else {
                                    pending_failback = Some(position);
                                }
                            }
                        }
                    }
                }
                _ = ticks.tick() => {
                    let now = Instant::now();
                    let errors_down = active.error_since.is_some_and(|since| {
                        now.duration_since(since) >= self.settings.dead_after_errors
                    });
                    let silence_down = now.duration_since(active.last_item) >= self.settings.dead_after_silent;
                    let can_switch = now.duration_since(active.started) >= self.settings.min_dwell;
                    if can_switch && pending_failback.is_some() {
                        let position = pending_failback.take().expect("checked above");
                        self.change(&mut active, position, &mut probe_task, &mut next_probe).await;
                    } else if can_switch && (errors_down || silence_down) {
                        let old = active.position;
                        let position = (old + 1) % self.feeds.len();
                        tracing::warn!(
                            old = self.feeds[old].kind().as_str(),
                            new = self.feeds[position].kind().as_str(),
                            errors_down,
                            silence_down,
                            "feed is down; fail over"
                        );
                        self.change(&mut active, position, &mut probe_task, &mut next_probe).await;
                    }
                    if probe_task.is_none() && active.position > 0 && Instant::now() >= next_probe {
                        probe_task = Some(self.spawn_probe(&active, probe_sender.clone()));
                        next_probe = Instant::now() + self.settings.probe_primary;
                    }
                }
            }
        }
        Self::stop(&mut active).await;
        if let Some(task) = probe_task {
            task.abort();
            let _ = task.await;
        }
    }

    #[cfg(test)]
    pub(crate) fn source_names(&self) -> Vec<&'static str> {
        self.feeds.iter().map(|feed| feed.kind().as_str()).collect()
    }
}
