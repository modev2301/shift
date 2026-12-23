//! Progress bar.

use indicatif::{ProgressBar, ProgressStyle};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

#[derive(Clone)]
pub struct Progress {
    done: Arc<AtomicU64>,
    bar: ProgressBar,
}

impl Progress {
    pub fn new(total: u64, name: &str, visible: bool) -> Self {
        let bar = if visible { ProgressBar::new(total) } else { ProgressBar::hidden() };
        // {elapsed} rather than {eta}: ETA is meaningless while a link is stalled.
        bar.set_style(
            ProgressStyle::default_bar()
                .template("{msg:32.32} {bytes:>10}/{total_bytes:>10} {percent:>4}% {bytes_per_sec:>12} {elapsed:>6}")
                .expect("static template"),
        );
        bar.set_message(name.to_string());
        Self { done: Arc::new(AtomicU64::new(0)), bar }
    }

    pub fn add(&self, bytes: u64) {
        let v = self.done.fetch_add(bytes, Ordering::Relaxed) + bytes;
        self.bar.set_position(v);
    }

    /// Undo progress for data that has to be sent again.
    pub fn sub(&self, bytes: u64) {
        let v = self.done.fetch_sub(bytes, Ordering::Relaxed) - bytes;
        self.bar.set_position(v);
    }

    pub fn done(&self) -> u64 {
        self.done.load(Ordering::Relaxed)
    }

    /// Leave the bar on screen in its final state.
    pub fn finish(&self) {
        self.bar.abandon();
    }
}
