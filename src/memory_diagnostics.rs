//! Diagnostic builds only: preserve allocation-error variants while attaching
//! the failing stack and largest consumers. Normal spill retries still work.
use datafusion::{
    error::{DataFusionError, Result},
    execution::memory_pool::{
        MemoryConsumer, MemoryLimit, MemoryPool, MemoryReservation, TrackConsumersPool,
    },
};
use std::{backtrace::Backtrace, fmt, num::NonZeroUsize, sync::Arc};

#[derive(Debug)]
pub struct FailureTracePool {
    inner: Arc<dyn MemoryPool>,
}

impl FailureTracePool {
    pub fn new(inner: impl MemoryPool + 'static) -> Self {
        Self {
            inner: Arc::new(TrackConsumersPool::new(
                inner,
                NonZeroUsize::new(8).unwrap(),
            )),
        }
    }
}

impl fmt::Display for FailureTracePool {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "diagnostic({})", self.inner)
    }
}

impl MemoryPool for FailureTracePool {
    fn name(&self) -> &str {
        "allocation-failure-diagnostics"
    }
    fn register(&self, consumer: &MemoryConsumer) {
        self.inner.register(consumer);
    }
    fn unregister(&self, consumer: &MemoryConsumer) {
        self.inner.unregister(consumer);
    }
    fn grow(&self, reservation: &MemoryReservation, additional: usize) {
        self.inner.grow(reservation, additional);
    }
    fn shrink(&self, reservation: &MemoryReservation, shrink: usize) {
        self.inner.shrink(reservation, shrink);
    }
    fn try_grow(&self, reservation: &MemoryReservation, additional: usize) -> Result<()> {
        self.inner
            .try_grow(reservation, additional)
            .map_err(|error| {
                if let DataFusionError::ResourcesExhausted(message) = error {
                    let trace: String = Backtrace::force_capture()
                        .to_string()
                        .chars()
                        .take(16_000)
                        .collect();
                    DataFusionError::ResourcesExhausted(format!(
                        "{message}\nAllocation failure stack (diagnostic build):\n{trace}"
                    ))
                } else {
                    error
                }
            })
    }
    fn reserved(&self) -> usize {
        self.inner.reserved()
    }
    fn memory_limit(&self) -> MemoryLimit {
        self.inner.memory_limit()
    }
}
