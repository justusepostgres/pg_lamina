//! Stream adapter for snapshot-owned captures. Admission must exclude limits,
//! dynamic predicates and partial files; capture failure preserves ordinary output.
use super::owned_capture::Lease;
use datafusion::{
    arrow::{
        array::{Array, Int64Array},
        record_batch::RecordBatch,
    },
    common::Result,
};
use futures::{stream::BoxStream, Stream, StreamExt};
use std::{
    pin::Pin,
    task::{Context, Poll},
};

pub struct CaptureStream {
    inner: BoxStream<'static, Result<RecordBatch>>,
    lease: Option<Lease>,
    position_column: usize,
    projection: Vec<usize>,
    ended: bool,
}

#[cfg(test)]
mod tests {
    use super::super::cache::{Budget, Key, SelectionCache};
    use super::*;
    use datafusion::{
        arrow::datatypes::{DataType, Field, Schema},
        common::DataFusionError,
    };
    use futures::{executor::block_on, stream};
    use std::sync::Arc;
    fn key() -> Key {
        Key {
            file_identity: "fixture".into(),
            predicate: vec![1],
        }
    }
    fn batch(positions: Vec<Option<i64>>) -> RecordBatch {
        let len = positions.len();
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("value", DataType::Int64, false),
                Field::new("position", DataType::Int64, true),
            ])),
            vec![
                Arc::new(Int64Array::from(vec![42; len])),
                Arc::new(Int64Array::from(positions)),
            ],
        )
        .unwrap()
    }
    #[test]
    fn eof_publishes_and_reader_pin_survives_cache_clear() {
        block_on(async {
            let budget = Budget::new(4096);
            let cache = SelectionCache::new(budget.clone());
            let lease = Lease::new(cache.begin(key(), 4).unwrap());
            let mut stream = CaptureStream::with_lease(
                stream::iter(vec![Ok(batch(vec![Some(1), Some(3)]))]).boxed(),
                Some(lease),
                1,
                vec![0],
            );
            let b = stream.next().await.unwrap().unwrap();
            assert_eq!((b.num_rows(), b.num_columns()), (2, 1));
            assert!(cache.get(&key()).is_none());
            assert!(stream.next().await.is_none());
            let pinned = cache.get(&key()).unwrap();
            assert_eq!(pinned.mask().selected(), 2);
            cache.clear();
            drop(cache);
            drop(stream);
            assert!(budget.used() > 0);
            assert_eq!(pinned.mask().contains(3), Some(true));
            drop(pinned);
            assert_eq!(budget.used(), 0);
        });
    }
    #[test]
    fn cancelled_last_batch_and_errors_cannot_publish() {
        block_on(async {
            for mode in 0..5 {
                let budget = Budget::new(4096);
                let cache = SelectionCache::new(budget.clone());
                let lease = Lease::new(cache.begin(key(), 4).unwrap());
                let pos = match mode {
                    2 => None,
                    3 => Some(4),
                    _ => Some(1),
                };
                let mut input = vec![Ok(batch(vec![pos]))];
                if mode == 1 {
                    input.push(Err(DataFusionError::Execution("injected".into())));
                }
                let projection = if mode == 4 { vec![2] } else { vec![0] };
                let mut stream = CaptureStream::with_lease(
                    stream::iter(input).boxed(),
                    Some(lease),
                    1,
                    projection,
                );
                let first = stream.next().await.unwrap();
                assert_eq!(first.is_err(), mode == 4);
                if mode != 0 {
                    while stream.next().await.is_some() {}
                }
                drop(stream);
                assert!(cache.get(&key()).is_none());
                assert_eq!(budget.used(), 0);
            }
        });
    }
    #[test]
    fn budget_refusal_preserves_output_without_capture() {
        block_on(async {
            let budget = Budget::new(0);
            let cache = SelectionCache::new(budget.clone());
            let lease = cache.begin(key(), 4).map(Lease::new);
            assert!(lease.is_none());
            let mut stream = CaptureStream::with_lease(
                stream::iter(vec![Ok(batch(vec![Some(2)]))]).boxed(),
                lease,
                1,
                vec![0],
            );
            assert_eq!(stream.next().await.unwrap().unwrap().num_rows(), 1);
            assert!(stream.next().await.is_none());
            assert!(cache.get(&key()).is_none());
            assert_eq!(budget.used(), 0);
        });
    }
}

impl CaptureStream {
    pub fn with_lease(
        inner: BoxStream<'static, Result<RecordBatch>>,
        lease: Option<Lease>,
        position_column: usize,
        projection: Vec<usize>,
    ) -> Self {
        Self {
            inner,
            lease,
            position_column,
            projection,
            ended: false,
        }
    }
}

impl Stream for CaptureStream {
    type Item = Result<RecordBatch>;
    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        if self.ended {
            return Poll::Ready(None);
        }
        match self.inner.poll_next_unpin(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(None) => {
                self.ended = true;
                if let Some(lease) = self.lease.take() {
                    lease.finish();
                }
                Poll::Ready(None)
            }
            Poll::Ready(Some(Err(error))) => {
                self.lease = None;
                Poll::Ready(Some(Err(error)))
            }
            Poll::Ready(Some(Ok(batch))) => {
                let positions = batch
                    .columns()
                    .get(self.position_column)
                    .and_then(|array| array.as_any().downcast_ref::<Int64Array>());
                if let Some(lease) = self.lease.as_ref() {
                    if let Some(positions) = positions.filter(|a| a.null_count() == 0) {
                        lease.observe(positions.values().iter().copied());
                    } else {
                        lease.fail();
                    }
                }
                let output = batch.project(&self.projection).map_err(Into::into);
                if output.is_err() {
                    self.lease = None;
                }
                Poll::Ready(Some(output))
            }
        }
    }
}
