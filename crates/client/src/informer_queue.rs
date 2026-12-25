//! The queue between a reflector and its consumer: client-go's `Queue`
//! interface, with the two implementations an informer picks between.
//!
//! `newQueueFIFO` (controller.go:725-745, release-1.35) returns a
//! `RealFIFO` when the `InOrderInformers` feature gate is on (default true,
//! Beta since 1.33, `client-go/features/known_features.go:94`) and a
//! `DeltaFIFO` otherwise. Only the `RealFIFO` implements `QueueWithBatch`
//! (`PopBatch`, the_real_fifo.go:267).

use std::sync::Arc;

use anyhow::Result;

use crate::delta_fifo::{
    Delta, DeltaFifo, DeltaFifoOptions, DeltaObject, FifoClosed, KeyFn, KeyListerGetter, Popped,
    TransformFn,
};
use crate::real_fifo::{RealFifo, RealFifoOptions};

/// Which queue an informer uses (`InOrderInformers`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum QueueKind {
    /// `RealFIFO`: the release-1.35 default (`InOrderInformers` on).
    #[default]
    Real,
    /// `DeltaFIFO`: `InOrderInformers` off.
    Delta,
}

pub enum Queue<T> {
    Delta(DeltaFifo<T>),
    Real(RealFifo<T>),
}

impl<T: Clone> Queue<T> {
    /// A queue as `newInformer` builds it: `KnownObjects` is the informer's
    /// store; `DeltaFIFO` gets `EmitDeltaTypeReplaced` (controller.go:735-745).
    pub fn new(
        kind: QueueKind,
        key_function: KeyFn<T>,
        known_objects: Arc<dyn KeyListerGetter<T>>,
        transformer: Option<TransformFn<T>>,
    ) -> Self {
        match kind {
            QueueKind::Delta => {
                let mut opts = DeltaFifoOptions::new(key_function);
                opts.known_objects = Some(known_objects);
                opts.emit_delta_type_replaced = true;
                opts.transformer = transformer;
                Queue::Delta(DeltaFifo::new(opts))
            }
            QueueKind::Real => {
                let mut opts = RealFifoOptions::new(key_function, known_objects);
                opts.transformer = transformer;
                Queue::Real(RealFifo::new(opts))
            }
        }
    }

    pub fn kind(&self) -> QueueKind {
        match self {
            Queue::Delta(_) => QueueKind::Delta,
            Queue::Real(_) => QueueKind::Real,
        }
    }

    pub fn transformer(&self) -> Option<&TransformFn<T>> {
        match self {
            Queue::Delta(q) => q.transformer(),
            Queue::Real(q) => q.transformer(),
        }
    }

    pub fn set_transformer(&mut self, f: TransformFn<T>) {
        match self {
            Queue::Delta(q) => q.set_transformer(f),
            Queue::Real(q) => q.set_transformer(f),
        }
    }

    pub fn add(&self, obj: T) -> Result<()> {
        match self {
            Queue::Delta(q) => q.add(obj),
            Queue::Real(q) => q.add(obj),
        }
    }

    pub fn update(&self, obj: T) -> Result<()> {
        match self {
            Queue::Delta(q) => q.update(obj),
            Queue::Real(q) => q.update(obj),
        }
    }

    pub fn delete(&self, obj: DeltaObject<T>) -> Result<()> {
        match self {
            Queue::Delta(q) => q.delete(obj),
            Queue::Real(q) => q.delete(obj),
        }
    }

    pub fn resync(&self) -> Result<()> {
        match self {
            Queue::Delta(q) => q.resync(),
            Queue::Real(q) => q.resync(),
        }
    }

    pub fn replace(&self, items: Vec<T>) -> Result<()> {
        match self {
            Queue::Delta(q) => q.replace(items),
            Queue::Real(q) => q.replace(items),
        }
    }

    pub fn has_synced(&self) -> bool {
        match self {
            Queue::Delta(q) => q.has_synced(),
            Queue::Real(q) => q.has_synced(),
        }
    }

    pub fn close(&self) {
        match self {
            Queue::Delta(q) => q.close(),
            Queue::Real(q) => q.close(),
        }
    }

    pub fn is_empty(&self) -> bool {
        match self {
            Queue::Delta(q) => q.is_empty(),
            Queue::Real(q) => q.is_empty(),
        }
    }

    /// `Pop` without blocking.
    pub fn try_pop(
        &self,
        process: impl FnOnce(&[Delta<T>], bool) -> Result<()>,
    ) -> Option<Popped<T>> {
        match self {
            Queue::Delta(q) => q.try_pop(process),
            Queue::Real(q) => q.try_pop(process),
        }
    }

    /// `PopBatch` without blocking (`RealFIFO` only; `QueueWithBatch`).
    pub fn try_pop_batch(
        &self,
        process: impl FnOnce(&[Delta<T>], bool) -> Result<()>,
    ) -> Option<Popped<T>> {
        match self {
            Queue::Delta(q) => q.try_pop(process),
            Queue::Real(q) => q.try_pop_batch(process),
        }
    }

    pub async fn pop(
        &self,
        process: impl FnOnce(&[Delta<T>], bool) -> Result<()>,
    ) -> Result<Popped<T>, FifoClosed> {
        match self {
            Queue::Delta(q) => q.pop(process).await,
            Queue::Real(q) => q.pop(process).await,
        }
    }

    pub async fn pop_batch(
        &self,
        process: impl FnOnce(&[Delta<T>], bool) -> Result<()>,
    ) -> Result<Popped<T>, FifoClosed> {
        match self {
            Queue::Delta(q) => q.pop(process).await,
            Queue::Real(q) => q.pop_batch(process).await,
        }
    }
}
