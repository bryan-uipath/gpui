// Adapted from zed-industries/gpui#728 for metal-rs and CVDisplayLink.
use metal::{MetalDrawable, MetalLayer};
use std::sync::mpsc::{self, Receiver, RecvTimeoutError, SyncSender};
use std::time::Duration;

const COLD_BUDGET: Duration = Duration::from_millis(2);

pub(super) enum Draw<T> {
    Ready(T),
    Pending,
    Timeout,
    Failed,
}

// Each request owns its reply channel. Dropping it returns an idle or stale drawable
// without joining a worker that may still be inside Metal.
pub(super) struct Request<T = MetalDrawable> {
    worker: SyncSender<SyncSender<Option<T>>>,
    pending: Option<Receiver<Option<T>>>,
}

impl Request {
    pub(super) fn new(layer: MetalLayer) -> std::io::Result<Self> {
        let (worker, requests) = mpsc::sync_channel::<SyncSender<Option<MetalDrawable>>>(1);
        std::thread::Builder::new()
            .name("gpui-metal-drawable".into())
            .spawn(move || {
                while let Ok(reply) = requests.recv() {
                    objc::rc::autoreleasepool(|| {
                        let drawable = layer.next_drawable().map(ToOwned::to_owned);
                        let _ = reply.send(drawable);
                    });
                }
            })?;
        Ok(Self {
            worker,
            pending: None,
        })
    }
}

impl<T> Request<T> {
    pub(super) fn discard(&mut self) {
        self.pending = None;
    }

    pub(super) fn prefetch(&mut self) -> bool {
        if self.pending.is_none() {
            let (send, receive) = mpsc::sync_channel(1);
            match self.worker.try_send(send) {
                Ok(()) => self.pending = Some(receive),
                Err(mpsc::TrySendError::Disconnected(_)) => return false,
                Err(mpsc::TrySendError::Full(_)) => {}
            }
        }
        true
    }

    pub(super) fn take(&mut self) -> Draw<T> {
        let cold = self.pending.is_none();
        if !self.prefetch() {
            return Draw::Failed;
        }
        let Some(reply) = &self.pending else {
            return Draw::Pending;
        };
        let budget = if cold { COLD_BUDGET } else { Duration::ZERO };
        let result = reply.recv_timeout(budget);
        if matches!(result, Err(RecvTimeoutError::Timeout)) {
            return Draw::Pending;
        }
        self.discard();
        match result {
            Ok(Some(drawable)) => Draw::Ready(drawable),
            Ok(None) => Draw::Timeout,
            Err(_) => Draw::Failed,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn late_drawable_is_retried_once_and_idle_results_are_released() {
        let (worker, jobs) = mpsc::sync_channel(1);
        let mut request = Request {
            worker,
            pending: None,
        };
        assert!(matches!(request.take(), Draw::Pending));
        let first = jobs.recv().unwrap();
        assert!(matches!(request.take(), Draw::Pending));
        assert!(jobs.try_recv().is_err());
        first.send(Some(1)).unwrap();
        assert!(matches!(request.take(), Draw::Ready(1)));
        request.prefetch();
        let stale = jobs.recv().unwrap();
        request.discard();
        assert!(stale.send(Some(2)).is_err());
        request.prefetch();
        jobs.recv().unwrap().send(None).unwrap();
        assert!(matches!(request.take(), Draw::Timeout));
        request.prefetch();
        jobs.recv().unwrap().send(Some(3)).unwrap();
        assert!(matches!(request.take(), Draw::Ready(3)));
        drop(jobs);
        assert!(matches!(request.take(), Draw::Failed));
        assert!(request.pending.is_none());
    }
}
