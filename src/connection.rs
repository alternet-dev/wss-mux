use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::task::{Context, Poll};

use futures_util::{task::AtomicWaker, Stream};
use tokio::sync::mpsc::error::{TryRecvError, TrySendError};
use tokio::sync::{mpsc, Notify};

use crate::envelope::{EventEnvelope, ServerFrame};

pub type ConnId = u64;

/// A control reply from the per-connection queue.
///
/// `Error` keeps the connection open. For `Close`, the writer emits the
/// accompanying error, then sends a WebSocket close and exits.
#[derive(Debug, Clone)]
pub(crate) enum Outbound {
    Error(ErrorReply),
    Close {
        code: u16,
        reason: String,
        frame: ErrorReply,
    },
}

#[derive(Debug, Clone)]
pub(crate) struct ErrorReply {
    pub(crate) code: &'static str,
    pub(crate) message: String,
    pub(crate) id: Option<String>,
}

impl From<ErrorReply> for ServerFrame {
    fn from(reply: ErrorReply) -> Self {
        Self::Error {
            code: reply.code.into(),
            message: reply.message,
            id: reply.id,
        }
    }
}

/// Non-blocking sender for a subscription's event queue.
///
/// ```compile_fail
/// use wss_mux::connection::{OutboundTx, QueuedEvent};
///
/// let (raw, _) = tokio::sync::mpsc::channel::<QueuedEvent>(1);
/// let _sender = OutboundTx::Bounded(raw);
/// ```
///
/// ```compile_fail
/// use wss_mux::connection::OutboundTx;
///
/// fn inspect_sender(sender: OutboundTx) {
///     if let OutboundTx::Control(_) = sender {}
/// }
/// ```
#[derive(Clone)]
pub struct OutboundTx {
    queue: QueueTx<QueuedEvent>,
    retirement: Arc<Retirement>,
}

/// Receiver half of [`OutboundTx`].
///
/// ```compile_fail
/// use wss_mux::connection::OutboundRx;
///
/// fn inspect_receiver(receiver: OutboundRx) {
///     if let OutboundRx::Shared(_) = receiver {}
/// }
/// ```
pub struct OutboundRx {
    queue: QueueRx<QueuedEvent>,
    retirement: Arc<Retirement>,
}

/// A subscription's identifier and a reference to the event it matched.
pub struct QueuedEvent {
    id: String,
    envelope: Arc<EventEnvelope>,
}

impl QueuedEvent {
    pub fn id(&self) -> &str {
        &self.id
    }

    pub fn envelope(&self) -> &EventEnvelope {
        &self.envelope
    }
}

/// Why a non-blocking send failed.
#[derive(Debug)]
pub enum SendError {
    Full,
    Closed,
}

#[derive(Default)]
struct Retirement {
    retired: AtomicBool,
    waker: AtomicWaker,
}

impl OutboundTx {
    pub(crate) fn same_channel(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.retirement, &other.retirement)
    }

    /// Remaining slots on a bounded channel. Unlimited channels return `None`.
    pub fn capacity(&self) -> Option<usize> {
        self.queue.capacity()
    }

    pub(crate) fn try_send_event(
        &self,
        id: &str,
        envelope: &Arc<EventEnvelope>,
    ) -> Result<(), SendError> {
        if self.is_retired() {
            return Err(SendError::Closed);
        }
        self.queue.try_send(QueuedEvent {
            id: id.to_owned(),
            envelope: Arc::clone(envelope),
        })
    }

    pub fn is_retired(&self) -> bool {
        self.retirement.retired.load(Ordering::Acquire)
    }

    pub(crate) fn retire(&self) {
        self.retirement.retired.store(true, Ordering::Release);
        self.retirement.waker.wake();
    }
}

impl OutboundRx {
    pub(crate) fn is_retired(&self) -> bool {
        self.retirement.retired.load(Ordering::Acquire)
    }

    pub fn try_recv(&mut self) -> Result<QueuedEvent, TryRecvError> {
        if self.is_retired() {
            return Err(TryRecvError::Disconnected);
        }
        self.queue.try_recv()
    }
}

impl Stream for OutboundRx {
    type Item = QueuedEvent;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        this.retirement.waker.register(cx.waker());
        if this.is_retired() {
            return Poll::Ready(None);
        }
        Pin::new(&mut this.queue).poll_next(cx)
    }
}

pub(crate) fn event_channel(depth: usize) -> (OutboundTx, OutboundRx) {
    let (queue_tx, queue_rx) = channel(depth);
    let retirement = Arc::new(Retirement::default());
    (
        OutboundTx {
            queue: queue_tx,
            retirement: retirement.clone(),
        },
        OutboundRx {
            queue: queue_rx,
            retirement,
        },
    )
}

/// Non-blocking sender for connection-level replies.
#[derive(Clone)]
pub(crate) struct ControlTx {
    queue: QueueTx<Outbound>,
    full: Option<Arc<Notify>>,
}

pub(crate) struct ControlRx(QueueRx<Outbound>);

pub(crate) fn control_channel(depth: usize, full: Option<Arc<Notify>>) -> (ControlTx, ControlRx) {
    let (tx, rx) = channel(depth);
    (ControlTx { queue: tx, full }, ControlRx(rx))
}

impl ControlTx {
    pub(crate) fn try_send(&self, reply: Outbound) -> Result<(), SendError> {
        let result = self.queue.try_send(reply);
        if matches!(result, Err(SendError::Full)) {
            if let Some(full) = &self.full {
                full.notify_one();
            }
        }
        result
    }

    #[cfg(test)]
    pub(crate) fn capacity(&self) -> Option<usize> {
        self.queue.capacity()
    }
}

impl Stream for ControlRx {
    type Item = Outbound;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Outbound>> {
        Pin::new(&mut self.get_mut().0).poll_next(cx)
    }
}

enum QueueTx<T> {
    Bounded(mpsc::Sender<T>),
    Unbounded(mpsc::UnboundedSender<T>),
}

impl<T> Clone for QueueTx<T> {
    fn clone(&self) -> Self {
        match self {
            Self::Bounded(tx) => Self::Bounded(tx.clone()),
            Self::Unbounded(tx) => Self::Unbounded(tx.clone()),
        }
    }
}

impl<T> QueueTx<T> {
    fn try_send(&self, item: T) -> Result<(), SendError> {
        match self {
            Self::Bounded(tx) => tx.try_send(item).map_err(|error| match error {
                TrySendError::Full(_) => SendError::Full,
                TrySendError::Closed(_) => SendError::Closed,
            }),
            Self::Unbounded(tx) => tx.send(item).map_err(|_| SendError::Closed),
        }
    }

    fn capacity(&self) -> Option<usize> {
        match self {
            Self::Bounded(tx) => Some(tx.capacity()),
            Self::Unbounded(_) => None,
        }
    }
}

enum QueueRx<T> {
    Bounded(mpsc::Receiver<T>),
    Unbounded(mpsc::UnboundedReceiver<T>),
}

impl<T> QueueRx<T> {
    fn try_recv(&mut self) -> Result<T, TryRecvError> {
        match self {
            Self::Bounded(rx) => rx.try_recv(),
            Self::Unbounded(rx) => rx.try_recv(),
        }
    }
}

impl<T> Stream for QueueRx<T> {
    type Item = T;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<T>> {
        match self.get_mut() {
            Self::Bounded(rx) => rx.poll_recv(cx),
            Self::Unbounded(rx) => rx.poll_recv(cx),
        }
    }
}

fn channel<T>(depth: usize) -> (QueueTx<T>, QueueRx<T>) {
    if depth == 0 {
        let (tx, rx) = mpsc::unbounded_channel();
        (QueueTx::Unbounded(tx), QueueRx::Unbounded(rx))
    } else {
        let (tx, rx) = mpsc::channel(depth);
        (QueueTx::Bounded(tx), QueueRx::Bounded(rx))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use futures_util::StreamExt;

    fn event() -> Arc<EventEnvelope> {
        Arc::new(EventEnvelope {
            stream: "events".into(),
            key: None,
            payload: serde_json::Value::Null,
        })
    }

    #[test]
    fn zero_depth_is_unbounded_and_never_full() {
        let (tx, _rx) = event_channel(0);
        assert_eq!(tx.capacity(), None);
        let event = event();
        // Far more than any bounded default, with nothing draining it.
        for _ in 0..10_000 {
            tx.try_send_event("s", &event)
                .expect("an unbounded channel never returns Full");
        }
    }

    #[tokio::test]
    async fn outbound_rx_is_a_stream_that_ends_when_senders_drop() {
        let (tx, mut rx) = event_channel(4);
        tx.try_send_event("s", &event()).unwrap();
        assert_eq!(rx.next().await.unwrap().id(), "s");
        drop(tx);
        assert!(
            rx.next().await.is_none(),
            "the stream must end once every sender is dropped"
        );
    }

    #[tokio::test]
    async fn streammap_merges_per_sub_receivers_and_evicts_closed() {
        use std::collections::HashSet;
        use tokio_stream::StreamMap;

        // The writer relies on exactly this: a dynamic set of per-sub
        // receivers merged fairly, with a sub auto-evicted when its
        // senders drop (unsubscribe / overflow / teardown).
        let (tx_a, rx_a) = event_channel(4);
        let (tx_b, rx_b) = event_channel(0); // an "unlimited" sub
        let mut map: StreamMap<String, OutboundRx> = StreamMap::new();
        map.insert("a".into(), rx_a);
        map.insert("b".into(), rx_b);

        let event = event();
        tx_a.try_send_event("a", &event).unwrap();
        tx_b.try_send_event("b", &event).unwrap();
        let mut seen = HashSet::new();
        for _ in 0..2 {
            let (k, _v) = map.next().await.expect("merged item");
            seen.insert(k);
        }
        assert_eq!(seen.len(), 2, "both per-sub streams are merged");

        drop(tx_a); // sub "a" goes away (unsub / overflow / teardown)
        for _ in 0..4 {
            tx_b.try_send_event("b", &event).unwrap();
        }
        // "a" must never yield again; "b" keeps delivering.
        for _ in 0..4 {
            let (k, _) = map.next().await.expect("b still delivers");
            assert_eq!(k, "b", "the closed sub must not yield");
        }
        drop(tx_b);
        assert!(
            map.next().await.is_none(),
            "the map terminates once every sub stream is closed (writer exits)"
        );
    }

    #[test]
    fn nonzero_depth_is_bounded_and_fulls_at_capacity() {
        let (tx, _rx) = event_channel(2);
        assert_eq!(tx.capacity(), Some(2));
        let event = event();
        tx.try_send_event("s", &event).expect("1st fits");
        tx.try_send_event("s", &event).expect("2nd fits");
        assert!(
            matches!(tx.try_send_event("s", &event), Err(SendError::Full)),
            "a bounded channel must report Full past capacity"
        );
    }
}
