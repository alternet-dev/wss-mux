use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::task::{Context, Poll};

use futures_util::{task::AtomicWaker, Stream, StreamExt};
use tokio::sync::mpsc::error::{TryRecvError, TrySendError};
use tokio::sync::{mpsc, Notify};

use crate::envelope::{EventEnvelope, ServerFrame};

pub type ConnId = u64;

/// Outbound is what the writer task drains from the per-connection queue.
///
/// `Frame` carries events and keep-open control replies.
/// `Close` is the final message. The
/// writer emits the optional accompanying frame, then sends a WebSocket
/// close with the given code, then exits.
#[derive(Debug, Clone)]
pub enum Outbound {
    Frame(ServerFrame),
    Close {
        code: u16,
        reason: String,
        frame: Option<ServerFrame>,
    },
}

impl Outbound {
    pub fn normal_close() -> Self {
        Self::Close {
            code: 1000,
            reason: String::new(),
            frame: None,
        }
    }
}

/// Non-blocking sender for a bounded or unlimited outbound queue.
#[derive(Clone)]
pub enum OutboundTx {
    /// A caller-supplied Tokio sender for owned frames.
    Bounded(mpsc::Sender<Outbound>),
    /// A caller-supplied Tokio sender for owned frames.
    Unbounded(mpsc::UnboundedSender<Outbound>),
    #[doc(hidden)]
    Control(ControlOutboundTx),
    #[doc(hidden)]
    Shared(SharedOutboundTx),
}

/// Receiver half of [`OutboundTx`].
pub enum OutboundRx {
    Bounded(mpsc::Receiver<Outbound>),
    Unbounded(mpsc::UnboundedReceiver<Outbound>),
    #[doc(hidden)]
    Shared(SharedOutboundRx),
}

/// Why a non-blocking send failed.
#[derive(Debug)]
pub enum SendError {
    Full,
    Closed,
}

/// Build a queue that shares event payloads until the receiver takes
/// ownership of the frame. A depth of zero selects an unlimited queue.
pub fn outbound_channel(depth: usize) -> (OutboundTx, OutboundRx) {
    let (tx, rx) = event_channel(depth);
    (tx, OutboundRx::Shared(SharedOutboundRx(rx)))
}

#[doc(hidden)]
#[derive(Clone)]
pub struct ControlOutboundTx {
    tx: mpsc::Sender<Outbound>,
    full: Arc<Notify>,
}

pub(crate) fn control_channel(depth: usize, full: Arc<Notify>) -> (OutboundTx, OutboundRx) {
    let (tx, rx) = mpsc::channel(depth);
    (
        OutboundTx::Control(ControlOutboundTx { tx, full }),
        OutboundRx::Bounded(rx),
    )
}

fn send_error<T>(error: TrySendError<T>) -> SendError {
    match error {
        TrySendError::Full(_) => SendError::Full,
        TrySendError::Closed(_) => SendError::Closed,
    }
}

impl OutboundTx {
    pub(crate) fn same_channel(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Bounded(a), Self::Bounded(b)) => a.same_channel(b),
            (Self::Unbounded(a), Self::Unbounded(b)) => a.same_channel(b),
            (Self::Control(a), Self::Control(b)) => a.tx.same_channel(&b.tx),
            (Self::Shared(a), Self::Shared(b)) => Arc::ptr_eq(&a.retirement, &b.retirement),
            _ => false,
        }
    }

    /// Non-blocking send. A bounded channel at capacity returns
    /// [`SendError::Full`].
    pub fn try_send(&self, item: Outbound) -> Result<(), SendError> {
        match self {
            Self::Bounded(tx) => tx.try_send(item).map_err(send_error),
            Self::Unbounded(tx) => tx.send(item).map_err(|_| SendError::Closed),
            Self::Control(control) => control.tx.try_send(item).map_err(|error| {
                if matches!(&error, TrySendError::Full(_)) {
                    control.full.notify_one();
                }
                send_error(error)
            }),
            Self::Shared(tx) => tx.try_send(SubscriptionItem::Frame(item)),
        }
    }

    /// Remaining slots on a bounded channel. Unlimited channels return `None`.
    pub fn capacity(&self) -> Option<usize> {
        match self {
            Self::Bounded(tx) => Some(tx.capacity()),
            Self::Unbounded(_) => None,
            Self::Control(control) => Some(control.tx.capacity()),
            Self::Shared(tx) => match &tx.queue {
                QueueTx::Bounded(tx) => Some(tx.capacity()),
                QueueTx::Unbounded(_) => None,
            },
        }
    }

    pub(crate) fn try_send_event(
        &self,
        id: &str,
        envelope: &Arc<EventEnvelope>,
    ) -> Result<(), SendError> {
        let item = SubscriptionItem::Event {
            id: id.to_owned(),
            envelope: Arc::clone(envelope),
        };
        match self {
            Self::Shared(tx) => tx.try_send(item),
            // Callers can still supply a raw Tokio queue for owned frames.
            _ => self.try_send(item.into_outbound()),
        }
    }

    pub(crate) fn retire(&self) {
        if let Self::Shared(tx) = self {
            tx.retirement.retired.store(true, Ordering::Release);
            tx.retirement.waker.wake();
        }
    }
}

impl OutboundRx {
    pub async fn recv(&mut self) -> Option<Outbound> {
        self.next().await
    }

    pub fn try_recv(&mut self) -> Result<Outbound, TryRecvError> {
        match self {
            Self::Bounded(rx) => rx.try_recv(),
            Self::Unbounded(rx) => rx.try_recv(),
            Self::Shared(rx) => rx.0.try_recv().map(SubscriptionItem::into_outbound),
        }
    }
}

impl Stream for OutboundRx {
    type Item = Outbound;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Outbound>> {
        match self.get_mut() {
            Self::Bounded(rx) => rx.poll_recv(cx),
            Self::Unbounded(rx) => rx.poll_recv(cx),
            Self::Shared(rx) => {
                rx.0.poll_next_unpin(cx)
                    .map(|item| item.map(SubscriptionItem::into_outbound))
            }
        }
    }
}

pub(crate) enum SubscriptionItem {
    Event {
        id: String,
        envelope: Arc<EventEnvelope>,
    },
    Frame(Outbound),
}

impl SubscriptionItem {
    fn into_outbound(self) -> Outbound {
        match self {
            Self::Frame(frame) => frame,
            Self::Event { id, envelope } => {
                let EventEnvelope {
                    stream,
                    key,
                    payload,
                } = Arc::try_unwrap(envelope).unwrap_or_else(|shared| (*shared).clone());
                Outbound::Frame(ServerFrame::Event {
                    id,
                    stream,
                    key,
                    payload,
                })
            }
        }
    }
}

#[derive(Default)]
struct Retirement {
    retired: AtomicBool,
    waker: AtomicWaker,
}

#[doc(hidden)]
#[derive(Clone)]
pub struct SharedOutboundTx {
    queue: QueueTx,
    retirement: Arc<Retirement>,
}

#[derive(Clone)]
enum QueueTx {
    Bounded(mpsc::Sender<SubscriptionItem>),
    Unbounded(mpsc::UnboundedSender<SubscriptionItem>),
}

impl SharedOutboundTx {
    fn try_send(&self, item: SubscriptionItem) -> Result<(), SendError> {
        if self.retirement.retired.load(Ordering::Acquire) {
            return Err(SendError::Closed);
        }
        match &self.queue {
            QueueTx::Bounded(tx) => tx.try_send(item).map_err(send_error),
            QueueTx::Unbounded(tx) => tx.send(item).map_err(|_| SendError::Closed),
        }
    }
}

#[doc(hidden)]
pub struct SharedOutboundRx(EventRx);

pub(crate) struct EventRx {
    queue: QueueRx,
    retirement: Arc<Retirement>,
}

enum QueueRx {
    Bounded(mpsc::Receiver<SubscriptionItem>),
    Unbounded(mpsc::UnboundedReceiver<SubscriptionItem>),
}

impl EventRx {
    pub(crate) fn is_retired(&self) -> bool {
        self.retirement.retired.load(Ordering::Acquire)
    }

    pub(crate) fn try_recv(&mut self) -> Result<SubscriptionItem, TryRecvError> {
        if self.is_retired() {
            return Err(TryRecvError::Disconnected);
        }
        match &mut self.queue {
            QueueRx::Bounded(rx) => rx.try_recv(),
            QueueRx::Unbounded(rx) => rx.try_recv(),
        }
    }
}

impl Stream for EventRx {
    type Item = SubscriptionItem;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        this.retirement.waker.register(cx.waker());
        if this.is_retired() {
            return Poll::Ready(None);
        }
        match &mut this.queue {
            QueueRx::Bounded(rx) => rx.poll_recv(cx),
            QueueRx::Unbounded(rx) => rx.poll_recv(cx),
        }
    }
}

pub(crate) fn event_channel(depth: usize) -> (OutboundTx, EventRx) {
    let (tx, rx) = if depth == 0 {
        let (tx, rx) = mpsc::unbounded_channel();
        (QueueTx::Unbounded(tx), QueueRx::Unbounded(rx))
    } else {
        let (tx, rx) = mpsc::channel(depth);
        (QueueTx::Bounded(tx), QueueRx::Bounded(rx))
    };
    let retirement = Arc::new(Retirement::default());
    (
        OutboundTx::Shared(SharedOutboundTx {
            queue: tx,
            retirement: retirement.clone(),
        }),
        EventRx {
            queue: rx,
            retirement,
        },
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn frame() -> Outbound {
        Outbound::Frame(ServerFrame::Error {
            code: "x".into(),
            message: "x".into(),
            id: None,
        })
    }

    #[test]
    fn zero_depth_is_unbounded_and_never_full() {
        let (tx, _rx) = outbound_channel(0);
        assert_eq!(tx.capacity(), None);
        // Far more than any bounded default, with nothing draining it.
        for _ in 0..10_000 {
            tx.try_send(frame())
                .expect("an unbounded channel never returns Full");
        }
    }

    #[tokio::test]
    async fn outbound_rx_is_a_stream_that_ends_when_senders_drop() {
        let (tx, mut rx) = outbound_channel(4);
        tx.try_send(frame()).unwrap();
        assert!(matches!(rx.next().await, Some(Outbound::Frame(_))));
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
        let (tx_a, rx_a) = outbound_channel(4);
        let (tx_b, rx_b) = outbound_channel(0); // an "unlimited" sub
        let mut map: StreamMap<String, OutboundRx> = StreamMap::new();
        map.insert("a".into(), rx_a);
        map.insert("b".into(), rx_b);

        tx_a.try_send(frame()).unwrap();
        tx_b.try_send(frame()).unwrap();
        let mut seen = HashSet::new();
        for _ in 0..2 {
            let (k, _v) = map.next().await.expect("merged item");
            seen.insert(k);
        }
        assert_eq!(seen.len(), 2, "both per-sub streams are merged");

        drop(tx_a); // sub "a" goes away (unsub / overflow / teardown)
        for _ in 0..4 {
            tx_b.try_send(frame()).unwrap();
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
        let (tx, _rx) = outbound_channel(2);
        assert_eq!(tx.capacity(), Some(2));
        tx.try_send(frame()).expect("1st fits");
        tx.try_send(frame()).expect("2nd fits");
        assert!(
            matches!(tx.try_send(frame()), Err(SendError::Full)),
            "a bounded channel must report Full past capacity"
        );
    }
}
