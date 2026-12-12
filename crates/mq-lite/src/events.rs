//! Lite subscription events.
//! lite 订阅事件。
//!
//! When a client changes its lite subscription the broker must notify the
//! dispatching path so parked POP_LITE pulls can re-evaluate their queues. This
//! module provides a small fan-out bus over `std::sync::mpsc`; the broker
//! publishes changes from LITE_SUBSCRIPTION_CTL.
//! 客户端变更 lite 订阅时，broker 需通知分发路径，使挂起的 POP_LITE 拉取重新
//! 评估队列。本模块提供基于 `std::sync::mpsc` 的小型扇出总线；broker 在
//! LITE_SUBSCRIPTION_CTL 后发布变更。

use std::sync::mpsc::{channel, Receiver, Sender};
use std::sync::Mutex;

/// One subscription change.
/// 一次订阅变更。
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LiteEvent {
    pub group: String,
    pub topic: String,
    /// PARTIAL_ADD / PARTIAL_REMOVE / COMPLETE_ADD / COMPLETE_REMOVE.
    pub action: String,
    /// Lite topics carried by the request.
    pub lite_topics: Vec<String>,
}

/// Fan-out bus for lite events.
/// lite 事件扇出总线。
#[derive(Default)]
pub struct LiteEventBus {
    senders: Mutex<Vec<Sender<LiteEvent>>>,
}

impl LiteEventBus {
    pub fn new() -> Self {
        Self::default()
    }

    /// Register a subscriber; dropping the receiver removes it on the next publish.
    /// 注册订阅者；接收端 drop 后会在下一次 publish 时被移除。
    pub fn subscribe(&self) -> Receiver<LiteEvent> {
        let (sender, receiver) = channel();
        self.senders.lock().expect("lite event lock").push(sender);
        receiver
    }

    /// Publish to every live subscriber, returning the delivery count.
    /// 向所有存活订阅者发布，返回送达数量。
    pub fn publish(&self, event: LiteEvent) -> usize {
        let mut senders = self.senders.lock().expect("lite event lock");
        let mut delivered = 0;
        senders.retain(|sender| match sender.send(event.clone()) {
            Ok(()) => {
                delivered += 1;
                true
            }
            Err(_) => false,
        });
        delivered
    }

    pub fn subscriber_count(&self) -> usize {
        self.senders.lock().expect("lite event lock").len()
    }
}

#[cfg(test)]
mod tests {
    use super::{LiteEvent, LiteEventBus};

    fn event(topic: &str) -> LiteEvent {
        LiteEvent {
            group: "group-a".into(),
            topic: topic.into(),
            action: "COMPLETE_ADD".into(),
            lite_topics: vec!["a".into(), "b".into()],
        }
    }

    #[test]
    fn publish_fans_out_to_all_subscribers() {
        let bus = LiteEventBus::new();
        let first = bus.subscribe();
        let second = bus.subscribe();
        assert_eq!(bus.publish(event("parent")), 2);
        assert_eq!(first.recv().unwrap(), event("parent"));
        assert_eq!(second.recv().unwrap(), event("parent"));
        assert_eq!(bus.subscriber_count(), 2);
    }

    #[test]
    fn dropped_receiver_is_removed() {
        let bus = LiteEventBus::new();
        let receiver = bus.subscribe();
        drop(receiver);
        assert_eq!(bus.publish(event("parent")), 0);
        assert_eq!(bus.subscriber_count(), 0);
    }

    #[test]
    fn no_subscribers_is_a_noop() {
        let bus = LiteEventBus::new();
        assert_eq!(bus.publish(event("parent")), 0);
        assert_eq!(bus.subscriber_count(), 0);
    }
}
