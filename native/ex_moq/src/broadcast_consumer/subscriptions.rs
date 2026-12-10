use std::collections::HashMap;
use std::time::Duration;

use rustler::{LocalPid, OwnedEnv};

use hang::moq_net;
use tokio::sync::watch;
use tokio::task::{AbortHandle, JoinSet};

use crate::messages::{self, Token};
use crate::subscription::Subscription;
use crate::track_format::{WireContainer, default_priority};

use super::TrackError;

type WireConsumer = moq_mux::container::Consumer<WireContainer>;

struct Active {
    abort: AbortHandle,
    kind: moq_mux::container::Kind,
    updates: watch::Sender<moq_net::track::Subscription>,
}

pub(super) struct Subscriptions {
    broadcast: moq_net::broadcast::Consumer,
    tasks: JoinSet<(Token, Result<(), TrackError>)>,
    active: HashMap<Token, Active>,
}

impl Subscriptions {
    pub(super) fn new(broadcast: moq_net::broadcast::Consumer) -> Self {
        Self {
            broadcast,
            tasks: JoinSet::new(),
            active: HashMap::new(),
        }
    }

    pub(super) fn subscribe(
        &mut self,
        token: Token,
        pid: LocalPid,
        track: String,
        kind: moq_mux::container::Kind,
        container: WireContainer,
        params: Subscription,
    ) -> Result<(), TrackError> {
        let consumer = self
            .broadcast
            .track(&track)
            .map_err(TrackError::SubscribeFailed)?;

        let subscription = resolve_subscription(params, kind);
        let (updates, updates_rx) = watch::channel(subscription.clone());

        let abort = self.tasks.spawn(async move {
            let result =
                run_subscription(token, pid, consumer, container, subscription, updates_rx);
            (token, result.await)
        });

        let active = Active {
            abort,
            kind,
            updates,
        };

        if let Some(previous) = self.active.insert(token, active) {
            previous.abort.abort();
        }
        Ok(())
    }

    /// Hands new delivery preferences to the task of a live subscription.
    /// A token without a live subscription is ignored.
    pub(super) fn update(&mut self, token: Token, params: Subscription) {
        if let Some(active) = self.active.get(&token) {
            let _ = active
                .updates
                .send(resolve_subscription(params, active.kind));
        }
    }

    pub(super) fn unsubscribe(&mut self, token: Token) {
        if let Some(active) = self.active.remove(&token) {
            active.abort.abort();
        }
    }

    pub(super) async fn finished(&mut self) -> (Token, Result<(), TrackError>) {
        loop {
            match self.tasks.join_next_with_id().await {
                Some(Ok((_id, (token, result)))) => {
                    self.active.remove(&token);
                    return (token, result);
                }
                Some(Err(join_error)) if join_error.is_cancelled() => continue,
                Some(Err(join_error)) => {
                    let id = join_error.id();
                    let token = self
                        .active
                        .iter()
                        .find(|(_, active)| active.abort.id() == id)
                        .map(|(token, _)| *token);

                    let Some(token) = token else { continue };

                    self.active.remove(&token);
                    return (token, Err(TrackError::Panicked(join_error)));
                }
                None => std::future::pending().await,
            }
        }
    }
}

fn resolve_subscription(
    params: Subscription,
    kind: moq_mux::container::Kind,
) -> moq_net::track::Subscription {
    moq_net::track::Subscription::default()
        .with_priority(params.priority.unwrap_or(default_priority(kind)))
        .with_start(params.group_start.map(moq_net::track::Position::group))
        .with_max_age(Duration::from_nanos(params.latency_ns))
}

async fn run_subscription(
    token: Token,
    pid: LocalPid,
    consumer: moq_net::track::Consumer,
    container: WireContainer,
    subscription: moq_net::track::Subscription,
    mut updates: watch::Receiver<moq_net::track::Subscription>,
) -> Result<(), TrackError> {
    let subscriber = consumer.subscribe(subscription).await?;
    let control = subscriber.control();
    let mut consumer = WireConsumer::new(subscriber, container);

    let mut env = OwnedEnv::new();
    let mut updates_open = true;

    loop {
        tokio::select! {
            biased;

            changed = updates.changed(), if updates_open => match changed {
                Ok(()) => {
                    let update = updates.borrow_and_update().clone();
                    apply_update(&mut consumer, &control, &update);
                }
                // the sender is dropped together with this task's abort
                Err(_sender_dropped) => updates_open = false,
            },

            frame = consumer.read() => {
                let Some(frame) = frame.map_err(TrackError::ReadFailed)? else {
                    break;
                };
                if let Err(messages::PidDead) = messages::send_frame(&mut env, pid, token, frame) {
                    break;
                }
            }
        }
    }

    Ok(())
}

/// Applies the priority and the max age of `update` to a live subscription.
/// The group range the subscription started with is kept.
fn apply_update(
    consumer: &mut WireConsumer,
    control: &moq_net::track::Control,
    update: &moq_net::track::Subscription,
) {
    // also moves the max age of the wire subscription
    consumer.set_max_age(update.max_age);

    // fails only once the track has ended, when there is nothing left to steer
    let _ = control.update(control.subscription().with_priority(update.priority));
}
