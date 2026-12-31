use std::collections::HashMap;

use rustler::{LocalPid, OwnedEnv};

use hang::moq_net;
use tokio::task::{AbortHandle, JoinSet};

use crate::messages::{self, Token};
use crate::track_format::WireContainer;

use super::{TrackError, data};

type WireConsumer = moq_mux::container::Consumer<WireContainer>;

/// How the frames of a subscribed track are read.
pub(super) enum Reader {
    Media(WireContainer),
    Data(data::Layout),
}

pub(super) struct Subscriptions {
    broadcast: moq_net::broadcast::Consumer,
    tasks: JoinSet<(Token, Result<(), TrackError>)>,
    aborts: HashMap<Token, AbortHandle>,
}

impl Subscriptions {
    pub(super) fn new(broadcast: moq_net::broadcast::Consumer) -> Self {
        Self {
            broadcast,
            tasks: JoinSet::new(),
            aborts: HashMap::new(),
        }
    }

    pub(super) fn subscribe(
        &mut self,
        token: Token,
        pid: LocalPid,
        track: String,
        reader: Reader,
        subscription: moq_net::track::Subscription,
    ) -> Result<(), TrackError> {
        let consumer = self
            .broadcast
            .track(&track)
            .map_err(TrackError::SubscribeFailed)?;

        let handle = self.tasks.spawn(async move {
            let result = match reader {
                Reader::Media(container) => {
                    run_subscription(token, pid, consumer, container, subscription).await
                }
                Reader::Data(layout) => {
                    data::run_subscription(token, pid, consumer, layout, subscription).await
                }
            };
            (token, result)
        });

        if let Some(previous) = self.aborts.insert(token, handle) {
            previous.abort();
        }
        Ok(())
    }

    pub(super) fn unsubscribe(&mut self, token: Token) {
        if let Some(handle) = self.aborts.remove(&token) {
            handle.abort();
        }
    }

    pub(super) async fn finished(&mut self) -> (Token, Result<(), TrackError>) {
        loop {
            match self.tasks.join_next_with_id().await {
                Some(Ok((_id, (token, result)))) => {
                    self.aborts.remove(&token);
                    return (token, result);
                }
                Some(Err(join_error)) if join_error.is_cancelled() => continue,
                Some(Err(join_error)) => {
                    let id = join_error.id();
                    let token = self
                        .aborts
                        .iter()
                        .find(|(_, handle)| handle.id() == id)
                        .map(|(token, _)| *token);

                    let Some(token) = token else { continue };

                    self.aborts.remove(&token);
                    return (token, Err(TrackError::Panicked(join_error)));
                }
                None => std::future::pending().await,
            }
        }
    }
}

async fn run_subscription(
    token: Token,
    pid: LocalPid,
    consumer: moq_net::track::Consumer,
    container: WireContainer,
    subscription: moq_net::track::Subscription,
) -> Result<(), TrackError> {
    let subscriber = consumer.subscribe(subscription).await?;
    let mut consumer = WireConsumer::new(subscriber, container);

    let mut env = OwnedEnv::new();

    loop {
        let Some(frame) = consumer.read().await.map_err(TrackError::ReadFailed)? else {
            break;
        };
        if let Err(messages::PidDead) = messages::send_frame(&mut env, pid, token, frame) {
            break;
        }
    }

    Ok(())
}
