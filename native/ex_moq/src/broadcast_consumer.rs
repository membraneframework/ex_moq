mod data;
mod subscriptions;

use std::collections::{BTreeMap, HashMap};
use std::ops::ControlFlow;
use std::time::Duration;

use rustler::{LocalPid, OwnedEnv};

use hang::moq_net;

use tokio::sync::mpsc;
use tokio::task::AbortHandle;

use crate::catalog;
use crate::data_track::{self, DataEntry};
use crate::messages::{self, Token};
use crate::runtime;
use crate::subscription::Subscription;
use crate::track_format::{CatalogContainer, WireContainer, default_priority};

use subscriptions::{Reader, Subscriptions};

#[derive(rustler::NifTaggedEnum)]
pub(crate) enum CloseReason {
    Ended,
    NotAnnounced,
    Crashed,
    CatalogError(String),
}

#[derive(Debug, thiserror::Error)]
enum TrackError {
    #[error("not advertised in the catalog")]
    NotAdvertised,
    #[error(transparent)]
    Container(moq_mux::Error),
    #[error("subscribe failed: {0}")]
    SubscribeFailed(#[from] moq_net::Error),
    #[error("track read failed: {0}")]
    ReadFailed(moq_mux::Error),
    #[error("unsupported data track: {0:?}")]
    Unsupported(data_track::Unsupported),
    #[error("data stream rolled to a second group")]
    Rolled,
    #[error("undecodable data stream: {0}")]
    Undecodable(String),
    #[error(transparent)]
    Panicked(tokio::task::JoinError),
}

struct CloseGuard {
    env: OwnedEnv,
    pid: LocalPid,
    path: String,
    reason: Option<CloseReason>,
}

impl Drop for CloseGuard {
    fn drop(&mut self) {
        if let Some(reason) = self.reason.take() {
            let _ = messages::send_broadcast_closed(&mut self.env, self.pid, &self.path, reason);
        };
    }
}

pub(crate) struct Closed;

struct Rendition {
    kind: moq_mux::container::Kind,
    container: CatalogContainer,
}

enum Command {
    Subscribe {
        track: String,
        token: Token,
        params: Subscription,
    },
    Unsubscribe {
        token: Token,
    },
    Close,
}

pub(crate) struct Handle {
    commands: mpsc::UnboundedSender<Command>,
    task: AbortHandle,
}

impl Drop for Handle {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl Handle {
    pub(crate) fn subscribe(
        &self,
        track: String,
        token: Token,
        params: Subscription,
    ) -> Result<(), Closed> {
        self.commands
            .send(Command::Subscribe {
                track,
                token,
                params,
            })
            .map_err(|_push_error| Closed)
    }

    pub(crate) fn unsubscribe(&self, token: Token) {
        let _ = self.commands.send(Command::Unsubscribe { token });
    }

    pub(crate) fn close(&self) {
        let _ = self.commands.send(Command::Close);
    }
}

pub(crate) fn spawn(session: &crate::session::Handle, path: String, pid: LocalPid) -> Handle {
    let origin = session.subscribe.consume();
    let (commands_tx, commands_rx) = mpsc::unbounded_channel();

    let task = runtime().spawn({
        async move {
            let mut guard = CloseGuard {
                env: OwnedEnv::new(),
                pid,
                path: path.clone(),
                // default exit reason that gets reported on Driver panic
                reason: Some(CloseReason::Crashed),
            };

            guard.reason = Driver::run_broadcast(origin, path, pid, commands_rx).await;
        }
    });

    Handle {
        commands: commands_tx,
        task: task.abort_handle(),
    }
}

struct Driver {
    env: OwnedEnv,
    pid: LocalPid,
    path: String,
    commands: mpsc::UnboundedReceiver<Command>,
    catalog: catalog::Consumer,
    renditions: HashMap<String, Rendition>,
    data: BTreeMap<String, DataEntry>,
    subs: Subscriptions,
}

impl Driver {
    async fn run_broadcast(
        origin: moq_net::origin::Consumer,
        path: String,
        pid: LocalPid,
        commands: mpsc::UnboundedReceiver<Command>,
    ) -> Option<CloseReason> {
        let Ok(broadcast) = origin.routed_broadcast(&path).await else {
            return Some(CloseReason::NotAnnounced);
        };

        let format = moq_mux::catalog::CatalogFormat::detect(&path).unwrap_or_default();
        let catalog = match catalog::Consumer::new(&broadcast, format).await {
            Ok(catalog) => catalog,
            Err(e) => return Some(CloseReason::CatalogError(e.to_string())),
        };

        let mut env = OwnedEnv::new();
        if messages::send_broadcast_ready(&mut env, pid, &path).is_err() {
            return None;
        }

        Self {
            env,
            pid,
            path,
            commands,
            catalog,
            renditions: HashMap::new(),
            data: BTreeMap::new(),
            subs: Subscriptions::new(broadcast),
        }
        .run()
        .await
    }

    async fn run(mut self) -> Option<CloseReason> {
        loop {
            let control_flow = tokio::select! {
              command = self.commands.recv() => self.handle_command(command),
              snapshot = self.catalog.next() => self.handle_catalog(snapshot),
              finished = self.subs.finished() => self.handle_finished(finished),
            };

            if let ControlFlow::Break(reason) = control_flow {
                return reason;
            }

            // needed because the catalog.next() branch
            // does not consume tokio budget
            tokio::task::coop::consume_budget().await;
        }
    }

    fn handle_command(&mut self, command: Option<Command>) -> ControlFlow<Option<CloseReason>> {
        match command {
            None | Some(Command::Close) => ControlFlow::Break(None),
            Some(Command::Unsubscribe { token }) => {
                self.subs.unsubscribe(token);
                ControlFlow::Continue(())
            }
            Some(Command::Subscribe {
                track,
                token,
                params,
            }) => {
                let result = self
                    .get_reader(&track, &params)
                    .and_then(|(reader, priority)| {
                        self.subs.subscribe(
                            token,
                            self.pid,
                            track,
                            reader,
                            resolve_subscription(params, priority),
                        )
                    });

                match result.or_else(|e| {
                    messages::send_track_error(&mut self.env, self.pid, token, e.to_string())
                }) {
                    Ok(()) => ControlFlow::Continue(()),
                    Err(messages::PidDead) => ControlFlow::Break(None),
                }
            }
        }
    }

    fn handle_catalog(
        &mut self,
        snapshot: Result<Option<catalog::Snapshot>, moq_mux::Error>,
    ) -> ControlFlow<Option<CloseReason>> {
        let close_reason = match snapshot {
            Ok(Some(catalog::Snapshot { media, data })) => {
                self.renditions = advertised_renditions(&media);

                match self.report_data(data).and_then(|()| {
                    messages::send_catalog(&mut self.env, self.pid, &self.path, &media)
                }) {
                    Ok(()) => return ControlFlow::Continue(()),
                    Err(messages::PidDead) => return ControlFlow::Break(None),
                }
            }
            Ok(None) => CloseReason::Ended,
            Err(e) => CloseReason::CatalogError(e.to_string()),
        };
        ControlFlow::Break(Some(close_reason))
    }

    fn handle_finished(
        &mut self,
        (token, result): (Token, Result<(), TrackError>),
    ) -> ControlFlow<Option<CloseReason>> {
        let send_result = match result {
            Ok(()) => messages::send_track_finished(&mut self.env, self.pid, token),
            Err(e) => messages::send_track_error(&mut self.env, self.pid, token, e.to_string()),
        };

        match send_result {
            Ok(()) => ControlFlow::Continue(()),
            Err(messages::PidDead) => ControlFlow::Break(None),
        }
    }

    /// Reports the data tracks when they change. A broadcast without any reports nothing.
    fn report_data(&mut self, data: BTreeMap<String, DataEntry>) -> Result<(), messages::PidDead> {
        if self.data == data {
            return Ok(());
        }
        self.data = data;
        messages::send_data_catalog(&mut self.env, self.pid, &self.path, &self.data)
    }

    fn get_reader(&self, track: &str, params: &Subscription) -> Result<(Reader, u8), TrackError> {
        if let Some(rendition) = self.renditions.get(track) {
            let container = WireContainer::new(&rendition.container, rendition.kind)
                .map_err(TrackError::Container)?;
            return Ok((Reader::Media(container), default_priority(rendition.kind)));
        }

        match self.data.get(track) {
            None => Err(TrackError::NotAdvertised),
            Some(DataEntry::Unsupported(reason)) => Err(TrackError::Unsupported(reason.clone())),
            Some(DataEntry::Supported { format, wire }) => {
                let layout = data::Layout {
                    format: format.clone(),
                    wire: *wire,
                    max_payload: usize::try_from(params.max_payload).unwrap_or(usize::MAX),
                };
                Ok((Reader::Data(layout), data_track::DEFAULT_PRIORITY))
            }
        }
    }
}

fn resolve_subscription(
    params: Subscription,
    default_priority: u8,
) -> moq_net::track::Subscription {
    moq_net::track::Subscription::default()
        .with_priority(params.priority.unwrap_or(default_priority))
        .with_start(params.group_start.map(moq_net::track::Position::group))
        .with_max_age(Duration::from_nanos(params.latency_ns))
}

fn advertised_renditions(catalog: &moq_mux::catalog::hang::Catalog) -> HashMap<String, Rendition> {
    let videos = catalog.video.renditions.iter().map(|(name, config)| {
        let rendition = Rendition {
            kind: moq_mux::container::Kind::Video,
            container: config.container.clone(),
        };
        (name.clone(), rendition)
    });

    let audios = catalog.audio.renditions.iter().map(|(name, config)| {
        let rendition = Rendition {
            kind: moq_mux::container::Kind::Audio,
            container: config.container.clone(),
        };
        (name.clone(), rendition)
    });

    videos.chain(audios).collect()
}
