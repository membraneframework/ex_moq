use std::sync::{Mutex, MutexGuard, OnceLock};
use std::time::Duration;

use hang::moq_net;

use rustler::types::atom::ok;
use rustler::{Atom, Binary, LocalPid, NifResult, Resource, ResourceArc, Term, TermType};

use url::Url;

mod announce_watch;
mod broadcast_consumer;
mod broadcast_producer;
mod catalog;
mod data_track;
mod messages;
mod pes;
mod session;
mod subscription;
mod track_format;
mod web_codecs;

use broadcast_producer::{AddTrackError, UpdateTrackError, WriteFrameError};
use data_track::{Advert, DataTrackFormat, InvalidExtra, WriteDataError};
use messages::Token;
use track_format::{Container, TrackFormat, default_priority};

macro_rules! nif_error {
    ($fmt:literal $($arg:tt)*) => {
        rustler::Error::Term(Box::new(format!($fmt $($arg)*)))
    };
    ($term:expr) => {
        rustler::Error::Term(Box::new($term))
    };
}

pub(crate) use nif_error;

use crate::subscription::Subscription;

pub(crate) mod atoms {
    rustler::atoms! {
        // tagged atoms used in messages
        moq_connected,
        moq_broadcast_ready,
        moq_frame,
        moq_catalog,
        moq_data_catalog,
        moq_data_dropped,
        moq_track_finished,
        moq_broadcast_closed,
        moq_setup_failed,
        moq_disconnected,
        moq_track_error,
        moq_announced,
        moq_unannounced,

        // atoms for synchronous error reports
        missing_keyframe,
        producer_poisoned,
        consumer_closed,
        opus,
        unrecognized,
        track_already_exists,
        unknown_track,
        kind_mismatch,
        unsupported,
        invalid_json,
        payload_too_large,
        stream_full,
        invalid_extra,
        invalid_timestamp,
        data_tracks_unsupported,
    }
}

pub(crate) fn runtime() -> &'static tokio::runtime::Runtime {
    static RT: OnceLock<tokio::runtime::Runtime> = OnceLock::new();
    RT.get_or_init(|| {
        tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .expect("tokio runtime build should succeed")
    })
}

struct SessionResource(session::Handle);

#[rustler::resource_impl]
impl Resource for SessionResource {}

struct BroadcastProducerResource(Mutex<broadcast_producer::Producer>);

#[rustler::resource_impl]
impl Resource for BroadcastProducerResource {}

struct BroadcastConsumerResource(broadcast_consumer::Handle);

#[rustler::resource_impl]
impl Resource for BroadcastConsumerResource {}

struct AnnounceWatchResource(announce_watch::Handle);

#[rustler::resource_impl]
impl Resource for AnnounceWatchResource {}

#[rustler::nif]
fn create_session(
    url: &str,
    pid: LocalPid,
    disable_tls_verify: bool,
) -> NifResult<(Atom, ResourceArc<SessionResource>)> {
    let url = Url::parse(url).map_err(|e| nif_error!("invalid url: {e}"))?;

    let session = session::create(url, pid, disable_tls_verify);
    Ok((ok(), ResourceArc::new(SessionResource(session))))
}

#[rustler::nif]
fn close_session(session: ResourceArc<SessionResource>) -> Atom {
    session.0.close();
    ok()
}

#[rustler::nif]
fn create_broadcast_producer(
    session: ResourceArc<SessionResource>,
    path: String,
) -> NifResult<(Atom, ResourceArc<BroadcastProducerResource>)> {
    let producer =
        broadcast_producer::Producer::new(&session.0, path).map_err(|e| nif_error!("{e}"))?;

    Ok((
        ok(),
        ResourceArc::new(BroadcastProducerResource(Mutex::new(producer))),
    ))
}

#[rustler::nif(schedule = "DirtyCpu")]
fn close_broadcast_producer(producer: ResourceArc<BroadcastProducerResource>) -> Atom {
    let data_tracks = match producer.0.lock() {
        Ok(producer) => producer.data_tracks(),
        Err(_poisoned) => Vec::new(),
    };
    for track in data_tracks {
        track.finish();
    }

    match producer.0.lock() {
        Ok(mut producer) => {
            producer.finish();
            producer.close();
        }
        Err(poisoned) => {
            poisoned.into_inner().close();
        }
    }
    ok()
}

#[rustler::nif]
fn add_track(
    producer: ResourceArc<BroadcastProducerResource>,
    track: String,
    format: TrackFormat,
    priority: Option<u8>,
    container: Container,
    latency_ns: u64,
) -> NifResult<Atom> {
    let latency = Duration::from_nanos(latency_ns);
    let priority = priority.unwrap_or_else(|| default_priority(format.kind()));

    lock_producer(&producer)?
        .add_track(track, format, container, priority, latency)
        .map_err(|e| match e {
            AddTrackError::AlreadyExists => nif_error!(atoms::track_already_exists()),
            other => nif_error!("{other}"),
        })?;

    Ok(ok())
}

#[rustler::nif]
fn update_track(
    producer: ResourceArc<BroadcastProducerResource>,
    track: &str,
    format: TrackFormat,
) -> NifResult<Atom> {
    lock_producer(&producer)?
        .update_track(track, format)
        .map_err(|e| match e {
            UpdateTrackError::UnknownTrack => nif_error!(atoms::unknown_track()),
            UpdateTrackError::KindMismatch => nif_error!(atoms::kind_mismatch()),
            other => nif_error!("{other}"),
        })?;

    Ok(ok())
}

#[rustler::nif]
fn send_frame(
    producer: ResourceArc<BroadcastProducerResource>,
    track: &str,
    timestamp_ns: u64,
    keyframe: bool,
    data: Binary,
) -> NifResult<Atom> {
    let timestamp = moq_net::Timestamp::from_nanos(timestamp_ns)
        .map_err(|e| nif_error!("timestamp conversion failed: {e}"))?;

    let frame = moq_mux::container::Frame {
        timestamp,
        payload: bytes::Bytes::copy_from_slice(data.as_slice()),
        keyframe,
        duration: None,
    };

    match lock_producer(&producer)?.write_frame(track, frame) {
        Ok(()) => Ok(ok()),
        Err(WriteFrameError::MissingKeyframe) => Ok(atoms::missing_keyframe()),
        Err(WriteFrameError::UnknownTrack) => Err(nif_error!(atoms::unknown_track())),
        Err(e) => Err(nif_error!("{e}")),
    }
}

#[rustler::nif]
fn add_data_track(
    producer: ResourceArc<BroadcastProducerResource>,
    track: String,
    format: DataTrackFormat,
    priority: Option<u8>,
) -> NifResult<Atom> {
    let priority = priority.unwrap_or(data_track::DEFAULT_PRIORITY);
    let advert =
        Advert::try_from(&format).map_err(|InvalidExtra| nif_error!(atoms::invalid_extra()))?;

    lock_producer(&producer)?
        .add_data_track(track, &format, advert, priority)
        .map_err(|e| match e {
            AddTrackError::AlreadyExists => nif_error!(atoms::track_already_exists()),
            AddTrackError::DataUnsupported => nif_error!(atoms::data_tracks_unsupported()),
            other => nif_error!("{other}"),
        })?;

    Ok(ok())
}

/// The value is checked and compressed outside the lock of the producer, which media shares.
#[rustler::nif(schedule = "DirtyCpu")]
fn send_data(
    producer: ResourceArc<BroadcastProducerResource>,
    track: &str,
    timestamp_ns: Term,
    payload: Binary,
) -> NifResult<Atom> {
    let timestamp = data_timestamp(timestamp_ns)?;
    let track = lock_producer(&producer)?.data_track(track);

    track
        .and_then(|track| track.write(timestamp, track.check(payload.as_slice())?))
        .map_err(|e| match e {
            WriteDataError::UnknownTrack => nif_error!(atoms::unknown_track()),
            WriteDataError::KindMismatch => nif_error!(atoms::kind_mismatch()),
            WriteDataError::InvalidJson => nif_error!(atoms::invalid_json()),
            WriteDataError::StreamFull => nif_error!(atoms::stream_full()),
            WriteDataError::TooLarge => nif_error!(atoms::payload_too_large()),
            other => nif_error!("{other}"),
        })?;

    Ok(ok())
}

/// An integer that no wire timestamp can hold is an error of the value and not of the call.
fn data_timestamp(timestamp_ns: Term) -> NifResult<moq_net::Timestamp> {
    if timestamp_ns.get_type() != TermType::Integer {
        return Err(rustler::Error::BadArg);
    }

    timestamp_ns
        .decode::<u64>()
        .ok()
        .and_then(|nanos| moq_net::Timestamp::from_nanos(nanos).ok())
        .ok_or_else(|| nif_error!(atoms::invalid_timestamp()))
}

#[rustler::nif(schedule = "DirtyCpu")]
fn remove_track(producer: ResourceArc<BroadcastProducerResource>, track: &str) -> NifResult<Atom> {
    let data = lock_producer(&producer)?.remove_track(track);
    if let Some(data) = data {
        data.finish();
    }
    Ok(ok())
}

#[rustler::nif]
fn create_broadcast_consumer(
    session: ResourceArc<SessionResource>,
    path: String,
    pid: LocalPid,
) -> (Atom, ResourceArc<BroadcastConsumerResource>) {
    let consumer = broadcast_consumer::spawn(&session.0, path, pid);
    (ok(), ResourceArc::new(BroadcastConsumerResource(consumer)))
}

#[rustler::nif]
fn subscribe_track(
    consumer: ResourceArc<BroadcastConsumerResource>,
    track: String,
    token: Token,
    params: Subscription,
) -> NifResult<Atom> {
    consumer
        .0
        .subscribe(track, token, params)
        .map_err(|_closed| nif_error!(atoms::consumer_closed()))?;

    Ok(ok())
}

#[rustler::nif]
fn unsubscribe_track(consumer: ResourceArc<BroadcastConsumerResource>, token: Token) -> Atom {
    consumer.0.unsubscribe(token);
    ok()
}

#[rustler::nif]
fn close_broadcast_consumer(consumer: ResourceArc<BroadcastConsumerResource>) -> Atom {
    consumer.0.close();
    ok()
}

#[rustler::nif]
fn watch_announced(
    session: ResourceArc<SessionResource>,
    token: Token,
    pid: LocalPid,
) -> (Atom, ResourceArc<AnnounceWatchResource>) {
    let watch = announce_watch::spawn(&session.0, token, pid);
    (ok(), ResourceArc::new(AnnounceWatchResource(watch)))
}

#[rustler::nif]
fn close_announce_watch(watch: ResourceArc<AnnounceWatchResource>) -> Atom {
    watch.0.close();
    ok()
}

fn lock_producer(
    resource: &BroadcastProducerResource,
) -> NifResult<MutexGuard<'_, broadcast_producer::Producer>> {
    resource
        .0
        .lock()
        .map_err(|_poison| nif_error!(atoms::producer_poisoned()))
}

rustler::init!("Elixir.ExMoQ.Native");
