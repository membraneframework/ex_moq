use std::collections::{BTreeMap, HashMap};

use rustler::{Binary, Encoder, LocalPid, NewBinary, OwnedEnv, Term};

use crate::atoms;
use crate::broadcast_consumer::CloseReason;
use crate::data_track::DataEntry;
use crate::track_format::{AudioTrackFormat, VideoTrackFormat};

pub(crate) struct PidDead;

/// Caller-chosen per-subscription tag, echoed back in the track's messages
/// so the Elixir side can route them to the originating subscription.
pub(crate) type Token = i64;

pub(crate) fn send_connected(env: &mut OwnedEnv, pid: LocalPid) -> Result<(), PidDead> {
    send(env, pid, atoms::moq_connected())
}

pub(crate) fn send_setup_failed(
    env: &mut OwnedEnv,
    pid: LocalPid,
    reason: String,
) -> Result<(), PidDead> {
    send(env, pid, (atoms::moq_setup_failed(), reason))
}

pub(crate) fn send_disconnected(
    env: &mut OwnedEnv,
    pid: LocalPid,
    reason: String,
) -> Result<(), PidDead> {
    send(env, pid, (atoms::moq_disconnected(), reason))
}

pub(crate) fn send_announced(
    env: &mut OwnedEnv,
    pid: LocalPid,
    token: Token,
    path: &str,
) -> Result<(), PidDead> {
    send(env, pid, (atoms::moq_announced(), token, path))
}

pub(crate) fn send_unannounced(
    env: &mut OwnedEnv,
    pid: LocalPid,
    token: Token,
    path: &str,
) -> Result<(), PidDead> {
    send(env, pid, (atoms::moq_unannounced(), token, path))
}

pub(crate) fn send_broadcast_ready(
    env: &mut OwnedEnv,
    pid: LocalPid,
    path: &str,
) -> Result<(), PidDead> {
    send(env, pid, (atoms::moq_broadcast_ready(), path))
}

pub(crate) fn send_broadcast_closed(
    env: &mut OwnedEnv,
    pid: LocalPid,
    path: &str,
    reason: CloseReason,
) -> Result<(), PidDead> {
    send(env, pid, (atoms::moq_broadcast_closed(), path, reason))
}

pub(crate) fn send_track_finished(
    env: &mut OwnedEnv,
    pid: LocalPid,
    token: Token,
) -> Result<(), PidDead> {
    send(env, pid, (atoms::moq_track_finished(), token))
}

pub(crate) fn send_track_error(
    env: &mut OwnedEnv,
    pid: LocalPid,
    token: Token,
    reason: String,
) -> Result<(), PidDead> {
    send(env, pid, (atoms::moq_track_error(), token, reason))
}

/// Reports values that were discarded while the subscription stays live.
pub(crate) fn send_data_dropped(
    env: &mut OwnedEnv,
    pid: LocalPid,
    token: Token,
    reason: String,
) -> Result<(), PidDead> {
    send(env, pid, (atoms::moq_data_dropped(), token, reason))
}

pub(crate) fn send_data_catalog(
    env: &mut OwnedEnv,
    pid: LocalPid,
    path: &str,
    data: &BTreeMap<String, DataEntry>,
) -> Result<(), PidDead> {
    let entries: HashMap<&str, &DataEntry> = data
        .iter()
        .map(|(name, entry)| (name.as_str(), entry))
        .collect();

    send(env, pid, (atoms::moq_data_catalog(), path, entries))
}

fn send(env: &mut OwnedEnv, pid: LocalPid, msg: impl Encoder) -> Result<(), PidDead> {
    env.send_and_clear(&pid, |env| msg.encode(env))
        .map_err(|_| PidDead)
}

pub(crate) fn send_frame(
    env: &mut OwnedEnv,
    pid: LocalPid,
    token: Token,
    frame: moq_mux::container::Frame,
) -> Result<(), PidDead> {
    let moq_mux::container::Frame {
        payload,
        timestamp,
        keyframe,
        duration: _,
    } = frame;
    env.send_and_clear(&pid, |env| {
        let mut payload_binary = NewBinary::new(env, payload.len());
        payload_binary.as_mut_slice().copy_from_slice(&payload);

        (
            atoms::moq_frame(),
            token,
            Binary::from(payload_binary),
            timestamp.as_nanos() as u64,
            keyframe,
        )
            .encode(env)
    })
    .map_err(|_| PidDead)
}

/// Sends one decoded value of a data track. The time is `None` when the source wrote none.
pub(crate) fn send_value(
    env: &mut OwnedEnv,
    pid: LocalPid,
    token: Token,
    value: &[u8],
    timestamp_ns: Option<u64>,
) -> Result<(), PidDead> {
    env.send_and_clear(&pid, |env| {
        let mut payload = NewBinary::new(env, value.len());
        payload.as_mut_slice().copy_from_slice(value);

        (
            atoms::moq_frame(),
            token,
            Binary::from(payload),
            timestamp_ns,
            true,
        )
            .encode(env)
    })
    .map_err(|_| PidDead)
}

pub(crate) fn send_catalog(
    env: &mut OwnedEnv,
    pid: LocalPid,
    path: &str,
    catalog: &moq_mux::catalog::hang::Catalog,
) -> Result<(), PidDead> {
    env.send_and_clear(&pid, |env| {
        let videos = catalog
            .video
            .renditions
            .iter()
            .filter(|(name, _)| !catalog.audio.renditions.contains_key(*name))
            .map(|(name, config)| {
                (
                    name.as_str(),
                    match VideoTrackFormat::try_from(config) {
                        Ok(format) => format.encode(env),
                        Err(unrecognized) => unrecognized.encode(env),
                    },
                )
            });

        let audios = catalog
            .audio
            .renditions
            .iter()
            .filter(|(name, _)| !catalog.video.renditions.contains_key(*name))
            .map(|(name, config)| {
                (
                    name.as_str(),
                    match AudioTrackFormat::try_from(config) {
                        Ok(format) => format.encode(env),
                        Err(unrecognized) => unrecognized.encode(env),
                    },
                )
            });

        let renditions: HashMap<&str, Term> = videos.chain(audios).collect();

        (atoms::moq_catalog(), path, renditions).encode(env)
    })
    .map_err(|_| PidDead)
}
