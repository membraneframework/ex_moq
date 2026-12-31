use std::collections::{BTreeMap, VecDeque};
use std::ops::ControlFlow;
use std::time::Duration;

use bytes::Bytes;
use hang::moq_net;
use rustler::{LocalPid, OwnedEnv};
use serde_json::Value;
use tokio::task::{spawn_blocking, yield_now};
use tokio::time::{Instant, sleep, sleep_until};

use crate::data_track::{DataKind, DataMode, DataTrackFormat, Wire, check_json};
use crate::messages::{self, PidDead, Token};
use crate::pes;

use super::TrackError;

/// The bytes that one subscription can decode, and the bytes that it can deliver, at once.
const BURST: usize = 4 * 1024 * 1024;

/// The bytes that it can decode, and deliver, in each second after that.
const BYTES_PER_SECOND: usize = 1024 * 1024;

/// What a message costs in addition to its value, so that tiny values are not free.
const MESSAGE_COST: usize = 256;

/// The most decoded bytes to work on in a thread of the runtime. To parse this much JSON takes
/// about 100 us, and to hand the work to a blocking thread takes about 10 us.
const INLINE: usize = 16 * 1024;

/// The most bytes that DEFLATE can make of one byte.
const DEFLATE_RATIO: usize = 1032;

/// The number of KLV groups to remember, so that a repeated one is not delivered again.
const REMEMBERED_GROUPS: usize = 1024;

/// How to turn the frames of a data track into values.
pub(super) struct Layout {
    pub(super) format: DataTrackFormat,
    pub(super) wire: Wire,
    /// The largest value to deliver, after decompression.
    pub(super) max_payload: usize,
}

/// Reads a data track and sends every value, decoded, with its frame timestamp.
///
/// The `moq-json` and `moq-binary` consumers are not used here: they yield neither the
/// timestamp nor the values that a newer one supersedes. Their decoders are.
///
/// All sessions share one tokio runtime, and reading a cached frame never returns the thread
/// to it. So each reader yields before each frame, and long work goes through `offload`.
pub(super) async fn run_subscription(
    token: Token,
    pid: LocalPid,
    consumer: moq_net::track::Consumer,
    layout: Layout,
    subscription: moq_net::track::Subscription,
) -> Result<(), TrackError> {
    let patience = subscription.max_age;
    let subscriber = consumer.subscribe(subscription).await?;
    let sink = Sink::new(Mailbox {
        env: OwnedEnv::new(),
        pid,
        token,
    });

    read(subscriber, layout, sink, patience).await
}

async fn read(
    subscriber: moq_net::track::Subscriber,
    layout: Layout,
    sink: Sink<impl Output>,
    patience: Duration,
) -> Result<(), TrackError> {
    match (layout.format.mode, layout.format.kind) {
        (DataMode::Snapshot, _) if layout.format.is_klv() => {
            read_sets(subscriber, layout, sink, patience).await
        }
        (DataMode::Snapshot, DataKind::Json) => {
            read_snapshots::<DocumentDecoder>(subscriber, layout, sink).await
        }
        (DataMode::Snapshot, DataKind::Binary) => {
            read_snapshots::<LatestValue>(subscriber, layout, sink).await
        }
        (DataMode::Stream, _) => read_log(subscriber, layout, sink).await,
    }
}

/// Every group restarts from a complete value, so a group that cannot be read costs only itself.
///
/// While the delivery budget is used up, a newer value replaces the one that waits.
/// While the work budget is used up, a newer group replaces the current one before it is decoded.
///
/// The frames that already arrived are read first, as far as the budgets allow. But a group that
/// has none and is still open gives way to a newer group, because its end can be late or never come.
async fn read_snapshots<D: SnapshotDecoder>(
    subscriber: moq_net::track::Subscriber,
    layout: Layout,
    mut sink: Sink<impl Output>,
) -> Result<(), TrackError> {
    let mut track = subscriber.ordered();
    let mut track_open = true;
    let mut work = Budget::new();
    let mut state = Snapshots::<D> {
        current: None,
        waiting: None,
    };

    while track_open || state.current.is_some() {
        yield_now().await;

        // The order matters. A newer group comes last, so all that is already here and that the
        // budgets allow is delivered first.
        let frame = tokio::select! {
            biased;
            () = sink.budget.ready(), if state.has_value() => {
                let value = state.take_value().await?;
                if sink.emit(value).is_break() {
                    return Ok(());
                }
                continue;
            }
            frame = state.next_frame(&work) => frame,
            next = track.next_group(), if track_open => {
                match next {
                    Ok(Some(group)) => state.enter(group, D::new(&layout)),
                    Ok(None) => track_open = false,
                    Err(error) => {
                        let _ = sink.emit(state.take_value().await?);
                        return Err(error.into());
                    }
                }
                continue;
            }
        };

        // An error is a lost group. If the track itself failed, `next_group` reports it.
        let Ok(Some(frame)) = frame else {
            state.leave();
            continue;
        };
        let (reason, group_lost) = match state.apply(frame, &mut work).await? {
            Ok(()) => continue,
            Err(DecodeError::Record(reason)) => (reason, false),
            Err(DecodeError::Group(reason)) => (reason, true),
        };
        if sink.drop_value(reason).is_break() {
            return Ok(());
        }
        if group_lost {
            state.leave();
        }
    }

    let _ = sink.emit(state.take_value().await?);
    Ok(())
}

/// The group that is read, and the newest value that did not go out yet.
struct Snapshots<D> {
    current: Option<Current<D>>,
    /// Holds a value of an older group, until `current` has one.
    waiting: Option<D>,
}

struct Current<D> {
    group: moq_net::group::Consumer,
    /// The next frame, while the budget does not allow to decode it.
    frame: Option<moq_net::frame::Frame>,
    decoder: D,
}

impl<D: SnapshotDecoder> Snapshots<D> {
    fn has_value(&self) -> bool {
        self.waiting.is_some()
            || self
                .current
                .as_ref()
                .is_some_and(|current| current.decoder.has_value())
    }

    /// Resolves when the next frame is here and the budget allows to decode it, or when the group
    /// ends, which needs no budget. Without a group it never resolves.
    ///
    /// It can be dropped at any time, because the frame stays in `current`.
    async fn next_frame(
        &mut self,
        work: &Budget,
    ) -> Result<Option<moq_net::frame::Frame>, moq_net::Error> {
        let Some(current) = &mut self.current else {
            return std::future::pending().await;
        };
        if current.frame.is_none() {
            current.frame = current.group.read_frame().await?;
        }
        if current.frame.is_some() {
            work.ready().await;
        }
        Ok(current.frame.take())
    }

    fn enter(&mut self, group: moq_net::group::Consumer, decoder: D) {
        self.leave();
        self.current = Some(Current {
            group,
            frame: None,
            decoder,
        });
    }

    fn leave(&mut self) {
        let Some(Current { decoder, .. }) = self.current.take() else {
            return;
        };
        match decoder.has_value() {
            true => self.wait_with(Some(decoder)),
            false => discard(decoder),
        }
    }

    fn wait_with(&mut self, decoder: Option<D>) {
        if let Some(replaced) = std::mem::replace(&mut self.waiting, decoder) {
            discard(replaced);
        }
    }

    async fn apply(
        &mut self,
        frame: moq_net::frame::Frame,
        work: &mut Budget,
    ) -> Result<Result<(), DecodeError>, TrackError> {
        let Some(Current { group, decoder, .. }) = self.current.take() else {
            return Ok(Ok(()));
        };
        let most = decoder.most_work(&frame.payload);
        let (decoder, (applied, done)) = offload(decoder, most, move |decoder| {
            let mut done = 0;
            (decoder.apply(frame, &mut done), done)
        })
        .await?;
        work.charge(done);

        if decoder.has_value() {
            self.wait_with(None);
        }
        self.current = Some(Current {
            group,
            frame: None,
            decoder,
        });
        Ok(applied)
    }

    async fn take_value(&mut self) -> Result<Option<Result<Decoded, Oversized>>, TrackError> {
        let newest = self.current.take_if(|current| current.decoder.has_value());
        if let Some(Current {
            group,
            frame,
            decoder,
        }) = newest
        {
            let size = decoder.size();
            let (decoder, value) = offload(decoder, size, D::take_value).await?;
            self.current = Some(Current {
                group,
                frame,
                decoder,
            });
            return Ok(value);
        }
        let Some(decoder) = self.waiting.take() else {
            return Ok(None);
        };
        let size = decoder.size();
        let (decoder, value) = offload(decoder, size, D::take_value).await?;
        discard(decoder);
        Ok(value)
    }
}

/// Runs a step of a decoder that works on `size` bytes. If they are many, it runs on a blocking
/// thread, because the sessions share the threads of the runtime.
///
/// The decoder moves to that thread and back. If this future is dropped in between, the decoder
/// is lost, so it must not be a branch of a `select!`.
async fn offload<D: Send + 'static, T: Send + 'static>(
    mut decoder: D,
    size: usize,
    step: impl FnOnce(&mut D) -> T + Send + 'static,
) -> Result<(D, T), TrackError> {
    let run = move || {
        let result = step(&mut decoder);
        (decoder, result)
    };
    match size > INLINE {
        true => spawn_blocking(run).await.map_err(TrackError::Panicked),
        false => Ok(run()),
    }
}

/// To free a large document takes almost as long as to print it.
fn discard(decoder: impl SnapshotDecoder) {
    if decoder.size() > INLINE {
        spawn_blocking(move || drop(decoder));
    }
}

/// Reads KLV. A set does not replace the one before it, so no group is skipped for being late.
///
/// Each group holds one value, so a group that ends without any is a lost value. An error after
/// the value loses nothing.
async fn read_sets(
    subscriber: moq_net::track::Subscriber,
    layout: Layout,
    mut sink: Sink<impl Output>,
    patience: Duration,
) -> Result<(), TrackError> {
    let mut groups = InSequence {
        track: subscriber,
        next: 0,
        early: BTreeMap::new(),
        patience,
        delivered: VecDeque::new(),
    };
    let mut work = Budget::new();

    while let Some(mut group) = groups.next_group().await? {
        let mut decoder = ValueDecoder::new(&layout);
        let mut empty = true;

        loop {
            yield_now().await;
            sink.budget.ready().await;
            let frame = match group.read_frame().await {
                Ok(Some(frame)) => frame,
                end if empty => {
                    if sink.drop_value(lost_group(end.err())).is_break() {
                        return Ok(());
                    }
                    break;
                }
                _ => break,
            };
            if empty {
                groups.remember(group.sequence);
                empty = false;
            }

            let decoded;
            (decoder, decoded) = decoder.offload(frame, &mut work).await?;
            let (sent, group_lost) = match decoded {
                Ok(value) => (sink.deliver(value), false),
                Err(DecodeError::Record(reason)) => (sink.drop_value(reason), false),
                Err(DecodeError::Group(reason)) => (sink.drop_value(reason), true),
            };
            if sent.is_break() {
                return Ok(());
            }
            if group_lost {
                break;
            }
        }
    }

    Ok(())
}

/// `moq_net` gives no error for an open group that is older than `max_age`. It ends the group.
fn lost_group(error: Option<moq_net::Error>) -> String {
    match error {
        Some(error) => format!("group lost: {error}"),
        None => "group ended without a value".to_owned(),
    }
}

/// The groups of a track in the order of their sequence.
///
/// Each group has its own stream, and streams can overtake each other. The groups behind a gap
/// wait until the gap is filled, but not longer than `patience`. A group that arrives even
/// later is returned out of order, not skipped as `moq_net::track::Ordered` does.
struct InSequence {
    track: moq_net::track::Subscriber,
    next: u64,
    /// The groups behind a gap, with the time when the wait for that gap ends.
    /// It is `None` when `patience` is longer than the clock can count.
    early: BTreeMap<u64, (Option<Instant>, moq_net::group::Consumer)>,
    patience: Duration,
    /// The last groups that gave a frame. A group that was lost before that can still come again.
    delivered: VecDeque<u64>,
}

impl InSequence {
    async fn next_group(&mut self) -> Result<Option<moq_net::group::Consumer>, TrackError> {
        loop {
            yield_now().await;
            let first = self.early.first_key_value();
            if first.is_some_and(|(sequence, _)| *sequence <= self.next) {
                return Ok(self.take_first());
            }
            let deadline = first.and_then(|(_, (deadline, _))| *deadline);

            let received = tokio::select! {
                biased;
                received = self.track.recv_group() => received,
                () = sleep_until(deadline.unwrap_or_else(Instant::now)), if deadline.is_some() => {
                    return Ok(self.take_first());
                }
            };
            match received {
                // A publisher or a relay can create an aborted group again.
                Ok(Some(group)) if self.delivered.contains(&group.sequence) => {}
                Ok(Some(group)) => {
                    let deadline = Instant::now().checked_add(self.patience);
                    self.early.insert(group.sequence, (deadline, group));
                }
                end => {
                    return match self.take_first() {
                        Some(group) => Ok(Some(group)),
                        None => Ok(end?),
                    };
                }
            }
        }
    }

    fn remember(&mut self, sequence: u64) {
        if self.delivered.len() == REMEMBERED_GROUPS {
            self.delivered.pop_front();
        }
        self.delivered.push_back(sequence);
    }

    fn take_first(&mut self) -> Option<moq_net::group::Consumer> {
        let (sequence, (_, group)) = self.early.pop_first()?;
        self.next = self.next.max(sequence.saturating_add(1));
        Some(group)
    }
}

/// The log is one group. A second one means that records are missing, as in `moq-json`.
///
/// A subscription that replaces a recent one can receive the same group twice.
/// The second copy continues the first, so the read position and the DEFLATE window carry over.
async fn read_log(
    mut track: moq_net::track::Subscriber,
    layout: Layout,
    mut sink: Sink<impl Output>,
) -> Result<(), TrackError> {
    let Some(mut group) = track.recv_group().await? else {
        return Ok(());
    };
    let mut decoder = ValueDecoder::new(&layout);
    let mut work = Budget::new();
    let mut track_open = true;

    loop {
        yield_now().await;
        sink.budget.ready().await;
        let frame = tokio::select! {
            biased;
            frame = group.read_frame() => frame?,
            next = track.recv_group(), if track_open => match next? {
                Some(copy) => {
                    group = resume(&group, copy)?;
                    continue;
                }
                None => {
                    track_open = false;
                    continue;
                }
            },
        };

        let Some(frame) = frame else {
            if !track_open {
                return Ok(());
            }
            let Some(copy) = track.recv_group().await? else {
                return Ok(());
            };
            group = resume(&group, copy)?;
            continue;
        };

        let decoded;
        (decoder, decoded) = decoder.offload(frame, &mut work).await?;
        let sent = match decoded {
            Ok(value) => sink.deliver(value),
            Err(DecodeError::Record(reason)) => sink.drop_value(reason),
            Err(DecodeError::Group(reason)) => return Err(TrackError::Undecodable(reason)),
        };

        if sent.is_break() {
            return Ok(());
        }
    }
}

fn resume(
    current: &moq_net::group::Consumer,
    mut copy: moq_net::group::Consumer,
) -> Result<moq_net::group::Consumer, TrackError> {
    if copy.sequence != current.sequence {
        return Err(TrackError::Rolled);
    }
    copy.skip_to(current.index());
    Ok(copy)
}

#[derive(Debug)]
struct Decoded {
    value: Bytes,
    timestamp: Option<moq_net::Timestamp>,
    /// Why a part of the frame is missing from `value`.
    defect: Option<&'static str>,
}

#[derive(Debug)]
enum DecodeError {
    /// This value is unreadable, but the values after it are not.
    Record(String),
    /// The state shared by the rest of the group is lost.
    Group(String),
}

/// A value that is larger than `max_payload`.
#[derive(Debug, thiserror::Error)]
#[error("value exceeds {limit} bytes")]
struct Oversized {
    size: usize,
    limit: usize,
}

fn check_size(value: Bytes, limit: usize) -> Result<Bytes, Oversized> {
    match value.len() > limit {
        true => Err(Oversized {
            size: value.len(),
            limit,
        }),
        false => Ok(value),
    }
}

/// Undoes the compression of one group. Its frames share a DEFLATE window.
struct Unpacker {
    flate: Option<moq_flate::Decoder>,
    max_payload: usize,
}

impl Unpacker {
    fn new(layout: &Layout) -> Self {
        let max_payload = layout.max_payload;
        let deflate = layout.format.compression.is_some();
        Self {
            flate: deflate.then(|| moq_flate::Decoder::with_max_frame_size(max_payload as u64)),
            max_payload,
        }
    }

    /// The most bytes that `payload` can become.
    fn most(&self, payload: &Bytes) -> usize {
        match self.flate {
            Some(_) => payload
                .len()
                .saturating_mul(DEFLATE_RATIO)
                .min(self.max_payload),
            None => payload.len(),
        }
    }

    /// Sets `done` to the bytes that it decompressed.
    fn unpack(&mut self, payload: Bytes, done: &mut usize) -> Result<Bytes, DecodeError> {
        let most = self.most(&payload);
        let Some(flate) = &mut self.flate else {
            return check_size(payload, self.max_payload)
                .map_err(|e| DecodeError::Record(e.to_string()));
        };
        let value = flate.frame(&payload);
        // It is not known how far a failed frame came.
        *done = value.as_ref().map_or(most, Bytes::len);
        value.map_err(|e| DecodeError::Group(e.to_string()))
    }
}

/// Decodes self-contained values, which at most share a DEFLATE window.
enum ValueDecoder {
    Plain { unpacker: Unpacker, kind: DataKind },
    Pes { au_cells: bool, max_payload: usize },
}

impl ValueDecoder {
    fn new(layout: &Layout) -> Self {
        match layout.wire {
            Wire::Pes { au_cells } => Self::Pes {
                au_cells,
                max_payload: layout.max_payload,
            },
            Wire::Value => Self::Plain {
                unpacker: Unpacker::new(layout),
                kind: layout.format.kind,
            },
        }
    }

    /// The most bytes that `decode` can work on. A plain binary value needs no work.
    fn most_work(&self, payload: &Bytes) -> usize {
        match self {
            Self::Plain {
                unpacker: Unpacker { flate: None, .. },
                kind: DataKind::Binary,
            } => 0,
            Self::Plain { unpacker, .. } => unpacker.most(payload),
            Self::Pes { .. } => payload.len(),
        }
    }

    /// Sets `done` to the bytes that it worked on, also if it fails.
    fn decode(
        &mut self,
        frame: moq_net::frame::Frame,
        done: &mut usize,
    ) -> Result<Decoded, DecodeError> {
        let moq_net::frame::Frame {
            timestamp, payload, ..
        } = frame;

        let value = match self {
            Self::Pes {
                au_cells,
                max_payload,
            } => {
                *done = payload.len();
                return pes::decode(payload, *au_cells, *max_payload)
                    .map(|unit| Decoded {
                        value: unit.value,
                        timestamp: unit.timestamp,
                        defect: unit.defect,
                    })
                    .map_err(DecodeError::Record);
            }
            Self::Plain {
                unpacker,
                kind: DataKind::Binary,
            } => unpacker.unpack(payload, done)?,
            Self::Plain {
                unpacker,
                kind: DataKind::Json,
            } => {
                let value = unpacker.unpack(payload, done)?;
                *done = value.len();
                check_json(&value).map_err(DecodeError::Record)?;
                value
            }
        };

        Ok(Decoded {
            value,
            timestamp: Some(timestamp),
            defect: None,
        })
    }

    /// Waits until the budget allows the work, then runs `decode` through `offload`.
    async fn offload(
        self,
        frame: moq_net::frame::Frame,
        work: &mut Budget,
    ) -> Result<(Self, Result<Decoded, DecodeError>), TrackError> {
        work.ready().await;
        let most = self.most_work(&frame.payload);
        let (decoder, (decoded, done)) = offload(self, most, move |decoder| {
            let mut done = 0;
            (decoder.decode(frame, &mut done), done)
        })
        .await?;
        work.charge(done);
        Ok((decoder, decoded))
    }
}

/// Decodes one group of a track on which a newer value replaces the one before it.
trait SnapshotDecoder: Send + Sized + 'static {
    fn new(layout: &Layout) -> Self;

    /// The most bytes that `apply` can work on.
    fn most_work(&self, payload: &Bytes) -> usize;

    /// Takes in one frame, and sets `done` to the bytes that it worked on, also if it fails.
    /// A frame that cannot be read does not replace the value before it.
    fn apply(&mut self, frame: moq_net::frame::Frame, done: &mut usize) -> Result<(), DecodeError>;

    /// Whether there is a value that `take_value` did not return yet.
    fn has_value(&self) -> bool;

    fn take_value(&mut self) -> Option<Result<Decoded, Oversized>>;

    /// About how many bytes `take_value` and a drop work on.
    fn size(&self) -> usize;
}

/// A group in which each frame is a complete value.
struct LatestValue {
    decoder: ValueDecoder,
    value: Option<Decoded>,
}

impl SnapshotDecoder for LatestValue {
    fn new(layout: &Layout) -> Self {
        Self {
            decoder: ValueDecoder::new(layout),
            value: None,
        }
    }

    fn most_work(&self, payload: &Bytes) -> usize {
        self.decoder.most_work(payload)
    }

    fn apply(&mut self, frame: moq_net::frame::Frame, done: &mut usize) -> Result<(), DecodeError> {
        self.value = Some(self.decoder.decode(frame, done)?);
        Ok(())
    }

    fn has_value(&self) -> bool {
        self.value.is_some()
    }

    fn take_value(&mut self) -> Option<Result<Decoded, Oversized>> {
        self.value.take().map(Ok)
    }

    fn size(&self) -> usize {
        0
    }
}

/// A group that holds a JSON document, followed by merge patches of it.
///
/// To print the document costs its full size, however small a patch is. So only `take_value`
/// does that, when the value can go out.
struct DocumentDecoder {
    unpacker: Unpacker,
    document: Box<moq_json::snapshot::Decoder<Value>>,
    started: bool,
    /// The time of the newest frame of a document that was not printed since.
    unprinted: Option<moq_net::Timestamp>,
    /// The size of all the text that was applied.
    size: usize,
}

impl SnapshotDecoder for DocumentDecoder {
    fn new(layout: &Layout) -> Self {
        Self {
            unpacker: Unpacker::new(layout),
            document: Box::new(plain_document(layout.max_payload)),
            started: false,
            unprinted: None,
            size: 0,
        }
    }

    fn most_work(&self, payload: &Bytes) -> usize {
        self.unpacker.most(payload)
    }

    /// No error is a `DecodeError::Record`, because every patch needs the ones before it.
    fn apply(&mut self, frame: moq_net::frame::Frame, done: &mut usize) -> Result<(), DecodeError> {
        let lost = |e: moq_json::Error| DecodeError::Group(e.to_string());

        let text = match self.unpacker.unpack(frame.payload, done) {
            Ok(text) => text,
            Err(DecodeError::Record(reason) | DecodeError::Group(reason)) => {
                return Err(DecodeError::Group(reason));
            }
        };
        *done = text.len();

        match std::mem::replace(&mut self.started, true) {
            false => self.document.snapshot(&text).map_err(lost)?,
            true => {
                if self.unprinted.is_some() {
                    check_patch(&text).map_err(lost)?;
                }
                // It clears the document if it fails.
                self.unprinted = None;
                self.document.delta(&text).map_err(lost)?;
            }
        }
        self.size = self.size.saturating_add(text.len());
        self.unprinted = Some(frame.timestamp);
        Ok(())
    }

    fn has_value(&self) -> bool {
        self.unprinted.is_some()
    }

    fn take_value(&mut self) -> Option<Result<Decoded, Oversized>> {
        let timestamp = self.unprinted.take()?;
        let value = Bytes::from(self.document.value()?.to_string());

        // The decoder limits the text it reads. A number can print longer than it was.
        Some(
            check_size(value, self.unpacker.max_payload).map(|value| Decoded {
                value,
                timestamp: Some(timestamp),
                defect: None,
            }),
        )
    }

    fn size(&self) -> usize {
        self.size
    }
}

/// A decoder for text that is not compressed. `Unpacker` does that before, to know the size.
fn plain_document(max_size: usize) -> moq_json::snapshot::Decoder<Value> {
    let mut config = moq_json::snapshot::consumer::Config::default();
    config.max_size = Some(max_size);
    moq_json::snapshot::Decoder::new(config)
}

/// Tries a patch on an empty document. A patch that cannot be read clears the document that it
/// is applied to, and a good value can still wait there.
fn check_patch(text: &[u8]) -> Result<(), moq_json::Error> {
    let mut empty = plain_document(usize::MAX);
    empty.snapshot(b"{}")?;
    empty.delta(text)
}

/// Where the values of a subscription go.
trait Output {
    fn value(&mut self, value: &[u8], timestamp_ns: Option<u64>) -> ControlFlow<()>;
    fn dropped(&mut self, reason: String) -> ControlFlow<()>;
}

struct Mailbox {
    env: OwnedEnv,
    pid: LocalPid,
    token: Token,
}

impl Output for Mailbox {
    fn value(&mut self, value: &[u8], timestamp_ns: Option<u64>) -> ControlFlow<()> {
        flow(messages::send_value(
            &mut self.env,
            self.pid,
            self.token,
            value,
            timestamp_ns,
        ))
    }

    fn dropped(&mut self, reason: String) -> ControlFlow<()> {
        flow(messages::send_data_dropped(
            &mut self.env,
            self.pid,
            self.token,
            reason,
        ))
    }
}

fn flow(sent: Result<(), PidDead>) -> ControlFlow<()> {
    match sent {
        Ok(()) => ControlFlow::Continue(()),
        Err(PidDead) => ControlFlow::Break(()),
    }
}

/// Limits the bytes of one subscription. A few bytes on the wire can decode to a large value.
///
/// One budget is for the values that go out, because the mailbox of a slow process has no limit
/// of its own. The other one is for the work to decode, because rejected and replaced values
/// never go out.
struct Budget {
    /// When the complete burst is available again. The later this is, the less is left.
    full_at: Instant,
}

impl Budget {
    fn new() -> Self {
        Self {
            full_at: Instant::now(),
        }
    }

    /// Resolves when there is something left for the next value, whatever its size is.
    async fn ready(&self) {
        let debt = self.full_at.saturating_duration_since(Instant::now());
        let wait = debt.saturating_sub(Self::refill_time(BURST));
        if !wait.is_zero() {
            sleep(wait).await;
        }
    }

    fn charge(&mut self, bytes: usize) {
        self.full_at = self.full_at.max(Instant::now()) + Self::refill_time(bytes);
    }

    fn refill_time(bytes: usize) -> Duration {
        Duration::from_secs_f64(bytes as f64 / BYTES_PER_SECOND as f64)
    }
}

struct Sink<O> {
    output: O,
    budget: Budget,
    /// Set from the first discarded value to the next good one, so a hostile publisher
    /// cannot turn every bad frame into a message.
    dropping: bool,
}

impl<O: Output> Sink<O> {
    fn new(output: O) -> Self {
        Self {
            output,
            budget: Budget::new(),
            dropping: false,
        }
    }

    /// Sends the value that waited, if there is one.
    fn emit(&mut self, waiting: Option<Result<Decoded, Oversized>>) -> ControlFlow<()> {
        match waiting {
            Some(Ok(value)) => self.deliver(value),
            Some(Err(oversized)) => {
                self.budget.charge(oversized.size);
                self.drop_value(oversized.to_string())
            }
            None => ControlFlow::Continue(()),
        }
    }

    fn deliver(&mut self, decoded: Decoded) -> ControlFlow<()> {
        let Ok(timestamp_ns) = decoded
            .timestamp
            .map(|timestamp| u64::try_from(timestamp.as_nanos()))
            .transpose()
        else {
            return self.drop_value("timestamp does not fit in 64 bits".to_owned());
        };

        match decoded.defect {
            Some(defect) => self.drop_value(defect.to_owned())?,
            None => self.dropping = false,
        }
        self.budget.charge(decoded.value.len() + MESSAGE_COST);
        self.output.value(&decoded.value, timestamp_ns)
    }

    fn drop_value(&mut self, reason: String) -> ControlFlow<()> {
        match std::mem::replace(&mut self.dropping, true) {
            true => ControlFlow::Continue(()),
            false => self.output.dropped(reason),
        }
    }
}

#[cfg(test)]
mod tests {
    use hang::moq_net::track::{Position, Producer, Subscriber, Subscription};

    use super::*;
    use crate::data_track::DataCompression;

    const LIMIT: usize = 1024;
    const PATIENCE: Duration = Duration::from_millis(200);
    const LARGE: usize = 256 * 1024;

    #[derive(Debug, PartialEq)]
    enum Event {
        Value(String, Option<u64>),
        Dropped,
    }

    use Event::{Dropped, Value as Sent};

    impl Output for &mut Vec<Event> {
        fn value(&mut self, value: &[u8], timestamp_ns: Option<u64>) -> ControlFlow<()> {
            let text = String::from_utf8_lossy(value).into_owned();
            self.push(Sent(text, timestamp_ns));
            ControlFlow::Continue(())
        }

        fn dropped(&mut self, _reason: String) -> ControlFlow<()> {
            self.push(Dropped);
            ControlFlow::Continue(())
        }
    }

    fn layout(kind: DataKind, mode: DataMode, compression: Option<DataCompression>) -> Layout {
        Layout {
            format: DataTrackFormat {
                kind,
                mode,
                compression,
                content_type: None,
                extra: "{}".to_owned(),
            },
            wire: Wire::Value,
            max_payload: LIMIT,
        }
    }

    fn klv(au_cells: bool) -> Layout {
        let mut layout = layout(DataKind::Binary, DataMode::Snapshot, None);
        layout.format.content_type = Some("application/smpte336m".to_owned());
        layout.wire = Wire::Pes { au_cells };
        layout
    }

    fn track() -> (Producer, Subscriber) {
        let track = moq_net::broadcast::Info::new()
            .produce()
            .create_track("t", hang::container::track_info(0))
            .unwrap();
        let subscriber = track.subscribe(
            Subscription::default()
                .with_start(Some(Position::group(0)))
                .with_max_age(Duration::from_secs(60)),
        );
        (track, subscriber)
    }

    fn runtime() -> tokio::runtime::Runtime {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
    }

    /// Reads a finished track that holds `groups`. The time of each frame is its index in the
    /// group, in microseconds.
    fn read<P: AsRef<[u8]>>(
        layout: Layout,
        groups: &[Vec<P>],
    ) -> (Vec<Event>, Result<(), TrackError>) {
        let at = |index| moq_net::Timestamp::from_micros(index).unwrap();
        read_at(layout, groups, at)
    }

    fn read_at<P: AsRef<[u8]>>(
        layout: Layout,
        groups: &[Vec<P>],
        at: impl Fn(u64) -> moq_net::Timestamp,
    ) -> (Vec<Event>, Result<(), TrackError>) {
        let (track, subscriber) = track();
        for frames in groups {
            let mut group = track.append_group().unwrap();
            for (index, frame) in frames.iter().enumerate() {
                let payload = Bytes::copy_from_slice(frame.as_ref());
                group.write_frame(at(index as u64), payload).unwrap();
            }
            group.finish().unwrap();
        }
        track.finish().unwrap();

        let mut events = Vec::new();
        let sink = Sink::new(&mut events);
        let result = runtime().block_on(super::read(subscriber, layout, sink, PATIENCE));
        (events, result)
    }

    fn sent(value: &str, timestamp_us: u64) -> Event {
        Sent(value.to_owned(), Some(timestamp_us * 1000))
    }

    fn deflated(values: &[&str]) -> Vec<Bytes> {
        let mut encoder = moq_flate::Encoder::new();
        values.iter().map(|v| encoder.frame(v.as_bytes())).collect()
    }

    #[test]
    fn a_large_value_in_a_plain_log_is_lost_alone() {
        for kind in [DataKind::Json, DataKind::Binary] {
            let large = "1".repeat(LIMIT + 1);
            let log = vec!["1", &large, &large, "2", &large, "3"];
            let (events, result) = read(layout(kind, DataMode::Stream, None), &[log]);
            assert!(result.is_ok());
            assert_eq!(
                events,
                [sent("1", 0), Dropped, sent("2", 3), Dropped, sent("3", 5)]
            );
        }
    }

    #[test]
    fn a_large_value_in_a_deflate_log_ends_the_track() {
        let log = deflated(&["1", &"1".repeat(LIMIT + 1), "2"]);
        let deflate = Some(DataCompression::Deflate);
        let (events, result) = read(layout(DataKind::Binary, DataMode::Stream, deflate), &[log]);
        assert_eq!(events, [sent("1", 0)]);
        assert!(matches!(result, Err(TrackError::Undecodable(_))));
    }

    #[test]
    fn a_decompression_bomb_in_a_snapshot_costs_its_group() {
        let bomb = deflated(&[&"0".repeat(40 * 1024 * 1024)]);
        let deflate = Some(DataCompression::Deflate);
        for kind in [DataKind::Json, DataKind::Binary] {
            let groups = [bomb.clone(), deflated(&["2"])];
            let (events, result) = read(layout(kind, DataMode::Snapshot, deflate), &groups);
            assert!(result.is_ok());
            assert_eq!(events, [Dropped, sent("2", 0)]);
        }
    }

    #[test]
    fn json_that_a_stock_reader_refuses_is_dropped() {
        let deep = "[".repeat(200) + &"]".repeat(200);
        for bad in [deep.as_str(), "1e999", "{nope", ""] {
            let log = vec!["1", bad, "2"];
            let (events, result) = read(layout(DataKind::Json, DataMode::Stream, None), &[log]);
            assert!(result.is_ok());
            assert_eq!(events, [sent("1", 0), Dropped, sent("2", 2)]);

            let groups = [vec!["1"], vec![bad, "{}"], vec!["2"]];
            let (events, result) = read(layout(DataKind::Json, DataMode::Snapshot, None), &groups);
            assert!(result.is_ok());
            assert_eq!(events, [sent("1", 0), Dropped, sent("2", 0)]);
        }
    }

    #[test]
    fn json_snapshots_apply_merge_patches() {
        let group = vec![r#"{"a":1,"b":1}"#, r#"{"a":2}"#, r#"{"b":null}"#];
        let (events, _) = read(layout(DataKind::Json, DataMode::Snapshot, None), &[group]);
        assert_eq!(
            events,
            [
                sent(r#"{"a":1,"b":1}"#, 0),
                sent(r#"{"a":2,"b":1}"#, 1),
                sent(r#"{"a":2}"#, 2)
            ]
        );
    }

    #[test]
    fn a_document_that_prints_over_the_limit_is_dropped() {
        let numbers = format!("[{}]", vec!["9e9"; 200].join(","));
        assert!(numbers.len() < LIMIT);
        let groups = [vec![numbers.as_str()], vec!["1"]];
        let (events, _) = read(layout(DataKind::Json, DataMode::Snapshot, None), &groups);
        assert_eq!(events, [Dropped, sent("1", 0)]);
    }

    #[test]
    fn a_second_group_ends_a_log() {
        let groups = [vec!["1"], vec!["2"]];
        let (_, result) = read(layout(DataKind::Binary, DataMode::Stream, None), &groups);
        assert!(matches!(result, Err(TrackError::Rolled)));
    }

    #[test]
    fn a_time_over_64_bits_of_nanoseconds_drops_the_value() {
        let last = u64::MAX / 1000;
        let at = |index| moq_net::Timestamp::from_micros(last + index).unwrap();
        let log = [vec!["1", "2"]];
        let binary = layout(DataKind::Binary, DataMode::Stream, None);
        let (events, result) = read_at(binary, &log, at);
        assert!(result.is_ok());
        assert_eq!(events, [sent("1", last), Dropped]);
    }

    #[test]
    fn klv_time_comes_from_the_payload_and_a_run_of_defects_is_reported_once() {
        let good = [&[5][..], &[0, 0, 0xdf, 0, 1], b"a"].concat();
        let untimed = [&[0][..], &[0, 0, 0xdf, 0, 1], b"b"].concat();
        let partial = [&good[..], &[0xff]].concat();
        let oversized = [&[5][..], &[1; LIMIT + 1]].concat();

        let frames = vec![
            good.clone(),
            untimed,
            partial.clone(),
            partial,
            oversized,
            vec![],
            good,
        ];
        let (events, result) = read(klv(true), &[frames]);

        assert!(result.is_ok());
        let value = || sent("a", 5);
        let untimed = Sent("b".to_owned(), None);
        assert_eq!(
            events,
            [value(), untimed, Dropped, value(), value(), value()]
        );
    }
    #[test]
    fn a_document_keeps_the_digits_of_a_number() {
        let numbers = "[0.0039000000000000003,0.0048000000000000004]";
        let groups = [vec![numbers]];
        let (events, _) = read(layout(DataKind::Json, DataMode::Snapshot, None), &groups);
        assert_eq!(events, [sent(numbers, 0)]);
    }

    struct Discard;

    impl Output for Discard {
        fn value(&mut self, _value: &[u8], _timestamp_ns: Option<u64>) -> ControlFlow<()> {
            ControlFlow::Continue(())
        }

        fn dropped(&mut self, _reason: String) -> ControlFlow<()> {
            ControlFlow::Continue(())
        }
    }

    #[test]
    fn a_cached_group_does_not_hold_the_thread() {
        const FRAMES: u64 = 1000;

        for layout in [
            layout(DataKind::Json, DataMode::Snapshot, None),
            layout(DataKind::Json, DataMode::Stream, None),
            klv(false),
        ] {
            let (track, subscriber) = track();
            let mut group = track.append_group().unwrap();
            for _ in 0..FRAMES {
                group
                    .write_frame(moq_net::Timestamp::ZERO, Bytes::from_static(b"{}"))
                    .unwrap();
            }
            group.finish().unwrap();
            track.finish().unwrap();

            let turns = runtime().block_on(async {
                let sink = Sink::new(Discard);
                let reader = tokio::spawn(super::read(subscriber, layout, sink, PATIENCE));
                let mut turns = 0;
                while !reader.is_finished() {
                    yield_now().await;
                    turns += 1;
                }
                turns
            });
            assert!(turns >= FRAMES, "{turns} turns for {FRAMES} frames");
        }
    }

    fn size_of(events: &[Event]) -> usize {
        let size = |event: &Event| match event {
            Sent(value, _) => value.len(),
            Dropped => 0,
        };
        events.iter().map(size).sum()
    }

    #[test]
    fn small_patches_cannot_multiply_a_large_document() {
        let text = "x".repeat(LARGE - 100);
        let mut group = vec![format!(r#"{{"d":"{text}"}}"#)];
        group.extend((1..=1000).map(|n| format!(r#"{{"n":{n}}}"#)));

        let large = Layout {
            max_payload: LARGE,
            ..layout(DataKind::Json, DataMode::Snapshot, None)
        };
        let (events, result) = read(large, &[group]);

        assert!(result.is_ok());
        assert!(size_of(&events) < 2 * BURST);
        let newest = sent(&format!(r#"{{"d":"{text}","n":1000}}"#), 1000);
        assert!(events.last() == Some(&newest));
    }

    #[test]
    fn a_log_over_the_budget_waits_and_stays_complete() {
        let value = "0".repeat(LARGE);
        let log = deflated(&vec![value.as_str(); BURST / LARGE + 3]);
        let large = Layout {
            max_payload: LARGE,
            ..layout(
                DataKind::Binary,
                DataMode::Stream,
                Some(DataCompression::Deflate),
            )
        };

        let started = Instant::now();
        let (events, result) = read(large, &[log]);

        assert!(result.is_ok());
        assert_eq!(size_of(&events), BURST + 3 * LARGE);
        assert!(started.elapsed() >= Budget::refill_time(2 * LARGE));
    }

    #[test]
    fn tiny_values_are_not_free() {
        let groups = vec![vec!["1"; 8000]; 6];
        let (mut events, result) =
            read(layout(DataKind::Binary, DataMode::Snapshot, None), &groups);
        assert!(result.is_ok());
        assert!(events.len() < 30_000, "{} values", events.len());
        assert_eq!(events.pop(), Some(sent("1", 7999)));
    }

    /// Reads a KLV track whose groups become visible in `order`, with `pause` after each one.
    fn read_overtaken(layout: Layout, order: &[u64], pause: Duration) -> Vec<Event> {
        let (track, subscriber) = track();
        let mut events = Vec::new();
        let sink = Sink::new(&mut events);

        runtime().block_on(async {
            let write = async {
                for &sequence in order {
                    let info = moq_net::group::Info { sequence };
                    let mut group = track.create_group(info).unwrap();
                    let value = Bytes::from(format!("\0{sequence}"));
                    group.write_frame(moq_net::Timestamp::ZERO, value).unwrap();
                    group.finish().unwrap();
                    sleep(pause).await;
                }
                track.finish().unwrap();
            };
            let read = super::read(subscriber, layout, sink, PATIENCE);
            let (result, ()) = tokio::join!(read, write);
            assert!(result.is_ok());
        });
        events
    }

    #[test]
    fn klv_that_was_overtaken_is_not_lost() {
        let order = [0, 2, 1, 5, 3, 4];
        let pause = Duration::from_millis(5);

        let sets = [0, 1, 2, 3, 4, 5].map(|n| Sent(n.to_string(), None));
        assert_eq!(read_overtaken(klv(false), &order, pause), sets);

        let mut binary = klv(false);
        binary.wire = Wire::Value;
        let sets = [0, 1, 2, 3, 4, 5].map(|n| sent(&format!("\0{n}"), 0));
        assert_eq!(read_overtaken(binary, &order, pause), sets);
    }

    #[test]
    fn a_missing_klv_group_delays_the_next_ones_for_a_limited_time() {
        let sets = [0, 2, 3, 1].map(|n| Sent(n.to_string(), None));
        let pause = PATIENCE * 2 / 3;
        assert_eq!(read_overtaken(klv(false), &[0, 2, 3, 1], pause), sets);
    }

    const PAUSE: Duration = Duration::from_millis(20);

    /// Opens a group that holds one frame. The time of the frame is `sequence`, in microseconds.
    fn open_group(
        track: &Producer,
        sequence: u64,
        value: &'static str,
    ) -> moq_net::group::Producer {
        let info = moq_net::group::Info { sequence };
        let mut group = track.create_group(info).unwrap();
        let at = moq_net::Timestamp::from_micros(sequence).unwrap();
        group.write_frame(at, Bytes::from(value)).unwrap();
        group
    }

    /// Reads a track while `write` fills it.
    fn read_live(layout: Layout, write: impl AsyncFnOnce(Producer)) -> Vec<Event> {
        let (track, subscriber) = track();
        let mut events = Vec::new();
        let sink = Sink::new(&mut events);

        runtime().block_on(async {
            let read = super::read(subscriber, layout, sink, PATIENCE);
            let (result, ()) = tokio::join!(read, write(track));
            assert!(result.is_ok());
        });
        events
    }

    #[test]
    fn a_newer_snapshot_does_not_wait_for_an_open_group() {
        let snapshots = layout(DataKind::Json, DataMode::Snapshot, None);
        let events = read_live(snapshots, async |track| {
            let mut stalled = open_group(&track, 0, "0");
            sleep(PAUSE).await;
            open_group(&track, 1, "1").finish().unwrap();
            sleep(PAUSE).await;

            let late = moq_net::Timestamp::from_micros(2).unwrap();
            stalled.write_frame(late, Bytes::from("2")).unwrap();
            stalled.finish().unwrap();
            track.finish().unwrap();
        });
        assert_eq!(events, [sent("0", 0), sent("1", 1)]);
    }

    #[test]
    fn a_newer_snapshot_replaces_a_group_without_any_frame() {
        for kind in [DataKind::Json, DataKind::Binary] {
            let snapshots = layout(kind, DataMode::Snapshot, None);
            let events = read_live(snapshots, async |track| {
                let info = moq_net::group::Info { sequence: 0 };
                let _stalled = track.create_group(info).unwrap();
                sleep(PAUSE).await;
                open_group(&track, 1, "1").finish().unwrap();
                sleep(PAUSE).await;
                open_group(&track, 2, "2").finish().unwrap();
                track.finish().unwrap();
            });
            assert_eq!(events, [sent("1", 1), sent("2", 2)]);
        }
    }

    #[test]
    fn an_open_group_gets_its_patches_after_the_track_is_finished() {
        let snapshots = layout(DataKind::Json, DataMode::Snapshot, None);
        let events = read_live(snapshots, async |track| {
            let mut last = open_group(&track, 0, r#"{"a":1}"#);
            track.finish().unwrap();
            sleep(PAUSE).await;
            let late = moq_net::Timestamp::from_micros(1).unwrap();
            last.write_frame(late, Bytes::from(r#"{"b":2}"#)).unwrap();
            last.finish().unwrap();
        });
        assert_eq!(events, [sent(r#"{"a":1}"#, 0), sent(r#"{"a":1,"b":2}"#, 1)]);
    }

    #[test]
    fn a_failed_patch_does_not_lose_the_document_before_it() {
        let filler = format!(r#""{}""#, "x".repeat(LARGE - 100));
        let good = r#"{"good":true}"#;
        let mut groups = vec![vec![filler.as_str()]; BURST / LARGE + 2];
        groups.push(vec![good, "{nope"]);

        let large = Layout {
            max_payload: LARGE,
            ..layout(DataKind::Json, DataMode::Snapshot, None)
        };
        let (events, result) = read(large, &groups);
        assert!(result.is_ok());
        assert!(events.contains(&sent(good, 0)));
    }

    #[test]
    fn a_document_waits_unchanged_while_bad_patches_arrive() {
        let frame = |text: &str, micros| moq_net::frame::Frame {
            timestamp: moq_net::Timestamp::from_micros(micros).unwrap(),
            payload: Bytes::copy_from_slice(text.as_bytes()),
        };
        let long = "1".repeat(LIMIT + 1);

        for bad in ["{nope", "", "1e999", r#"{"b":1,"b":2}"#, &long] {
            let mut decoder =
                DocumentDecoder::new(&layout(DataKind::Json, DataMode::Snapshot, None));
            decoder.apply(frame(r#"{"a":1}"#, 0), &mut 0).unwrap();
            decoder.apply(frame(r#"{"a":2}"#, 1), &mut 0).unwrap();

            let failed = decoder.apply(frame(bad, 2), &mut 0);
            assert!(matches!(failed, Err(DecodeError::Group(_))));
            let waiting = decoder.take_value().unwrap().unwrap();
            assert_eq!(waiting.value, r#"{"a":2}"#);
            assert_eq!(waiting.timestamp.unwrap().as_micros(), 1);
        }
    }

    #[test]
    fn rejected_snapshots_are_not_free_and_do_not_hold_the_newest_one() {
        let unterminated = format!("\"{}", "x".repeat(LARGE - 1));
        let bad = deflated(&[&unterminated]);
        let mut groups = vec![bad; 4 * BURST / LARGE];
        groups.push(deflated(&[r#"{"good":true}"#]));

        let large = Layout {
            max_payload: LARGE,
            ..layout(
                DataKind::Json,
                DataMode::Snapshot,
                Some(DataCompression::Deflate),
            )
        };
        let started = Instant::now();
        let (events, result) = read(large, &groups);

        assert!(result.is_ok());
        assert_eq!(events, [Dropped, sent(r#"{"good":true}"#, 0)]);
        // The newest one waits until the budget has room again, but not for the 12 s that all of
        // them would take.
        let elapsed = started.elapsed();
        assert!(elapsed >= Budget::refill_time(LARGE), "{elapsed:?}");
        assert!(elapsed < Duration::from_secs(4), "{elapsed:?}");
    }

    #[test]
    fn a_used_up_budget_does_not_delay_the_end_of_a_track() {
        let document = format!(r#""{}""#, "x".repeat(BURST - 2));
        let large = Layout {
            max_payload: BURST,
            ..layout(
                DataKind::Json,
                DataMode::Snapshot,
                Some(DataCompression::Deflate),
            )
        };
        let started = Instant::now();
        let (events, result) = read(large, &vec![deflated(&[&document]); 2]);

        assert!(result.is_ok());
        assert_eq!(size_of(&events), 2 * BURST);
        // The budget has room again after 4 s.
        assert!(started.elapsed() < Duration::from_secs(2));
    }

    #[test]
    fn a_large_document_does_not_hold_the_thread() {
        let document = format!("[{}0]", "0,".repeat(BURST / 4));
        for mode in [DataMode::Snapshot, DataMode::Stream] {
            let large = Layout {
                max_payload: BURST,
                ..layout(DataKind::Json, mode, Some(DataCompression::Deflate))
            };
            let (track, subscriber) = track();
            let mut group = track.append_group().unwrap();
            for frame in deflated(&[&document]) {
                group.write_frame(moq_net::Timestamp::ZERO, frame).unwrap();
            }
            group.finish().unwrap();
            track.finish().unwrap();

            let turns = runtime().block_on(async {
                let sink = Sink::new(Discard);
                let reader = tokio::spawn(super::read(subscriber, large, sink, PATIENCE));
                let mut turns = 0;
                while !reader.is_finished() {
                    yield_now().await;
                    turns += 1;
                }
                assert!(reader.await.unwrap().is_ok());
                turns
            });
            // On the thread of the runtime, the reader takes only one turn for each step.
            assert!(turns > 100, "{mode:?} left {turns} turns");
        }
    }

    #[test]
    fn rejected_values_are_not_free() {
        let unterminated = format!("\"{}", "x".repeat(LARGE - 1));
        let log = deflated(&vec![unterminated.as_str(); BURST / LARGE + 3]);
        let large = Layout {
            max_payload: LARGE,
            ..layout(
                DataKind::Json,
                DataMode::Stream,
                Some(DataCompression::Deflate),
            )
        };

        let started = Instant::now();
        let (events, result) = read(large, &[log]);

        assert!(result.is_ok());
        assert_eq!(events, [Dropped]);
        assert!(started.elapsed() >= Budget::refill_time(2 * LARGE));
    }

    #[test]
    fn a_lost_klv_group_is_reported() {
        let events = read_live(klv(false), async |track| {
            open_group(&track, 0, "\0a").finish().unwrap();
            let info = moq_net::group::Info { sequence: 1 };
            let lost = track.create_group(info).unwrap();
            sleep(PAUSE).await;
            lost.abort(moq_net::Error::Cancel).unwrap();
            open_group(&track, 2, "\0c").finish().unwrap();
            track.finish().unwrap();
        });
        let set = |value: &str| Sent(value.to_owned(), None);
        assert_eq!(events, [set("a"), Dropped, set("c")]);
    }

    #[test]
    fn a_klv_group_that_expires_without_a_value_is_reported() {
        let (track, _) = track();
        let subscriber = track.subscribe(
            Subscription::default()
                .with_start(Some(Position::group(0)))
                .with_max_age(Duration::ZERO),
        );
        let mut events = Vec::new();
        let sink = Sink::new(&mut events);

        runtime().block_on(async {
            let write = async {
                open_group(&track, 0, "\0a").finish().unwrap();
                let info = moq_net::group::Info { sequence: 1 };
                let _stalled = track.create_group(info).unwrap();
                sleep(PAUSE).await;
                open_group(&track, 2, "\0c").finish().unwrap();
                sleep(PAUSE).await;
                track.finish().unwrap();
            };
            let read = super::read(subscriber, klv(false), sink, Duration::ZERO);
            let (result, ()) = tokio::join!(read, write);
            assert!(result.is_ok());
        });
        let set = |value: &str| Sent(value.to_owned(), None);
        assert_eq!(events, [set("a"), Dropped, set("c")]);
    }

    #[test]
    fn a_klv_group_that_fails_after_its_value_loses_nothing() {
        let events = read_live(klv(false), async |track| {
            let first = open_group(&track, 0, "\0a");
            sleep(PAUSE).await;
            first.abort(moq_net::Error::Cancel).unwrap();
            open_group(&track, 1, "\0b").finish().unwrap();
            track.finish().unwrap();
        });
        assert_eq!(events, ["a", "b"].map(|set| Sent(set.to_owned(), None)));
    }

    #[test]
    fn a_klv_group_that_is_created_again_after_a_loss_is_delivered() {
        let events = read_live(klv(false), async |track| {
            let info = moq_net::group::Info { sequence: 0 };
            let lost = track.create_group(info).unwrap();
            sleep(PAUSE).await;
            lost.abort(moq_net::Error::Cancel).unwrap();
            sleep(PAUSE).await;
            open_group(&track, 0, "\0a").finish().unwrap();
            track.finish().unwrap();
        });
        assert_eq!(events, [Dropped, Sent("a".to_owned(), None)]);
    }

    #[test]
    fn a_klv_group_that_is_created_again_is_delivered_once() {
        let events = read_live(klv(false), async |track| {
            let first = open_group(&track, 0, "\0a");
            sleep(PAUSE).await;
            first.abort(moq_net::Error::Cancel).unwrap();
            open_group(&track, 0, "\0a").finish().unwrap();
            open_group(&track, 1, "\0b").finish().unwrap();
            track.finish().unwrap();
        });
        assert_eq!(events, ["a", "b"].map(|set| Sent(set.to_owned(), None)));
    }
}
