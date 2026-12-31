use std::fmt;
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use hang::catalog::{BinaryConfig, Compression, JsonConfig, Mode};
use hang::moq_net;
use moq_mux::container::ts;
use rustler::{Encoder, Env, NifStruct, NifTaggedEnum, NifUnitEnum, Term};
use serde::de::{Deserialize, Deserializer, MapAccess, SeqAccess, Visitor};
use serde_json::{Map, Value};

use crate::pes;

/// Data values are tiny and useless when late, so they go out with captions, ahead of media.
pub(crate) const DEFAULT_PRIORITY: u8 = hang::catalog::PRIORITY.text;

/// Largest value a producer accepts. The matching consumer limit is `ExMoQ.Subscription.max_payload`.
pub(crate) const MAX_PAYLOAD: usize = 4 * 1024 * 1024;

/// The most bytes that the content type and the unknown fields of one entry can have together.
const MAX_ENTRY: usize = 4 * 1024;

/// The most bytes of publisher text that a reason repeats.
const MAX_REASON: usize = 256;

/// Catalog fields that `DataTrackFormat` models or leaves out on purpose, never part of `extra`.
const OWNED_FIELDS: [&str; 9] = [
    "mode",
    "compression",
    "schema",
    "mime",
    "broadcast",
    "track",
    "bitrate",
    "jitter",
    "delay",
];

const KLV_MIME: &str = "application/smpte336m";

/// The registration and metadata descriptors, which name the format of an elementary stream.
const FORMAT_DESCRIPTORS: [u8; 2] = [0x05, 0x26];

#[derive(NifUnitEnum, Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum DataKind {
    Json,
    Binary,
}

#[derive(NifUnitEnum, Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum DataMode {
    Snapshot,
    Stream,
}

#[derive(NifUnitEnum, Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum DataCompression {
    Deflate,
}

#[derive(NifStruct, Clone, Debug, PartialEq)]
#[module = "ExMoQ.DataTrackFormat"]
pub(crate) struct DataTrackFormat {
    pub(crate) kind: DataKind,
    pub(crate) mode: DataMode,
    pub(crate) compression: Option<DataCompression>,
    pub(crate) content_type: Option<String>,
    pub(crate) extra: String,
}

impl DataTrackFormat {
    /// Whether the values are KLV, where a new set does not replace the one before it.
    pub(crate) fn is_klv(&self) -> bool {
        self.kind == DataKind::Binary && self.content_type.as_deref() == Some(KLV_MIME)
    }
}

/// Why a consumer must ignore an advertised data track.
#[derive(NifTaggedEnum, Clone, Debug, PartialEq)]
pub(crate) enum Unsupported {
    Mode(String),
    Compression(String),
    Broadcast(String),
    Invalid(String),
    Section(String),
    StreamType(u8),
    Track(String),
    NameConflict,
}

/// How the frames of a data track hold its values.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Wire {
    /// One frame is one value, as the `json` and `binary` sections define it.
    Value,
    /// One frame is one PES payload, behind the timestamp of hang's legacy container.
    /// Only a PES stream of KLV is read this way.
    Pes { au_cells: bool },
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) enum DataEntry {
    Supported { format: DataTrackFormat, wire: Wire },
    Unsupported(Unsupported),
}

impl Encoder for DataEntry {
    fn encode<'a>(&self, env: Env<'a>) -> Term<'a> {
        match self {
            Self::Supported { format, .. } => format.encode(env),
            Self::Unsupported(reason) => (crate::atoms::unsupported(), reason).encode(env),
        }
    }
}

/// The catalog fields that `JsonConfig` and `BinaryConfig` share under different types.
///
/// `bitrate`, `jitter` and `delay` are left out: a publisher revises these estimates on a
/// live track, and they describe its own transport, not the one that republishes the track.
struct Fields {
    kind: DataKind,
    broadcast: Option<moq_net::path::RelativeOwned>,
    mode: Mode,
    compression: Option<Compression>,
    content_type: Option<String>,
    extra: Map<String, Value>,
}

impl From<JsonConfig> for Fields {
    fn from(config: JsonConfig) -> Self {
        Self {
            kind: DataKind::Json,
            broadcast: config.broadcast,
            mode: config.mode,
            compression: config.compression,
            content_type: config.schema,
            extra: config.extra,
        }
    }
}

impl From<BinaryConfig> for Fields {
    fn from(config: BinaryConfig) -> Self {
        Self {
            kind: DataKind::Binary,
            broadcast: config.broadcast,
            mode: config.mode,
            compression: config.compression,
            content_type: config.mime,
            extra: config.extra,
        }
    }
}

impl TryFrom<Fields> for DataTrackFormat {
    type Error = Unsupported;

    fn try_from(fields: Fields) -> Result<Self, Unsupported> {
        // An empty reference names the broadcast of the catalog itself.
        if let Some(broadcast) = fields.broadcast.filter(|path| !path.is_empty()) {
            return Err(Unsupported::Broadcast(clip(broadcast.to_string())));
        }

        let mode = match fields.mode {
            Mode::Snapshot => DataMode::Snapshot,
            Mode::Stream => DataMode::Stream,
            other => return Err(Unsupported::Mode(clip(other.to_string()))),
        };

        let compression = match fields.compression {
            None => None,
            Some(Compression::Deflate) => Some(DataCompression::Deflate),
            Some(other) => return Err(Unsupported::Compression(clip(other.to_string()))),
        };

        let mut extra = fields.extra;
        extra.retain(|field, _| !OWNED_FIELDS.contains(&field.as_str()));
        let extra = Value::Object(extra).to_string();

        let size = extra.len() + fields.content_type.as_ref().map_or(0, String::len);
        if size > MAX_ENTRY {
            return Err(Unsupported::Invalid(format!(
                "content type and unknown fields exceed {MAX_ENTRY} bytes"
            )));
        }

        Ok(Self {
            kind: fields.kind,
            mode,
            compression,
            content_type: fields.content_type,
            extra,
        })
    }
}

impl DataEntry {
    /// Reads the entry `name` of a catalog section other than `video` and `audio`.
    ///
    /// `None` for a media track, which the `mpegts` section lists only for its PID.
    pub(crate) fn read(section: &str, name: &str, entry: Value) -> Option<Self> {
        let read = match section {
            "json" => read_config::<JsonConfig>(name, entry),
            "binary" => read_config::<BinaryConfig>(name, entry),
            "mpegts" => return read_mpegts(name, entry),
            other => Err(Unsupported::Section(clip(other.to_owned()))),
        };
        Some(read.into())
    }
}

impl From<Result<(DataTrackFormat, Wire), Unsupported>> for DataEntry {
    fn from(read: Result<(DataTrackFormat, Wire), Unsupported>) -> Self {
        match read {
            Ok((format, wire)) => Self::Supported { format, wire },
            Err(reason) => Self::Unsupported(reason),
        }
    }
}

fn read_config<C: serde::de::DeserializeOwned + Into<Fields>>(
    name: &str,
    entry: Value,
) -> Result<(DataTrackFormat, Wire), Unsupported> {
    check_track_field(name, &entry)?;
    let config: C = serde_json::from_value(entry).map_err(invalid)?;
    let format = DataTrackFormat::try_from(config.into())?;
    Ok((format, Wire::Value))
}

fn read_mpegts(name: &str, entry: Value) -> Option<DataEntry> {
    entry.get("verbatim").filter(|record| !record.is_null())?;
    Some(read_verbatim(name, entry).into())
}

fn read_verbatim(name: &str, entry: Value) -> Result<(DataTrackFormat, Wire), Unsupported> {
    check_track_field(name, &entry)?;
    let track: ts::Track = serde_json::from_value(entry).map_err(invalid)?;
    let verbatim = track.verbatim.unwrap_or_default();

    let is_klv = track.descriptors.iter().any(|descriptor| {
        FORMAT_DESCRIPTORS.contains(&descriptor.tag)
            && descriptor.data.windows(4).any(|format| format == b"KLVA")
    });
    if !is_klv || verbatim.framing != ts::Framing::Pes {
        return Err(Unsupported::StreamType(verbatim.stream_type));
    }

    let format = DataTrackFormat {
        kind: DataKind::Binary,
        mode: DataMode::Snapshot,
        compression: None,
        content_type: Some(KLV_MIME.to_owned()),
        extra: "{}".to_owned(),
    };
    let au_cells = verbatim.stream_type == pes::AU_CELL_STREAM_TYPE;
    Ok((format, Wire::Pes { au_cells }))
}

/// Newer catalogs can name a track apart from its key. No peer does yet, so that is not followed.
fn check_track_field(name: &str, entry: &Value) -> Result<(), Unsupported> {
    match entry.get("track") {
        None | Some(Value::Null) => Ok(()),
        Some(Value::String(track)) if track == name => Ok(()),
        Some(Value::String(track)) => Err(Unsupported::Track(clip(track.clone()))),
        Some(other) => Err(Unsupported::Track(clip(other.to_string()))),
    }
}

fn invalid(error: serde_json::Error) -> Unsupported {
    Unsupported::Invalid(clip(error.to_string()))
}

fn clip(mut text: String) -> String {
    text.truncate(text.floor_char_boundary(MAX_REASON));
    text
}

/// `extra` is not a JSON object, is too large, or holds a field that this library owns.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct InvalidExtra;

#[derive(Debug, thiserror::Error)]
pub(crate) enum WriteDataError {
    #[error("unknown track")]
    UnknownTrack,
    #[error("not a data track")]
    KindMismatch,
    #[error("payload is not a JSON document")]
    InvalidJson,
    #[error("payload exceeds the size limit")]
    TooLarge,
    #[error("the stream holds the most values that one group can")]
    StreamFull,
    #[error("the data track failed earlier")]
    Poisoned,
    #[error("writing data failed: {0}")]
    Write(moq_binary::Error),
}

/// The catalog entry of a data track.
pub(crate) enum Advert {
    Json(JsonConfig),
    Binary(BinaryConfig),
}

impl TryFrom<&DataTrackFormat> for Advert {
    type Error = InvalidExtra;

    fn try_from(format: &DataTrackFormat) -> Result<Self, InvalidExtra> {
        let size = format.extra.len() + format.content_type.as_ref().map_or(0, String::len);
        if size > MAX_ENTRY {
            return Err(InvalidExtra);
        }

        let extra: Map<String, Value> =
            serde_json::from_str(&format.extra).map_err(|_| InvalidExtra)?;
        if OWNED_FIELDS.iter().any(|field| extra.contains_key(*field)) {
            return Err(InvalidExtra);
        }

        let mode = match format.mode {
            DataMode::Snapshot => Mode::Snapshot,
            DataMode::Stream => Mode::Stream,
        };
        let compression = format
            .compression
            .map(|DataCompression::Deflate| Compression::Deflate);

        Ok(match format.kind {
            DataKind::Json => {
                let mut config = JsonConfig::new(mode);
                config.compression = compression;
                config.schema = format.content_type.clone();
                config.extra = extra;
                Self::Json(config)
            }
            DataKind::Binary => {
                let mut config = BinaryConfig::new(mode);
                config.compression = compression;
                config.mime = format.content_type.clone();
                config.extra = extra;
                Self::Binary(config)
            }
        })
    }
}

impl Advert {
    /// Lists the track under `name`, replacing nothing: the caller owns the name.
    pub(crate) fn publish(self, catalog: &mut moq_mux::catalog::hang::Catalog, name: &str) {
        match self {
            Self::Json(config) => {
                catalog.json.tracks.insert(name.to_owned(), config);
            }
            Self::Binary(config) => {
                catalog.binary.tracks.insert(name.to_owned(), config);
            }
        }
    }
}

pub(crate) fn retire(catalog: &mut moq_mux::catalog::hang::Catalog, name: &str) {
    catalog.json.tracks.remove(name);
    catalog.binary.tracks.remove(name);
}

enum Writer {
    Snapshot(moq_binary::snapshot::Producer),
    Stream(StreamWriter),
}

impl Writer {
    fn new(track: moq_net::track::Producer, format: &DataTrackFormat) -> Self {
        let compression = match format.compression {
            Some(DataCompression::Deflate) => moq_binary::Compression::Deflate,
            None => moq_binary::Compression::None,
        };

        match format.mode {
            DataMode::Snapshot => {
                let mut config = moq_binary::snapshot::Config::default();
                config.compression = compression;
                Self::Snapshot(moq_binary::snapshot::Producer::new(track, config))
            }
            DataMode::Stream => {
                let mut config = moq_binary::stream::Config::default();
                config.compression = compression;
                Self::Stream(StreamWriter {
                    log: moq_binary::stream::Producer::new(track, config),
                    frames: 0,
                    bytes: 0,
                })
            }
        }
    }
}

struct StreamWriter {
    log: moq_binary::stream::Producer,
    frames: usize,
    bytes: u64,
}

impl StreamWriter {
    /// Whether one more value could overrun the group, which aborts the whole track.
    ///
    /// The caller has to continue under another track name: a relay goes on serving the
    /// finished track to every subscriber of the old name.
    fn is_full(&self, payload: usize) -> bool {
        self.frames >= moq_net::group::MAX_GROUP_FRAMES
            || self.bytes + deflate_bound(payload) > moq_net::group::MAX_CACHE_BYTES
    }
}

/// DEFLATE can grow incompressible input by its block headers.
fn deflate_bound(payload: usize) -> u64 {
    (payload + payload / 1000 + 64) as u64
}

/// A live data track. JSON and binary tracks share one wire format: the payload is the frame.
///
/// A JSON snapshot is written as one full document per group and never as merge-patch deltas,
/// so a subscriber can start at any group. The consumer prints the document again.
///
/// The writer has its own lock, so that compressing a value never holds up the media,
/// which shares the lock of the whole producer.
#[derive(Clone)]
pub(crate) struct DataTrack {
    kind: DataKind,
    writer: Arc<Mutex<Writer>>,
}

/// A payload that its track accepts.
pub(crate) struct CheckedValue(Bytes);

impl DataTrack {
    pub(crate) fn create(
        broadcast: &mut moq_net::broadcast::Producer,
        name: &str,
        info: moq_net::track::Info,
        format: &DataTrackFormat,
    ) -> Result<Self, moq_net::Error> {
        let track = broadcast.create_track(name, info)?;
        Ok(Self {
            kind: format.kind,
            writer: Arc::new(Mutex::new(Writer::new(track, format))),
        })
    }

    /// Checks a payload without taking a lock.
    pub(crate) fn check(&self, payload: &[u8]) -> Result<CheckedValue, WriteDataError> {
        if payload.len() > MAX_PAYLOAD {
            return Err(WriteDataError::TooLarge);
        }
        if self.kind == DataKind::Json {
            check_json(payload).map_err(|_| WriteDataError::InvalidJson)?;
        }
        Ok(CheckedValue(Bytes::copy_from_slice(payload)))
    }

    pub(crate) fn write(
        &self,
        timestamp: moq_net::Timestamp,
        CheckedValue(payload): CheckedValue,
    ) -> Result<(), WriteDataError> {
        let mut writer = self.writer.lock().map_err(|_| WriteDataError::Poisoned)?;

        match &mut *writer {
            Writer::Snapshot(snapshot) => {
                snapshot
                    .update(moq_net::Timed::from(payload).at(timestamp))
                    .map_err(WriteDataError::Write)?;
            }
            Writer::Stream(stream) if stream.is_full(payload.len()) => {
                return Err(WriteDataError::StreamFull);
            }
            Writer::Stream(stream) => {
                let size = stream
                    .log
                    .append(moq_net::Timed::from(payload).at(timestamp))
                    .map_err(WriteDataError::Write)?;
                stream.frames += 1;
                stream.bytes += size as u64;
            }
        }
        Ok(())
    }

    /// Ends the track cleanly. After a panic it stays as it is, and dropping it aborts it.
    pub(crate) fn finish(&self) {
        let Ok(mut writer) = self.writer.lock() else {
            return;
        };
        let _ = match &mut *writer {
            Writer::Snapshot(snapshot) => snapshot.finish(),
            Writer::Stream(stream) => stream.log.finish(),
        };
    }
}

/// Refuses what a stock reader refuses, so that no hop republishes a document the next one drops.
///
/// It refuses exactly what a parse to `Value` refuses, also nesting over 128 levels and numbers
/// that no `f64` can hold. But it builds no tree, which can take 25 times the size of the text.
pub(crate) fn check_json(payload: &[u8]) -> Result<(), String> {
    serde_json::from_slice::<Checked>(payload)
        .map(drop)
        .map_err(|e| e.to_string())
}

/// A JSON value that was read completely and not kept.
///
/// `serde::de::IgnoredAny` is not enough: `serde_json` skips the content without these checks.
struct Checked;

impl<'de> Deserialize<'de> for Checked {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_any(CheckedVisitor)
    }
}

struct CheckedVisitor;

impl<'de> Visitor<'de> for CheckedVisitor {
    type Value = Checked;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("any valid JSON value")
    }

    fn visit_unit<E>(self) -> Result<Checked, E> {
        Ok(Checked)
    }

    fn visit_bool<E>(self, _: bool) -> Result<Checked, E> {
        Ok(Checked)
    }

    fn visit_i64<E>(self, _: i64) -> Result<Checked, E> {
        Ok(Checked)
    }

    fn visit_u64<E>(self, _: u64) -> Result<Checked, E> {
        Ok(Checked)
    }

    fn visit_f64<E>(self, _: f64) -> Result<Checked, E> {
        Ok(Checked)
    }

    fn visit_str<E>(self, _: &str) -> Result<Checked, E> {
        Ok(Checked)
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut items: A) -> Result<Checked, A::Error> {
        while items.next_element::<Checked>()?.is_some() {}
        Ok(Checked)
    }

    fn visit_map<A: MapAccess<'de>>(self, mut members: A) -> Result<Checked, A::Error> {
        while members.next_entry::<Checked, Checked>()?.is_some() {}
        Ok(Checked)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn format(content_type: Option<&str>, extra: &str) -> DataTrackFormat {
        DataTrackFormat {
            kind: DataKind::Json,
            mode: DataMode::Snapshot,
            compression: None,
            content_type: content_type.map(str::to_owned),
            extra: extra.to_owned(),
        }
    }

    fn nested(depth: usize) -> Vec<u8> {
        [vec![b'['; depth], vec![b']'; depth]].concat()
    }

    #[test]
    fn json_nesting_is_limited() {
        assert!(check_json(&nested(127)).is_ok());
        assert!(check_json(&nested(200)).is_err());
        assert!(check_json(&vec![b'['; MAX_PAYLOAD]).is_err());
    }

    #[test]
    fn json_that_a_stock_reader_refuses_is_refused() {
        for document in [&b"1e999"[..], b"-1e999", b"", b"{} {}", b"NaN", b"\"\xff\""] {
            assert!(check_json(document).is_err());
        }
        for document in [&b"1e300"[..], b"null", b" {\"a\": [1.50]} "] {
            assert!(check_json(document).is_ok());
        }
    }

    #[test]
    fn the_json_check_agrees_with_a_parse() {
        let nested = [127, 128, 129].map(nested);
        let documents = [
            &b"-0"[..],
            b"01",
            b"1.",
            b"18446744073709551616",
            b"-1e999",
            b"1e-999",
            b"[1,]",
            b"{1:2}",
            br#"{"a":1,"a":2}"#,
            br#"{"a":1e999}"#,
            br#"{"a" 1}"#,
            br#""\ud800""#,
            br#""\ud83d\ude00""#,
            b"\"\x01\"",
            b"\xef\xbb\xbf1",
            b"nul",
        ];
        for document in documents
            .into_iter()
            .chain(nested.iter().map(Vec::as_slice))
        {
            let parsed = serde_json::from_slice::<Value>(document);
            let expected = parsed.map(drop).map_err(|e| e.to_string());
            assert_eq!(check_json(document), expected);
        }
    }

    #[test]
    fn extra_must_be_an_object_without_owned_fields() {
        assert!(Advert::try_from(&format(None, r#"{"x-crs":1}"#)).is_ok());
        for extra in ["[]", "", "null", "{"] {
            assert!(Advert::try_from(&format(None, extra)).is_err());
        }
        for field in OWNED_FIELDS {
            let extra = format!(r#"{{"x":1,"{field}":null}}"#);
            assert!(Advert::try_from(&format(None, &extra)).is_err());
        }
    }

    #[test]
    fn an_entry_that_readers_refuse_for_its_size_is_not_advertised() {
        let content_type = "s".repeat(MAX_ENTRY - 2);
        assert!(Advert::try_from(&format(Some(&content_type), "{}")).is_ok());
        let content_type = "s".repeat(MAX_ENTRY - 1);
        assert!(Advert::try_from(&format(Some(&content_type), "{}")).is_err());
    }

    #[test]
    fn a_track_that_panicked_refuses_values() {
        let mut broadcast = moq_net::broadcast::Info::new().produce();
        let info = moq_net::track::Info::default();
        let track = DataTrack::create(&mut broadcast, "t", info, &format(None, "{}")).unwrap();

        let writer = track.writer.clone();
        let _ = std::thread::spawn(move || {
            let _guard = writer.lock().unwrap();
            panic!("poison the writer");
        })
        .join();

        let value = track.check(b"1").unwrap();
        assert!(matches!(
            track.write(moq_net::Timestamp::now(), value),
            Err(WriteDataError::Poisoned)
        ));
        track.finish();
    }
}
