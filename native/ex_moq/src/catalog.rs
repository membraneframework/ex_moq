use std::collections::BTreeMap;
use std::collections::btree_map::Entry;

use hang::moq_net;
use moq_mux::catalog::{CatalogFormat, Stream as _};
use serde_json::{Map, Value, json};

use crate::data_track::{DataEntry, Unsupported};

type MediaCatalog = moq_mux::catalog::hang::Catalog;

/// The most data entries reported for one catalog. hang has the same limit for renditions.
const MAX_DATA_ENTRIES: usize = 64;

/// Root sections that list no data tracks.
const MEDIA_SECTIONS: [&str; 4] = ["video", "audio", "archive", "clock"];

/// The keys under which a root section lists its tracks.
const TRACK_LISTS: [&str; 2] = ["tracks", "renditions"];

/// One catalog update, with the data sections split from the media.
#[derive(Debug)]
pub(crate) struct Snapshot {
    pub(crate) media: MediaCatalog,
    pub(crate) data: BTreeMap<String, DataEntry>,
}

/// Reads the catalog track of a broadcast.
///
/// `hang`'s own decoder rejects the entire document when one data entry is malformed,
/// which would let a bad telemetry entry end the video. So a hang catalog is read as plain
/// JSON, and each data entry succeeds or fails alone.
pub(crate) enum Consumer {
    Hang {
        documents: moq_json::snapshot::Consumer<Value>,
        /// Path of the broadcast that serves the catalog.
        base: moq_net::PathOwned,
    },
    Msf(moq_mux::catalog::Consumer<()>),
}

impl Consumer {
    pub(crate) async fn new(
        broadcast: &moq_net::broadcast::Consumer,
        format: CatalogFormat,
    ) -> Result<Self, moq_mux::Error> {
        let (name, compression) = match format {
            CatalogFormat::Hang => (MediaCatalog::DEFAULT_NAME, moq_json::Compression::None),
            CatalogFormat::HangZ => (
                MediaCatalog::COMPRESSED_NAME,
                moq_json::Compression::Deflate,
            ),
            other => {
                return moq_mux::catalog::Consumer::new(broadcast, other)
                    .await
                    .map(Self::Msf);
            }
        };

        let track = broadcast
            .track(name)?
            .subscribe(MediaCatalog::default_subscription())
            .await?;

        let mut config = moq_json::snapshot::consumer::Config::default();
        config.compression = compression;
        Ok(Self::Hang {
            base: track.broadcast().path.clone(),
            documents: moq_json::snapshot::Consumer::new(track, config),
        })
    }

    pub(crate) async fn next(&mut self) -> Result<Option<Snapshot>, moq_mux::Error> {
        match self {
            Self::Hang { documents, base } => documents
                .next()
                .await?
                .map(|document| split(document, base))
                .transpose(),
            Self::Msf(consumer) => Ok(consumer.next().await?.map(split_typed)),
        }
    }
}

/// Splits a raw hang document into its media and its data entries.
fn split(document: Value, base: &moq_net::PathOwned) -> Result<Snapshot, moq_mux::Error> {
    let (media, data) = match document {
        Value::Object(root) => {
            let (media, data): (Map<_, _>, Map<_, _>) = root
                .into_iter()
                .partition(|(section, _)| MEDIA_SECTIONS.contains(&section.as_str()));
            (Value::Object(media), data)
        }
        other => (other, Map::new()),
    };

    let media: MediaCatalog =
        serde_json::from_value(media).map_err(|e| moq_mux::Error::Hang(e.into()))?;
    media.check_renditions().map_err(moq_mux::Error::Hang)?;
    check_resolvable(&media, base)?;

    Ok(Snapshot {
        data: data_entries(&media, data),
        media,
    })
}

/// MSF catalogs come typed. The data entries take the same path through JSON.
fn split_typed(media: MediaCatalog) -> Snapshot {
    let sections = json!({"json": media.json, "binary": media.binary, "text": media.text});
    let data = match sections {
        Value::Object(sections) => data_entries(&media, sections),
        _ => BTreeMap::new(),
    };
    Snapshot { media, data }
}

/// Refuses a rendition whose `broadcast` reference leaves the subtree, as moq-mux does.
fn check_resolvable(media: &MediaCatalog, base: &moq_net::PathOwned) -> Result<(), moq_mux::Error> {
    let video = media.video.renditions.values().map(|c| &c.broadcast);
    let audio = media.audio.renditions.values().map(|c| &c.broadcast);

    match video
        .chain(audio)
        .flatten()
        .find(|reference| base.try_resolve(reference).is_none())
    {
        Some(reference) => Err(moq_mux::Error::EscapingBroadcast(reference.to_string())),
        None => Ok(()),
    }
}

/// Track names are one namespace per broadcast, so a name in two sections cannot be read as data.
fn data_entries(media: &MediaCatalog, sections: Map<String, Value>) -> BTreeMap<String, DataEntry> {
    let mut entries = BTreeMap::new();

    for (section, name, entry) in sections.into_iter().flat_map(listed_tracks) {
        let is_media = media.video.renditions.contains_key(&name)
            || media.audio.renditions.contains_key(&name);

        let Some(entry) = DataEntry::read(&section, &name, entry) else {
            continue;
        };

        match entries.entry(name) {
            Entry::Occupied(mut taken) => {
                taken.insert(DataEntry::Unsupported(Unsupported::NameConflict));
            }
            Entry::Vacant(free) if is_media => {
                free.insert(DataEntry::Unsupported(Unsupported::NameConflict));
            }
            Entry::Vacant(free) => {
                free.insert(entry);
            }
        }
    }

    entries.into_iter().take(MAX_DATA_ENTRIES).collect()
}

fn listed_tracks((section, mut body): (String, Value)) -> Vec<(String, String, Value)> {
    TRACK_LISTS
        .iter()
        .filter_map(|list| match body.get_mut(list).map(Value::take) {
            Some(Value::Object(tracks)) => Some(tracks),
            _ => None,
        })
        .flatten()
        .map(|(name, entry)| (section.clone(), name, entry))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::data_track::{DataCompression, DataKind, DataMode, DataTrackFormat, Wire};

    fn read(document: Value) -> Snapshot {
        split(document, &moq_net::PathOwned::default()).unwrap()
    }

    fn entry(section: &str, entry: Value) -> DataEntry {
        read(json!({section: {"tracks": {"t": entry}}}))
            .data
            .remove("t")
            .unwrap()
    }

    fn unsupported(reason: Unsupported) -> DataEntry {
        DataEntry::Unsupported(reason)
    }

    fn supported(kind: DataKind, content_type: Option<&str>, extra: &str) -> DataEntry {
        DataEntry::Supported {
            format: DataTrackFormat {
                kind,
                mode: DataMode::Snapshot,
                compression: None,
                content_type: content_type.map(str::to_owned),
                extra: extra.to_owned(),
            },
            wire: Wire::Value,
        }
    }

    fn reason(entry: DataEntry) -> Unsupported {
        match entry {
            DataEntry::Unsupported(reason) => reason,
            other => panic!("expected an unsupported entry, got {other:?}"),
        }
    }

    fn opus() -> Value {
        json!({"codec": "opus", "sampleRate": 48000, "numberOfChannels": 2,
               "container": {"kind": "legacy"}})
    }

    fn mpegts(stream_type: u8, framing: &str, descriptors: Value) -> Value {
        json!({"pid": 257, "descriptors": descriptors,
               "verbatim": {"streamType": stream_type, "framing": framing}})
    }

    #[test]
    fn json_and_binary_entries_are_read() {
        assert_eq!(
            entry(
                "json",
                json!({"mode": "snapshot", "schema": "s", "x-crs": 1})
            ),
            supported(DataKind::Json, Some("s"), r#"{"x-crs":1}"#)
        );
        assert_eq!(
            entry("binary", json!({"mode": "snapshot", "mime": "m"})),
            supported(DataKind::Binary, Some("m"), "{}")
        );

        let DataEntry::Supported { format, .. } =
            entry("json", json!({"mode": "stream", "compression": "deflate"}))
        else {
            panic!("expected a supported entry");
        };
        assert_eq!(format.mode, DataMode::Stream);
        assert_eq!(format.compression, Some(DataCompression::Deflate));
    }

    #[test]
    fn estimates_and_owned_fields_stay_out_of_extra() {
        for owned in ["bitrate", "jitter", "delay"] {
            assert_eq!(
                entry("json", json!({"mode": "snapshot", owned: 5})),
                supported(DataKind::Json, None, "{}")
            );
        }
        assert_eq!(
            entry("json", json!({"mode": "snapshot", "mime": "m"})),
            supported(DataKind::Json, None, "{}")
        );
        assert_eq!(
            entry("binary", json!({"mode": "snapshot", "schema": "s"})),
            supported(DataKind::Binary, None, "{}")
        );
    }

    #[test]
    fn unreadable_entries_name_their_reason() {
        assert_eq!(
            entry("json", json!({"mode": "windowed"})),
            unsupported(Unsupported::Mode("windowed".to_owned()))
        );
        assert_eq!(
            entry("binary", json!({"mode": "stream", "compression": "zstd"})),
            unsupported(Unsupported::Compression("zstd".to_owned()))
        );
        assert_eq!(
            entry("json", json!({"mode": "stream", "broadcast": "./other"})),
            unsupported(Unsupported::Broadcast("other".to_owned()))
        );

        for malformed in [json!({}), json!({"mode": 5}), json!("text"), json!(null)] {
            for section in ["json", "binary"] {
                let entry = entry(section, malformed.clone());
                assert!(matches!(reason(entry), Unsupported::Invalid(_)));
            }
        }
    }

    #[test]
    fn a_track_field_must_repeat_the_name() {
        assert_eq!(
            entry("json", json!({"mode": "snapshot", "track": "t"})),
            supported(DataKind::Json, None, "{}")
        );
        assert_eq!(
            entry("json", json!({"mode": "snapshot", "track": "other"})),
            unsupported(Unsupported::Track("other".to_owned()))
        );
        assert_eq!(
            entry("binary", json!({"mode": "snapshot", "track": 5})),
            unsupported(Unsupported::Track("5".to_owned()))
        );
    }

    #[test]
    fn an_entry_over_4_kib_is_invalid() {
        let sized = |content_type: usize, extra: usize| {
            let overhead = r#"{"x":""}"#.len();
            entry(
                "json",
                json!({"mode": "snapshot", "schema": "s".repeat(content_type),
                       "x": "x".repeat(extra - overhead)}),
            )
        };
        assert!(matches!(sized(2048, 2048), DataEntry::Supported { .. }));
        assert!(matches!(reason(sized(2048, 2049)), Unsupported::Invalid(_)));
    }

    #[test]
    fn publisher_text_in_a_reason_is_clipped() {
        let Unsupported::Mode(mode) = reason(entry("json", json!({"mode": "é".repeat(5000)})))
        else {
            panic!("expected an unknown mode");
        };
        assert_eq!(mode, "é".repeat(128));
    }

    #[test]
    fn klv_is_found_in_either_descriptor() {
        for (tag, stream_type, au_cells) in [(0x05, 0x06, false), (0x26, 0x15, true)] {
            let descriptors =
                json!([{"tag": 0x0a, "data": "ZW5n"}, {"tag": tag, "data": "S0xWQQ=="}]);
            let DataEntry::Supported { format, wire } =
                entry("mpegts", mpegts(stream_type, "pes", descriptors))
            else {
                panic!("expected a supported entry");
            };
            assert_eq!(wire, Wire::Pes { au_cells });
            assert_eq!(format.kind, DataKind::Binary);
            assert_eq!(format.mode, DataMode::Snapshot);
            assert_eq!(format.content_type.unwrap(), "application/smpte336m");
        }
    }

    #[test]
    fn other_undecoded_streams_are_named_by_their_type() {
        let klva = json!([{"tag": 0x05, "data": "S0xWQQ=="}]);
        let cuei = json!([{"tag": 0x05, "data": "Q1VFSQ=="}]);
        for (entry_json, stream_type) in [
            (mpegts(0x86, "section", cuei), 0x86),
            (mpegts(0x06, "pes", json!([])), 0x06),
            (mpegts(0x05, "section", klva.clone()), 0x05),
            (
                mpegts(0x06, "pes", json!([{"tag": 0x0a, "data": "S0xWQQ=="}])),
                0x06,
            ),
        ] {
            assert_eq!(
                entry("mpegts", entry_json),
                unsupported(Unsupported::StreamType(stream_type))
            );
        }

        assert!(matches!(
            reason(entry("mpegts", mpegts(0x06, "future", klva))),
            Unsupported::Invalid(_)
        ));
    }

    #[test]
    fn mpegts_entries_of_media_tracks_are_ignored() {
        let snapshot = read(json!({
            "audio": {"renditions": {"a": opus()}},
            "mpegts": {"tracks": {"a": {"pid": 256}, "b": {"pid": 257, "verbatim": null}},
                       "program": {"pmtPid": 5}, "si": {"17": {}}}
        }));
        assert_eq!(snapshot.data, BTreeMap::new());
        assert!(snapshot.media.audio.renditions.contains_key("a"));
    }

    #[test]
    fn tracks_of_other_sections_are_reported() {
        let snapshot = read(json!({
            "text": {"renditions": {"captions": {"broken": true}}},
            "scte35": {"tracks": {"cues": {}}},
            "archive": {"tracks": {"old": {}}},
            "clock": {"wall": 0, "timescale": 1000},
            "note": {"tracks": ["not", "an", "object"]},
            "version": 5
        }));
        let section = |name: &str| unsupported(Unsupported::Section(name.to_owned()));
        assert_eq!(
            snapshot.data,
            BTreeMap::from([
                ("captions".to_owned(), section("text")),
                ("cues".to_owned(), section("scte35")),
            ])
        );
    }

    #[test]
    fn a_name_in_two_places_is_a_conflict() {
        let snapshot = read(json!({
            "audio": {"renditions": {"a": opus()}},
            "json": {"tracks": {"a": {"mode": "stream"}, "b": {"mode": "stream"},
                                "c": {"mode": "stream"}, "d": {"mode": "stream"}}},
            "binary": {"tracks": {"b": {"mode": "stream"}}},
            "mpegts": {"tracks": {"c": mpegts(0x86, "section", json!([]))}}
        }));
        let conflict = || unsupported(Unsupported::NameConflict);
        assert_eq!(snapshot.data["a"], conflict());
        assert_eq!(snapshot.data["b"], conflict());
        assert_eq!(snapshot.data["c"], conflict());
        assert!(matches!(snapshot.data["d"], DataEntry::Supported { .. }));
        assert!(snapshot.media.audio.renditions.contains_key("a"));
    }

    #[test]
    fn the_first_64_entries_by_name_are_reported() {
        let tracks: Map<String, Value> = (0..65)
            .map(|n| (format!("t{n:02}"), json!({"mode": "stream"})))
            .collect();
        let snapshot = read(json!({"json": {"tracks": tracks}}));
        assert_eq!(snapshot.data.len(), 64);
        assert!(snapshot.data.contains_key("t63"));
        assert!(!snapshot.data.contains_key("t64"));
    }

    #[test]
    fn malformed_data_sections_leave_the_media() {
        for section in [json!(null), json!([1]), json!({"tracks": null}), json!("x")] {
            let snapshot = read(json!({
                "audio": {"renditions": {"a": opus()}},
                "json": section, "binary": section, "mpegts": section, "text": section
            }));
            assert_eq!(snapshot.data, BTreeMap::new());
            assert_eq!(snapshot.media.audio.renditions.len(), 1);
        }
    }

    #[test]
    fn an_unreadable_media_catalog_is_still_an_error() {
        let base = moq_net::PathOwned::default();
        for document in [
            json!([]),
            json!({"video": 5}),
            json!({"audio": {"renditions": {"a": {"codec": "opus"}}}}),
        ] {
            assert!(split(document, &base).is_err());
        }

        let mut escaping = opus();
        escaping["broadcast"] = json!("../../other");
        assert!(matches!(
            split(json!({"audio": {"renditions": {"a": escaping}}}), &base),
            Err(moq_mux::Error::EscapingBroadcast(_))
        ));
    }

    #[test]
    fn a_typed_catalog_reports_the_same_entries() {
        let mut media = MediaCatalog::default();
        let config = hang::catalog::JsonConfig::new(hang::catalog::Mode::Snapshot);
        media.json.tracks.insert("t".to_owned(), config);
        assert_eq!(
            split_typed(media).data["t"],
            supported(DataKind::Json, None, "{}")
        );
    }

    #[test]
    fn an_empty_reference_names_the_same_broadcast() {
        assert_eq!(
            entry("json", json!({"mode": "snapshot", "broadcast": ""})),
            supported(DataKind::Json, None, "{}")
        );
    }

    #[test]
    fn a_reference_to_the_parent_is_another_broadcast() {
        assert_eq!(
            entry("json", json!({"mode": "snapshot", "broadcast": "."})),
            unsupported(Unsupported::Broadcast(".".to_owned()))
        );
    }
}
