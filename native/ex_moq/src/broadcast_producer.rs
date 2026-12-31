use hang::moq_net;

use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::time::Duration;

use moq_mux::catalog::CatalogFormat;

use crate::data_track::{self, Advert, DataTrack, DataTrackFormat, WriteDataError};
use crate::track_format::{Container, TrackFormat, WireContainer, audio_config, video_config};

/// The longest name of a data track, in bytes. It is the MOQT limit for a full track name.
const MAX_DATA_NAME: usize = 4096;

enum Media {
    Video(moq_mux::container::Producer<WireContainer, hang::catalog::VideoConfig>),
    Audio(moq_mux::container::Producer<WireContainer, hang::catalog::AudioConfig>),
}

struct LiveTrack {
    container: Container,
    media: Media,
}

impl LiveTrack {
    fn set(&mut self, format: TrackFormat) -> Result<(), UpdateTrackError> {
        let container = self.container.into();
        match (&mut self.media, format) {
            (Media::Video(p), TrackFormat::Video(f)) => p.set(video_config(f, container)),
            (Media::Audio(p), TrackFormat::Audio(f)) => p.set(audio_config(f, container)),
            (_, _) => return Err(UpdateTrackError::KindMismatch),
        }
        .map_err(UpdateTrackError::Catalog)
    }

    fn write(&mut self, frame: moq_mux::container::Frame) -> Result<(), moq_mux::Error> {
        match &mut self.media {
            Media::Video(p) => p.write(frame),
            Media::Audio(p) => p.write(frame),
        }
    }

    fn finish(&mut self) -> Result<(), moq_mux::Error> {
        match &mut self.media {
            Media::Video(p) => p.finish(),
            Media::Audio(p) => p.finish(),
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum CreateError {
    #[error("create_broadcast({path}) failed: {source}")]
    Broadcast {
        path: String,
        source: moq_net::Error,
    },
    #[error("catalog::Producer::new failed: {0}")]
    Catalog(moq_net::Error),
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum AddTrackError {
    #[error("track already exists")]
    AlreadyExists,
    #[error("the MSF catalog cannot list data tracks")]
    DataUnsupported,
    #[error("track name exceeds {MAX_DATA_NAME} bytes")]
    NameTooLong,
    #[error("create_track failed: {0}")]
    CreateTrack(moq_net::Error),
    #[error("media_producer failed: {0}")]
    MediaProducer(moq_mux::Error),
    #[error("catalog update failed: {0}")]
    Catalog(moq_mux::Error),
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum UpdateTrackError {
    #[error("unknown track")]
    UnknownTrack,
    #[error("cannot change a track's media kind in place")]
    KindMismatch,
    #[error("catalog update failed: {0}")]
    Catalog(moq_mux::Error),
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum WriteFrameError {
    #[error("unknown track")]
    UnknownTrack,
    #[error("missing keyframe")]
    MissingKeyframe,
    #[error("writing frame failed: {0}")]
    Write(moq_mux::Error),
}

pub(crate) struct Producer {
    broadcast: moq_net::broadcast::Producer,
    catalog: moq_mux::catalog::Producer,
    tracks: HashMap<String, LiveTrack>,
    data: HashMap<String, DataTrack>,
    /// Whether consumers read the catalog that lists data tracks. The name of the broadcast
    /// tells them which catalog to read, and the MSF catalog has no section for data.
    lists_data: bool,
}

impl Producer {
    pub(crate) fn new(session: &crate::session::Handle, path: String) -> Result<Self, CreateError> {
        let format = CatalogFormat::detect(&path).unwrap_or_default();
        let mut broadcast = session
            .publish
            .publish(&path, moq_net::origin::Route::default())
            .map_err(|source| CreateError::Broadcast { path, source })?;

        let catalog =
            moq_mux::catalog::Producer::new(&mut broadcast, moq_mux::catalog::Config::default())
                .map_err(CreateError::Catalog)?;

        Ok(Self {
            broadcast,
            catalog,
            tracks: HashMap::new(),
            data: HashMap::new(),
            lists_data: format != CatalogFormat::Msf,
        })
    }

    pub(crate) fn add_track(
        &mut self,
        track: String,
        format: TrackFormat,
        container: Container,
        priority: u8,
        latency: Duration,
    ) -> Result<(), AddTrackError> {
        if is_reserved(&track) || self.data.contains_key(&track) {
            return Err(AddTrackError::AlreadyExists);
        }

        let entry = match self.tracks.entry(track) {
            Entry::Occupied(_) => return Err(AddTrackError::AlreadyExists),
            Entry::Vacant(entry) => entry,
        };

        let track = self
            .broadcast
            .create_track(entry.key().as_str(), self.catalog.track_info(priority))
            .map_err(AddTrackError::CreateTrack)?;

        let media = match format {
            TrackFormat::Video(format) => {
                let config = video_config(format, container.into());
                let wire =
                    WireContainer::try_from(&config).map_err(AddTrackError::MediaProducer)?;
                self.catalog
                    .video(track, wire, config)
                    .map(|p| Media::Video(p.with_buffer(latency)))
            }
            TrackFormat::Audio(format) => {
                let config = audio_config(format, container.into());
                let wire =
                    WireContainer::try_from(&config).map_err(AddTrackError::MediaProducer)?;
                self.catalog
                    .audio(track, wire, config)
                    .map(|p| Media::Audio(p.with_buffer(latency)))
            }
        }
        .map_err(AddTrackError::MediaProducer)?;

        entry.insert(LiveTrack { container, media });
        Ok(())
    }

    pub(crate) fn add_data_track(
        &mut self,
        name: String,
        format: &DataTrackFormat,
        advert: Advert,
        priority: u8,
    ) -> Result<(), AddTrackError> {
        if !self.lists_data {
            return Err(AddTrackError::DataUnsupported);
        }
        if name.len() > MAX_DATA_NAME {
            return Err(AddTrackError::NameTooLong);
        }
        if is_reserved(&name) || self.tracks.contains_key(&name) || self.data.contains_key(&name) {
            return Err(AddTrackError::AlreadyExists);
        }

        let info = self.catalog.track_info(priority);
        let track = DataTrack::create(&mut self.broadcast, &name, info, format)
            .map_err(AddTrackError::CreateTrack)?;

        if let Err(e) = self
            .catalog
            .mutate(|catalog| advert.publish(catalog, &name))
        {
            track.finish();
            // `mutate` keeps the change when it cannot publish it, and then no later one can either.
            let _ = self
                .catalog
                .mutate(|catalog| data_track::retire(catalog, &name));
            return Err(AddTrackError::Catalog(e));
        }

        self.data.insert(name, track);
        Ok(())
    }

    /// A handle to a data track, to write to it without the lock of this producer.
    pub(crate) fn data_track(&self, track: &str) -> Result<DataTrack, WriteDataError> {
        match self.data.get(track) {
            Some(data) => Ok(data.clone()),
            None if self.tracks.contains_key(track) => Err(WriteDataError::KindMismatch),
            None => Err(WriteDataError::UnknownTrack),
        }
    }

    pub(crate) fn update_track(
        &mut self,
        track: &str,
        format: TrackFormat,
    ) -> Result<(), UpdateTrackError> {
        self.tracks
            .get_mut(track)
            .ok_or(UpdateTrackError::UnknownTrack)?
            .set(format)
    }

    pub(crate) fn write_frame(
        &mut self,
        track: &str,
        frame: moq_mux::container::Frame,
    ) -> Result<(), WriteFrameError> {
        self.tracks
            .get_mut(track)
            .ok_or(WriteFrameError::UnknownTrack)?
            .write(frame)
            .map_err(|e| match e {
                moq_mux::Error::MissingKeyframe(moq_mux::container::MissingKeyframe) => {
                    WriteFrameError::MissingKeyframe
                }
                e => WriteFrameError::Write(e),
            })
    }

    /// Removes a track of either kind. The caller finishes a returned data track,
    /// because that waits for a value that is being written.
    #[must_use]
    pub(crate) fn remove_track(&mut self, track: &str) -> Option<DataTrack> {
        if let Some(mut live) = self.tracks.remove(track) {
            let _ = live.finish();
        }

        let data = self.data.remove(track)?;
        let _ = self
            .catalog
            .mutate(|catalog| data_track::retire(catalog, track));
        Some(data)
    }

    /// The live data tracks, for the caller to finish before `finish`.
    pub(crate) fn data_tracks(&self) -> Vec<DataTrack> {
        self.data.values().cloned().collect()
    }

    pub(crate) fn finish(&mut self) {
        for live in self.tracks.values_mut() {
            let _ = live.finish();
        }
        let _ = self.catalog.finish();
    }

    pub(crate) fn close(&mut self) {
        self.tracks.clear();
        self.data.clear();
        self.broadcast.clone().close();
    }
}

/// Whether `moq_mux` creates a track with this name itself, together with the first media track.
fn is_reserved(track: &str) -> bool {
    track == hang::timeline::DEFAULT_NAME
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::data_track::{DataKind, DataMode};

    fn producer() -> Producer {
        let mut broadcast = moq_net::broadcast::Info::new().produce();
        let config = moq_mux::catalog::Config::default();
        let catalog = moq_mux::catalog::Producer::new(&mut broadcast, config).unwrap();
        Producer {
            broadcast,
            catalog,
            tracks: HashMap::new(),
            data: HashMap::new(),
            lists_data: true,
        }
    }

    fn add(producer: &mut Producer, name: &str, extra: String) -> Result<(), AddTrackError> {
        let format = DataTrackFormat {
            kind: DataKind::Json,
            mode: DataMode::Snapshot,
            compression: None,
            content_type: None,
            extra,
        };
        let advert = Advert::try_from(&format).unwrap();
        producer.add_data_track(name.to_owned(), &format, advert, 0)
    }

    #[test]
    fn a_data_track_that_the_catalog_cannot_hold_leaves_no_entry() {
        let mut producer = producer();
        let mut filler = hang::catalog::JsonConfig::new(hang::catalog::Mode::Snapshot);
        filler.schema = Some("x".repeat(moq_net::group::MAX_CACHE_BYTES as usize - 2048));
        producer
            .catalog
            .mutate(|catalog| Advert::Json(filler).publish(catalog, "filler"))
            .unwrap();

        let large = format!(r#"{{"x":"{}"}}"#, "x".repeat(4000));
        let refused = add(&mut producer, "large", large);
        assert!(matches!(refused, Err(AddTrackError::Catalog(_))));
        let listed = producer.catalog.snapshot().json.tracks;
        assert!(!listed.contains_key("large"));
        assert!(producer.data.is_empty());

        add(&mut producer, "small", "{}".to_owned()).unwrap();
    }
}
