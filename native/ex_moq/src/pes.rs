//! Unwraps a PES payload that `moq import ts` carries undecoded from an MPEG-TS source.
//!
//! No KLV is parsed here. This removes the two wrappers around the KLV sets: the timestamp of
//! hang's legacy container, and the headers of the metadata AU cells. The sets pass as bytes.

use bytes::{Bytes, BytesMut};
use hang::moq_net;

/// The PMT stream type of KLV whose PES payload is a sequence of metadata AU cells.
pub(crate) const AU_CELL_STREAM_TYPE: u8 = 0x15;

/// Service id, sequence number, flags and a 16-bit length, as in ISO/IEC 13818-1, 2.12.4.
const CELL_HEADER: usize = 5;

/// The `cell_fragment_indication` of a cell that holds a complete access unit.
const COMPLETE_CELL: u8 = 0b11;

/// The KLV sets of one PES.
#[derive(Debug, PartialEq)]
pub(crate) struct Unit {
    pub(crate) value: Bytes,
    /// `None` when the frame has the time zero. `moq import ts` writes zero for a PES without
    /// a PTS only while its track has no time yet. Later it writes the end of the track so far.
    pub(crate) timestamp: Option<moq_net::Timestamp>,
    /// Why a part of the PES is missing from `value`.
    pub(crate) defect: Option<&'static str>,
}

/// Decodes one frame of a verbatim PES track, which has the layout of hang's legacy container.
///
/// Consecutive KLV sets need no separator, because each one carries its own length.
pub(crate) fn decode(frame: Bytes, au_cells: bool, max_payload: usize) -> Result<Unit, String> {
    let frame = hang::container::Frame::decode(frame).map_err(|e| e.to_string())?;
    if frame.payload.len() > max_payload {
        return Err(format!("value exceeds {max_payload} bytes"));
    }

    let (value, defect) = match au_cells {
        true => join_cells(frame.payload),
        false => (frame.payload, None),
    };
    if value.is_empty() {
        return Err(defect.unwrap_or("PES without a KLV set").to_owned());
    }

    Ok(Unit {
        value,
        timestamp: Some(frame.timestamp).filter(|timestamp| !timestamp.is_zero()),
        defect,
    })
}

/// Joins the contents of the complete cells, and names the last defect found on the way.
fn join_cells(mut rest: Bytes) -> (Bytes, Option<&'static str>) {
    let mut sets = BytesMut::new();
    let mut defect = None;

    while !rest.is_empty() {
        if rest.len() < CELL_HEADER {
            return (sets.freeze(), Some("truncated AU cell header"));
        }

        let header = rest.split_to(CELL_HEADER);
        let size = usize::from(u16::from_be_bytes([header[3], header[4]]));
        if rest.len() < size {
            return (sets.freeze(), Some("AU cell longer than its PES"));
        }

        let content = rest.split_to(size);
        match header[2] >> 6 {
            COMPLETE_CELL => sets.extend_from_slice(&content),
            _fragment => defect = Some("fragmented AU cell"),
        }
    }

    (sets.freeze(), defect)
}

#[cfg(test)]
mod tests {
    use super::*;

    const LIMIT: usize = 1024;

    fn frame(micros: u64, payload: &[u8]) -> Bytes {
        let mut encoded = BytesMut::new();
        hang::container::Frame {
            timestamp: moq_net::Timestamp::from_micros(micros).unwrap(),
            payload: Bytes::copy_from_slice(payload),
        }
        .encode(&mut encoded)
        .unwrap();
        encoded.freeze()
    }

    fn cell(fragment: u8, content: &[u8]) -> Vec<u8> {
        let size = u16::try_from(content.len()).unwrap().to_be_bytes();
        let mut cell = vec![0xfc, 0, fragment << 6 | 0x1f, size[0], size[1]];
        cell.extend_from_slice(content);
        cell
    }

    fn cells(payload: &[u8]) -> Result<Unit, String> {
        decode(frame(7, payload), true, LIMIT)
    }

    #[test]
    fn a_pes_without_cells_passes_unchanged() {
        let unit = decode(frame(7, b"set"), false, LIMIT).unwrap();
        assert_eq!(&unit.value[..], b"set");
        assert_eq!(unit.timestamp.unwrap().as_micros(), 7);
        assert_eq!(unit.defect, None);
    }

    #[test]
    fn time_zero_means_no_time() {
        assert_eq!(
            decode(frame(0, b"set"), false, LIMIT).unwrap().timestamp,
            None
        );
    }

    #[test]
    fn one_cell_loses_its_header() {
        assert_eq!(&cells(&cell(3, b"one")).unwrap().value[..], b"one");
    }

    #[test]
    fn several_cells_are_joined() {
        let unit = cells(&[cell(3, b"one"), cell(3, b""), cell(3, b"two")].concat()).unwrap();
        assert_eq!(&unit.value[..], b"onetwo");
        assert_eq!(unit.defect, None);
    }

    #[test]
    fn a_fragment_is_left_out_and_named() {
        for fragment in 0..3 {
            let unit = cells(&[cell(fragment, b"part"), cell(3, b"two")].concat()).unwrap();
            assert_eq!(&unit.value[..], b"two");
            assert_eq!(unit.defect, Some("fragmented AU cell"));
        }
    }

    #[test]
    fn a_length_past_the_end_ends_the_pes() {
        let mut payload = [cell(3, b"one"), cell(3, b"two")].concat();
        payload.truncate(payload.len() - 1);
        let unit = cells(&payload).unwrap();
        assert_eq!(&unit.value[..], b"one");
        assert_eq!(unit.defect, Some("AU cell longer than its PES"));
    }

    #[test]
    fn a_partial_header_ends_the_pes() {
        for size in 1..CELL_HEADER {
            let payload = [cell(3, b"one"), vec![0xff; size]].concat();
            let unit = cells(&payload).unwrap();
            assert_eq!(&unit.value[..], b"one");
            assert_eq!(unit.defect, Some("truncated AU cell header"));
        }
    }

    #[test]
    fn a_pes_without_any_set_is_refused() {
        assert_eq!(cells(b""), Err("PES without a KLV set".to_owned()));
        assert_eq!(
            cells(&cell(3, b"")),
            Err("PES without a KLV set".to_owned())
        );
        assert_eq!(cells(&cell(2, b"x")), Err("fragmented AU cell".to_owned()));
        assert!(decode(frame(7, b""), false, LIMIT).is_err());
    }

    #[test]
    fn a_frame_without_a_timestamp_is_refused() {
        for bytes in [&b""[..], &[0xff], &[0x40]] {
            assert!(decode(Bytes::from_static(bytes), true, LIMIT).is_err());
        }
    }

    #[test]
    fn the_size_is_checked_before_the_cells_are_split() {
        let payload = cell(3, &[1; 16]).repeat(100);
        assert_eq!(cells(&payload), Err("value exceeds 1024 bytes".to_owned()));
        assert!(decode(frame(7, &[1; LIMIT]), false, LIMIT).is_ok());
        assert!(decode(frame(7, &[1; LIMIT + 1]), false, LIMIT).is_err());
    }
}
