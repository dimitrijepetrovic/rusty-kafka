//! The fixed-size header of a record batch (format v2).
//!
//! The broker stores batches exactly as producers send them, compressed or not.
//! It only rewrites the base offset and leader epoch, which the checksum
//! deliberately does not cover. Compaction is the exception: it takes batches
//! apart and rebuilds them without the records that are no longer needed.

use anyhow::{Context, ensure};
use bytes::{BufMut, Bytes, BytesMut};
use kafka_protocol::ResponseError;
use kafka_protocol::compression::{Compressor, Decompressor, Gzip, Lz4, Snappy, Zstd};

pub const HEADER_LEN: usize = 61;
/// Base offset (8) and batch length (4): not counted by the length field itself.
const PREFIX_LEN: usize = 12;
const CRC_START: usize = 21;
const MAGIC: u8 = 2;

const ATTR_COMPRESSION: i16 = 0b111;
const ATTR_TIMESTAMP_TYPE: i16 = 1 << 3;
const ATTR_TRANSACTIONAL: i16 = 1 << 4;
const ATTR_CONTROL: i16 = 1 << 5;
/// The base timestamp is really the time after which tombstones may be removed.
const ATTR_DELETE_HORIZON: i16 = 1 << 6;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BatchHeader {
    pub base_offset: i64,
    /// Size of the whole batch, header included.
    pub size: usize,
    /// Which leader appended it.
    pub leader_epoch: i32,
    pub magic: u8,
    pub crc: u32,
    pub attributes: i16,
    pub last_offset_delta: i32,
    pub base_timestamp: i64,
    pub max_timestamp: i64,
    pub producer_id: i64,
    pub producer_epoch: i16,
    pub base_sequence: i32,
    pub count: i32,
}

impl BatchHeader {
    /// Reads the header. `None` if there are too few bytes or it cannot be a batch.
    pub fn parse(b: &[u8]) -> Option<Self> {
        let b: &[u8; HEADER_LEN] = b.get(..HEADER_LEN)?.try_into().ok()?;
        let i16_at = |i: usize| i16::from_be_bytes([b[i], b[i + 1]]);
        let i32_at = |i: usize| i32::from_be_bytes(b[i..i + 4].try_into().expect("4 bytes"));
        let i64_at = |i: usize| i64::from_be_bytes(b[i..i + 8].try_into().expect("8 bytes"));
        let size = usize::try_from(i32_at(8)).ok()? + PREFIX_LEN;
        let header = Self {
            base_offset: i64_at(0),
            size,
            leader_epoch: i32_at(12),
            magic: b[16],
            crc: i32_at(17) as u32,
            attributes: i16_at(21),
            last_offset_delta: i32_at(23),
            base_timestamp: i64_at(27),
            max_timestamp: i64_at(35),
            producer_id: i64_at(43),
            producer_epoch: i16_at(51),
            base_sequence: i32_at(53),
            count: i32_at(57),
        };
        (size >= HEADER_LEN && header.magic == MAGIC && header.last_offset_delta >= 0).then_some(header)
    }

    pub fn last_offset(&self) -> i64 {
        self.base_offset + i64::from(self.last_offset_delta)
    }

    /// Sequence number of the last record. Sequences wrap from `i32::MAX` to 0.
    pub fn last_sequence(&self) -> i32 {
        ((i64::from(self.base_sequence) + i64::from(self.last_offset_delta)) % (1 << 31)) as i32
    }

    /// Part of a transaction: data as well as the marker that ends it.
    pub fn is_transactional(&self) -> bool {
        self.attributes & ATTR_TRANSACTIONAL != 0
    }

    /// Written by the broker for the broker's and the clients' own use.
    pub fn is_control(&self) -> bool {
        self.attributes & ATTR_CONTROL != 0
    }

    /// Whether this marker commits its transaction. `None` if it is not a marker.
    pub fn commits(&self, batch: &Bytes) -> Option<bool> {
        if !self.is_control() {
            return None;
        }
        let payload = self.payload(batch).ok()?;
        match self.records(&payload).ok()?.first()?.key? {
            // Version (0), then type.
            [_, _, 0, 0] => Some(false),
            [_, _, 0, 1] => Some(true),
            _ => None,
        }
    }

    /// `batch` must be exactly this header's batch.
    pub fn crc_matches(&self, batch: &[u8]) -> bool {
        crc32c::crc32c(&batch[CRC_START..]) == self.crc
    }

    /// When the tombstones in this batch may go. `None` until compaction has seen it.
    pub fn delete_horizon(&self) -> Option<i64> {
        (self.attributes & ATTR_DELETE_HORIZON != 0).then_some(self.base_timestamp)
    }

    /// The records of this header's batch, decompressed but still encoded.
    pub fn payload(&self, batch: &Bytes) -> anyhow::Result<Bytes> {
        let mut data = batch.slice(HEADER_LEN..);
        let copy = |b: &mut Bytes| Ok(std::mem::take(b));
        match self.attributes & ATTR_COMPRESSION {
            0 => Ok(data),
            1 => Gzip::decompress(&mut data, copy),
            2 => Snappy::decompress(&mut data, copy),
            3 => Lz4::decompress(&mut data, copy),
            4 => Zstd::decompress(&mut data, copy),
            other => anyhow::bail!("unknown compression {other}"),
        }
    }

    /// Splits up what `payload` returned.
    pub fn records<'a>(&self, payload: &'a [u8]) -> anyhow::Result<Vec<Record<'a>>> {
        let mut rest = payload;
        // The count is the producer's claim, so it must not size an allocation.
        let mut records = Vec::with_capacity((self.count.max(0) as usize).min(payload.len() / 7));
        for _ in 0..self.count {
            records.push(Record::parse(self, &mut rest).context("malformed record")?);
        }
        ensure!(rest.is_empty(), "{} bytes after the last record", rest.len());
        Ok(records)
    }

    /// The same batch with only some of its records. Offsets, sequence numbers
    /// and the producer stay as they were, so it still covers the same range.
    pub fn rebuild(
        &self,
        batch: &[u8],
        kept: &[&Record],
        delete_horizon: Option<i64>,
    ) -> anyhow::Result<Bytes> {
        let base_timestamp = delete_horizon.unwrap_or(self.base_timestamp);
        let mut payload = BytesMut::new();
        for r in kept {
            r.encode(base_timestamp, &mut payload);
        }
        let mut attributes = self.attributes;
        if delete_horizon.is_some() {
            attributes |= ATTR_DELETE_HORIZON;
        }
        if kept.is_empty() {
            attributes &= !ATTR_COMPRESSION;
        }
        let mut out = BytesMut::from(&batch[..HEADER_LEN]);
        let copy = |b: &mut BytesMut| {
            b.extend_from_slice(&payload);
            Ok(())
        };
        match attributes & ATTR_COMPRESSION {
            0 => out.extend_from_slice(&payload),
            1 => Gzip::compress(&mut out, copy)?,
            2 => Snappy::compress(&mut out, copy)?,
            3 => Lz4::compress(&mut out, copy)?,
            4 => Zstd::compress(&mut out, copy)?,
            other => anyhow::bail!("unknown compression {other}"),
        }
        let max_timestamp = kept.iter().map(|r| r.timestamp).max().unwrap_or(self.max_timestamp);
        let length = i32::try_from(out.len() - PREFIX_LEN).context("batch too large")?;
        out[8..12].copy_from_slice(&length.to_be_bytes());
        out[21..23].copy_from_slice(&attributes.to_be_bytes());
        out[27..35].copy_from_slice(&base_timestamp.to_be_bytes());
        out[35..43].copy_from_slice(&max_timestamp.to_be_bytes());
        out[57..61].copy_from_slice(&(kept.len() as i32).to_be_bytes());
        let crc = crc32c::crc32c(&out[CRC_START..]);
        out[17..21].copy_from_slice(&crc.to_be_bytes());
        Ok(out.freeze())
    }
}

/// The batch that ends a producer's transaction in one partition.
pub fn marker(producer_id: i64, producer_epoch: i16, commit: bool, now_ms: i64) -> (BatchHeader, Bytes) {
    let mut b = BytesMut::zeroed(HEADER_LEN);
    // One record without headers: key is version and type, value is version and
    // coordinator epoch. That epoch counts moves between brokers; there are none.
    b.extend_from_slice(&[0x20, 0, 0, 0, 8, 0, 0, 0, u8::from(commit), 12, 0, 0, 0, 0, 0, 0, 0]);
    let length = (b.len() - PREFIX_LEN) as i32;
    b[8..12].copy_from_slice(&length.to_be_bytes());
    b[16] = MAGIC;
    b[21..23].copy_from_slice(&(ATTR_TRANSACTIONAL | ATTR_CONTROL).to_be_bytes());
    b[27..35].copy_from_slice(&now_ms.to_be_bytes());
    b[35..43].copy_from_slice(&now_ms.to_be_bytes());
    b[43..51].copy_from_slice(&producer_id.to_be_bytes());
    b[51..53].copy_from_slice(&producer_epoch.to_be_bytes());
    b[53..57].copy_from_slice(&(-1i32).to_be_bytes());
    b[57..61].copy_from_slice(&1i32.to_be_bytes());
    let crc = crc32c::crc32c(&b[CRC_START..]);
    b[17..21].copy_from_slice(&crc.to_be_bytes());
    let b = b.freeze();
    (BatchHeader::parse(&b).expect("just built"), b)
}

/// A batch with one record for each key and value. Without a value, the key is
/// marked as deleted.
pub fn keyed(records: &[(Vec<u8>, Option<Vec<u8>>)], now_ms: i64) -> anyhow::Result<(BatchHeader, Bytes)> {
    let mut b = BytesMut::zeroed(HEADER_LEN);
    let mut record = BytesMut::new();
    for (i, (key, value)) in records.iter().enumerate() {
        record.clear();
        // Neither attributes nor a different time than the batch.
        record.extend_from_slice(&[0, 0]);
        write_varint(&mut record, i as i64);
        write_varint(&mut record, key.len() as i64);
        record.extend_from_slice(key);
        write_varint(&mut record, value.as_ref().map_or(-1, |v| v.len() as i64));
        record.extend_from_slice(value.as_deref().unwrap_or_default());
        // No headers.
        record.put_u8(0);
        write_varint(&mut b, record.len() as i64);
        b.extend_from_slice(&record);
    }
    let length = i32::try_from(b.len() - PREFIX_LEN).context("batch too large")?;
    let count = i32::try_from(records.len())?;
    ensure!(count > 0, "a batch needs records");
    b[8..12].copy_from_slice(&length.to_be_bytes());
    b[16] = MAGIC;
    b[23..27].copy_from_slice(&(count - 1).to_be_bytes());
    b[27..35].copy_from_slice(&now_ms.to_be_bytes());
    b[35..43].copy_from_slice(&now_ms.to_be_bytes());
    // Neither producer id, producer epoch nor sequence number.
    b[43..57].fill(0xff);
    b[57..61].copy_from_slice(&count.to_be_bytes());
    let crc = crc32c::crc32c(&b[CRC_START..]);
    b[17..21].copy_from_slice(&crc.to_be_bytes());
    let b = b.freeze();
    Ok((BatchHeader::parse(&b).context("just built")?, b))
}

/// A record as it is stored. Headers are not decoded.
#[derive(Debug)]
pub struct Record<'a> {
    pub offset: i64,
    pub timestamp: i64,
    pub key: Option<&'a [u8]>,
    /// A record without a value marks its key as deleted.
    pub value: Option<&'a [u8]>,
    attributes: u8,
    /// Everything after the timestamp, which does not depend on the batch's.
    tail: &'a [u8],
}

impl<'a> Record<'a> {
    fn parse(batch: &BatchHeader, data: &mut &'a [u8]) -> Option<Self> {
        let size = usize::try_from(read_varint(data)?).ok()?;
        let mut b = data.split_off(..size)?;
        let attributes = *b.split_off_first()?;
        let timestamp = batch.base_timestamp.checked_add(read_varint(&mut b)?)?;
        let tail = b;
        let delta = read_varint(&mut b).filter(|d| (0..=i64::from(batch.last_offset_delta)).contains(d))?;
        let key = read_nullable(&mut b)?;
        let value = read_nullable(&mut b)?;
        Some(Self { offset: batch.base_offset + delta, timestamp, key, value, attributes, tail })
    }

    fn encode(&self, base_timestamp: i64, out: &mut BytesMut) {
        let mut delta = BytesMut::new();
        write_varint(&mut delta, self.timestamp.wrapping_sub(base_timestamp));
        write_varint(out, (1 + delta.len() + self.tail.len()) as i64);
        out.put_u8(self.attributes);
        out.extend_from_slice(&delta);
        out.extend_from_slice(self.tail);
    }
}

fn read_nullable<'a>(data: &mut &'a [u8]) -> Option<Option<&'a [u8]>> {
    match read_varint(data)? {
        -1 => Some(None),
        len => data.split_off(..usize::try_from(len).ok()?).map(Some),
    }
}

/// Zigzag-encoded, 7 bits per byte, lowest first.
fn read_varint(data: &mut &[u8]) -> Option<i64> {
    let mut raw = 0u64;
    for shift in (0..64).step_by(7) {
        let byte = *data.split_off_first()?;
        raw |= u64::from(byte & 0x7f) << shift;
        if byte & 0x80 == 0 {
            return Some((raw >> 1) as i64 ^ -((raw & 1) as i64));
        }
    }
    None
}

fn write_varint(out: &mut BytesMut, value: i64) {
    let mut raw = ((value << 1) ^ (value >> 63)) as u64;
    while raw >= 0x80 {
        out.put_u8(raw as u8 | 0x80);
        raw >>= 7;
    }
    out.put_u8(raw as u8);
}

/// Compacted topics only take records with a key. This looks inside the batch,
/// so it is also the place to refuse one that compaction could not take apart.
pub fn validate_keys(header: &BatchHeader, batch: &Bytes) -> Result<(), ResponseError> {
    let payload = header.payload(batch).map_err(|_| ResponseError::CorruptMessage)?;
    let records = header.records(&payload).map_err(|_| ResponseError::InvalidRecord)?;
    let base = header.base_offset;
    let sound = records.iter().zip(base..).all(|(r, offset)| r.key.is_some() && r.offset == offset);
    if sound { Ok(()) } else { Err(ResponseError::InvalidRecord) }
}

/// Checks a produce request's records: exactly one intact, plain batch.
pub fn validate(records: &[u8], max_size: usize, now_ms: i64) -> Result<BatchHeader, ResponseError> {
    /// Kafka's default `message.timestamp.after.max.ms`.
    const MAX_FUTURE_MS: i64 = 3_600_000;

    if records.get(16).is_some_and(|magic| *magic < MAGIC) {
        return Err(ResponseError::UnsupportedForMessageFormat);
    }
    let header = BatchHeader::parse(records).ok_or(ResponseError::CorruptMessage)?;
    if header.size != records.len() {
        // More than one batch is well-formed but not allowed; fewer bytes is damage.
        return Err(if header.size < records.len() {
            ResponseError::InvalidRecord
        } else {
            ResponseError::CorruptMessage
        });
    }
    if header.size > max_size {
        return Err(ResponseError::MessageTooLarge);
    }
    if !header.crc_matches(records) {
        return Err(ResponseError::CorruptMessage);
    }
    if header.count < 1 || header.count - 1 != header.last_offset_delta {
        return Err(ResponseError::InvalidRecord);
    }
    if header.attributes & (ATTR_CONTROL | ATTR_TIMESTAMP_TYPE) != 0 {
        return Err(ResponseError::InvalidRecord);
    }
    if header.is_transactional() && header.producer_id < 0 {
        return Err(ResponseError::InvalidRecord);
    }
    if header.producer_id >= 0 && (header.producer_epoch < 0 || header.base_sequence < 0) {
        return Err(ResponseError::InvalidRecord);
    }
    if header.max_timestamp > now_ms + MAX_FUTURE_MS {
        return Err(ResponseError::InvalidTimestamp);
    }
    Ok(header)
}

#[cfg(test)]
mod tests {
    use super::*;
    use kafka_protocol::records::RecordBatchDecoder;

    #[test]
    fn varints_round_trip() {
        for value in [0, -1, 1, 63, -64, 64, 300, i64::from(i32::MAX), i64::MAX, i64::MIN] {
            let mut buf = BytesMut::new();
            write_varint(&mut buf, value);
            let mut rest = &buf[..];
            assert_eq!((read_varint(&mut rest), rest.len()), (Some(value), 0));
            assert_eq!(read_varint(&mut &buf[..buf.len() - 1]), None);
        }
        assert_eq!(read_varint(&mut &[0xff; 11][..]), None);
    }

    /// A batch with the given records, each already encoded.
    fn batch(records: &[&[u8]]) -> Bytes {
        let mut b = BytesMut::zeroed(HEADER_LEN);
        records.iter().for_each(|r| b.extend_from_slice(r));
        let len = (b.len() - PREFIX_LEN) as i32;
        b[8..12].copy_from_slice(&len.to_be_bytes());
        b[16] = MAGIC;
        b[23..27].copy_from_slice(&(records.len() as i32 - 1).to_be_bytes());
        b[27..35].copy_from_slice(&1000i64.to_be_bytes());
        b[35..43].copy_from_slice(&1002i64.to_be_bytes());
        b[43..57].fill(0xff);
        b[57..61].copy_from_slice(&(records.len() as i32).to_be_bytes());
        let crc = crc32c::crc32c(&b[CRC_START..]);
        b[17..21].copy_from_slice(&crc.to_be_bytes());
        b.freeze()
    }

    /// The bytes are from the log of Kafka 4.4.0, except for the base offset.
    #[test]
    fn markers_are_the_same_as_kafkas() {
        let abort = "000000000000000000000042000000000291092843003000000000000001a2aaedbc51000001a2\
                     aaedbc5100000000000000000001ffffffff000000012000000008000000000c00000000000000";
        let commit = "000000000000000000000042000000000206dffe41003000000000000001a2aaedc18e000001a2\
                      aaedc18e00000000000000000003ffffffff000000012000000008000000010c00000000000000";
        for (hex, epoch, commits, time) in
            [(abort, 1, false, 0x1a2_aaed_bc51), (commit, 3, true, 0x1a2_aaed_c18e)]
        {
            let (header, b) = marker(0, epoch, commits, time);
            assert_eq!(b.iter().map(|b| format!("{b:02x}")).collect::<String>(), hex);
            assert_eq!(header.commits(&b), Some(commits));
            assert_eq!(validate(&b, 1000, time), Err(ResponseError::InvalidRecord), "from a client");
        }
    }

    #[test]
    fn rebuilding_leaves_records_as_they_were() {
        // Two headers with the same key "h", which a map would merge.
        let first: &[u8] = b"\x1e\x00\x00\x00\x02k\x02v\x04\x02h\x021\x02h";
        let first = &[first, b"\x01"].concat()[..];
        let second: &[u8] = b"\x0e\x00\x04\x02\x02k\x01\x00";
        let b = batch(&[first, second]);
        let header = validate(&b, 1000, 1000).unwrap();
        let payload = header.payload(&b).unwrap();
        let records = header.records(&payload).unwrap();
        assert_eq!(
            (records[0].key, records[0].value.is_some(), records[0].timestamp),
            (Some(&b"k"[..]), true, 1000)
        );
        assert_eq!((records[1].offset, records[1].value.is_some(), records[1].timestamp), (1, false, 1002));
        assert_eq!(validate_keys(&header, &b), Ok(()));
        assert_eq!(header.rebuild(&b, &[&records[0], &records[1]], None).unwrap(), b);

        // The horizon takes the place of the base timestamp; the records' own stay.
        let new = header.rebuild(&b, &[&records[1]], Some(777_000)).unwrap();
        let header = BatchHeader::parse(&new).unwrap();
        assert!(header.crc_matches(&new));
        assert_eq!((header.delete_horizon(), header.count, header.last_offset()), (Some(777_000), 1, 1));
        let payload = header.payload(&new).unwrap();
        let kept = header.records(&payload).unwrap();
        assert_eq!((kept[0].offset, kept[0].timestamp, header.max_timestamp), (1, 1002, 1002));
    }

    #[test]
    fn malformed_or_keyless_records_are_refused() {
        let check = |records: &[&[u8]]| {
            let b = batch(records);
            validate_keys(&BatchHeader::parse(&b).unwrap(), &b)
        };
        let good: &[u8] = b"\x0e\x00\x00\x00\x02k\x01\x00";
        assert_eq!(check(&[good]), Ok(()));
        for bad in [
            &b"\x0c\x00\x00\x00\x01\x01\x00"[..], // no key
            b"\x0e\x00\x00\x02\x02k\x01\x00",     // offset beyond the batch
            b"\x10\x00\x00\x00\x02k\x01\x00",     // longer than the data
            b"\x0e\x00\x00\x00\x7ek\x01\x00",     // key longer than the record
            b"\x0e\x00\x00\x00\x02k\x01\x00\x00", // bytes left over
            b"\x01",                              // negative size
        ] {
            assert_eq!(check(&[bad]), Err(ResponseError::InvalidRecord), "{bad:?}");
        }
        assert_eq!(check(&[good, good]), Err(ResponseError::InvalidRecord), "the same offset twice");
    }

    #[test]
    fn keyed_records_can_be_read_back() {
        let long = vec![7; 300];
        let records =
            [(b"k1".to_vec(), Some(long.clone())), (b"k2".to_vec(), None), (long, Some(Vec::new()))];
        let (header, batch) = keyed(&records, 1234).unwrap();
        assert_eq!(validate(&batch, usize::MAX, 1234).unwrap().size, header.size);
        let decoded = RecordBatchDecoder::decode(&mut batch.clone()).unwrap().records;
        let read: Vec<_> = decoded.iter().map(|r| (r.key.clone().unwrap(), r.value.clone())).collect();
        let expected = records.clone().map(|(k, v)| (Bytes::from(k), v.map(Bytes::from)));
        assert_eq!(read, expected);
        assert!(
            decoded.iter().zip(0..).all(|(r, i)| (r.offset, r.timestamp, r.producer_id) == (i, 1234, -1))
        );
        let payload = header.payload(&batch).unwrap();
        let own = header.records(&payload).unwrap();
        let own: Vec<_> =
            own.iter().map(|r| (r.key.unwrap().to_vec(), r.value.map(<[u8]>::to_vec))).collect();
        assert_eq!(own, records);
        assert!(keyed(&[], 0).is_err());
    }
}
