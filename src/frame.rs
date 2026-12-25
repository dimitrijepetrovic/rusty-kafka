//! Encoding of responses without copying the records in them.

use std::collections::VecDeque;
use std::io::IoSlice;
use std::ops::Range;

use anyhow::Result;
use bytes::buf::UninitSlice;
use bytes::{Buf, BufMut, Bytes, BytesMut};
use kafka_protocol::messages::{FetchResponse, ResponseHeader, ResponseKind};
use kafka_protocol::protocol::Encodable;
use kafka_protocol::protocol::buf::ByteBufMut;

/// A response with its length prefix, as pieces to be sent one after the other.
#[derive(Debug)]
pub struct Frame(VecDeque<Bytes>);

impl Frame {
    pub fn new(correlation_id: i32, response: &ResponseKind, version: i16) -> Result<Self> {
        let mut buf = BytesMut::with_capacity(512);
        buf.put_u32(0);
        ResponseHeader::default()
            .with_correlation_id(correlation_id)
            .encode(&mut buf, response.header_version(version))?;
        let mut encoder = Encoder { buf, expected: VecDeque::new(), taken: Vec::new() };
        if let ResponseKind::Fetch(fetch) = response {
            encoder.expected = records(fetch);
            fetch.encode(&mut encoder, version)?;
        } else {
            response.encode(&mut encoder.buf, version)?;
        }
        encoder.finish()
    }
}

/// The records of all partitions, in the order in which they are encoded.
fn records(fetch: &FetchResponse) -> VecDeque<Bytes> {
    let partitions = fetch.responses.iter().flat_map(|t| &t.partitions);
    partitions.filter_map(|p| p.records.clone()).filter(|r| !r.is_empty()).collect()
}

impl Buf for Frame {
    fn remaining(&self) -> usize {
        self.0.iter().map(Bytes::len).sum()
    }

    fn chunk(&self) -> &[u8] {
        self.0.front().map_or(&[], |b| b)
    }

    fn chunks_vectored<'a>(&'a self, dst: &mut [IoSlice<'a>]) -> usize {
        let n = dst.len().min(self.0.len());
        for (slot, piece) in dst.iter_mut().zip(&self.0) {
            *slot = IoSlice::new(piece);
        }
        n
    }

    fn advance(&mut self, mut n: usize) {
        while let Some(first) = self.0.front_mut() {
            if n < first.len() {
                first.advance(n);
                return;
            }
            n -= first.len();
            // Dropping a piece as soon as it is sent frees its memory.
            self.0.pop_front();
        }
        assert_eq!(n, 0, "advanced past the end");
    }
}

/// Copies everything written to it except the `expected` records: those are
/// recognised by their address and kept by reference. If the encoder ever wrote
/// them differently, they would just be copied like the rest.
struct Encoder {
    buf: BytesMut,
    expected: VecDeque<Bytes>,
    /// Records left out of `buf`, with the position in `buf` where they belong.
    taken: Vec<(usize, Bytes)>,
}

impl Encoder {
    fn finish(mut self) -> Result<Frame> {
        let len = self.buf.len() + self.taken.iter().map(|(_, r)| r.len()).sum::<usize>() - 4;
        self.buf[..4].copy_from_slice(&u32::try_from(len)?.to_be_bytes());
        let mut pieces = VecDeque::with_capacity(2 * self.taken.len() + 1);
        let mut rest = self.buf.freeze();
        let mut done = 0;
        for (at, records) in self.taken {
            pieces.push_back(rest.split_to(at - done));
            pieces.push_back(records);
            done = at;
        }
        pieces.push_back(rest);
        pieces.retain(|p| !p.is_empty());
        Ok(Frame(pieces))
    }
}

// SAFETY: everything that concerns memory is left to BytesMut.
unsafe impl BufMut for Encoder {
    fn remaining_mut(&self) -> usize {
        self.buf.remaining_mut()
    }

    unsafe fn advance_mut(&mut self, n: usize) {
        // SAFETY: the caller upholds the same contract for `buf`, whose spare
        // memory is what `chunk_mut` hands out.
        unsafe { self.buf.advance_mut(n) }
    }

    fn chunk_mut(&mut self) -> &mut UninitSlice {
        self.buf.chunk_mut()
    }

    fn put_slice(&mut self, src: &[u8]) {
        match self.expected.pop_front_if(|r| std::ptr::eq::<[u8]>(&**r, src)) {
            Some(records) => self.taken.push((self.buf.len(), records)),
            None => self.buf.put_slice(src),
        }
    }
}

impl ByteBufMut for Encoder {
    fn offset(&self) -> usize {
        self.buf.offset()
    }

    fn seek(&mut self, offset: usize) {
        self.buf.seek(offset);
    }

    fn range(&mut self, r: Range<usize>) -> &mut [u8] {
        self.buf.range(r)
    }
}

#[cfg(test)]
mod tests {
    use kafka_protocol::messages::fetch_response::{FetchableTopicResponse, PartitionData};

    use super::*;

    #[test]
    fn records_are_shared_and_bytes_are_the_same_as_when_copied() {
        let data =
            [Bytes::from(vec![1; 5000]), Bytes::new(), Bytes::from(vec![2; 70_000]), Bytes::from(vec![3])];
        let partitions =
            data.iter().map(|d| PartitionData::default().with_records(Some(d.clone()))).collect::<Vec<_>>();
        let topics =
            partitions.chunks(2).map(|p| FetchableTopicResponse::default().with_partitions(p.to_vec()));
        let response = ResponseKind::Fetch(FetchResponse::default().with_responses(topics.collect()));
        for version in 4..=17 {
            let mut plain = BytesMut::new();
            let header = ResponseHeader::default().with_correlation_id(7);
            header.encode(&mut plain, response.header_version(version)).unwrap();
            response.encode(&mut plain, version).unwrap();

            let mut frame = Frame::new(7, &response, version).unwrap();
            for d in data.iter().filter(|d| !d.is_empty()) {
                assert!(frame.0.iter().any(|p| p.as_ptr() == d.as_ptr()), "v{version}: copied");
            }
            assert_eq!(frame.get_u32() as usize, plain.len());
            // Uneven steps, as when a socket takes only part of the data.
            let mut sent = Vec::new();
            while frame.has_remaining() {
                let n = frame.remaining().min(1777);
                sent.extend_from_slice(&frame.copy_to_bytes(n));
            }
            assert!(sent == plain, "v{version}");
        }
    }
}
