//! Files of the log, past the page cache if wanted.
//!
//! With direct I/O, a write is with the drive when it returns, so the kernel has
//! nothing to write back later in bursts. The drive takes whole blocks only. The last
//! block of a file is therefore padded with zeros, and written again with what comes
//! next. `trim` cuts the padding off; after a crash, opening the log does.

use std::fs::{File, OpenOptions};
use std::io::{self, BufReader, IoSlice, Read, Seek, SeekFrom, Write};
use std::os::fd::AsRawFd;
use std::os::unix::fs::{FileExt, OpenOptionsExt};
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};

use bytes::Bytes;

use crate::pool::Pool;

/// No drive in use asks for more, and with less, some would have to read first.
pub const BLOCK: usize = 4096;
/// Space is reserved ahead, or files that grow together would end up in small pieces.
const RESERVE: std::ops::RangeInclusive<u64> = 64 << 10..=16 << 20;

/// Enough for the largest fetch response, or for several ordinary ones.
pub static BUFFERS: Pool = Pool::new(64 * 1024 * 1024);
static DIRECT: AtomicBool = AtomicBool::new(false);

/// Whether files opened from now on bypass the page cache.
pub fn use_direct_io(direct: bool) {
    DIRECT.store(direct, Ordering::Relaxed);
}

pub struct LogFile {
    file: File,
    direct: bool,
}

/// What it takes to go on writing at the end of a file. Start with the default for
/// every file, and again whenever its length has been changed.
#[derive(Default)]
pub struct End {
    /// The position and the data since the start of its block. `None` if not known.
    last: Option<(u64, Vec<u8>)>,
    /// Space is reserved up to here.
    reserved: u64,
}

impl LogFile {
    pub fn create(path: &Path) -> io::Result<Self> {
        Self::with(path, OpenOptions::new().create_new(true))
    }

    pub fn open(path: &Path) -> io::Result<Self> {
        Self::with(path, &mut OpenOptions::new())
    }

    fn with(path: &Path, options: &mut OpenOptions) -> io::Result<Self> {
        let direct = DIRECT.load(Ordering::Relaxed);
        // So that all unit tests can be run in both ways.
        #[cfg(test)]
        let direct = direct || std::env::var_os("DIRECT_IO").is_some();
        // In append mode, Linux would ignore the position of a write.
        let options =
            if direct { options.write(true).custom_flags(libc::O_DIRECT) } else { options.append(true) };
        let file = options.read(true).open(path).map_err(|e| match e.raw_os_error() {
            Some(libc::EINVAL) if direct => {
                io::Error::other("the file system has no direct I/O, which --direct-io true needs")
            }
            _ => e,
        })?;
        Ok(Self { file, direct })
    }

    pub fn is_direct(&self) -> bool {
        self.direct
    }

    pub fn file(&self) -> &File {
        &self.file
    }

    pub fn read_at(&self, pos: u64, len: usize) -> io::Result<Bytes> {
        if !self.direct {
            return BUFFERS.filled(len, |buf| self.file.read_exact_at(buf, pos));
        }
        let skip = (pos % BLOCK as u64) as usize;
        let whole = (skip + len).next_multiple_of(BLOCK);
        let data = BUFFERS.aligned(whole, |buf| {
            let mut done = 0;
            while done < skip + len {
                match self.file.read_at(&mut buf[done..], pos - skip as u64 + done as u64) {
                    Ok(0) => return Err(io::ErrorKind::UnexpectedEof.into()),
                    Ok(n) => done += n,
                    Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
                    Err(e) => return Err(e),
                }
                // Only at the end of the file.
                if done < skip + len && !done.is_multiple_of(BLOCK) {
                    return Err(io::ErrorKind::UnexpectedEof.into());
                }
            }
            Ok(())
        })?;
        Ok(data.slice(skip..skip + len))
    }

    /// Reads from the start on.
    pub fn reader(&self) -> BufReader<Reader<'_>> {
        BufReader::with_capacity(1 << 20, Reader { file: self, pos: 0 })
    }

    /// Writes both parts at `pos`, where the data so far ends. After an error, there may
    /// be anything beyond `pos`.
    pub fn append(&self, end: &mut End, pos: u64, a: &[u8], b: &[u8]) -> io::Result<()> {
        if !self.direct {
            return append_all(&self.file, a, b);
        }
        let start = pos - pos % BLOCK as u64;
        let mut last = match end.last.take() {
            Some((at, data)) if at == pos => data,
            _ if start == pos => Vec::new(),
            _ => self.read_at(start, (pos - start) as usize)?.to_vec(),
        };
        let used = last.len() + a.len() + b.len();
        let whole = used.next_multiple_of(BLOCK);
        self.reserve(end, start, start + whole as u64);
        BUFFERS.aligned(whole, |buf| {
            let (head, rest) = buf.split_at_mut(last.len());
            head.copy_from_slice(&last);
            let (first, rest) = rest.split_at_mut(a.len());
            first.copy_from_slice(a);
            let (second, padding) = rest.split_at_mut(b.len());
            second.copy_from_slice(b);
            padding.fill(0);
            self.file.write_all_at(buf, start)?;
            last.clear();
            last.extend_from_slice(&buf[used - used % BLOCK..used]);
            Ok::<_, io::Error>(())
        })?;
        end.last = Some((pos + (a.len() + b.len()) as u64, last));
        Ok(())
    }

    /// Does without if there is no way to, or no space. Writing will tell.
    fn reserve(&self, end: &mut End, from: u64, to: u64) {
        if to <= end.reserved {
            return;
        }
        let from = end.reserved.max(from);
        let ahead = to.next_multiple_of(BLOCK as u64).clamp(*RESERVE.start(), *RESERVE.end());
        end.reserved = to + ahead;
        // SAFETY: takes no pointers, and the descriptor is open as long as `self`.
        unsafe {
            libc::fallocate(
                self.file.as_raw_fd(),
                libc::FALLOC_FL_KEEP_SIZE,
                from as libc::off_t,
                (end.reserved - from) as libc::off_t,
            );
        }
    }

    /// Removes padding and reserved space beyond `size`, where the data ends.
    pub fn trim(&self, end: &mut End, size: u64) -> io::Result<()> {
        *end = End::default();
        if self.direct { self.file.set_len(size) } else { Ok(()) }
    }
}

/// Writes both parts to a file opened in append mode, without copying them together.
fn append_all(mut file: &File, a: &[u8], b: &[u8]) -> io::Result<()> {
    let mut done = 0;
    while done < a.len() {
        match file.write_vectored(&[IoSlice::new(&a[done..]), IoSlice::new(b)]) {
            Ok(0) => return Err(io::ErrorKind::WriteZero.into()),
            Ok(n) => done += n,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
            Err(e) => return Err(e),
        }
    }
    file.write_all(&b[done - a.len()..])
}

pub struct Reader<'a> {
    file: &'a LogFile,
    pos: u64,
}

impl Read for Reader<'_> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let left = self.file.file.metadata()?.len().saturating_sub(self.pos);
        let len = left.min(buf.len() as u64) as usize;
        if len > 0 {
            buf[..len].copy_from_slice(&self.file.read_at(self.pos, len)?);
        }
        self.pos += len as u64;
        Ok(len)
    }
}

impl Seek for Reader<'_> {
    fn seek(&mut self, to: SeekFrom) -> io::Result<u64> {
        let pos = match to {
            SeekFrom::Start(pos) => Some(pos),
            SeekFrom::Current(by) => self.pos.checked_add_signed(by),
            SeekFrom::End(by) => self.file.file.metadata()?.len().checked_add_signed(by),
        };
        self.pos = pos.ok_or(io::ErrorKind::InvalidInput)?;
        Ok(self.pos)
    }
}

/// Fills a new file.
pub struct Writer<'a> {
    file: &'a LogFile,
    end: End,
    pos: u64,
}

impl<'a> Writer<'a> {
    pub fn new(file: &'a LogFile) -> Self {
        Self { file, end: End::default(), pos: 0 }
    }
}

impl Write for Writer<'_> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.file.append(&mut self.end, self.pos, buf, &[])?;
        self.pos += buf.len() as u64;
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Pieces of every size around a block, compared with what was written.
    #[test]
    fn what_is_appended_can_be_read() {
        let tmp = tempfile::tempdir().unwrap();
        for direct in [true, false] {
            let path = tmp.path().join(direct.to_string());
            let mut options = OpenOptions::new();
            options.read(true).create_new(true);
            if direct {
                options.write(true).custom_flags(libc::O_DIRECT);
            } else {
                options.append(true);
            }
            let file = LogFile { file: options.open(&path).unwrap(), direct };
            let mut end = End::default();
            let mut all: Vec<u8> = Vec::new();
            for (i, len) in [1, 4095, 4096, 4097, 100, 0, 3996, 8192, 70_000, 5, 200_000].iter().enumerate() {
                let piece: Vec<u8> = (0..*len).map(|n| (n * 7 + i) as u8 | 1).collect();
                let (a, b) = piece.split_at(piece.len().min(16));
                if i % 3 == 2 {
                    // As after opening the file again.
                    end = End::default();
                }
                file.append(&mut end, all.len() as u64, a, b).unwrap();
                all.extend(&piece);
                for (from, to) in [(0, all.len()), (all.len() - len, all.len()), (all.len() / 2, all.len())] {
                    assert_eq!(file.read_at(from as u64, to - from).unwrap(), all[from..to]);
                }
            }
            if direct {
                let raw = std::fs::read(&path).unwrap();
                assert_eq!(raw.len(), all.len().next_multiple_of(BLOCK));
                assert!(raw[all.len()..].iter().all(|&b| b == 0));
            }
            file.trim(&mut end, all.len() as u64).unwrap();
            assert_eq!(std::fs::read(&path).unwrap(), all);
            assert_eq!(file.read_at(all.len() as u64 - 9, 9).unwrap(), all[all.len() - 9..]);
            let beyond = file.read_at(all.len() as u64 - 9, 10).unwrap_err();
            assert_eq!(beyond.kind(), io::ErrorKind::UnexpectedEof);

            let mut reader = file.reader();
            let mut buf = [0; 10];
            reader.read_exact(&mut buf).unwrap();
            assert_eq!(buf, all[..10]);
            reader.seek_relative(5000).unwrap();
            let mut rest = Vec::new();
            reader.read_to_end(&mut rest).unwrap();
            assert_eq!(rest, all[5010..]);
        }
    }
}
