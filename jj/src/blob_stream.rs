//! A blob over 16 MiB read through `readblob`, one chunk at a time, so that no read holds the blob.

use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use futures::AsyncRead;

use crate::ctl::{HASH_KIND, MAX_BLOB_CHUNK, ObjectStore, StoreError};

/// An `AsyncRead` over a blob. It reads a chunk of the daemon when its buffer is empty, hashes what
/// it passes on, and fails the read at the end when the bytes are not those of the blob.
pub struct BlobReader {
    store: Arc<dyn ObjectStore>,
    id: gix::ObjectId,
    offset: u64,
    size: Option<u64>,
    chunk: Vec<u8>,
    taken: usize,
    hasher: Option<gix::hash::Hasher>,
}

impl BlobReader {
    pub fn new(store: Arc<dyn ObjectStore>, id: gix::ObjectId) -> Self {
        Self {
            store,
            id,
            offset: 0,
            size: None,
            chunk: Vec::new(),
            taken: 0,
            hasher: None,
        }
    }

    /// Fills the buffer with the next chunk. It returns false at the end of the blob.
    fn refill(&mut self) -> io::Result<bool> {
        if self.size.is_some_and(|size| self.offset >= size) {
            return Ok(false);
        }
        let (size, data) = self
            .store
            .read_blob(&self.id, self.offset, MAX_BLOB_CHUNK)
            .map_err(to_io)?;
        let hasher = self.hasher.get_or_insert_with(|| {
            let mut h = gix::hash::hasher(HASH_KIND);
            h.update(format!("blob {size}\0").as_bytes());
            h
        });
        hasher.update(&data);
        self.size = Some(size);
        self.offset += data.len() as u64;
        if data.is_empty() && self.offset < size {
            return Err(invalid(
                "the daemon sent no bytes before the end of the blob",
            ));
        }
        self.chunk = data;
        self.taken = 0;
        Ok(true)
    }

    fn verify(&mut self) -> io::Result<()> {
        let got = self.hasher.take().map(|h| h.try_finalize());
        match got {
            Some(Ok(id)) if id != self.id => {
                Err(invalid("the daemon sent wrong bytes for the blob"))
            }
            Some(Err(e)) => Err(invalid(&e.to_string())),
            _ => Ok(()),
        }
    }
}

fn to_io(e: StoreError) -> io::Error {
    io::Error::other(e)
}

fn invalid(msg: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, msg.to_owned())
}

impl AsyncRead for BlobReader {
    fn poll_read(
        mut self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
        buf: &mut [u8],
    ) -> Poll<io::Result<usize>> {
        let this = &mut *self;
        while this.taken == this.chunk.len() {
            match this.refill() {
                Ok(true) => {}
                Ok(false) => return Poll::Ready(this.verify().map(|()| 0)),
                Err(e) => return Poll::Ready(Err(e)),
            }
        }
        let n = buf.len().min(this.chunk.len() - this.taken);
        buf[..n].copy_from_slice(&this.chunk[this.taken..this.taken + n]);
        this.taken += n;
        Poll::Ready(Ok(n))
    }
}
