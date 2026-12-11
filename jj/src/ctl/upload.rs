//! A blob over 16 MiB stored through `blobopen`, `blobappend` and `blobclose` on one connection.

use std::fs::File;
use std::io::{Read, Seek, SeekFrom};

use base64::Engine as _;

use super::{
    B64, Conn, CtlClient, HASH_KIND, MAX_BLOB_CHUNK, MAX_LARGE_OBJECT_BYTES, Request, StoreError,
    StoreResult, wire,
};

impl CtlClient {
    /// Uploads the file `src` of `size` bytes as a blob and returns its name, which the daemon
    /// answers and this side checks against its own hash. The handles of the daemon belong to one
    /// connection, so one connection carries the whole upload. After a lost connection the upload
    /// starts again from `blobopen` on a new one; it never repeats a `blobappend` on another.
    pub(super) fn upload_blob(&self, size: u64, src: &mut File) -> StoreResult<gix::ObjectId> {
        self.check_live()?;
        if size > MAX_LARGE_OBJECT_BYTES {
            return Err(StoreError::Local(format!(
                "a blob of {size} bytes passes the limit of {MAX_LARGE_OBJECT_BYTES} bytes (256 MiB)"
            )));
        }
        let mut lost = None;
        for attempt in 0..2 {
            self.check_live()?;
            let pooled = if attempt == 0 {
                self.idle.lock().unwrap().pop()
            } else {
                None
            };
            let mut conn = match pooled {
                Some(c) => c,
                None => match self.connect() {
                    Ok(c) => c,
                    Err(StoreError::Io { path, source }) => {
                        lost = Some((path, source));
                        continue;
                    }
                    Err(e) => {
                        self.failed(&e);
                        return Err(e);
                    }
                },
            };
            match self.upload_on(&mut conn, size, src) {
                Ok(id) => {
                    self.idle.lock().unwrap().push(conn);
                    return Ok(id);
                }
                Err(StoreError::Io { path, source }) => lost = Some((path, source)),
                Err(e) => {
                    self.failed(&e);
                    return Err(e);
                }
            }
        }
        let (path, source) = lost.expect("one try ran");
        let e = StoreError::Io { path, source };
        self.failed(&e);
        Err(e)
    }

    fn send(&self, conn: &mut Conn, req: &Request) -> StoreResult<serde_json::Value> {
        self.check_live()?;
        let v = self.call_once(conn, &self.encode(req))?;
        Self::answered(&v).map_or(Ok(v), Err)
    }

    fn upload_on(&self, conn: &mut Conn, size: u64, src: &mut File) -> StoreResult<gix::ObjectId> {
        src.seek(SeekFrom::Start(0)).map_err(|e| self.io_err(e))?;
        let reply = self.send(conn, &Request::BlobOpen { size })?;
        let handle = serde_json::from_value::<wire::Handle>(reply)
            .map_err(|e| StoreError::Protocol(e.to_string()))?
            .handle;
        let mut hasher = gix::hash::hasher(HASH_KIND);
        hasher.update(format!("blob {size}\0").as_bytes());
        let mut buf = vec![0; MAX_BLOB_CHUNK.min(size) as usize];
        let mut left = size;
        while left > 0 {
            let chunk = &mut buf[..left.min(MAX_BLOB_CHUNK) as usize];
            src.read_exact(chunk).map_err(|e| self.io_err(e))?;
            hasher.update(chunk);
            let data = B64.encode(&*chunk);
            self.send(
                conn,
                &Request::BlobAppend {
                    handle: handle.clone(),
                    data,
                },
            )?;
            left -= chunk.len() as u64;
        }
        let mut extra = [0u8; 1];
        if src.read(&mut extra).map_err(|e| self.io_err(e))? > 0 {
            return Err(StoreError::Local(
                "the file grew while it was uploaded".to_owned(),
            ));
        }
        let reply = self.send(conn, &Request::BlobClose { handle })?;
        let sha = serde_json::from_value::<wire::Sha>(reply)
            .map_err(|e| StoreError::Protocol(e.to_string()))?
            .sha;
        let id = hasher
            .try_finalize()
            .map_err(|e| StoreError::Protocol(e.to_string()))?;
        if id.to_hex() != sha {
            return Err(StoreError::Protocol(format!(
                "daemon sha {sha} != local {id}"
            )));
        }
        Ok(id)
    }
}
