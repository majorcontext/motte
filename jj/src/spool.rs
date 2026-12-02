//! A file of unknown size held for a store: in memory up to 16 MiB, past that in a temporary file,
//! so that no step holds a large blob.

use std::fs::File;
use std::io::{self, Seek, SeekFrom, Write};
use std::path::Path;

use futures::{AsyncRead, AsyncReadExt as _};

use crate::ctl::{MAX_LARGE_OBJECT_BYTES, MAX_OBJECT_BYTES};

pub enum Held {
    Mem(Vec<u8>),
    /// A temporary file with the whole contents, rewound, and its size.
    File(File, u64),
}

/// Reads `reader` to its end. The bytes stay in memory up to 16 MiB, and go to a temporary file in
/// `dir` past that. Contents over 256 MiB fail, because the store refuses them.
pub async fn hold(reader: &mut (dyn AsyncRead + Send + Unpin), dir: &Path) -> io::Result<Held> {
    let mut head = Vec::new();
    reader
        .take(MAX_OBJECT_BYTES + 1)
        .read_to_end(&mut head)
        .await?;
    if head.len() as u64 <= MAX_OBJECT_BYTES {
        return Ok(Held::Mem(head));
    }
    let mut file = tempfile::tempfile_in(dir)?;
    file.write_all(&head)?;
    let mut size = head.len() as u64;
    drop(head);
    let mut buf = vec![0; 1 << 20];
    loop {
        let n = reader.read(&mut buf).await?;
        if n == 0 {
            break;
        }
        size += n as u64;
        if size > MAX_LARGE_OBJECT_BYTES {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("the contents pass the limit of {MAX_LARGE_OBJECT_BYTES} bytes (256 MiB)"),
            ));
        }
        file.write_all(&buf[..n])?;
    }
    file.seek(SeekFrom::Start(0))?;
    Ok(Held::File(file, size))
}
