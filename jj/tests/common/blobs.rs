//! The blob ops of the fake daemon: `readblob` and the per-connection uploads, as the daemon has them.

use std::collections::HashMap;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as B64;
use gix::objs::Kind;
use motte_jj::ctl::{MAX_BLOB_CHUNK, MAX_LARGE_OBJECT_BYTES, hash_object};
use serde_json::{Value, json};

use super::{Answer, State, decode, invalid, is_sha, not_found};

/// The uploads that one connection has open, as (size, bytes so far) by handle.
#[derive(Default)]
pub struct Uploads {
    opened: u32,
    open: HashMap<String, (u64, Vec<u8>)>,
}

pub fn blob_op(st: &mut State, rq: &Value, up: &mut Uploads) -> Answer {
    match rq["op"].as_str().unwrap_or("") {
        "readblob" => read(st, rq),
        "blobopen" => open(rq, up),
        "blobappend" => append(rq, up),
        _ => close(st, rq, up),
    }
}

fn read(st: &State, rq: &Value) -> Answer {
    let sha = rq["sha"].as_str().filter(|s| is_sha(s));
    let (offset, length) = (rq["offset"].as_u64(), rq["length"].as_u64());
    let (Some(sha), Some(offset), Some(length)) = (sha, offset, length) else {
        return Err(invalid("bad readblob"));
    };
    if length == 0 || length > MAX_BLOB_CHUNK {
        return Err(invalid("bad length"));
    }
    let (kind, data) = st.objects.get(sha).ok_or_else(not_found)?;
    if kind != "blob" {
        return Err(("vcs_object_invalid", "not a blob".to_owned()));
    }
    let from = usize::try_from(offset)
        .unwrap_or(usize::MAX)
        .min(data.len());
    let to = from.saturating_add(length as usize).min(data.len());
    Ok(json!({"size": data.len(), "data": B64.encode(&data[from..to])}))
}

fn open(rq: &Value, up: &mut Uploads) -> Answer {
    let size = rq["size"].as_u64().filter(|s| *s <= MAX_LARGE_OBJECT_BYTES);
    let size = size.ok_or_else(|| invalid("bad size"))?;
    if up.open.len() >= 8 {
        return Err(invalid("too many uploads"));
    }
    up.opened += 1;
    let handle = format!("b{}", up.opened);
    up.open.insert(handle.clone(), (size, vec![]));
    Ok(json!({"handle": handle}))
}

fn append(rq: &Value, up: &mut Uploads) -> Answer {
    let handle = rq["handle"].as_str().unwrap_or("");
    let Some((size, held)) = up.open.get_mut(handle) else {
        return Err(invalid("no such upload"));
    };
    let data = decode(&rq["data"], "data is not base64");
    match data {
        Ok(d)
            if d.len() as u64 <= MAX_BLOB_CHUNK && held.len() as u64 + d.len() as u64 <= *size =>
        {
            held.extend(d);
            Ok(json!({}))
        }
        _ => {
            up.open.remove(handle);
            Err(invalid("bad append"))
        }
    }
}

fn close(st: &mut State, rq: &Value, up: &mut Uploads) -> Answer {
    let handle = rq["handle"].as_str().unwrap_or("");
    let (size, data) = up
        .open
        .remove(handle)
        .ok_or_else(|| invalid("no such upload"))?;
    if data.len() as u64 != size {
        return Err(invalid("the upload is short"));
    }
    let sha = hash_object(Kind::Blob, &data).to_string();
    st.objects.insert(sha.clone(), ("blob".to_owned(), data));
    Ok(json!({"sha": sha}))
}
