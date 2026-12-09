use std::collections::BTreeSet;
use std::path::Path;
use std::sync::Arc;

use futures::AsyncReadExt as _;
use jj_lib::backend::TreeValue;
use jj_lib::gitignore::GitIgnoreFile;
use jj_lib::matchers::{Matcher, Visit};
use jj_lib::merged_tree::MergedTree;
use jj_lib::repo_path::RepoPathBuf;
use jj_lib::store::Store;
use jj_lib::working_copy::SnapshotError;

use super::{IgnoreCtx, snap_err};

const LAYER_FILE: &str = ".motte/layers.json";
const LAYER_FILE_LIMIT: u64 = 64 * 1024;
const MAX_SKIP: usize = 256;

fn clean(path: &str) -> bool {
    !path.is_empty()
        && !path.starts_with('/')
        && path
            .split('/')
            .all(|c| !c.is_empty() && c != "." && c != "..")
}

async fn declared_roots(store: &Arc<Store>, tree: &MergedTree) -> Vec<String> {
    let Ok(file) = RepoPathBuf::from_internal_string(LAYER_FILE) else {
        return vec![];
    };
    let Ok(value) = tree.path_value(&file).await else {
        return vec![];
    };
    let Some(Some(TreeValue::File { id, .. })) = value.as_resolved() else {
        return vec![];
    };
    let Ok(reader) = store.read_file(&file, id).await else {
        return vec![];
    };
    let mut text = vec![];
    if reader
        .take(LAYER_FILE_LIMIT + 1)
        .read_to_end(&mut text)
        .await
        .is_err()
        || text.len() as u64 > LAYER_FILE_LIMIT
    {
        return vec![];
    }
    let Ok(doc) = serde_json::from_slice::<serde_json::Value>(&text) else {
        return vec![];
    };
    let mut roots = BTreeSet::new();
    for root in doc["layers"]
        .as_array()
        .into_iter()
        .flatten()
        .flat_map(|l| l["roots"].as_array().into_iter().flatten())
        .filter_map(|r| r.as_str())
        .filter(|r| clean(r))
    {
        roots.insert(root.to_owned());
    }
    roots.into_iter().take(MAX_SKIP).collect()
}

/// The directories that the daemon need not scan: each root of the layer file, and each `found`
/// root that an earlier snapshot saw, that the ignore rules cover now, that no force-tracking rule
/// reaches and that `tree` lacks. The daemon drops a root that the base tree has. A root that fails
/// any test stays in the scan, so the skip never hides a path that jj would track.
pub async fn skip_roots(
    store: &Arc<Store>,
    tree: &MergedTree,
    mount: &Path,
    base_ignores: Arc<GitIgnoreFile>,
    force: &dyn Matcher,
    found: &[String],
) -> Result<Vec<String>, SnapshotError> {
    let mut ignore = IgnoreCtx::new(mount, base_ignores);
    let mut skip = vec![];
    let mut roots = declared_roots(store, tree).await;
    roots.extend(found.iter().filter(|r| clean(r)).cloned());
    let roots: BTreeSet<String> = roots.into_iter().collect();
    for root in roots.into_iter().take(MAX_SKIP) {
        let rp = RepoPathBuf::from_internal_string(root.clone())
            .map_err(|e| snap_err(format!("invalid layer root {root:?}"), e))?;
        if force.visit(&rp) != Visit::Nothing
            || !tree.path_value(&rp).await?.is_absent()
            || !ignore.dir_ignored(&rp)?
        {
            continue;
        }
        skip.push(root);
    }
    Ok(skip)
}
