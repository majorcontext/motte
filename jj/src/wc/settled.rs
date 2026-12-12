use std::fs;
use std::io::{self, Write as _};
use std::path::{Path, PathBuf};

use jj_lib::merged_tree::MergedTree;
use jj_lib::object_id::ObjectId as _;
use serde::{Deserialize, Serialize};

use crate::ctl::{DirtyReply, token_settled};

pub fn ignored_roots(state: &Path, mount: &Path) -> Vec<String> {
    Settled::load(state, mount).map_or_else(Vec::new, |s| s.roots)
}

const FILE: &str = "motte_wc_settled.json";
const VERSION: u32 = 1;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Settled {
    version: u32,
    mount: PathBuf,
    pub(crate) token: String,
    base_tree: String,
    tree_ids: Vec<String>,
    labels: Vec<String>,
    max_new_file_size: u64,
    pub(crate) skip: Vec<String>,
    #[serde(default)]
    pub(crate) roots: Vec<String>,
    #[serde(default)]
    pub(crate) fold: bool,
    #[serde(default)]
    pub(crate) pending: bool,
}

fn ids(tree: &MergedTree) -> (Vec<String>, Vec<String>) {
    (
        tree.tree_ids().iter().map(|i| i.hex()).collect(),
        tree.labels().as_slice().to_vec(),
    )
}

impl Settled {
    pub(crate) fn of(
        mount: &Path,
        reply: &DirtyReply,
        recordable: bool,
        tree: &MergedTree,
        max_new_file_size: u64,
        skip: Vec<String>,
        roots: Vec<String>,
    ) -> Self {
        let (tree_ids, labels) = ids(tree);
        Self {
            version: VERSION,
            mount: mount.to_owned(),
            token: if recordable && token_settled(&reply.token) {
                reply.token.clone()
            } else {
                String::new()
            },
            base_tree: reply.base_tree.clone(),
            tree_ids,
            labels,
            max_new_file_size,
            skip,
            roots,
            fold: reply.upper_entries.is_some(),
            pending: false,
        }
    }

    pub(crate) fn load(state: &Path, mount: &Path) -> Option<Self> {
        fs::read(state.join(FILE))
            .ok()
            .and_then(|b| serde_json::from_slice::<Self>(&b).ok())
            .filter(|s| s.version == VERSION && s.mount == mount)
    }

    pub(crate) fn holds(
        &self,
        token: &str,
        base_tree: &str,
        tree: &MergedTree,
        max_new_file_size: u64,
    ) -> bool {
        token_settled(token)
            && token == self.token
            && base_tree == self.base_tree
            && self.same_inputs(tree, max_new_file_size)
    }

    pub(crate) fn same_inputs(&self, tree: &MergedTree, max_new_file_size: u64) -> bool {
        let (tree_ids, labels) = ids(tree);
        tree_ids == self.tree_ids
            && labels == self.labels
            && max_new_file_size == self.max_new_file_size
    }

    pub(crate) fn save(&self, state: &Path) -> io::Result<()> {
        let mut tmp = tempfile::NamedTempFile::new_in(state)?;
        tmp.write_all(&serde_json::to_vec(self).map_err(io::Error::other)?)?;
        tmp.persist(state.join(FILE)).map_err(|e| e.error)?;
        Ok(())
    }
}

pub(crate) fn discard(state: &Path) {
    let _ = fs::remove_file(state.join(FILE));
}
