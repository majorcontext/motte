//! The entry names that a file system can take for `.git` or `.jj`. The rule and its test names are those of
//! `internal/gitpack/controlname.go`.

use std::path::Path;

/// Whether a file system can take `name` for `.git` or `.jj`: in any case, with the dots, spaces and stream suffix
/// that NTFS drops, with the code points that HFS+ ignores, or as the short name `git~1`.
pub fn is_control_name(name: &str) -> bool {
    if hfs_name(name, ".git") || hfs_name(name, ".jj") {
        return true;
    }
    name.split('\\')
        .scan(0, |at, part| {
            let start = *at;
            *at += part.len() + 1;
            Some(&name[start..])
        })
        .any(|n| [".git", "git~1", ".jj"].iter().any(|w| ntfs_name(n, w)))
}

fn ntfs_name(name: &str, want: &str) -> bool {
    let Some(head) = name.as_bytes().get(..want.len()) else {
        return false;
    };
    head.eq_ignore_ascii_case(want.as_bytes())
        && name[want.len()..]
            .trim_start_matches(['.', ' '])
            .chars()
            .next()
            .is_none_or(|c| matches!(c, '\\' | '/' | ':'))
}

/// Git ends a name at the first code point that it reads as no UTF-8, U+FFFE and U+FFFF too.
fn hfs_name(name: &str, want: &str) -> bool {
    name.chars()
        .take_while(|c| !matches!(c, '\u{fffe}' | '\u{ffff}' | '/'))
        .filter(|c| {
            !matches!(c, '\u{200c}'..='\u{200f}' | '\u{202a}'..='\u{202e}' | '\u{206a}'..='\u{206f}' | '\u{feff}')
        })
        .map(|c| c.to_ascii_lowercase())
        .eq(want.chars())
}

/// The shortest prefix of the slash-separated `path` whose last name is a control name.
pub fn control_root(path: &str) -> Option<&str> {
    let mut start = 0;
    for name in path.split('/') {
        let end = start + name.len();
        if is_control_name(name) {
            return Some(&path[..end]);
        }
        start = end + 1;
    }
    None
}

/// Whether a snapshot of `mount` leaves the tree as it is at a changed path. A nested `.git` or `.jj` belongs to another
/// repository, so its files are no files of this one. An entry that a commit has already stays as it is while the mount has
/// the control name, as a directory or as the file that names a git directory elsewhere.
pub fn left_out(mount: &Path, path: &str, deleted: bool) -> bool {
    control_root(path).is_some_and(|root| !deleted || is_in_mount(mount, root))
}

/// Whether the mount itself has `path`, and not a directory that a symlink in the mount leads to.
fn is_in_mount(mount: &Path, path: &str) -> bool {
    let through_link = path
        .match_indices('/')
        .any(|(i, _)| mount.join(&path[..i]).is_symlink());
    !through_link && mount.join(path).symlink_metadata().is_ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_control_name_is_every_form_of_the_directories_of_the_tools() {
        for n in [
            ".git",
            ".GIT",
            ".Git",
            ".git ",
            ".git.",
            ".git. .",
            ".git::$INDEX_ALLOCATION",
            ".git\\x",
            "git~1",
            "GIT~1",
            "git~1.",
            "a\\.git",
            "a\\b\\GIT~1 ",
            ".g\u{200c}it",
            "\u{feff}.git",
            "\u{206a}.GI\u{202e}T\u{200f}",
            ".git\u{fffe}",
            ".git\u{ffff}x",
            ".jj",
            ".JJ",
            ".jj.",
            ".j\u{200d}j",
        ] {
            assert!(is_control_name(n), "{n:?} passed as the name of a file");
        }
        for n in [
            "",
            ".",
            "..",
            "git",
            "jj",
            ".gitignore",
            ".gitmodules",
            ".gitattributes",
            ".github",
            ".gi",
            ".git~1",
            "git~2",
            "git~10",
            "jj~1",
            ".jjconfig",
            ".jj-unsynced",
            "a.git",
            "x.jj",
            "a\\b",
            ".g\u{ed}t",
            "\u{200c}",
            "\u{fffd}.git",
            ".git\u{fffd}",
            "\u{2013}.git",
        ] {
            assert!(!is_control_name(n), "{n:?} is refused");
        }
        assert_eq!(control_root("a/b/.git/objects/.git"), Some("a/b/.git"));
        assert_eq!(control_root("a/.github/x"), None);
    }
}
