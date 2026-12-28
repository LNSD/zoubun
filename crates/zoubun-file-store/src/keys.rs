//! Where objects live in the backend: the only code that builds or reads a physical key.
//!
//! ```text
//! <group>/meta/<seq, 20 decimal digits, zero-padded>.<ext>
//! <group>/data/<file>.<ext>
//! ```
//!
//! The digits are padded so that the byte order of entry names is their numeric order, which the
//! offset listing of [`Catalog::seqs_after`](crate::meta::Catalog::seqs_after) relies on.

use object_store::path::Path;

use crate::names::{
    Extension,
    FileId,
    GroupId,
    Seq,
};

/// The number of digits in `u64::MAX`.
const SEQ_DIGITS: usize = 20;

/// The segment that holds a group's entries.
pub(crate) fn entries(group: GroupId) -> Path {
    Path::from(format!("{group}/meta"))
}

/// The key of one entry.
pub(crate) fn entry(group: GroupId, seq: Seq, extension: &Extension) -> Path {
    Path::from(format!("{group}/meta/{seq:0SEQ_DIGITS$}.{extension}"))
}

/// The segment that holds a group's files.
pub(crate) fn files(group: GroupId) -> Path {
    Path::from(format!("{group}/data"))
}

/// The key of one file.
pub(crate) fn file(group: GroupId, file: FileId, extension: &Extension) -> Path {
    Path::from(format!("{group}/data/{file}.{extension}"))
}

/// The name of a listed object within the segment it was listed under.
///
/// An object outside the segment keeps its whole key, which no parser below accepts.
pub(crate) fn name_in<'a>(segment: &Path, location: &'a Path) -> &'a str {
    let location = location.as_ref();
    location
        .strip_prefix(segment.as_ref())
        .and_then(|rest| rest.strip_prefix('/'))
        .unwrap_or(location)
}

/// Reads the name of an entry, or `None` for any name [`entry`] does not write.
pub(crate) fn parse_entry(name: &str, extension: &Extension) -> Option<Seq> {
    let (digits, suffix) = name.split_once('.')?;
    // `u64::from_str` accepts a sign and any width.
    let canonical = digits.len() == SEQ_DIGITS && digits.bytes().all(|byte| byte.is_ascii_digit());
    if !canonical || suffix != extension.as_ref() {
        return None;
    }
    // Not a discarded failure: 20 digits can spell a number above `u64::MAX`, and such a name is
    // as malformed as any other.
    digits.parse().ok().map(Seq::new)
}

/// Reads the name of a file, or `None` for any name [`file`] does not write.
pub(crate) fn parse_file(name: &str) -> Option<(FileId, Extension)> {
    let (file, extension) = name.split_once('.')?;
    // The reason a part is malformed is dropped: the listing reports the whole name.
    Some((file.parse().ok()?, extension.parse().ok()?))
}
