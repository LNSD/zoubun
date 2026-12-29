//! What of a chain a table has read, and how the table remembers it.
//!
//! History and the newest blocks are committed side by side, so what is read is not one stretch of
//! blocks. The [`Frontier`] names the stretches that are left. It moves only by a step that is about
//! to be committed, and is stored with that commit. So a block that it calls read is in the table.

use std::collections::BTreeSet;

use zoubun_schema::block::{
    BlockHash,
    BlockNum,
};
use zoubun_table_zail::entry::Boundary;

use crate::link::Link;

/// The first byte of a token. Another encoding gets another number.
const VERSION: u8 = 1;

/// The blocks that a table has not read yet: what is left of each range, and what the tail is at.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Frontier {
    /// Those that are not finished, from the lowest to the highest. All are below the tail.
    ranges: Vec<Range>,
    tail: Position,
}

/// What is left of a stretch of history.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Range {
    /// The first block that is not read.
    pub next: BlockNum,
    /// The block after the last one.
    pub end: BlockNum,
    /// The hash of the block before `next`, if that one is read.
    below: Option<BlockHash>,
    /// The parent that the block at `end` names, if that one is read.
    above: Option<BlockHash>,
}

/// Where the tail is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Position {
    /// It has read nothing.
    Unread {
        /// Its first block.
        at: BlockNum,
        /// The hash of the block before that, if that one is read.
        below: Option<BlockHash>,
    },
    /// It has read up to this block.
    Read(Link),
}

/// Blocks of the history that one pipeline reads, for every table that lacks some of them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Stretch {
    /// The block after the last one.
    pub end: BlockNum,
    /// The first block that each table lacks, in the order of the [plan](crate::plan::Plan), or
    /// `None` if it has all.
    pub tables: Vec<Option<BlockNum>>,
}

impl Stretch {
    /// The first block that any table lacks.
    pub fn next(&self) -> BlockNum {
        let first = self.tables.iter().flatten().min();
        first.copied().unwrap_or(self.end)
    }
}

/// Finds the stretches that cover what is left of the history of all tables, without an overlap.
///
/// The tables may have stopped at different blocks, and may have been cut at different ones. Each
/// range is cut further where one of another table ends. So every range belongs to one stretch, and
/// each table gets its blocks in their order.
pub fn stretches(mut frontiers: Vec<&mut Frontier>) -> Vec<Stretch> {
    let ranges = frontiers.iter().flat_map(|frontier| &frontier.ranges);
    let ends: BTreeSet<_> = ranges.map(|range| range.end).collect();
    for frontier in &mut frontiers {
        ends.iter().for_each(|end| frontier.cut(*end));
    }
    let stretch = |end| {
        let tables = frontiers.iter().map(|frontier| {
            let range = frontier.ranges.iter().find(|range| range.end == end);
            range.map(|range| range.next)
        });
        Stretch {
            end,
            tables: tables.collect(),
        }
    };
    ends.into_iter().map(stretch).collect()
}

impl Frontier {
    /// The frontier of a table that has read nothing. The tail begins at `tail`, and what lies
    /// between `start` and it is cut into at most `partitions` ranges.
    ///
    /// Each range has at least `least` blocks, unless there are fewer in total.
    pub fn plan(start: BlockNum, tail: BlockNum, partitions: usize, least: usize) -> Self {
        let blocks = tail.get().saturating_sub(start.get());
        // Neither is more than 64 bits wide.
        let (partitions, least) = (partitions as u64, least as u64);
        let count = blocks.div_ceil(least.max(1)).min(partitions);
        let mut ranges = Vec::new();
        let mut next = start.get();
        for left in (1..=count).rev() {
            let end = next + (tail.get() - next).div_ceil(left);
            ranges.push(Range {
                next: BlockNum::new(next),
                end: BlockNum::new(end),
                below: None,
                above: None,
            });
            next = end;
        }
        let tail = Position::Unread {
            at: tail,
            below: None,
        };
        Self { ranges, tail }
    }

    /// Makes two ranges of the one that has unread blocks on both sides of `at`. What is read stays
    /// the same.
    fn cut(&mut self, at: BlockNum) {
        let place = self
            .ranges
            .iter()
            .position(|range| range.next < at && at < range.end);
        let Some(place) = place else { return };
        let whole = self.ranges[place];
        self.ranges[place] = Range {
            end: at,
            above: None,
            ..whole
        };
        let upper = Range {
            next: at,
            below: None,
            ..whole
        };
        self.ranges.insert(place + 1, upper);
    }

    /// The first block that the tail reads, or the last one that it has read. The chain has called it
    /// final before a tail is opened there.
    pub const fn tail_start(&self) -> BlockNum {
        match self.tail {
            Position::Unread { at, .. } => at,
            Position::Read(link) => link.number,
        }
    }

    /// The ranges that are not finished.
    pub fn ranges(&self) -> &[Range] {
        &self.ranges
    }

    pub const fn tail(&self) -> Position {
        self.tail
    }

    /// The last block that the tail has read.
    pub const fn tail_link(&self) -> Option<Link> {
        match self.tail {
            Position::Unread { .. } => None,
            Position::Read(link) => Some(link),
        }
    }

    /// The last block of each stretch below the tail that something unread follows.
    pub fn ends_below_tail(&self) -> impl Iterator<Item = (BlockNum, BlockHash)> {
        let ranges = self.ranges.iter().map(|range| (range.next, range.below));
        let tail = match self.tail {
            Position::Unread { at, below } => Some((at, below)),
            Position::Read(_) => None,
        };
        ranges.chain(tail).filter_map(|(next, below)| {
            let number = BlockNum::new(next.get().checked_sub(1)?);
            Some((number, below?))
        })
    }

    /// The frontier once the blocks from `next` of the range that ends at `end` up to `last` are
    /// read as well. `parent` is what the first of them names as its parent.
    ///
    /// # Errors
    ///
    /// Fails if they do not follow what is read below them, or what is read above does not follow
    /// them.
    pub fn after_blocks(
        &self,
        end: BlockNum,
        parent: BlockHash,
        last: &Link,
    ) -> Result<Self, SeamError> {
        let mut after = self.clone();
        let place = self.ranges.iter().position(|range| range.end == end);
        // SAFETY: `end` is that of a stretch, and `stretches` ends each one that this table reads
        // where a range of its frontier ends. The range is removed only with its last block.
        let place = place.expect("the range should be unfinished");
        let range = self.ranges[place];
        after.meet_below(place, range.next, range.below, parent)?;

        let next = BlockNum::new(last.number.get() + 1);
        if next < end {
            after.ranges[place].next = next;
            after.ranges[place].below = Some(last.hash);
            return Ok(after);
        }
        after.ranges.remove(place);
        match range.above {
            Some(above) => meet(end, above, last.hash)?,
            // Nobody has read the block above, so whoever does has to compare it.
            None => match (after.ranges.get_mut(place), &mut after.tail) {
                (Some(range), _) if range.next == end => range.below = Some(last.hash),
                (_, Position::Unread { below, .. }) => *below = Some(last.hash),
                // Of a tail that has begun, the first block set `above`.
                (_, Position::Read(_)) => {}
            },
        }
        Ok(after)
    }

    /// The frontier once the tail has read up to `link`.
    ///
    /// # Errors
    ///
    /// Fails if that is its first block, and it does not follow the last one of the history.
    pub fn after_tail(&self, link: &Link) -> Result<Self, SeamError> {
        let mut after = self.clone();
        if let Position::Unread { at, below } = self.tail {
            after.meet_below(self.ranges.len(), at, below, link.parent_hash)?;
        }
        after.tail = Position::Read(*link);
        Ok(after)
    }

    /// Compares `parent`, which the block at `number` names, with the block below it. If that one is
    /// not read yet, notes it for the range that will.
    ///
    /// `place` is that of the first range above `number`.
    fn meet_below(
        &mut self,
        place: usize,
        number: BlockNum,
        below: Option<BlockHash>,
        parent: BlockHash,
    ) -> Result<(), SeamError> {
        if let Some(below) = below {
            return meet(number, parent, below);
        }
        let below = place
            .checked_sub(1)
            .and_then(|place| self.ranges.get_mut(place));
        // Below the first range is nothing that the table will ever hold.
        if let Some(range) = below.filter(|range| range.end == number) {
            range.above = Some(parent);
        }
        Ok(())
    }

    /// The boundary of a commit after which this is left.
    ///
    /// The position is that of the lowest unread block.
    // Stored with every commit, so a change of the encoding needs another version.
    pub fn boundary(&self) -> Boundary {
        debug_assert!(self.is_in_order(), "{self:?} could not be read back");
        let mut token = vec![VERSION];
        match self.tail {
            Position::Unread { at, below } => {
                token.push(0);
                token.extend(at.get().to_be_bytes());
                put_hash(&mut token, below);
            }
            Position::Read(link) => {
                token.push(1);
                token.extend(link.number.get().to_be_bytes());
                token.extend(link.hash.as_bytes());
                token.extend(link.parent_hash.as_bytes());
            }
        }
        for range in &self.ranges {
            token.extend(range.next.get().to_be_bytes());
            token.extend(range.end.get().to_be_bytes());
            put_hash(&mut token, range.below);
            put_hash(&mut token, range.above);
        }
        Boundary {
            position: self.lowest(),
            token: Some(token.into()),
        }
    }

    /// Whether each range has a block, and they ascend without an overlap up to the tail.
    fn is_in_order(&self) -> bool {
        let ranges = self.ranges.iter().flat_map(|range| [range.next, range.end]);
        self.ranges.iter().all(|range| range.next < range.end)
            && ranges.chain([self.tail_start()]).is_sorted()
    }

    fn lowest(&self) -> u64 {
        match (self.ranges.first(), self.tail) {
            (Some(range), _) => range.next.get(),
            (None, Position::Unread { at, .. }) => at.get(),
            (None, Position::Read(link)) => link.number.get().saturating_add(1),
        }
    }

    /// Reads what [`boundary`](Self::boundary) wrote. `None` is the start of a table, made by
    /// [`origin`].
    ///
    /// # Errors
    ///
    /// Fails if the token is of another version, or none that a frontier has.
    pub fn read(boundary: &Boundary) -> Result<Option<Self>, TokenError> {
        let Some(token) = &boundary.token else {
            return Ok(None);
        };
        let frontier = Self::decode(token)
            .filter(|frontier| frontier.is_in_order() && frontier.lowest() == boundary.position);
        let invalid = || TokenError {
            boundary: boundary.clone(),
        };
        frontier.map(Some).ok_or_else(invalid)
    }

    fn decode(token: &[u8]) -> Option<Self> {
        let mut rest = token;
        if take(&mut rest)? != [VERSION] {
            return None;
        }
        let tail = match take(&mut rest)? {
            [0] => Position::Unread {
                at: take_number(&mut rest)?,
                below: take_hash(&mut rest)?,
            },
            [1] => Position::Read(Link {
                number: take_number(&mut rest)?,
                hash: BlockHash::new(take(&mut rest)?),
                parent_hash: BlockHash::new(take(&mut rest)?),
            }),
            _ => return None,
        };
        let mut ranges = Vec::new();
        while !rest.is_empty() {
            ranges.push(Range {
                next: take_number(&mut rest)?,
                end: take_number(&mut rest)?,
                below: take_hash(&mut rest)?,
                above: take_hash(&mut rest)?,
            });
        }
        Some(Self { ranges, tail })
    }
}

/// The block at `number` names `parent`, and the one below it is `below`.
pub fn meet(number: BlockNum, parent: BlockHash, below: BlockHash) -> Result<(), SeamError> {
    if parent != below {
        return Err(SeamError {
            number,
            parent,
            below,
        });
    }
    Ok(())
}

/// The boundary of a table that holds everything before block `start`, and has read nothing.
pub fn origin(start: BlockNum) -> Boundary {
    Boundary {
        position: start.get(),
        token: None,
    }
}

/// A byte that says whether there is a hash, and the hash.
fn put_hash(token: &mut Vec<u8>, hash: Option<BlockHash>) {
    token.push(u8::from(hash.is_some()));
    token.extend(hash.iter().flat_map(|hash| *hash.as_bytes()));
}

fn take<const N: usize>(rest: &mut &[u8]) -> Option<[u8; N]> {
    let (taken, after) = rest.split_first_chunk()?;
    *rest = after;
    Some(*taken)
}

fn take_number(rest: &mut &[u8]) -> Option<BlockNum> {
    take(rest).map(|bytes| BlockNum::new(u64::from_be_bytes(bytes)))
}

fn take_hash(rest: &mut &[u8]) -> Option<Option<BlockHash>> {
    match take(rest)? {
        [0] => Some(None),
        [1] => take(rest).map(|hash| Some(BlockHash::new(hash))),
        _ => None,
    }
}

/// Two blocks that were read as neighbours do not follow each other
///
/// Both were called final, so the node contradicts itself, or it is on another chain than before.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("block {number} names {parent} as its parent, but the block below it is {below}")]
pub struct SeamError {
    /// The upper block
    pub number: BlockNum,
    /// What it names as its parent
    pub parent: BlockHash,
    /// The hash of the block below it
    pub below: BlockHash,
}

/// The boundary was not written by this extractor, or by a later version of it
#[derive(Debug, thiserror::Error)]
#[error("the boundary at {boundary} does not say what was read")]
pub struct TokenError {
    /// The boundary
    pub boundary: Boundary,
}
