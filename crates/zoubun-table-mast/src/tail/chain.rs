//! What the tail needs to know of a chain, and the seam through which it asks.

/// Read access to a chain.
///
/// Successive answers must come from the same or a later state of the chain: a block reported as
/// final stays canonical in every later answer. An endpoint that breaks this can end a read, and
/// can never make the tail deliver a block on top of one that is not its parent.
pub trait Chain {
    /// The rows a block yields for the table that is read.
    type Rows;
    /// Why a request failed.
    type Error: std::error::Error + Send + Sync + 'static;

    /// The number of the newest final block, if there is one.
    fn finalized(&self) -> impl Future<Output = Result<Option<BlockNumber>, Self::Error>> + Send;

    /// The hash of the canonical block at `number`, if the chain is that long.
    fn hash(
        &self,
        number: BlockNumber,
    ) -> impl Future<Output = Result<Option<BlockHash>, Self::Error>> + Send;

    /// The canonical block at `number`, if the chain is that long. A block without a row of the
    /// table is still a block.
    fn block(
        &self,
        number: BlockNumber,
    ) -> impl Future<Output = Result<Option<Block<Self::Rows>>, Self::Error>> + Send;
}

/// One block and the rows it yields.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Block<R> {
    pub id: BlockId,
    pub parent: BlockHash,
    pub rows: R,
}

/// A block of one fork. Two forks have different blocks at the same number.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct BlockId {
    pub number: BlockNumber,
    pub hash: BlockHash,
}

/// The position of a block in its chain.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct BlockNumber(u64);

impl BlockNumber {
    pub const fn new(number: u64) -> Self {
        Self(number)
    }

    pub const fn get(self) -> u64 {
        self.0
    }

    /// The number after this one. The last number is followed by itself.
    pub const fn next(self) -> Self {
        Self(self.0.saturating_add(1))
    }
}

impl std::fmt::Display for BlockNumber {
    /// Formats the number in decimal.
    ///
    /// ```
    /// # use zoubun_table_mast::tail::BlockNumber;
    /// assert_eq!(BlockNumber::new(103).to_string(), "103");
    /// ```
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Display::fmt(&self.0, f)
    }
}

/// The hash that identifies a block and, through its parent, everything before it.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct BlockHash([u8; 32]);

impl BlockHash {
    pub const fn new(bytes: [u8; 32]) -> Self {
        Self(bytes)
    }
}

impl std::fmt::Display for BlockHash {
    /// Formats the hash as `0x` and 64 lowercase hexadecimal digits.
    ///
    /// ```
    /// # use zoubun_table_mast::tail::BlockHash;
    /// let hash = BlockHash::new([0xab; 32]);
    /// assert_eq!(hash.to_string(), format!("0x{}", "ab".repeat(32)));
    /// ```
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("0x")?;
        self.0.iter().try_for_each(|byte| write!(f, "{byte:02x}"))
    }
}

impl std::fmt::Debug for BlockHash {
    /// Formats the hash as [`Display`](std::fmt::Display) does: the derive lists 32 integers.
    ///
    /// ```
    /// # use zoubun_table_mast::tail::BlockHash;
    /// let hash = BlockHash::new([0xab; 32]);
    /// assert_eq!(format!("{hash:?}"), hash.to_string());
    /// ```
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Display::fmt(self, f)
    }
}
