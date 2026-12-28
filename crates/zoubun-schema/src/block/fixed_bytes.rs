//! Identities of a fixed width: one implementation, and one type per meaning.
//!
//! Bytes are in the order the chain writes them, most significant first. Sorting by them is sorting
//! by the hexadecimal text.

use std::marker::PhantomData;

use arrow_array::{
    Array as _,
    FixedSizeBinaryArray,
    builder::FixedSizeBinaryBuilder,
};
use arrow_schema::DataType;
use typed_arrow::{
    bridge::{
        ArrowBinding,
        ArrowBindingView,
    },
    error::ViewAccessError,
};

/// The hash that names a transaction.
pub type TxHash = FixedBytes<32, kind::Tx>;

/// A hash that names neither a block nor a transaction, such as a state root.
pub type Digest = FixedBytes<32, kind::Digest>;

/// 32 bytes that are not a hash as a whole, such as a log topic or a storage key.
pub type Word = FixedBytes<32, kind::Word>;

/// The address of an account or a contract, as EVM chains have it.
///
/// The mixed case of a checksummed address is accepted, not verified, and not kept.
pub type Address = FixedBytes<20, kind::Address>;

/// `N` bytes that mean what `K` says.
///
/// Use it through its aliases, such as [`TxHash`]. `K` only keeps types of one width apart.
///
/// ## Formatting
///
/// - Use [`std::fmt::Display`] or [`std::fmt::Debug`] for `0x` and lowercase digits, the text that
///   block explorers accept.
/// - Use [`std::fmt::LowerHex`] or [`std::fmt::UpperHex`] for the digits alone.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct FixedBytes<const N: usize, K>([u8; N], PhantomData<K>);

impl<const N: usize, K> FixedBytes<N, K> {
    /// Any bytes of the right width are valid.
    pub const fn new(bytes: [u8; N]) -> Self {
        Self(bytes, PhantomData)
    }

    /// The bytes, most significant first.
    pub const fn as_bytes(&self) -> &[u8; N] {
        &self.0
    }
}

impl<const N: usize, K> AsRef<[u8]> for FixedBytes<N, K> {
    fn as_ref(&self) -> &[u8] {
        &self.0
    }
}

impl<const N: usize, K> TryFrom<&[u8]> for FixedBytes<N, K> {
    type Error = WidthError;

    fn try_from(bytes: &[u8]) -> Result<Self, Self::Error> {
        match bytes.try_into() {
            Ok(bytes) => Ok(Self::new(bytes)),
            // The only failure is the width, which the error states with both numbers.
            Err(_) => Err(WidthError {
                expected: N,
                actual: bytes.len(),
            }),
        }
    }
}

/// The bytes are more or fewer than the type holds
#[derive(Debug, PartialEq, Eq, thiserror::Error)]
#[error("expected {expected} bytes, got {actual}")]
pub struct WidthError {
    /// The width of the type
    pub expected: usize,
    /// The number of bytes given
    pub actual: usize,
}

impl<const N: usize, K> std::str::FromStr for FixedBytes<N, K> {
    type Err = ParseFixedBytesError;

    /// Accepts two hexadecimal digits per byte, in either case, with or without `0x` in front.
    fn from_str(input: &str) -> Result<Self, Self::Err> {
        let digits = input.strip_prefix("0x").unwrap_or(input);
        if let Some(found) = digits.chars().find(|digit| !digit.is_ascii_hexdigit()) {
            return Err(ParseFixedBytesError::Digit(found));
        }
        if digits.len() != 2 * N {
            return Err(ParseFixedBytesError::Length {
                expected: 2 * N,
                actual: digits.len(),
            });
        }

        let mut bytes = [0; N];
        let (pairs, _) = digits.as_bytes().as_chunks();
        for (byte, [high, low]) in bytes.iter_mut().zip(pairs) {
            *byte = nibble(*high) << 4 | nibble(*low);
        }
        Ok(Self::new(bytes))
    }
}

/// The text is not the hexadecimal form of a [`FixedBytes`].
#[derive(Debug, PartialEq, Eq, thiserror::Error)]
pub enum ParseFixedBytesError {
    /// A character is not a hexadecimal digit
    #[error("'{0}' is not a hexadecimal digit")]
    Digit(char),

    /// There are more or fewer digits than the type holds
    ///
    /// The `0x` in front is not counted.
    #[error("expected {expected} hexadecimal digits, got {actual}")]
    Length {
        /// Two digits per byte of the type
        expected: usize,
        /// The number of digits given
        actual: usize,
    },
}

impl<const N: usize, K> std::fmt::Display for FixedBytes<N, K> {
    /// Formats the bytes as `0x` and lowercase digits.
    ///
    /// ```
    /// # use zoubun_schema::block::Address;
    /// assert_eq!(
    ///     Address::new([0xab; 20]).to_string(),
    ///     "0xabababababababababababababababababababab"
    /// );
    /// ```
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{self:#x}")
    }
}

impl<const N: usize, K> std::fmt::Debug for FixedBytes<N, K> {
    /// Formats the bytes as [`Display`](std::fmt::Display) does, because a list of numbers cannot be
    /// matched against a log line.
    ///
    /// ```
    /// # use zoubun_schema::block::Address;
    /// assert_eq!(
    ///     format!("{:?}", Address::new([0xab; 20])),
    ///     "0xabababababababababababababababababababab"
    /// );
    /// ```
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Display::fmt(self, f)
    }
}

impl<const N: usize, K> std::fmt::LowerHex for FixedBytes<N, K> {
    /// Formats the bytes as lowercase digits. The alternate flag, `#`, adds `0x` in front.
    ///
    /// ```
    /// # use zoubun_schema::block::Address;
    /// let address = Address::new([0xab; 20]);
    ///
    /// assert_eq!(
    ///     format!("{address:x}"),
    ///     "abababababababababababababababababababab"
    /// );
    /// assert_eq!(
    ///     format!("{address:#x}"),
    ///     "0xabababababababababababababababababababab"
    /// );
    /// ```
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if f.alternate() {
            f.write_str("0x")?;
        }
        self.0.iter().try_for_each(|byte| write!(f, "{byte:02x}"))
    }
}

impl<const N: usize, K> std::fmt::UpperHex for FixedBytes<N, K> {
    /// Formats the bytes as uppercase digits. The alternate flag, `#`, adds `0x` in front.
    ///
    /// ```
    /// # use zoubun_schema::block::Address;
    /// let address = Address::new([0xab; 20]);
    ///
    /// assert_eq!(
    ///     format!("{address:X}"),
    ///     "ABABABABABABABABABABABABABABABABABABABAB"
    /// );
    /// assert_eq!(
    ///     format!("{address:#X}"),
    ///     "0xABABABABABABABABABABABABABABABABABABABAB"
    /// );
    /// ```
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if f.alternate() {
            f.write_str("0x")?;
        }
        self.0.iter().try_for_each(|byte| write!(f, "{byte:02X}"))
    }
}

impl<const N: usize, K> ArrowBinding for FixedBytes<N, K> {
    type Builder = FixedSizeBinaryBuilder;
    type Array = FixedSizeBinaryArray;

    fn data_type() -> DataType {
        <[u8; N] as ArrowBinding>::data_type()
    }

    fn new_builder(capacity: usize) -> Self::Builder {
        <[u8; N] as ArrowBinding>::new_builder(capacity)
    }

    fn append_value(builder: &mut Self::Builder, value: &Self) {
        <[u8; N] as ArrowBinding>::append_value(builder, &value.0);
    }

    fn append_null(builder: &mut Self::Builder) {
        <[u8; N] as ArrowBinding>::append_null(builder);
    }

    fn finish(builder: Self::Builder) -> Self::Array {
        <[u8; N] as ArrowBinding>::finish(builder)
    }
}

impl<const N: usize, K: 'static> ArrowBindingView for FixedBytes<N, K> {
    type Array = FixedSizeBinaryArray;
    type View<'a> = Self;

    fn get_view(array: &Self::Array, index: usize) -> Result<Self, ViewAccessError> {
        let bytes = <[u8; N] as ArrowBindingView>::get_view(array, index)?;
        // Arrays of every width have one class, so a column of addresses gets this far as hashes.
        bytes.try_into().map_err(|_| ViewAccessError::TypeMismatch {
            expected: Self::data_type(),
            actual: array.data_type().clone(),
            field_name: None,
        })
    }
}

/// The meanings of [`FixedBytes`]. They have no values.
pub mod kind {
    /// Names a block.
    #[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
    pub enum Block {}

    /// Names a transaction.
    #[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
    pub enum Tx {}

    /// A hash of anything else.
    #[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
    pub enum Digest {}

    /// Not a hash.
    #[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
    pub enum Word {}

    /// Names an account.
    #[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
    pub enum Address {}
}

/// The value of an ASCII hexadecimal digit.
const fn nibble(digit: u8) -> u8 {
    match digit {
        b'0'..=b'9' => digit - b'0',
        // Bit 5 is what separates the cases of an ASCII letter.
        _ => (digit | 0x20) - b'a' + 10,
    }
}
