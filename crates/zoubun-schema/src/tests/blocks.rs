//! Decoding external values, and the Arrow form of each identity.

use arrow_schema::{
    DataType,
    Field,
    TimeUnit,
};
use typed_arrow::bridge::ArrowBinding as _;

use crate::{
    block::{
        Address,
        BlockHash,
        BlockNum,
        Digest,
        ParseFixedBytesError,
        Timestamp,
        TxHash,
        WidthError,
        Word,
        block_hash,
        block_num,
        timestamp,
    },
    reserved,
};

mod representation {
    use super::*;

    #[test]
    fn data_type_with_each_identity_returns_its_pinned_type() {
        //* Given
        // Literals: stored files and other crates depend on exactly these.
        let expected = [
            DataType::UInt64,
            DataType::FixedSizeBinary(32),
            DataType::FixedSizeBinary(32),
            DataType::FixedSizeBinary(32),
            DataType::FixedSizeBinary(32),
            DataType::FixedSizeBinary(20),
            DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into())),
        ];

        //* When
        let actual = [
            BlockNum::data_type(),
            BlockHash::data_type(),
            TxHash::data_type(),
            Digest::data_type(),
            Word::data_type(),
            Address::data_type(),
            Timestamp::data_type(),
        ];

        //* Then
        assert_eq!(actual, expected, "a shared Arrow type should not change");
    }

    #[test]
    fn field_with_each_block_column_is_plain_non_null_payload() {
        //* Given
        let utc = DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into()));
        let expected = [
            Field::new("block_num", DataType::UInt64, false),
            Field::new("block_hash", DataType::FixedSizeBinary(32), false),
            Field::new("timestamp", utc, false),
        ];

        //* When
        let actual = [&*block_num::FIELD, &*block_hash::FIELD, &*timestamp::FIELD]
            .map(|field| Field::clone(field));

        //* Then
        assert_eq!(actual, expected, "a shared column should not change");
        assert!(
            !actual.iter().any(reserved::is_reserved),
            "a column of the source should not be reserved"
        );
    }
}

mod decoding {
    use super::*;

    /// The last whole second that fits.
    const LAST_SECS: u64 = 9_223_372_036;

    #[test]
    fn from_block_secs_with_last_whole_second_returns_exact_nanoseconds() {
        //* Given
        let secs = LAST_SECS;

        //* When
        let result = Timestamp::from_block_secs(secs, BlockNum::new(7));

        //* Then
        let expected = Timestamp::from_unix_nanos(9_223_372_036_000_000_000);
        assert_eq!(result, Ok(expected), "the last second should convert");
    }

    #[test]
    fn from_block_secs_with_values_past_the_range_fails() {
        //* Given
        // The second fits an `i64` until it is multiplied, and the third never does.
        let past = [LAST_SECS + 1, i64::MAX.unsigned_abs(), u64::MAX];

        //* When
        let results = past.map(|secs| Timestamp::from_block_secs(secs, BlockNum::new(7)));

        //* Then
        for (secs, result) in past.into_iter().zip(results) {
            let error = result.expect_err("a time past the range should fail");
            assert_eq!(
                error.to_string(),
                format!(
                    "the 'timestamp' of block 7 is {secs} seconds, past the range of nanoseconds"
                ),
                "the error should name the field and the block"
            );
        }
    }

    #[test]
    fn parse_with_accepted_spellings_returns_the_same_address() {
        //* Given
        let spellings = [
            "0x00000000000000000000000000000000000000fA",
            "00000000000000000000000000000000000000Fa",
        ];

        //* When
        let parsed = spellings.map(|text| text.parse::<Address>());

        //* Then
        let mut bytes = [0; 20];
        bytes[19] = 0xfa;
        let expected = Address::new(bytes);
        assert_eq!(parsed, [Ok(expected), Ok(expected)], "both should parse");
    }

    #[test]
    fn parse_with_displayed_hash_returns_the_hash() {
        //* Given
        let mut bytes = [0; 32];
        bytes[..8].copy_from_slice(&[0x01, 0x23, 0x45, 0x67, 0x89, 0xab, 0xcd, 0xef]);
        let hash = BlockHash::new(bytes);
        let text = hash.to_string();

        //* When
        let parsed = text.parse::<BlockHash>();

        //* Then
        assert_eq!(parsed, Ok(hash), "the displayed text should parse back");
    }

    #[test]
    fn parse_with_wrong_number_of_digits_fails() {
        //* Given
        let (short, long) = ("0".repeat(63), "0".repeat(65));
        let texts = ["", "0x", "0x01", &short, &long];

        //* When
        let parsed = texts.map(|text| text.parse::<BlockHash>());

        //* Then
        let expected = [0, 0, 2, 63, 65].map(|actual| {
            Err(ParseFixedBytesError::Length {
                expected: 64,
                actual,
            })
        });
        assert_eq!(parsed, expected, "only 64 digits should parse");
    }

    #[test]
    fn parse_with_other_characters_fails() {
        //* Given
        // `u8::from_str_radix` takes the sign, and the last text has a character of two bytes.
        let texts = ["+f", "0X", "é0"].map(|start| format!("{start}{}", "0".repeat(38)));

        //* When
        let parsed = texts.map(|text| text.parse::<Address>());

        //* Then
        let expected = ['+', 'X', 'é'].map(|found| Err(ParseFixedBytesError::Digit(found)));
        assert_eq!(parsed, expected, "only hexadecimal digits should parse");
    }

    #[test]
    fn try_from_with_wrong_width_fails() {
        //* Given
        let hash = [0u8; 32];

        //* When
        let result = Address::try_from(hash.as_slice());

        //* Then
        let expected = WidthError {
            expected: 20,
            actual: 32,
        };
        assert_eq!(result, Err(expected), "a hash is not an address");
    }
}
