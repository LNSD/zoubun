//! Wide numbers: what is refused, and what the column holds.

use arrow_array::{
    Decimal128Array,
    StringArray,
};
use ruint::aliases::U256;
use zoubun_schema::typed_arrow::{
    bridge::{
        ArrowBinding as _,
        ArrowBindingView as _,
    },
    error::ViewAccessError,
};

use crate::numeric::{
    Quantity,
    QuantityRangeError,
    StoredQuantityError,
    StoredUint256Error,
    Uint256,
};

/// 38 nines.
const LARGEST: i128 = 99_999_999_999_999_999_999_999_999_999_999_999_999;

#[test]
fn try_from_with_largest_quantity_succeeds() {
    //* Given
    let number = U256::from(LARGEST);

    //* When
    let result = Quantity::try_from(number);

    //* Then
    assert_eq!(result, Ok(Quantity::MAX), "38 digits should fit");
}

#[test]
fn try_from_with_more_than_38_digits_fails() {
    //* Given
    // The first two fit the integer behind the decimal, which is all that Arrow looks at.
    let numbers = [
        U256::from(LARGEST) + U256::from(1),
        U256::from(i128::MAX),
        U256::from(u128::MAX),
        U256::from(u128::MAX) + U256::from(1),
        U256::MAX,
    ];

    for number in numbers {
        //* When
        let result = Quantity::try_from(number);

        //* Then
        assert_eq!(
            result,
            Err(QuantityRangeError(number)),
            "a number past the column should be refused"
        );
    }
}

#[test]
fn append_value_with_largest_quantity_stores_the_number() {
    //* Given
    let mut builder = Quantity::new_builder(1);

    //* When
    Quantity::append_value(&mut builder, &Quantity::MAX);

    //* Then
    let column = Quantity::finish(builder);
    assert_eq!(column.value(0), LARGEST, "the number should be exact");
}

#[test]
fn append_value_with_largest_uint256_stores_decimal_digits() {
    //* Given
    let mut builder = Uint256::new_builder(1);

    //* When
    Uint256::append_value(&mut builder, &Uint256::new(U256::MAX));

    //* Then
    let column = Uint256::finish(builder);
    assert_eq!(
        column.value(0),
        "115792089237316195423570985008687907853269984665640564039457584007913129639935",
        "2^256 - 1 should be exact"
    );
}

#[test]
fn get_view_with_number_outside_quantity_fails() {
    //* Given
    let columns = [-1, LARGEST + 1].map(|number| {
        Decimal128Array::from(vec![number])
            .with_precision_and_scale(38, 0)
            .expect("Arrow should not check the number")
    });

    for column in columns {
        //* When
        let result = Quantity::get_view(&column, 0);

        //* Then
        let error = result.expect_err("a number no quantity has should be refused");
        assert!(
            matches!(&error, ViewAccessError::Custom(source) if source.is::<StoredQuantityError>()),
            "expected StoredQuantityError, got {error:?}"
        );
    }
}

#[test]
fn get_view_with_other_scale_fails() {
    //* Given
    let hundredths = Decimal128Array::from(vec![100])
        .with_precision_and_scale(38, 2)
        .expect("the scale should be valid");

    //* When
    let result = Quantity::get_view(&hundredths, 0);

    //* Then
    let error = result.expect_err("1.00 should not be read as 100");
    assert!(
        matches!(error, ViewAccessError::TypeMismatch { .. }),
        "expected TypeMismatch, got {error:?}"
    );
}

#[test]
fn get_view_with_text_no_uint256_is_written_as_fails() {
    //* Given
    let past_256_bits =
        "115792089237316195423570985008687907853269984665640564039457584007913129639936";
    let texts = ["", "-1", "0x10", "007", "1_000", past_256_bits];

    for text in texts {
        let column = StringArray::from(vec![text]);

        //* When
        let result = Uint256::get_view(&column, 0);

        //* Then
        let error = result.expect_err("another text should be refused");
        assert!(
            matches!(&error, ViewAccessError::Custom(source) if source.is::<StoredUint256Error>()),
            "expected StoredUint256Error for '{text}', got {error:?}"
        );
    }
}
