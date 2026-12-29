//! Which texts are table names.

use crate::TableName;

#[test]
fn from_str_with_valid_names_keeps_the_text() {
    //* Given
    let longest = "a".repeat(64);
    let valid = ["a", "logs", "erc20_transfers", "a_", longest.as_str()];

    for text in valid {
        //* When
        let name = text.parse::<TableName>();

        //* Then
        let name = name.expect("the name should be accepted");
        assert_eq!(name.to_string(), text);
    }
}

#[test]
fn from_str_with_other_texts_is_refused() {
    //* Given
    let too_long = "a".repeat(65);
    let invalid = [
        "", "_logs", "1logs", "Logs", "lo gs", "lo-gs", "a.b", "a/b", "logs\n", "bücher", &too_long,
    ];

    for text in invalid {
        //* When
        let name = text.parse::<TableName>();

        //* Then
        let err = name.expect_err("the text should be refused");
        assert!(
            err.to_string().contains(&format!("'{text}'")),
            "'{err}' should name the text"
        );
    }
}
