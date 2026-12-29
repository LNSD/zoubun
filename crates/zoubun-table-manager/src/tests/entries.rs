//! The stored form of an entry, and what is refused in its place.

use super::shared::{
    chain,
    registration,
};
use crate::{
    REGISTRY,
    entry::{
        Registration,
        TableFormat,
    },
};

/// The entry of the specification, without its line breaks.
const STORED: &str = r#"{"format_version":1,"kind":"register","name":"logs","format":"zail","group":"01a2bd2a-91c4-7c1e-8a52-3f0e6b7d9a10"}"#;

fn logs() -> Registration {
    let group = "01a2bd2a-91c4-7c1e-8a52-3f0e6b7d9a10".parse();
    let group = group.expect("the group should be valid");
    registration("logs", TableFormat::Zail, group)
}

#[test]
fn encode_with_a_registration_gives_the_specified_bytes() {
    //* Given
    let table = logs();

    //* When
    let content = table.encode();

    //* Then
    assert_eq!(content, STORED);
}

#[test]
fn decode_with_every_format_returns_what_was_encoded() {
    //* Given
    let formats = [TableFormat::Zail, TableFormat::Mast];

    for format in formats {
        let table = Registration { format, ..logs() };

        //* When
        let decoded = Registration::decode(&table.encode());

        //* Then
        assert_eq!(decoded.expect("the entry should decode"), table);
    }
}

#[test]
fn decode_with_a_deviation_names_it() {
    //* Given
    let cases = [
        // The version is judged before anything else is.
        (
            r#""format_version":1,"kind":"register""#,
            r#""format_version":2,"kind":"drop""#,
            "format version 2",
        ),
        (r#""register""#, r#""drop""#, "unknown kind 'drop'"),
        (
            r#""zail""#,
            r#""iceberg""#,
            "unknown table format 'iceberg'",
        ),
        (
            r#""name""#,
            r#""owner":"me","name""#,
            "unknown field `owner`",
        ),
        (r#""name":"logs","#, "", "missing field `name`"),
        (
            r#""name""#,
            r#""name":"a","name""#,
            "duplicate field `name`",
        ),
        (r#""logs""#, r#""Logs""#, "'Logs' is not a table name"),
        ("01a2bd2a", "01A2BD2A", "'01A2BD2A-91c4"),
        ("}", "} {}", "trailing characters"),
    ];

    for (from, to, expected) in cases {
        let content = STORED.replacen(from, to, 1);
        assert_ne!(content, STORED, "the case should change the entry");

        //* When
        let decoded = Registration::decode(content.as_bytes());

        //* Then
        let message = chain(decoded.expect_err("the entry should be refused"));
        assert!(message.contains(expected), "'{message}' lacks '{expected}'");
    }
}

/// Stored tables are found through it, so it can never change.
#[test]
fn to_string_with_the_registry_group_gives_the_stored_name() {
    //* Given
    let group = REGISTRY;

    //* When
    let text = group.to_string();

    //* Then
    assert_eq!(text, "00000000-0000-7000-8000-000000000000");
}
