//! The stored form of the entries: what round-trips, and what is refused.

use std::collections::BTreeMap;

use serde_json::{
    Value,
    json,
};
use zoubun_file_store::FileId;

use super::shared::{
    at,
    chain,
    declaration,
    seq,
    source,
};
use crate::entry::{
    Boundary,
    ColumnBounds,
    Commit,
    Creation,
    Entry,
    FileRecord,
    Undone,
    WriterId,
};

fn creation() -> Entry {
    Entry::Create(Creation {
        table: declaration(),
        source: source(),
        end: Boundary {
            position: 0,
            token: None,
        },
    })
}

/// A commit in which every optional field is set.
fn commit() -> Entry {
    let bounds = ColumnBounds {
        range: Some((-3, i128::from(u64::MAX))),
        nulls: 2,
    };
    let no_values = ColumnBounds {
        range: None,
        nulls: 9,
    };
    let stats = [
        ("block".to_owned(), bounds),
        ("empty".to_owned(), no_values),
    ];
    let file = |n, stats| FileRecord {
        file: FileId::new(n, [1; 10]),
        rows: 1820,
        bytes: 93412,
        stats,
    };
    Entry::Append(Commit {
        writer: WriterId::new([0x5f; 16]),
        start: at(105),
        end: at(38),
        cut: Some(u64::MAX),
        settled: seq(38),
        undoes: Some(Undone {
            from: seq(39),
            to: seq(44),
        }),
        files: vec![file(1, Some(BTreeMap::from(stats))), file(2, None)],
    })
}

/// Entry 1 of a table, as the first version of the format stored it.
///
/// Never adapt it to the code: a table that was stored like this must still open.
const STORED_CREATION: &str = concat!(
    r#"{"format_version":1,"kind":"create","table":{"name":"transfers","schema":""#,
    "EAAAAAAACgAOAAwACwAEAAoAAAAUAAAAAAAAAQQACgAMAAAACAAEAAoAAAAIAAAAMAAAAAEAAAAEAAAAeP///wgA",
    "AAAQAAAABwAAAG1haW5uZXQABQAAAGNoYWluAAAABAAAABABAADUAAAAiAAAABgAAAAAABIAGAAUAAAAEwAIAAAA",
    "DAAEABIAAAAwAAAAEAAAABgAAAAAAAACFAAAAJj///9AAAAAAAAAAQAAAAAHAAAAX3dlaWdodAABAAAADAAAAAgA",
    "DAAIAAQACAAAAAgAAAAQAAAABAAAAHRydWUAAAAACAAAAHJlc2VydmVkAAAAAMj///8YAAAAIAAAAAAAAAIcAAAA",
    "CAAMAAQACwAIAAAAQAAAAAAAAAEAAAAABgAAAGFtb3VudAAAEAAUABAAAAAPAAQAAAAIABAAAAAYAAAADAAAAAAA",
    "AAUQAAAAAAAAAAQABAAEAAAAAgAAAHRvAAAQABYAEAAAAA8ABAAAAAgAEAAAABgAAAAcAAAAAAAAAhgAAAAAAAYA",
    "CAAEAAYAAABAAAAAAAAAAAUAAABibG9jawAAAA==",
    r#"","stats_columns":["block"]},"#,
    r#""source":{"name":"ethereum-mainnet","fingerprint":"genesis 0xd4e5"},"#,
    r#""end":{"position":0,"token":"YmxvY2sgMA=="}}"#,
);

fn json_of(entry: &Entry) -> Value {
    serde_json::from_slice(&entry.encode()).expect("an entry should be JSON")
}

/// The message with which the entry is refused after `change`.
fn refusal(entry: &Entry, change: impl FnOnce(&mut Value)) -> String {
    let mut value = json_of(entry);
    change(&mut value);
    let content = serde_json::to_vec(&value).expect("the value should serialize");
    chain(Entry::decode(&content).expect_err("the entry should be refused"))
}

#[test]
fn decode_with_encoded_entries_returns_them() {
    //* Given
    let entries = [creation(), commit()];

    //* When
    let decoded = entries
        .each_ref()
        .map(|entry| Entry::decode(&entry.encode()).expect("the entry should decode"));

    //* Then
    assert_eq!(decoded, entries, "every field should survive");
}

#[test]
fn encode_with_a_commit_writes_the_specified_form() {
    //* Given
    let entry = commit();

    //* When
    let value = json_of(&entry);

    //* Then
    let expected = json!({
        "format_version": 1,
        "kind": "append",
        "writer": "5f5f5f5f5f5f5f5f5f5f5f5f5f5f5f5f",
        "start": { "position": 105, "token": "YmxvY2sgMTA1" },
        "end": { "position": 38, "token": "YmxvY2sgMzg=", "cut": u64::MAX },
        "settled": 38,
        "undoes": { "from": 39, "to": 44 },
        "files": [
            {
                "file": "00000000-0001-7101-8101-010101010101",
                "rows": 1820,
                "bytes": 93412,
                "stats": {
                    "block": { "min": "-3", "max": "18446744073709551615", "nulls": 2 },
                    "empty": { "nulls": 9 },
                },
            },
            { "file": "00000000-0002-7101-8101-010101010101", "rows": 1820, "bytes": 93412 },
        ],
    });
    assert_eq!(
        value, expected,
        "the stored form is shared with other versions"
    );
}

#[test]
fn decode_with_a_stored_creation_returns_it() {
    //* Given
    let stored: Value = serde_json::from_str(STORED_CREATION).expect("the text should be JSON");

    //* When
    let decoded = Entry::decode(STORED_CREATION.as_bytes());

    //* Then
    let decoded = decoded.expect("a stored table should still open");
    let expected = Entry::Create(Creation {
        table: declaration(),
        source: source(),
        end: at(0),
    });
    assert_eq!(decoded, expected);
    assert_eq!(
        json_of(&decoded),
        stored,
        "the stored form should not change"
    );
}

#[test]
fn decode_with_unknown_parts_names_them() {
    //* Given
    let (creation, commit) = (creation(), commit());

    //* When
    let messages = [
        refusal(&commit, |entry| entry["format_version"] = json!(2)),
        refusal(&commit, |entry| entry["kind"] = json!("compact")),
        refusal(&commit, |entry| entry["new_top"] = json!(1)),
        refusal(&creation, |entry| entry["table"]["new_table"] = json!(1)),
        refusal(&commit, |entry| entry["end"]["new_end"] = json!(1)),
        refusal(&commit, |entry| entry["files"][0]["new_file"] = json!(1)),
        refusal(&commit, |entry| {
            entry["files"][0]["stats"]["block"]["new_stats"] = json!(1);
        }),
    ];

    //* Then
    let named = [
        "format version 2",
        "'compact'",
        "`new_top`",
        "`new_table`",
        "`new_end`",
        "`new_file`",
        "`new_stats`",
    ];
    for (message, name) in messages.iter().zip(named) {
        assert!(message.contains(name), "'{message}' should name {name}");
    }
}

#[test]
fn decode_with_missing_or_malformed_values_fails() {
    //* Given
    let commit = commit();
    let remove = |field: &'static str| {
        move |entry: &mut Value| {
            entry.as_object_mut().expect("an object").remove(field);
        }
    };

    //* When
    let messages = [
        refusal(&commit, remove("settled")),
        refusal(&commit, remove("undoes")),
        refusal(&commit, |entry| entry["writer"] = json!("5F".repeat(16))),
        refusal(&commit, |entry| {
            entry["files"][0]["stats"]["block"]["min"] = json!("+3");
        }),
        refusal(&commit, |entry| {
            entry["files"][0]["stats"]["empty"]["max"] = json!("3");
        }),
    ];

    //* Then
    let named = [
        "`settled`",
        "`undoes`",
        "'5F5F",
        "'+3'",
        "without the other",
    ];
    for (message, name) in messages.iter().zip(named) {
        assert!(message.contains(name), "'{message}' should name {name}");
    }
}
