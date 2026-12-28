//! One text per name: what the parsers accept, and which physical names are refused.

use object_store::path::Path;
use proptest::{
    prelude::*,
    test_runner::RngSeed,
};

use super::backends::extension;
use crate::{
    Extension,
    FileId,
    GroupId,
    keys,
    meta::Seq,
};

const GROUP: &str = "01a2bcce-d000-7101-8101-010101010101";
const FILE: &str = "01a2bcce-d001-7202-8202-020202020202";

fn config() -> ProptestConfig {
    ProptestConfig {
        rng_seed: RngSeed::Fixed(7),
        failure_persistence: None,
        ..ProptestConfig::default()
    }
}

#[test]
fn parse_file_with_canonical_name_returns_its_parts() {
    //* Given
    let name = format!("{FILE}.parquet");

    //* When
    let parsed = keys::parse_file(&name);

    //* Then
    let expected = (FileId::new(0x01a2_bcce_d001, [2; 10]), extension("parquet"));
    assert_eq!(parsed, Some(expected), "a canonical name should parse");
}

#[test]
fn parse_file_with_malformed_name_returns_none() {
    //* Given
    let malformed = [
        "01A2BCCE-D001-7202-8202-020202020202.parquet",
        "6f1d3c9e-8a47-4b52-9c0e-2d7a5b8e4f10.parquet",
        "01a2bcce-d001-7202-8202-020202020202",
        "01a2bcce-d001-7202-8202-020202020202.",
        "01a2bcce-d001-7202-8202-020202020202.PARQUET",
        "01a2bcce-d001-7202-8202-020202020202.tar.gz",
        "sub/01a2bcce-d001-7202-8202-020202020202.parquet",
        "01a2bcce-d001-7202-8202-020202020202.parquet/sub",
        "00000000000000000042.parquet",
        "",
    ];

    //* When
    let parsed = malformed.map(keys::parse_file);

    //* Then
    assert_eq!(parsed, malformed.map(|_| None), "no name should parse");
}

#[test]
fn parse_entry_with_twenty_digits_returns_the_number() {
    //* Given
    let names = [
        "00000000000000000000.json",
        "00000000000000000042.json",
        "18446744073709551615.json",
    ];

    //* When
    let parsed = names.map(|name| keys::parse_entry(name, &extension("json")));

    //* Then
    let expected = [0, 42, u64::MAX].map(|number| Some(Seq::new(number)));
    assert_eq!(parsed, expected, "every canonical name should parse");
}

#[test]
fn parse_entry_with_malformed_name_returns_none() {
    //* Given
    let malformed = [
        "42.json",
        "000000000000000000042.json",
        "+0000000000000000042.json",
        "18446744073709551616.json",
        "99999999999999999999.json",
        "01a2bcce-d002-7303-8303-030303030303.json",
        "00000000000000000042",
        "00000000000000000042.JSON",
        "00000000000000000042.txt",
        "sub/00000000000000000042.json",
        "00000000000000000042.json/sub",
    ];

    //* When
    let parsed = malformed.map(|name| keys::parse_entry(name, &extension("json")));

    //* Then
    assert_eq!(parsed, malformed.map(|_| None), "no name should parse");
}

#[test]
fn entry_with_small_number_pads_it_to_twenty_digits() {
    //* Given
    let group = GroupId::new(0x01a2_bcce_d000, [1; 10]);

    //* When
    let key = keys::entry(group, Seq::new(42), &extension("json"));

    //* Then
    let expected = format!("{GROUP}/meta/00000000000000000042.json");
    assert_eq!(key, Path::from(expected), "the stored layout is fixed");
}

#[test]
fn file_with_parquet_extension_writes_the_documented_key() {
    //* Given
    let group = GroupId::new(0x01a2_bcce_d000, [1; 10]);
    let file = FileId::new(0x01a2_bcce_d001, [2; 10]);

    //* When
    let key = keys::file(group, file, &extension("parquet"));

    //* Then
    let expected = format!("{GROUP}/data/{FILE}.parquet");
    assert_eq!(key, Path::from(expected), "the stored layout is fixed");
}

#[test]
fn parse_id_with_other_spelling_of_a_uuid_fails() {
    //* Given
    let spellings = [
        FILE.to_uppercase(),
        FILE.replace('-', ""),
        format!("{{{FILE}}}"),
        format!("urn:uuid:{FILE}"),
        format!(" {FILE}"),
        // The variant of Microsoft's GUIDs, then version 4, then the nil UUID.
        "01a2bcce-d001-7202-c202-020202020202".to_owned(),
        "6f1d3c9e-8a47-4b52-9c0e-2d7a5b8e4f10".to_owned(),
        "00000000-0000-0000-0000-000000000000".to_owned(),
    ];

    //* When
    let accepted = spellings.map(|text| {
        let as_file = text.parse::<FileId>().is_ok();
        (as_file || text.parse::<GroupId>().is_ok()).then_some(text)
    });

    //* Then
    assert_eq!(accepted, [const { None }; 8], "no spelling should parse");
}

#[test]
fn parse_extension_at_the_length_and_alphabet_bounds_succeeds_or_fails() {
    //* Given
    let texts = [
        "a",
        "0123456789abcdef",
        "",
        "0123456789abcdefg",
        "Json",
        "a.b",
        "a/b",
        "é",
    ];

    //* When
    let accepted = texts.map(|text| text.parse::<Extension>().is_ok());

    //* Then
    let expected = [true, true, false, false, false, false, false, false];
    assert_eq!(accepted, expected, "only canonical extensions should parse");
}

#[test]
fn deserialize_id_with_upper_case_text_fails() {
    //* Given
    let json = format!("\"{}\"", FILE.to_uppercase());

    //* When
    let result = serde_json::from_str::<FileId>(&json);

    //* Then
    assert!(result.is_err(), "serde should run the same parser");
}

proptest! {
    #![proptest_config(config())]

    #[test]
    fn parse_id_with_printed_id_returns_it(millis in any::<u64>(), random in any::<[u8; 10]>()) {
        //* Given
        let file = FileId::new(millis, random);
        let group = GroupId::new(millis, random);

        //* When
        let parsed = (
            file.to_string().parse::<FileId>(),
            group.to_string().parse::<GroupId>(),
            serde_json::to_string(&file).and_then(|json| serde_json::from_str::<FileId>(&json)),
            serde_json::to_string(&group).and_then(|json| serde_json::from_str::<GroupId>(&json)),
        );

        //* Then
        prop_assert_eq!(parsed.0.expect("a printed file ID should parse"), file);
        prop_assert_eq!(parsed.1.expect("a printed group ID should parse"), group);
        prop_assert_eq!(parsed.2.expect("a serialized file ID should parse"), file);
        prop_assert_eq!(parsed.3.expect("a serialized group ID should parse"), group);
    }

    // One character away from a canonical text is where a lenient parser would give in. Most
    // edits that keep a hexadecimal digit are another valid ID, so the oracle spells the rule out.
    #[test]
    fn parse_id_with_one_character_changed_accepts_only_canonical_text(
        random in any::<[u8; 10]>(),
        at in 0..36_usize,
        with in prop::sample::select("0123456789abcdefABCDEF-{}g ".chars().collect::<Vec<_>>()),
    ) {
        //* Given
        let mut text = FileId::new(0x01a2_bcce_d001, random).to_string();
        text.replace_range(at..=at, &with.to_string());

        //* When
        let parsed = text.parse::<FileId>();

        //* Then
        let canonical = text.char_indices().all(|(index, char)| match index {
            8 | 13 | 18 | 23 => char == '-',
            14 => char == '7',
            19 => "89ab".contains(char),
            _ => "0123456789abcdef".contains(char),
        });
        prop_assert_eq!(parsed.is_ok(), canonical, "{}", text);
    }
}
