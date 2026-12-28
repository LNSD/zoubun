//! A small source for the tests: named entries with rows, and the output of a reader as text.

use std::{
    num::NonZeroUsize,
    sync::Arc,
};

use arrow_array::{
    Int64Array,
    RecordBatch,
    StringArray,
    cast::AsArray as _,
    types::Int64Type,
};
use arrow_schema::{
    DataType,
    Field,
    Schema,
    SchemaRef,
};
use futures::FutureExt as _;

use crate::ring::{
    Change,
    Item,
    Length,
    Link,
    Options,
    Reader,
    Released,
    Settled,
    Start,
    Writer,
    open,
};

/// An entry called `name` that comes after the one called `parent`.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Named {
    pub name: &'static str,
    pub parent: &'static str,
}

impl Link for Named {
    fn follows(&self, parent: &Self) -> bool {
        self.parent == parent.name
    }

    fn same_parent(&self, other: &Self) -> bool {
        self.parent == other.parent
    }
}

pub fn entry(name: &'static str, parent: &'static str) -> Named {
    Named { name, parent }
}

pub fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![Field::new("row", DataType::Utf8, false)]))
}

/// Rows that name their entry, so that a retraction shows whose rows it has.
pub fn rows(values: &[&str]) -> RecordBatch {
    let column = StringArray::from(values.to_vec());
    RecordBatch::try_new(schema(), vec![Arc::new(column)]).expect("one column should be valid")
}

/// Two rows that no other entry has.
pub fn rows_of(link: &Named) -> Option<RecordBatch> {
    Some(rows(&[link.name, &format!("{}'", link.name)]))
}

/// An entry with its rows, for a replacement.
pub fn full(name: &'static str, parent: &'static str) -> (Named, Option<RecordBatch>) {
    let link = entry(name, parent);
    let rows = rows_of(&link);
    (link, rows)
}

pub fn options(length: usize, readers: usize) -> Options {
    Options {
        length: Length::try_from(length).expect("the length should be 2 or more"),
        schema: schema(),
        readers: NonZeroUsize::new(readers).expect("a ring should have a reader"),
    }
}

/// A ring after an entry that the readers have already.
pub fn resumed(
    length: usize,
    readers: usize,
    start: &'static str,
) -> (Writer<Named>, Vec<Reader<Named>>) {
    let released = Released {
        link: entry(start, "?"),
        kind: Settled::Reported,
    };
    open(&options(length, readers), Start::Resumed(released)).expect("the schema should be valid")
}

/// Appends entries with rows, all of which must have room.
pub fn append(writer: &mut Writer<Named>, entries: &[(&'static str, &'static str)]) {
    for (name, parent) in entries {
        let (link, rows) = full(name, parent);
        let appended = writer.append(link, rows).now_or_never();
        appended
            .expect("there should be room")
            .expect("the entry should be next");
    }
}

/// Replaces what comes after the parent of the first entry. Returns whether all of it had room.
pub fn replace(writer: &mut Writer<Named>, entries: Vec<(Named, Option<RecordBatch>)>) -> bool {
    let first = entries[0].0.clone();
    let parent = writer.find(&first).now_or_never();
    let parent = parent
        .expect("no replacement should be under way")
        .expect("there should be a reader")
        .expect("the parent should be live");
    match parent.replace(entries).now_or_never() {
        Some(result) => {
            result.expect("the replacement should be taken");
            true
        }
        None => false,
    }
}

/// Takes the output for `entries` entries, or for as many as there are.
///
/// `+A` and `-A` are the rows of `A` added and taken back, `+A()` has no rows, and `|A<S` closes `A`
/// with `S` released, as `<S?` if that is only assumed.
pub fn read(reader: &mut Reader<Named>, entries: usize) -> String {
    let mut output = Vec::new();
    let mut boundaries = 0;
    while boundaries < entries
        && let Some(item) = reader.next().now_or_never()
    {
        let item = item.expect("the links should be sound");
        let Some(item) = item else {
            output.push("end".to_owned());
            break;
        };
        if matches!(item, Item::Boundary(_)) {
            boundaries += 1;
        }
        output.push(text(&item));
    }
    output.join(" ")
}

pub fn read_all(reader: &mut Reader<Named>) -> String {
    read(reader, usize::MAX)
}

fn text(item: &Item<Named>) -> String {
    match item {
        Item::Delta(delta) => {
            let (sign, weight) = match delta.change() {
                Change::Insert => ('+', 1),
                Change::Retract => ('-', -1),
            };
            let name = delta.link().name;
            let Some(batch) = delta.rows() else {
                return format!("{sign}{name}()");
            };
            let weights = batch.column(1).as_primitive::<Int64Type>();
            assert_eq!(
                weights,
                &Int64Array::from_value(weight, batch.num_rows()),
                "every weight of {name} should be {weight}"
            );
            let expected = rows_of(delta.link()).expect("a named entry should have rows");
            assert_eq!(
                batch.column(0),
                expected.column(0),
                "the rows should be those of {name}"
            );
            format!("{sign}{name}")
        }
        Item::Boundary(boundary) => {
            let assumed = match boundary.released.kind {
                Settled::Reported => "",
                Settled::Assumed => "?",
            };
            let (closed, released) = (boundary.closed.name, boundary.released.link.name);
            format!("|{closed}<{released}{assumed}")
        }
    }
}
