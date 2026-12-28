//! Conformance of the writer: random chunks on the filesystem and on its model.
//!
//! The input must reach a small file on a free and on a taken ID, a file of several parts on both,
//! empty chunks, and chunks that span parts.

use std::{
    cell::RefCell,
    collections::BTreeSet,
    num::NonZeroUsize,
};

use bytes::Bytes;
use proptest::{
    prelude::*,
    test_runner::{
        RngSeed,
        TestError,
        TestRunner,
    },
};

use super::backends::{
    backends,
    extension,
    file,
    group,
};
use crate::{
    Vfs,
    data::{
        CreateError,
        FileWrite as _,
        WriterOptions,
    },
    model::Namespace,
};

const SITUATIONS: [&str; 6] = [
    "a chunk that spans parts",
    "a large file on a free ID",
    "a large file on a taken ID",
    "a small file on a free ID",
    "a small file on a taken ID",
    "an empty chunk",
];

/// The files written one after the other: which ID, and the lengths of the chunks.
type Input = Vec<(u8, Vec<usize>)>;

#[test]
fn writer_with_random_chunks_matches_the_model() {
    //* Given
    let mut runner = TestRunner::new(ProptestConfig {
        cases: 256,
        rng_seed: RngSeed::Fixed(33),
        failure_persistence: None,
        ..ProptestConfig::default()
    });
    let input = (
        prop::collection::vec((0..2_u8, prop::collection::vec(0..10_usize, 0..6)), 0..6),
        1..5_usize,
        1..4_usize,
    );
    let reached = RefCell::new(BTreeSet::new());

    //* When
    let result = runner.run(
        &input,
        |(writes, part_size, max_in_flight): (Input, _, _)| {
            let non_zero = |n| NonZeroUsize::new(n).expect("the range should exclude zero");
            let options = WriterOptions {
                part_size: non_zero(part_size),
                max_in_flight: non_zero(max_in_flight),
            };
            futures::executor::block_on(async {
                for backend in backends().await {
                    let kind = extension("parquet");
                    let files = Vfs::new(backend).files(group(1), kind.clone());
                    let mut model = Namespace::default();
                    let mut next = 0_u8;
                    for (id, chunks) in &writes {
                        let mut writer = files.writer_with(file(*id), options);
                        let mut content = Vec::new();
                        for len in chunks {
                            let chunk: Vec<u8> =
                                (0..*len).map(|n| next.wrapping_add(n as u8)).collect();
                            next = next.wrapping_add(*len as u8);
                            content.extend_from_slice(&chunk);
                            let accepted = writer.write(chunk.into()).await;
                            prop_assert!(accepted.is_ok(), "{accepted:?}");
                        }
                        let taken = model.open(group(1), &kind, file(*id)).is_ok();
                        let small = content.len() < part_size;
                        reached.borrow_mut().insert(match (small, taken) {
                            (true, false) => "a small file on a free ID",
                            (true, true) => "a small file on a taken ID",
                            (false, false) => "a large file on a free ID",
                            (false, true) => "a large file on a taken ID",
                        });
                        if chunks.contains(&0) {
                            reached.borrow_mut().insert("an empty chunk");
                        }
                        if chunks.iter().any(|len| *len > part_size) {
                            reached.borrow_mut().insert("a chunk that spans parts");
                        }

                        let real = writer.close().await;
                        let content = Bytes::from(content);
                        let expected =
                            model.write(group(1), &kind, file(*id), content, options.part_size);
                        match (&real, &expected) {
                            (Ok(real), Ok(expected)) => prop_assert_eq!(real.size, expected.size),
                            (
                                Err(CreateError::AlreadyExists(_)),
                                Err(CreateError::AlreadyExists(_)),
                            ) => {}
                            _ => prop_assert!(false, "{real:?} is not {expected:?}"),
                        }
                        let opened = files.open(file(*id)).await.expect("the file should exist");
                        let stored = opened.read().await.expect("the file should be readable");
                        let expected = model.read(group(1), &kind, file(*id));
                        prop_assert_eq!(stored, expected.expect("the model should hold the file"));
                    }
                }
                Ok(())
            })
        },
    );

    //* Then
    if let Err(TestError::Fail(reason, input)) = result {
        panic!("{reason}\nminimal failing input: {input:#?}");
    }
    let every = BTreeSet::from(SITUATIONS);
    assert_eq!(reached.into_inner(), every, "every situation is needed");
}
