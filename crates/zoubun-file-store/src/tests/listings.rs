//! Listings: where they start, and that a name nobody can read ends them.

use std::sync::Arc;

use bytes::Bytes;
use futures::{
    StreamExt as _,
    TryStreamExt as _,
};

use super::backends::{
    backends,
    extension,
    file,
    group,
    place,
};
use crate::{
    Vfs,
    meta::{
        ListError,
        Seq,
    },
};

#[tokio::test]
async fn seqs_with_malformed_name_ends_in_foreign() {
    for name in [
        "42.json",
        "99999999999999999999.json",
        "01a2bcce-d002-7303-8303-030303030303.json",
        "00000000000000000043.txt",
        "00000000000000000043.json/nested",
    ] {
        for backend in backends().await {
            //* Given
            place(&backend, &format!("{}/meta/{name}", group(1))).await;
            let catalog = Vfs::new(backend).catalog(group(1), extension("json"));
            for seq in [41, 42, u64::MAX] {
                catalog
                    .publish(Seq::new(seq), Bytes::new())
                    .await
                    .expect("the number should be free");
            }

            //* When
            let items = catalog.seqs().collect::<Vec<_>>().await;

            //* Then
            assert!(
                matches!(items.last(), Some(Err(ListError::Foreign { name: found })) if found == name),
                "the listing should end at '{name}': {items:?}"
            );
            let errors = items.iter().filter(|item| item.is_err()).count();
            assert_eq!(errors, 1, "nothing should follow the error: {items:?}");
        }
    }
}

#[tokio::test]
async fn list_with_malformed_name_ends_in_foreign() {
    for name in [
        "01A2BCCE-D001-7202-8202-020202020202.parquet",
        "6f1d3c9e-8a47-4b52-9c0e-2d7a5b8e4f10.parquet",
        "01a2bcce-d001-7202-8202-020202020202",
        "01a2bcce-d001-7202-8202-020202020202.PARQUET",
        "sub/01a2bcce-d001-7202-8202-020202020202.parquet",
    ] {
        for backend in backends().await {
            //* Given
            place(&backend, &format!("{}/data/{name}", group(1))).await;
            let catalog = Vfs::new(backend).catalog(group(1), extension("json"));

            //* When
            let result = catalog.list().try_collect::<Vec<_>>().await;

            //* Then
            assert!(
                matches!(&result, Err(ListError::Foreign { name: found }) if found == name),
                "the listing should fail on '{name}': {result:?}"
            );
        }
    }
}

#[tokio::test]
async fn groups_with_malformed_top_level_name_ends_in_foreign() {
    for (key, name) in [
        ("stray.json", "stray.json"),
        ("tables/data/stray.parquet", "tables"),
    ] {
        for backend in backends().await {
            //* Given
            place(&backend, key).await;
            let vfs = Vfs::new(backend);

            //* When
            let result = vfs.groups().try_collect::<Vec<_>>().await;

            //* Then
            assert!(
                matches!(&result, Err(ListError::Foreign { name: found }) if found == name),
                "the listing should fail on '{name}': {result:?}"
            );
        }
    }
}

#[tokio::test]
async fn seqs_after_at_the_ends_of_the_range_returns_only_higher_numbers() {
    for backend in backends().await {
        //* Given
        let catalog = Vfs::new(backend).catalog(group(1), extension("json"));
        // 9 and 10 sort the other way round as unpadded text.
        for seq in [0, 9, 10, u64::MAX] {
            catalog
                .publish(Seq::new(seq), Bytes::new())
                .await
                .expect("the number should be free");
        }
        let offsets = [0, 9, 11, u64::MAX].map(Seq::new);

        //* When
        let listings = futures::future::join_all(
            offsets.map(|seq| catalog.seqs_after(seq).try_collect::<Vec<_>>()),
        )
        .await;

        //* Then
        let above = listings.into_iter().map(|listing| {
            let mut seqs = listing.expect("the listing should end cleanly");
            seqs.sort();
            seqs.into_iter().map(Seq::get).collect::<Vec<_>>()
        });
        let expected = [
            vec![9, 10, u64::MAX],
            vec![10, u64::MAX],
            vec![u64::MAX],
            vec![],
        ];
        assert!(
            above.eq(expected),
            "only numbers above the offset are listed"
        );
    }
}

#[tokio::test]
async fn list_with_second_group_under_the_root_returns_only_its_own() {
    for backend in backends().await {
        //* Given
        let vfs = Vfs::new(Arc::clone(&backend));
        for n in [1, 2] {
            vfs.files(group(n), extension("parquet"))
                .create(file(n), Bytes::new())
                .await
                .expect("the file should be new");
        }
        let catalog = vfs.catalog(group(1), extension("json"));

        //* When
        let entries = catalog.list().try_collect::<Vec<_>>().await;

        //* Then
        let entries = entries.expect("the listing should end cleanly");
        let found = entries.iter().map(|entry| entry.file).collect::<Vec<_>>();
        assert_eq!(found, [file(1)], "the other group should not be listed");
    }
}
