use std::sync::Arc;

use datafusion::{
    datasource::{
        physical_plan::{
            FileScanConfigBuilder,
            ParquetSource,
        },
        source::DataSourceExec,
    },
    physical_plan::collect,
    prelude::SessionContext,
};
use zoubun_table_zail::entry::FIRST;

use super::shared::{
    Recording,
    transfers_with,
};
use crate::zail::{
    placeholder,
    reader::{
        TableReaders,
        partitioned,
    },
};

#[tokio::test]
async fn collect_with_the_reader_of_the_table_never_calls_the_registered_store() {
    //* Given
    let backend = Arc::new(Recording::default());
    let table = transfers_with(&backend, &[&[(103, "alice", 5, 1), (104, "bob", 2, 1)]]).await;
    let files = table
        .files(FIRST, table.head())
        .expect("the head should exist");
    let [file] = files.as_slice() else {
        panic!("the table should have one file");
    };
    let expected = table.read(file).await.expect("the file should be readable");
    let table = Arc::new(table);
    let source = ParquetSource::new(Arc::clone(table.schema()))
        .with_parquet_file_reader_factory(Arc::new(TableReaders(Arc::clone(&table))));
    let config = FileScanConfigBuilder::new(placeholder::URL.clone(), Arc::new(source))
        .with_file(partitioned(file.clone()))
        .build();
    let session = SessionContext::new();
    let registered = Arc::new(Recording::default());
    let store = Arc::clone(&registered);
    session.register_object_store((*placeholder::URL).as_ref(), store);
    backend.take();

    //* When
    let result = collect(DataSourceExec::from_data_source(config), session.task_ctx()).await;

    //* Then
    let batches = result.expect("the scan should succeed");
    assert_eq!(
        batches, expected,
        "the rows and the schema should be the file's"
    );
    assert_eq!(
        registered.take(),
        Vec::<String>::new(),
        "no call is allowed"
    );
    assert!(!backend.take().is_empty(), "the filesystem should be read");
}
