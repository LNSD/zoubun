//! Tables of configured columns: what is in them, and what is asked for them.

use std::sync::Arc;

use arrow_array::Array as _;
use arrow_schema::{
    DataType,
    Field,
    Schema,
};
use zoubun_extractor_evm_rpc::{
    PrepareError,
    RowKind,
    StartError,
    TableConfig,
};
use zoubun_extractor_evm_rpc_testing::{
    node::{
        Ask,
        Fault,
    },
    tables::{
        defaults,
        traces,
        with_columns,
    },
};

use crate::world::{
    Stop,
    World,
    size,
};

const KINDS: [RowKind; 4] = [
    RowKind::Block,
    RowKind::Transaction,
    RowKind::Log,
    RowKind::Trace,
];

fn asked_for_receipts(world: &World) -> bool {
    let asked = world.node.asked();
    asked.iter().any(|ask| matches!(ask, Ask::Receipts(_)))
}

/// Few columns of each kind, some in another order than the default one. The last one has only those
/// that every table has.
fn narrow() -> Vec<TableConfig> {
    vec![
        with_columns(
            "headers",
            RowKind::Block,
            &["block_num", "block_hash", "timestamp", "gas_used", "miner"],
        ),
        with_columns(
            "outcomes",
            RowKind::Transaction,
            &[
                "block_num",
                "block_hash",
                "timestamp",
                "cumulative_gas_used",
                "gas_used",
                "tx_hash",
            ],
        ),
        with_columns(
            "events",
            RowKind::Log,
            &["block_num", "block_hash", "timestamp", "data", "topic1"],
        ),
        with_columns(
            "heights",
            RowKind::Log,
            &["block_num", "block_hash", "timestamp"],
        ),
    ]
}

#[tokio::test(start_paused = true)]
async fn run_with_each_field_alone_stores_the_value_of_that_field() {
    for kind in KINDS {
        // The columns are those of the record, which knows nothing of the catalog.
        let batch = World::new(&[13]).node.chain(|chain| {
            let head = chain.now().block(1).cloned();
            head.expect("there should be a block").batch(kind)
        });
        let schema = batch.schema();
        for (place, field) in schema.fields().iter().enumerate() {
            //* Given
            let column = batch.column(place);
            assert!(
                column.null_count() < column.len(),
                "{field} should have a value"
            );
            for (other, name) in batch.columns().iter().zip(schema.fields()) {
                assert!(
                    name == field || other != column,
                    "{field} should differ from {name}"
                );
            }
            let mut columns = vec!["block_num", "block_hash", "timestamp"];
            if !columns.contains(&field.name().as_str()) {
                columns.push(field.name());
            }
            let mut world = World::new(&[13]);
            world.config.tables = vec![with_columns("alone", kind, &columns)];

            //* When
            world.run_to_head().await;

            //* Then
            world.assert_equals_chain().await;
        }
    }
}

#[tokio::test(start_paused = true)]
async fn run_with_columns_in_another_order_stores_exactly_those() {
    //* Given
    let mut world = World::new(&[2, 6, 3]);
    world.config.tables = narrow();
    world.config.tables.extend(defaults());

    //* When
    world.run_to_head().await;

    //* Then
    world.assert_equals_chain().await;
}

#[tokio::test(start_paused = true)]
async fn run_with_every_kind_of_table_records_the_bounds_of_number_and_time() {
    //* Given
    let mut world = World::new(&[1, 1, 1]);
    world.config.tables.push(traces());

    //* When
    world.run_to_head().await;

    //* Then
    // The first block has no transaction, so only `blocks` has a row for it.
    for (table, first) in world.config.tables.iter().zip([0, 1, 1, 1]) {
        let files = world.bounds(table).await;
        for (column, lowest, highest) in [
            ("block_num", first, 3),
            ("timestamp", nanos(first), nanos(3)),
        ] {
            let ranges = files.iter().map(|bounds| {
                let range = bounds.get(column).and_then(|bounds| bounds.range);
                range.unwrap_or_else(|| panic!("{} should have bounds of {column}", table.name))
            });
            let (lows, highs): (Vec<_>, Vec<_>) = ranges.unzip();
            assert_eq!(
                (lows.into_iter().min(), highs.into_iter().max()),
                (Some(lowest), Some(highest)),
                "for {column} of {}",
                table.name
            );
        }
    }
}

/// The time of a block of the scripted chain.
fn nanos(number: i128) -> i128 {
    (1_700_000_000 + number * 12) * 1_000_000_000
}

#[tokio::test(start_paused = true)]
async fn run_with_replaced_blocks_takes_back_the_rows_of_few_columns() {
    //* Given
    let mut world = World::new(&[1, 2, 3]);
    world.config.tables = narrow();
    let replaced = world.node.chain(|chain| {
        let blocks = [2, 3].map(|number| chain.now().block(number).cloned());
        blocks.map(|block| block.expect("the block should be there"))
    });
    world.run_to_head().await;
    let fork = async {
        // After a restart, which takes back what is not final, and all blocks are read again.
        tokio::time::sleep(std::time::Duration::from_secs(10)).await;
        let before = world.read_every().await;
        world.node.change(|chain| chain.fork(2, &[2, 0, 1]));
        before
    };

    //* When
    let ((), before) = tokio::join!(world.run_to([5; 4]), fork);

    //* Then
    // A retraction that differed from its insertion would leave both in the sum.
    world.assert_equals_chain().await;
    let after = world.read_every().await;
    for ((table, before), after) in world.config.tables.iter().zip(before).zip(after) {
        let rows = replaced
            .iter()
            .map(|block| block.batch(table.kind).num_rows() as i64);
        let taken_back = before.retracted - after.retracted;
        assert_eq!(
            taken_back,
            rows.sum::<i64>(),
            "{} has two blocks replaced",
            table.name
        );
    }
}

#[tokio::test(start_paused = true)]
async fn run_with_a_schema_that_the_catalog_cannot_serve_asks_for_nothing() {
    let time = || {
        let schema = RowKind::Block.schema();
        schema
            .field_with_name("timestamp")
            .expect("there should be a time")
            .clone()
    };
    let number = || Field::new("block_num", DataType::UInt64, false);
    let hash = || Field::new("block_hash", DataType::FixedSizeBinary(32), false);
    let with = |field| vec![number(), hash(), time(), field];
    let cases = [
        (with(Field::new("gas", DataType::UInt64, false)), "'gas'"),
        // A field of a transaction, and not of a block.
        (
            with(Field::new("tx_hash", DataType::FixedSizeBinary(32), false)),
            "'tx_hash'",
        ),
        (
            with(Field::new("gas_used", DataType::Int64, false)),
            "'gas_used'",
        ),
        (
            with(Field::new("gas_used", DataType::UInt64, true)),
            "'gas_used'",
        ),
        (
            with(Field::new(
                "total_difficulty",
                DataType::Decimal128(38, 0),
                false,
            )),
            "'total_difficulty'",
        ),
        (with(number()), "'block_num'"),
        (
            with(Field::new("_weight", DataType::Int64, false)),
            "'_weight'",
        ),
        (vec![hash(), time()], "1 of table wrong must be 'block_num'"),
        (
            vec![number(), time()],
            "2 of table wrong must be 'block_hash'",
        ),
        (
            vec![number(), hash()],
            "3 of table wrong must be 'timestamp'",
        ),
        // All are there, in another order.
        (
            vec![hash(), number(), time()],
            "1 of table wrong must be 'block_num'",
        ),
        (vec![], "no column"),
    ];
    for (fields, column) in cases {
        //* Given
        let mut world = World::new(&[1]);
        let tables = &mut world.config.tables;
        let wrong = TableConfig {
            name: "wrong".parse().expect("the name should be valid"),
            kind: RowKind::Block,
            schema: Arc::new(Schema::new(fields)),
        };
        tables.push(wrong);

        //* When
        let stop = world.run().await;

        //* Then
        let text = stop.describe();
        assert!(
            matches!(stop, Stop::AtStart(StartError::Plan(_))),
            "got {text}"
        );
        assert!(
            text.contains("table wrong") && text.contains(column),
            "got {text}"
        );
        assert_eq!(world.node.asked(), [], "the node is not asked");
        assert!(!world.has_tables().await, "no table is created");
    }
}

#[tokio::test(start_paused = true)]
async fn run_with_no_table_or_one_name_twice_does_not_start() {
    let twice = [defaults(), defaults()].concat();
    let cases = [
        (vec![], "no table"),
        (twice, "table blocks is configured twice"),
    ];
    for (tables, message) in cases {
        //* Given
        let mut world = World::new(&[1]);
        world.config.tables = tables;

        //* When
        let stop = world.run().await;

        //* Then
        let text = stop.describe();
        assert!(
            matches!(stop, Stop::AtStart(StartError::Plan(_))),
            "got {text}"
        );
        assert!(text.contains(message), "got {text}");
        assert_eq!(world.node.asked(), [], "the node is not asked");
    }
}

#[tokio::test(start_paused = true)]
async fn run_with_tables_that_need_no_receipts_does_not_ask_for_them() {
    let blocks = with_columns(
        "some",
        RowKind::Block,
        &["block_num", "block_hash", "timestamp", "gas_used"],
    );
    let transactions = ["block_num", "block_hash", "timestamp", "from", "value"];
    let transactions = with_columns("some", RowKind::Transaction, &transactions);
    for (table, whole) in [(blocks, false), (transactions, true)] {
        //* Given
        let mut world = World::new(&[1, 2, 3, 1]);
        world.node.change(|chain| chain.finalize(2));
        world.config.tables = vec![table];

        //* When
        world.run_to_head().await;

        //* Then
        world.assert_equals_chain().await;
        assert!(!asked_for_receipts(&world), "no column is in a receipt");
        assert_eq!(
            world.node.asked_whole_transactions(),
            whole,
            "only a table of transactions needs whole ones"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn run_with_several_blocks_per_request_and_no_receipts_stores_each_block() {
    let blocks = ["block_num", "block_hash", "timestamp", "gas_used"];
    let transactions = ["block_num", "block_hash", "timestamp", "tx_hash", "value"];
    let cases = [
        with_columns("some", RowKind::Block, &blocks),
        with_columns("some", RowKind::Transaction, &transactions),
    ];
    for table in cases {
        //* Given
        let mut world = World::new(&[1; 12]);
        world.node.change(|chain| chain.finalize(12));
        world.config.backfill.request_blocks = size(3);
        world.config.tables = vec![table];

        //* When
        world.run_to_head().await;

        //* Then
        world.assert_equals_chain().await;
        assert!(!asked_for_receipts(&world), "no column is in a receipt");
        let asked = world.node.asked();
        for number in 0..12 {
            let times = asked.iter().filter(|ask| **ask == Ask::Block(number));
            assert_eq!(times.count(), 1, "block {number} is asked for once");
        }
    }
}

#[tokio::test(start_paused = true)]
async fn run_with_logs_of_few_columns_reads_receipts_of_another_block_again() {
    //* Given
    let mut world = World::new(&[1, 2, 3]);
    let columns = ["block_num", "block_hash", "timestamp"];
    world.config.tables = vec![with_columns("heights", RowKind::Log, &columns)];
    world.node.fail(Ask::Receipts(2), 2, Fault::OtherReceipts);

    //* When
    world.run_to_head().await;

    //* Then
    world.assert_equals_chain().await;
    let asked = world.node.asked().into_iter();
    let times = asked.filter(|ask| *ask == Ask::Receipts(2)).count();
    assert_eq!(times, 3, "both wrong answers are refused");
    assert!(
        !world.node.asked_whole_transactions(),
        "the hashes are enough"
    );
}

#[tokio::test(start_paused = true)]
async fn run_with_another_schema_than_the_stored_one_leaves_the_table() {
    //* Given
    let mut world = World::new(&[1, 2]);
    world.run_to_head().await;
    let before = world.read_all().await;
    let columns = ["block_num", "block_hash", "timestamp", "address"];
    world.config.tables[2] = with_columns("logs", RowKind::Log, &columns);

    //* When
    let stop = world.run().await;

    //* Then
    let text = stop.describe();
    assert!(
        text.contains("extraction of logs did not start"),
        "got {text}"
    );
    assert!(text.contains("The declared schema is"), "got {text}");
    let err = stop.prepare_error();
    assert!(matches!(err, PrepareError::Create(_)), "got {err:?}");
    world.config.tables = defaults();
    assert_eq!(world.read_all().await, before, "nothing is written");
}
