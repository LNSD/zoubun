//! One row with every value set, at the limits of its type, and one with every null.

use ruint::aliases::U256;
use zoubun_schema::{
    block::{
        Address,
        BlockHash,
        BlockNum,
        Digest,
        Timestamp,
        TxHash,
        Word,
    },
    typed_arrow::List,
};

use crate::{
    numeric::{
        Quantity,
        Uint256,
    },
    records::{
        AccessListItem,
        Authorization,
        Block,
        Log,
        Transaction,
    },
};

pub fn blocks() -> Vec<Block> {
    let full = Block {
        block_num: BlockNum::new(u64::MAX),
        timestamp: Timestamp::from_unix_nanos(i64::MAX),
        hash: BlockHash::new([1; 32]),
        parent_hash: BlockHash::new([2; 32]),
        ommers_hash: Digest::new([3; 32]),
        miner: Address::new([4; 20]),
        state_root: Digest::new([5; 32]),
        transactions_root: Digest::new([6; 32]),
        receipt_root: Digest::new([7; 32]),
        logs_bloom: vec![8; 256],
        difficulty: Quantity::MAX,
        total_difficulty: Some(Quantity::MAX),
        gas_limit: u64::MAX,
        gas_used: u64::MAX - 1,
        extra_data: vec![9; 32],
        mix_hash: Digest::new([10; 32]),
        nonce: u64::MAX,
        base_fee_per_gas: Some(quantity(7)),
        withdrawals_root: Some(Digest::new([11; 32])),
        blob_gas_used: Some(u64::MAX),
        excess_blob_gas: Some(0),
        parent_beacon_root: Some(Digest::new([12; 32])),
        requests_hash: Some(Digest::new([13; 32])),
    };
    let frontier = Block {
        block_num: BlockNum::new(0),
        timestamp: Timestamp::from_unix_nanos(0),
        difficulty: quantity(0),
        total_difficulty: None,
        extra_data: vec![],
        base_fee_per_gas: None,
        withdrawals_root: None,
        blob_gas_used: None,
        excess_blob_gas: None,
        parent_beacon_root: None,
        requests_hash: None,
        ..full.clone()
    };
    vec![full, frontier]
}

pub fn transactions() -> Vec<Transaction> {
    let full = Transaction {
        block_hash: BlockHash::new([1; 32]),
        block_num: BlockNum::new(u64::MAX),
        timestamp: Timestamp::from_unix_nanos(i64::MAX),
        tx_index: u32::MAX,
        tx_hash: TxHash::new([2; 32]),
        to: Some(Address::new([3; 20])),
        nonce: u64::MAX,
        gas_price: Some(Quantity::MAX),
        gas_limit: u64::MAX,
        value: Uint256::new(U256::MAX),
        input: vec![0, 255],
        r: Word::new([4; 32]),
        s: Word::new([5; 32]),
        v_parity: true,
        chain_id: Some(u64::MAX),
        gas_used: u64::MAX - 1,
        tx_type: 4,
        max_fee_per_gas: Some(quantity(3)),
        max_priority_fee_per_gas: Some(quantity(2)),
        max_fee_per_blob_gas: Some(quantity(1)),
        from: Address::new([6; 20]),
        status: Some(false),
        state_root: Some(Digest::new([7; 32])),
        access_list: Some(List::new(vec![
            AccessListItem {
                address: Address::new([8; 20]),
                storage_keys: List::new(vec![Word::new([9; 32]), Word::new([10; 32])]),
            },
            AccessListItem {
                address: Address::new([11; 20]),
                storage_keys: List::new(vec![]),
            },
        ])),
        blob_versioned_hashes: Some(List::new(vec![Digest::new([12; 32])])),
        authorization_list: Some(List::new(vec![Authorization {
            chain_id: Uint256::new(U256::MAX),
            address: Address::new([13; 20]),
            nonce: u64::MAX,
            y_parity: u8::MAX,
            r: Word::new([14; 32]),
            s: Word::new([15; 32]),
        }])),
    };
    let empty_lists = Transaction {
        status: Some(true),
        state_root: None,
        access_list: Some(List::new(vec![])),
        blob_versioned_hashes: Some(List::new(vec![])),
        authorization_list: Some(List::new(vec![])),
        ..full.clone()
    };
    let frontier = Transaction {
        tx_index: 0,
        to: None,
        gas_price: None,
        value: Uint256::new(U256::ZERO),
        input: vec![],
        v_parity: false,
        chain_id: None,
        tx_type: 0,
        max_fee_per_gas: None,
        max_priority_fee_per_gas: None,
        max_fee_per_blob_gas: None,
        status: None,
        access_list: None,
        blob_versioned_hashes: None,
        authorization_list: None,
        ..full.clone()
    };
    // The rows with lists surround the one without, so a wrong offset shifts the last.
    vec![full.clone(), frontier, empty_lists, full]
}

pub fn logs() -> Vec<Log> {
    let full = Log {
        block_hash: BlockHash::new([1; 32]),
        block_num: BlockNum::new(u64::MAX),
        timestamp: Timestamp::from_unix_nanos(i64::MAX),
        tx_hash: TxHash::new([2; 32]),
        tx_index: u32::MAX,
        log_index: u32::MAX - 1,
        address: Address::new([3; 20]),
        topic0: Some(Word::new([4; 32])),
        topic1: Some(Word::new([5; 32])),
        topic2: Some(Word::new([6; 32])),
        topic3: Some(Word::new([7; 32])),
        data: vec![0, 255],
    };
    let anonymous = Log {
        topic0: None,
        topic1: None,
        topic2: None,
        topic3: None,
        data: vec![],
        ..full.clone()
    };
    vec![full, anonymous]
}

fn quantity(number: u64) -> Quantity {
    U256::from(number)
        .try_into()
        .expect("a u64 should be in range")
}
