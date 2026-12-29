# The fields

What a column can be filled with, for each [kind of row](RowKind). The name, the type and whether it
can be null are what a schema has to state. Tables are stored, so a change to one of them is a change
to the format of existing files. A field that the block supplies comes with `eth_getBlockByNumber`,
one that the receipts supply with `eth_getBlockReceipts`, and one that the traces supply with
`trace_block`.

A column is null only where the chain has no value: a field of a later upgrade in an older block, or
a field that other kinds of transaction have. An empty list or empty bytes are a value.

Every kind of row begins with `block_num`, `block_hash` and `timestamp`, which are the shared columns
of [`zoubun_schema::block`]. Every schema has to begin with them too. So a row of any table says which
block it belongs to, also when two blocks have one number.

There are no fields for the withdrawals of a block, for the headers of its uncles, for the bloom
filter of a receipt, or for what the transactions of only some networks have, such as deposits of a
rollup.

These fields differ from the EVM schema of zoubun's predecessor:

- The three shared columns come first and in one order. There, `blocks` began with `block_num` and
  `timestamp`, and the other tables with `block_hash`.
- The hash of a block is `block_hash` in every table. There it was `hash` in `blocks`.
- A block also has `size`, `ommers` and `tx_count`.
- A transaction also has `cumulative_gas_used`, `effective_gas_price`, `contract_address`,
  `blob_gas_used` and `blob_gas_price`.

## A block

| Field | Type | Null | Supplied by | |
|---|---|---|---|---|
| `block_num` | UInt64 | no | block | The height of the block. |
| `block_hash` | FixedSizeBinary(32) | no | block | The hash of the block itself. |
| `timestamp` | Timestamp(ns, "UTC") | no | block | When the block was produced. |
| `parent_hash` | FixedSizeBinary(32) | no | block | The hash of the block before it. |
| `ommers_hash` | FixedSizeBinary(32) | no | block | The hash of the list of uncles. |
| `miner` | FixedSizeBinary(20) | no | block | The account that receives the fees. |
| `state_root` | FixedSizeBinary(32) | no | block | The root of the state after the block. |
| `transactions_root` | FixedSizeBinary(32) | no | block | The root of the transactions. |
| `receipt_root` | FixedSizeBinary(32) | no | block | The root of the receipts. |
| `logs_bloom` | Binary | no | block | The bloom filter over the logs, 256 bytes. |
| `difficulty` | Decimal128(38, 0) | no | block | The difficulty. Zero since proof of stake. |
| `total_difficulty` | Decimal128(38, 0) | yes | block | The sum of the difficulties up to the block. Null if the node does not report it. |
| `gas_limit` | UInt64 | no | block | The most gas the block may use. |
| `gas_used` | UInt64 | no | block | The gas its transactions used. |
| `extra_data` | Binary | no | block | Bytes the producer chose. |
| `mix_hash` | FixedSizeBinary(32) | no | block | The proof-of-work mix, or the random value of the beacon chain since proof of stake. |
| `nonce` | UInt64 | no | block | The proof-of-work nonce. The chain holds 8 bytes, read here as a big-endian number. |
| `base_fee_per_gas` | Decimal128(38, 0) | yes | block | The base fee in wei. Null before London. |
| `withdrawals_root` | FixedSizeBinary(32) | yes | block | The root of the withdrawals. Null before Shanghai. |
| `blob_gas_used` | UInt64 | yes | block | The blob gas its transactions used. Null before Cancun. |
| `excess_blob_gas` | UInt64 | yes | block | The blob gas above the target, carried from block to block. Null before Cancun. |
| `parent_beacon_root` | FixedSizeBinary(32) | yes | block | The root of the parent beacon block. Null before Cancun. |
| `requests_hash` | FixedSizeBinary(32) | yes | block | The hash of the requests to the beacon chain. Null before Prague. |
| `size` | UInt64 | yes | block | The size of the encoded block in bytes. Null if the node does not report it. |
| `ommers` | list of FixedSizeBinary(32) | no | block | The hashes of the uncles. Empty if there are none. |
| `tx_count` | UInt32 | no | block | How many transactions the block has. |

## A transaction

| Field | Type | Null | Supplied by | |
|---|---|---|---|---|
| `block_num` | UInt64 | no | block | The height of the block that holds the transaction. |
| `block_hash` | FixedSizeBinary(32) | no | block | The hash of that block. |
| `timestamp` | Timestamp(ns, "UTC") | no | block | When that block was produced. |
| `tx_index` | UInt32 | no | block | The position in the block, from 0. |
| `tx_hash` | FixedSizeBinary(32) | no | block | The hash of the transaction. |
| `to` | FixedSizeBinary(20) | yes | block | The account called. Null if the transaction creates a contract. |
| `nonce` | UInt64 | no | block | How many transactions the sender sent before. |
| `gas_price` | Decimal128(38, 0) | yes | block | The price per gas in wei, as the node reports it. Null if it reports none. |
| `gas_limit` | UInt64 | no | block | The most gas the transaction may use. |
| `value` | Utf8 | no | block | The wei sent to the account called. |
| `input` | Binary | no | block | The call data, or the code that creates the contract. |
| `r` | FixedSizeBinary(32) | no | block | The `r` of the signature, as a big-endian number. |
| `s` | FixedSizeBinary(32) | no | block | The `s` of the signature, as a big-endian number. |
| `v_parity` | Boolean | no | block | Whether the `y` of the signature is odd. |
| `chain_id` | UInt64 | yes | block | The chain the signature is for. Null if it is valid on any chain, as before EIP-155. |
| `gas_used` | UInt64 | no | receipts | The gas the transaction used. |
| `type` | Int32 | no | block | The EIP-2718 type. 0 for a legacy transaction. |
| `max_fee_per_gas` | Decimal128(38, 0) | yes | block | The most wei per gas in total. Null before EIP-1559 types. |
| `max_priority_fee_per_gas` | Decimal128(38, 0) | yes | block | The most wei per gas for the producer. Null before EIP-1559 types. |
| `max_fee_per_blob_gas` | Decimal128(38, 0) | yes | block | The most wei per blob gas. Null unless the transaction carries blobs. |
| `from` | FixedSizeBinary(20) | no | block | The sender. |
| `status` | Boolean | yes | receipts | Whether the transaction succeeded. Null before Byzantium, whose receipts have `state_root` in its place and do not tell. |
| `state_root` | FixedSizeBinary(32) | yes | receipts | The root of the state after the transaction. Null since Byzantium. |
| `access_list` | list of [`AccessListItem`](nested::AccessListItem) | yes | block | The storage declared in advance. Null if the type has no such list. |
| `blob_versioned_hashes` | list of FixedSizeBinary(32) | yes | block | The versioned hashes of the blobs. Null if the type has no such list. |
| `authorization_list` | list of [`Authorization`](nested::Authorization) | yes | block | The delegations of EIP-7702. Null if the type has no such list. |
| `cumulative_gas_used` | UInt64 | no | receipts | The gas used in the block up to and including the transaction. |
| `effective_gas_price` | Decimal128(38, 0) | yes | receipts | The wei per gas that the sender paid. Null if the node does not report it. |
| `contract_address` | FixedSizeBinary(20) | yes | receipts | The contract that the transaction created. Null if it creates none. |
| `blob_gas_used` | UInt64 | yes | receipts | The blob gas the transaction used. Null unless it carries blobs. |
| `blob_gas_price` | Decimal128(38, 0) | yes | receipts | The price per blob gas in wei, as the node reports it. Null if it reports none. Some nodes report one for every transaction, so `blob_gas_used` or `type` tells which carry blobs. |

## A log

A table of logs always needs the receipts, whatever its columns are.

| Field | Type | Null | Supplied by | |
|---|---|---|---|---|
| `block_num` | UInt64 | no | block | The height of the block that holds the log. |
| `block_hash` | FixedSizeBinary(32) | no | block | The hash of that block. |
| `timestamp` | Timestamp(ns, "UTC") | no | block | When that block was produced. |
| `tx_hash` | FixedSizeBinary(32) | no | receipts | The hash of the transaction that emitted the log. |
| `tx_index` | UInt32 | no | receipts | The position of that transaction in the block, from 0. |
| `log_index` | UInt32 | no | receipts | The position of the log in the block, not in the transaction, from 0. |
| `address` | FixedSizeBinary(20) | no | receipts | The contract that emitted the log. |
| `topic0` | FixedSizeBinary(32) | yes | receipts | The first topic: the hash of the event signature, unless the event is anonymous. |
| `topic1` | FixedSizeBinary(32) | yes | receipts | The second topic. |
| `topic2` | FixedSizeBinary(32) | yes | receipts | The third topic. |
| `topic3` | FixedSizeBinary(32) | yes | receipts | The fourth topic. |
| `data` | Binary | no | receipts | The arguments that are not topics, ABI-encoded. |

## A trace

One row for each entry in the answer of `trace_block`, in its order. A table of traces always needs that
call, whatever its columns are, and not every node [serves it](crate#what-traces-need).

| Field | Type | Null | Supplied by | |
|---|---|---|---|---|
| `block_num` | UInt64 | no | block | The height of the block that holds the entry. |
| `block_hash` | FixedSizeBinary(32) | no | block | The hash of that block. |
| `timestamp` | Timestamp(ns, "UTC") | no | block | When that block was produced. |
| `tx_hash` | FixedSizeBinary(32) | yes | traces | The hash of the transaction. Null for a reward. |
| `tx_index` | UInt32 | yes | traces | The position of that transaction in the block, from 0. Null for a reward. |
| `trace_index` | UInt32 | no | traces | The position of the entry in the answer for the block, from 0. |
| `trace_address` | list of UInt32 | no | traces | The path from the top entry of the transaction. Empty at the top. |
| `subtraces` | UInt32 | no | traces | How many entries are directly under this one. |
| `type` | Utf8 | no | traces | `call`, `create`, `suicide` or `reward`. A self-destruct is `suicide`, whatever the node calls it. |
| `call_type` | Utf8 | yes | traces | The kind of call, such as `call`, `delegatecall` or `staticcall`. Null unless it is a call. |
| `from` | FixedSizeBinary(20) | yes | traces | The caller, the creator, or the contract that self-destructs. Null for a reward. |
| `to` | FixedSizeBinary(20) | yes | traces | The account called, the one that gets the refund, or the author that is rewarded. Null for a create. |
| `value` | Utf8 | no | traces | The wei sent, endowed, refunded or rewarded. It moved only if `status` is true, and a `delegatecall` moves none. |
| `gas` | UInt64 | yes | traces | The gas given. Null for a self-destruct and a reward. |
| `gas_used` | UInt64 | yes | traces | The gas used. Null if the node reports no result. |
| `input` | Binary | yes | traces | The call data. Null unless it is a call. |
| `init` | Binary | yes | traces | The code that creates the contract. Null unless it is a create. |
| `output` | Binary | yes | traces | The bytes returned, also by an entry that reverted. Null if the node reports none. |
| `code` | Binary | yes | traces | The code of the contract created. Null if the node reports none. |
| `created_address` | FixedSizeBinary(20) | yes | traces | The contract created. Null if the node reports none. |
| `creation_method` | Utf8 | yes | traces | The instruction that created it, such as `create` or `create2`. Null if the node does not report it. |
| `reward_type` | Utf8 | yes | traces | What the reward is for, such as `block` or `uncle`. Null unless it is a reward. |
| `error` | Utf8 | yes | traces | The text of the node for why the entry failed. Null also where only an entry above it failed. |
| `status` | Boolean | no | traces | Whether the entry lasted: neither it nor an entry above it in the transaction has an `error`. For a reward, whether it has none itself. |
