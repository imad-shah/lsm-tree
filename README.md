# LSM Tree

A persistent key-value storage engine built from scratch in Rust, using a [Log-Structured Merge (LSM) tree](https://en.wikipedia.org/wiki/Log-structured_merge-tree) architecture.

Every write gets a sequence number and is kept as a new version, so reads can see the latest data or the data as of an earlier sequence number ([MVCC](https://en.wikipedia.org/wiki/Multiversion_concurrency_control)).

## File Structure

```text
.
├── Cargo.toml
├── Cargo.lock
├── README.md
├── decisions/
└── src/
    ├── lib.rs         # module declarations
    ├── checksum.rs    # crc32c
    ├── codec.rs       # reads and writes length-prefixed bytes, reads numbers
    │
    ├── engine.rs      # open, WAL replay, reads and writes, automatic flush, compaction
    ├── engine/
    │   ├── filenames.rs     # builds and parses table, WAL, manifest, and CURRENT names
    │   ├── manifest.rs      # crash-safe record of live tables, file numbers, and last seq
    │   ├── version_edit.rs  # one change to the set of live tables, encode/decode
    │   └── wal.rs           # write-ahead log that syncs every batch before the memtable sees it
    │
    ├── entry.rs       # a value or a tombstone
    ├── keys.rs        # internal key (user key + sequence number) and its ordering
    │
    ├── log.rs         # append-only record file that detects a cut-off or damaged end
    ├── log/
    │   ├── format.rs        # fragment header + payload encoding
    │   ├── reader.rs        # reads records back, tells a torn tail from corruption
    │   └── writer.rs        # splits records into fragments across fixed-size blocks
    │
    ├── memtable.rs    # in-memory sorted write buffer
    ├── memtable/
    │   └── skip_list.rs     # sorted list with express lanes that holds the memtable's records
    │
    ├── merge.rs       # merges sorted sources into one stream of all versions
    ├── record.rs      # on-disk record format, encode/decode
    ├── write_batch.rs # puts and deletes encoded as one unit, encode/decode
    │
    ├── sstable.rs     # writes and reads sorted on-disk tables
    ├── sstable/
    │   ├── block.rs         # sorted records + offsets + checksum
    │   ├── block_cache.rs   # keeps recently used data blocks in memory, shared by every table
    │   ├── bloom_filter.rs  # tells a lookup when a key can't be in the table
    │   ├── builder.rs       # writes records into data blocks, then bloom filter, index, and footer
    │   ├── format.rs        # block handle and footer encoding
    │   └── reader.rs        # opens a table, point lookups, and block-by-block iteration
    │
    ├── test_util.rs   # shared test helpers for building keys, entries, records, and logs, and opening tables
    └── visible.rs     # picks the version of each key visible at a sequence number
```

## Testing

Run all tests:

```bash
cargo test
```
