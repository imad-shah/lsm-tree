# LSM Tree

A persistent key-value storage engine built from scratch in Rust, using a [Log-Structured Merge (LSM) tree](https://en.wikipedia.org/wiki/Log-structured_merge-tree) architecture.

Every write gets a sequence number and is kept as a new version, so reads can see the latest data or the data as of an earlier sequence number ([MVCC](https://en.wikipedia.org/wiki/Multiversion_concurrency_control)). Old versions don't stay forever. The compactions that run after a flush drop every version that a newer one replaced.

## File Structure

```text
.
├── Cargo.toml
├── Cargo.lock
├── README.md
├── decisions/
└── src/
    ├── lib.rs
    ├── checksum.rs
    ├── codec.rs
    │
    ├── disk.rs
    ├── disk/
    │   ├── crash.rs
    │   ├── faults.rs
    │   └── recorder.rs
    │
    ├── engine.rs
    ├── engine/
    │   ├── compaction.rs
    │   ├── compaction_tests.rs
    │   ├── crash_tests.rs
    │   ├── filenames.rs
    │   ├── levels.rs
    │   ├── manifest.rs
    │   ├── model_tests.rs
    │   ├── picker.rs
    │   ├── version_edit.rs
    │   └── wal.rs
    │
    ├── entry.rs
    ├── keys.rs
    │
    ├── log.rs
    ├── log/
    │   ├── format.rs
    │   ├── reader.rs
    │   └── writer.rs
    │
    ├── memtable.rs
    ├── memtable/
    │   └── skip_list.rs
    │
    ├── merge.rs
    ├── record.rs
    ├── write_batch.rs
    │
    ├── sstable.rs
    ├── sstable/
    │   ├── block.rs
    │   ├── block_cache.rs
    │   ├── bloom_filter.rs
    │   ├── builder.rs
    │   ├── format.rs
    │   └── reader.rs
    │
    ├── test_util.rs
    └── visible.rs
```

## Testing

Run the tests:

```bash
cargo test
```

A few slow ones are skipped by default. To run those too:

```bash
cargo test -- --include-ignored
```
