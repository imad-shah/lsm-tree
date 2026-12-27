//! Keeps recently read data blocks in memory, so reading one again skips the disk, the
//! checksum and the offset checks
//!
//! A [`Shard`] is one LRU (least recently used) cache. It has a capacity in bytes, and when a
//! new block doesn't fit, it evicts the blocks that have gone unused the longest.
//!
//! Two places share the data, and both refer to a block by its slot in `nodes`:
//!
//! - `map` goes from a block's key to its slot
//! - `prev` and `next` in each [`Node`] link the slots from most to least recently used
//!
//! Example with three blocks, where `(x, y)` means file x, offset y:
//!
//! ```text
//! linked list: (5, 4100) <-> (3, 0) <-> (5, 0)
//! slot:            1           0          2
//!
//! slots: [0, 1, 2]
//! ```
//!
//! Reading `(5, 0)` makes it the MRU. It stays in slot 2 but its links change:
//!
//! ```text
//! linked list: (5,0) <-> (5, 4100) <-> (3, 0)
//! slot:          2          1            0
//!
//! slots: [0, 1, 2]
//! ```
//!
//! Evicting a block leaves its slot empty and adds the slot to `free`, and the next insert
//! takes it from there. So `nodes` only grows to the most blocks held at once, and every slot
//! is either in `map` or in `free`

use crate::sstable::block::Block;
use std::collections::HashMap;
use std::sync::Arc;

/// Says which block this is, across every table in the data folder
///
/// File numbers are never reused, so a key can't end up meaning a different block later
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) struct BlockKey {
    /// The table's file number
    pub(crate) file_number: u64,
    /// Where the block starts in that file
    pub(crate) offset: u64,
}

/// One slot in [`Shard::nodes`]
struct Node {
    /// Eviction starts from a slot, so it needs this to find the `map` entry to remove
    key: BlockKey,
    /// `None` while the slot is free. An evicted block has to be taken out of here, or its
    /// memory would stay in use until the slot is reused
    block: Option<Arc<Block>>,
    /// Slot of the next newer block, `None` at the head
    prev: Option<usize>,
    /// Slot of the next older block, `None` at the tail
    next: Option<usize>,
}

/// One LRU cache with no locking of its own
struct Shard {
    /// The most bytes of blocks to hold
    capacity: usize,
    /// Bytes of blocks held right now, by [`Block::size`]
    used: usize,
    /// Slot of every cached block
    map: HashMap<BlockKey, usize>,
    /// Every slot, both the ones in use and the free ones
    nodes: Vec<Node>,
    /// Slots whose block was evicted, ready to be reused
    free: Vec<usize>,
    /// Slot of the most recently used block, `None` if the shard is empty
    head: Option<usize>,
    /// Slot of the least recently used block, `None` if the shard is empty
    tail: Option<usize>,
}

impl Shard {
    /// An empty shard that holds up to `capacity` bytes of blocks
    ///
    /// With a capacity of 0 nothing is ever cached
    fn new(capacity: usize) -> Self {
        Self {
            capacity,
            used: 0,
            map: HashMap::new(),
            nodes: Vec::new(),
            free: Vec::new(),
            head: None,
            tail: None,
        }
    }

    /// Returns the block at `key` and makes it the most recently used
    ///
    /// The caller gets its own [`Arc`], so the block stays valid even if it's evicted later
    fn get(&mut self, key: &BlockKey) -> Option<Arc<Block>> {
        let slot = *self.map.get(key)?;
        self.unlink(slot);
        self.push_front(slot);
        self.nodes[slot].block.clone()
    }

    /// Adds a block as the most recently used, evicting old ones until it fits
    ///
    /// If `key` is already cached, the block that's there stays and moves to the front. A block
    /// bigger than the whole shard isn't cached, since it would evict everything else first
    fn insert(&mut self, key: BlockKey, block: Arc<Block>) {
        if let Some(&slot) = self.map.get(&key) {
            self.unlink(slot);
            self.push_front(slot);
            return;
        }
        let block_size = block.size();
        if block_size > self.capacity {
            return;
        }
        while self.used + block_size > self.capacity {
            self.evict_tail();
        }
        let node = Node {
            block: Some(block),
            key,
            prev: None,
            next: None,
        };
        let slot = match self.free.pop() {
            Some(slot) => {
                self.nodes[slot] = node;
                slot
            }
            None => {
                self.nodes.push(node);
                self.nodes.len() - 1
            }
        };
        self.push_front(slot);
        self.map.insert(key, slot);
        self.used += block_size;
    }

    /// Takes a slot out of the list by linking its two neighbors to each other
    ///
    /// Only the links change. The slot keeps its block and its place in `map`.
    fn unlink(&mut self, slot: usize) {
        let prev = self.nodes[slot].prev;
        let next = self.nodes[slot].next;
        match prev {
            Some(p) => self.nodes[p].next = next,
            None => self.head = next,
        }

        match next {
            Some(n) => self.nodes[n].prev = prev,
            None => self.tail = prev,
        }
        self.nodes[slot].prev = None;
        self.nodes[slot].next = None;
    }

    /// Links a slot in as the head
    fn push_front(&mut self, slot: usize) {
        debug_assert!(self.nodes[slot].prev.is_none());
        debug_assert!(self.nodes[slot].next.is_none());
        debug_assert_ne!(self.head, Some(slot));
        debug_assert_ne!(self.tail, Some(slot));
        let old_head = self.head;
        self.nodes[slot].prev = None;
        self.nodes[slot].next = old_head;
        match old_head {
            Some(old) => self.nodes[old].prev = Some(slot),
            None => self.tail = Some(slot),
        }
        self.head = Some(slot);
    }

    /// Evicts the least recently used block and frees its slot.
    ///
    /// # Panics
    ///
    /// Panics if the shard is empty or the tail slot has no block.
    /// Either case indicates an internal invariant violation.
    fn evict_tail(&mut self) {
        let slot = self.tail.expect("None means `used` is wrong");
        self.unlink(slot);
        self.map.remove(&self.nodes[slot].key);
        let block = self.nodes[slot]
            .block
            .take()
            .expect("nothing to evict, so used is wrong");
        self.used -= block.size();
        self.free.push(slot);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sstable::block::BlockBuilder;
    use crate::test_util::{ikey, val};
    use std::collections::HashSet;

    /// Shorthand for a [`BlockKey`]
    fn key(file_number: u64, offset: u64) -> BlockKey {
        BlockKey {
            file_number,
            offset,
        }
    }

    /// A block of exactly `size` bytes, holding one record with an empty key
    fn block(size: usize) -> Arc<Block> {
        // 17 for the record header, 4 for its offset, 4 for n, 4 for the checksum
        const OVERHEAD: usize = 29;
        let mut builder = BlockBuilder::new();
        builder
            .add(&ikey(b"", 1), &val(&vec![0; size - OVERHEAD]))
            .unwrap();
        let block = Block::decode(builder.finish().unwrap()).unwrap();
        assert_eq!(block.size(), size);
        Arc::new(block)
    }

    /// Checks that the list, `map`, `free` and `used` all agree, then returns the keys from
    /// most to least recently used
    fn order(shard: &Shard) -> Vec<BlockKey> {
        let mut keys = Vec::new();
        let mut used = 0;
        let mut prev = None;
        let mut current = shard.head;
        while let Some(slot) = current {
            let node = &shard.nodes[slot];
            assert_eq!(node.prev, prev, "slot {slot} has the wrong prev");
            assert_eq!(shard.map.get(&node.key), Some(&slot), "map is out of date");
            used += node.block.as_ref().expect("linked slot is empty").size();
            keys.push(node.key);
            // a loop in the links would keep this going forever
            assert!(keys.len() <= shard.nodes.len(), "the links form a loop");
            prev = current;
            current = node.next;
        }
        assert_eq!(shard.tail, prev, "tail isn't the last slot");
        assert_eq!(shard.map.len(), keys.len(), "map and list differ in length");
        assert_eq!(shard.used, used, "used is wrong");
        assert!(shard.used <= shard.capacity, "over capacity");

        assert_eq!(
            shard.map.len() + shard.free.len(),
            shard.nodes.len(),
            "a slot is in neither map nor free, or in both"
        );
        let mut seen = HashSet::new();
        for &slot in &shard.free {
            assert!(seen.insert(slot), "duplicate free slot {slot}");
            assert!(shard.nodes[slot].block.is_none(), "free slot has a block");
            assert!(shard.nodes[slot].prev.is_none(), "free slot has a prev");
            assert!(shard.nodes[slot].next.is_none(), "free slot has a next");
        }
        keys
    }

    /// A shard with room for exactly three 100 byte blocks. `(1, 3)` is the newest and
    /// `(1, 1)` is the oldest
    fn full_shard() -> Shard {
        let mut shard = Shard::new(300);
        for offset in 1..=3 {
            shard.insert(key(1, offset), block(100));
        }
        assert_eq!(order(&shard), [key(1, 3), key(1, 2), key(1, 1)]);
        shard
    }

    /// Runs random gets and inserts against the shard and a plain `Vec` kept
    /// newest first, which is slow but hard to get wrong
    fn check_random_operations(capacity: usize, seed: u64) {
        let mut shard = Shard::new(capacity);
        let mut model: Vec<(BlockKey, usize)> = Vec::new();

        let mut state = seed;
        let mut random = |below: u64| {
            state = state
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            (state >> 33) % below
        };

        for step in 0..20_000 {
            let key = key(random(3), random(10));
            let size = 50 + (key.file_number * 10 + key.offset) as usize * 370 % 1111;
            let at = model.iter().position(|(k, _)| *k == key);

            if random(2) == 0 {
                assert_eq!(
                    shard.get(&key).is_some(),
                    at.is_some(),
                    "capacity {capacity}, step {step}"
                );
                if let Some(at) = at {
                    let hit = model.remove(at);
                    model.insert(0, hit);
                }
            } else {
                shard.insert(key, block(size));
                if let Some(at) = at {
                    let hit = model.remove(at);
                    model.insert(0, hit);
                } else if size <= capacity {
                    while model.iter().map(|(_, s)| s).sum::<usize>() + size > capacity {
                        model.pop();
                    }
                    model.insert(0, (key, size));
                }
            }

            let want: Vec<BlockKey> = model.iter().map(|(k, _)| *k).collect();
            assert_eq!(order(&shard), want, "capacity {capacity}, step {step}");
        }
    }

    #[test]
    fn an_empty_shard_misses() {
        let mut shard = Shard::new(300);
        assert!(shard.get(&key(1, 0)).is_none());
        assert!(order(&shard).is_empty());
    }

    #[test]
    fn a_hit_returns_the_same_block_without_copying_it() {
        let mut shard = Shard::new(300);
        let inserted = block(100);
        shard.insert(key(1, 0), Arc::clone(&inserted));
        let got = shard.get(&key(1, 0)).unwrap();
        assert!(Arc::ptr_eq(&got, &inserted));
        assert_eq!(order(&shard), [key(1, 0)]);
    }

    #[test]
    fn the_file_number_and_the_offset_both_matter() {
        let mut shard = Shard::new(300);
        let blocks = [
            (key(1, 2), block(100)),
            (key(2, 1), block(100)),
            (key(1, 1), block(100)),
        ];
        for (key, block) in &blocks {
            shard.insert(*key, Arc::clone(block));
        }
        for (key, block) in &blocks {
            assert!(Arc::ptr_eq(&shard.get(key).unwrap(), block), "{key:?}");
        }
        assert!(shard.get(&key(2, 2)).is_none());
    }

    #[test]
    fn a_hit_on_the_tail_moves_it_to_the_front() {
        let mut shard = full_shard();
        shard.get(&key(1, 1)).unwrap();
        assert_eq!(order(&shard), [key(1, 1), key(1, 3), key(1, 2)]);
    }

    #[test]
    fn a_hit_in_the_middle_moves_it_to_the_front() {
        let mut shard = full_shard();
        shard.get(&key(1, 2)).unwrap();
        assert_eq!(order(&shard), [key(1, 2), key(1, 3), key(1, 1)]);
    }

    #[test]
    fn a_hit_on_the_head_changes_nothing() {
        let mut shard = full_shard();
        shard.get(&key(1, 3)).unwrap();
        assert_eq!(order(&shard), [key(1, 3), key(1, 2), key(1, 1)]);
    }

    #[test]
    fn a_miss_changes_nothing() {
        let mut shard = full_shard();
        assert!(shard.get(&key(9, 9)).is_none());
        assert_eq!(order(&shard), [key(1, 3), key(1, 2), key(1, 1)]);
    }

    #[test]
    fn a_full_shard_evicts_the_oldest_block() {
        let mut shard = full_shard();
        shard.insert(key(1, 4), block(100));
        assert_eq!(order(&shard), [key(1, 4), key(1, 3), key(1, 2)]);
        assert!(shard.get(&key(1, 1)).is_none());
    }

    #[test]
    fn a_hit_saves_a_block_from_the_next_eviction() {
        let mut shard = full_shard();
        shard.get(&key(1, 1)).unwrap();
        shard.insert(key(1, 4), block(100));
        assert_eq!(order(&shard), [key(1, 4), key(1, 1), key(1, 3)]);
    }

    #[test]
    fn a_big_block_evicts_only_as_many_as_it_needs() {
        let mut shard = full_shard();
        shard.insert(key(1, 4), block(150));
        assert_eq!(order(&shard), [key(1, 4), key(1, 3)]);
        assert_eq!(shard.used, 250);
    }

    #[test]
    fn a_block_the_size_of_the_shard_evicts_everything_else() {
        let mut shard = full_shard();
        shard.insert(key(1, 4), block(300));
        assert_eq!(order(&shard), [key(1, 4)]);
        // and it can be evicted again, which empties the list on the way
        shard.insert(key(1, 5), block(100));
        assert_eq!(order(&shard), [key(1, 5)]);
    }

    #[test]
    fn a_block_bigger_than_the_shard_is_not_cached_and_evicts_nothing() {
        let mut shard = full_shard();
        shard.insert(key(1, 4), block(301));
        assert!(shard.get(&key(1, 4)).is_none());
        assert_eq!(order(&shard), [key(1, 3), key(1, 2), key(1, 1)]);
    }

    #[test]
    fn a_capacity_of_zero_caches_nothing() {
        let mut shard = Shard::new(0);
        shard.insert(key(1, 0), block(100));
        assert!(shard.get(&key(1, 0)).is_none());
        assert!(order(&shard).is_empty());
    }

    #[test]
    fn inserting_a_cached_key_keeps_the_first_block_and_moves_it_to_the_front() {
        let mut shard = full_shard();
        let first = shard.get(&key(1, 1)).unwrap();
        shard.get(&key(1, 2)).unwrap();

        // the shard is full, so counting the bytes twice would evict something
        shard.insert(key(1, 1), block(100));
        assert_eq!(order(&shard), [key(1, 1), key(1, 2), key(1, 3)]);
        assert!(Arc::ptr_eq(&shard.get(&key(1, 1)).unwrap(), &first));
    }

    #[test]
    fn evicted_slots_are_reused() {
        let mut shard = full_shard();
        for offset in 4..5000 {
            shard.insert(key(1, offset), block(100));
        }
        assert_eq!(order(&shard), [key(1, 4999), key(1, 4998), key(1, 4997)]);
        assert_eq!(shard.nodes.len(), 3);
    }

    #[test]
    fn evicting_a_block_frees_its_memory() {
        let mut shard = Shard::new(300);
        let first = block(100);
        let weak = Arc::downgrade(&first);
        shard.insert(key(1, 1), first);
        shard.insert(key(1, 2), block(100));
        assert!(weak.upgrade().is_some());

        // evicts both but only reuses one slot, so the other one stays free
        shard.insert(key(1, 3), block(300));
        assert_eq!(shard.free.len(), 1);
        assert!(weak.upgrade().is_none());
    }

    #[test]
    fn an_evicted_block_still_works_for_whoever_holds_it() {
        let mut shard = full_shard();
        let held = shard.get(&key(1, 1)).unwrap();
        shard.insert(key(1, 4), block(300));
        assert!(shard.get(&key(1, 1)).is_none());
        assert_eq!(held.record_at(0).unwrap().key, ikey(b"", 1));
    }

    #[test]
    fn random_operations_match_a_simple_model() {
        for capacity in [0, 100, 1000, 4096, 10_000] {
            check_random_operations(capacity, 12345678);
        }
    }
}
