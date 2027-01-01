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
//!
//! [`BlockCache`] is what the rest of the engine uses. It splits its capacity over several
//! shards, each behind its own lock, and a hash of the block's key picks the shard. So two
//! threads only wait on each other when they want the same shard at the same time

use crate::sstable::block::Block;
use std::collections::HashMap;
use std::hash::{DefaultHasher, Hash, Hasher};
use std::sync::{Arc, Mutex, MutexGuard};

/// How many shards the engine splits its cache into
pub(crate) const NUM_SHARDS: usize = 16;

/// Says which block this is, across every table in the data folder
///
/// File numbers are never reused while the engine is open, and every open starts with an empty
/// cache, so a key can't end up meaning a different block later.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) struct BlockKey {
    /// The table's file number
    pub(crate) file_number: u64,
    /// Where the block starts in that file
    pub(crate) offset: u64,
}

/// A block cache that many threads can share
///
/// Every method takes `&self`, since each shard's [`Mutex`] makes sure only one thread changes
/// it at a time
///
/// A lock is only held while a shard looks up or adds a block. On a miss the caller reads the
/// block with no lock held, then calls [`BlockCache::insert`]
pub(crate) struct BlockCache {
    /// A block always goes to the same shard, picked by [`BlockCache::shard_index`]
    shards: Vec<Mutex<Shard>>,
}

impl BlockCache {
    /// An empty cache that holds up to `capacity` bytes of blocks, split evenly over
    /// `num_shards` shards
    ///
    /// A block bigger than an entire shard is not cached, and with a capacity of 0, nothing is.
    ///
    /// Panics if `num_shards` is 0
    pub(crate) fn new(capacity: usize, num_shards: usize) -> Self {
        let shard_capacity = capacity / num_shards;
        let shards: Vec<_> = (0..num_shards)
            .map(|_| Mutex::new(Shard::new(shard_capacity)))
            .collect();
        Self { shards }
    }

    /// Returns the block at `key` and makes it the most recently used in its shard
    ///
    /// `None` means it isn't cached, so the caller has to read it
    pub(crate) fn get(&self, key: &BlockKey) -> Option<Arc<Block>> {
        self.lock_shard(key).get(key)
    }

    /// Adds a block to its shard, evicting old ones from that shard until it fits
    ///
    /// If two threads miss on the same block and both insert it, the first one stays
    pub(crate) fn insert(&self, key: BlockKey, block: Arc<Block>) {
        self.lock_shard(&key).insert(key, block)
    }

    /// Picks the shard for `key`, from 0 up to the number of shards
    ///
    /// The hash is needed because offsets aren't random. If every offset was a multiple of 16,
    /// then `offset % 16` would put every block in shard 0
    fn shard_index(&self, key: &BlockKey) -> usize {
        let mut hasher = DefaultHasher::new();
        key.hash(&mut hasher);
        let hash = hasher.finish();
        (hash % self.shards.len() as u64) as usize
    }

    /// Waits until the shard for `key` is free, then locks it
    ///
    /// The guard works like a `&mut Shard`, and the shard unlocks when it's dropped. Asking for
    /// the same shard again while holding its guard waits forever
    ///
    /// Panics if another thread panicked while holding the lock, which
    /// [poisons](std::sync::poison) it. The links could be half changed, so the shard can't be
    /// trusted anymore.
    fn lock_shard(&self, key: &BlockKey) -> MutexGuard<'_, Shard> {
        let index = self.shard_index(key);
        self.shards[index].lock().expect("mutex is poisoned")
    }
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
        let slot = self.tail.expect("nothing to evict, so `used` is wrong");
        self.unlink(slot);
        self.map.remove(&self.nodes[slot].key);
        let block = self.nodes[slot]
            .block
            .take()
            .expect("tail slot has no block, so the links are wrong");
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
    use std::sync::Barrier;
    use std::thread;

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
    #[should_panic(expected = "divide by zero")]
    fn a_cache_needs_at_least_one_shard() {
        BlockCache::new(1600, 0);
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

    /// Runs [`order`]'s checks on every shard, then returns how many blocks each one holds
    fn blocks_per_shard(cache: &BlockCache) -> Vec<usize> {
        cache
            .shards
            .iter()
            .map(|shard| order(&shard.lock().unwrap()).len())
            .collect()
    }

    #[test]
    fn the_cache_can_be_shared_between_threads() {
        fn assert_shareable<T: Send + Sync>() {}
        assert_shareable::<BlockCache>();
    }

    #[test]
    fn the_capacity_is_split_over_the_shards() {
        // 1000 doesn't divide evenly by 16. rounding up would go over it
        for (capacity, num_shards, each) in [(1600, 16, 100), (1000, 16, 62), (300, 1, 300)] {
            let cache = BlockCache::new(capacity, num_shards);
            assert_eq!(cache.shards.len(), num_shards);
            for shard in &cache.shards {
                assert_eq!(shard.lock().unwrap().capacity, each);
            }
        }
    }

    #[test]
    fn every_block_is_found_again_no_matter_its_shard() {
        let cache = BlockCache::new(1 << 20, NUM_SHARDS);
        let blocks: Vec<_> = (0..200)
            .map(|i| (key(i % 7, i * 4100), block(100)))
            .collect();
        for (key, block) in &blocks {
            assert!(cache.get(key).is_none());
            cache.insert(*key, Arc::clone(block));
        }
        for (key, block) in &blocks {
            assert!(Arc::ptr_eq(&cache.get(key).unwrap(), block), "{key:?}");
        }
        assert_eq!(blocks_per_shard(&cache).iter().sum::<usize>(), 200);
    }

    #[test]
    fn blocks_spread_evenly_over_the_shards() {
        // 1600 blocks each, so 100 per shard on average
        let one_file = (0..1600).map(|i| key(1, i * 4100)).collect();
        let many_files = (0..1600).map(|i| key(i, 0)).collect();
        // every offset is a multiple of 16, so the offset alone would pick shard 0
        let aligned = (0..1600).map(|i| key(i % 10, i * 4096)).collect();

        let cases: [(&str, Vec<BlockKey>); 3] = [
            ("one file", one_file),
            ("many files", many_files),
            ("aligned", aligned),
        ];
        let cached = block(100);
        for (name, keys) in cases {
            let cache = BlockCache::new(1 << 24, NUM_SHARDS);
            for key in keys {
                cache.insert(key, Arc::clone(&cached));
            }
            for (shard, count) in blocks_per_shard(&cache).into_iter().enumerate() {
                assert!(
                    (50..=150).contains(&count),
                    "{name}: shard {shard} has {count} blocks"
                );
            }
        }
    }

    #[test]
    fn a_full_shard_only_evicts_its_own_blocks() {
        // room for one block per shard
        let cache = BlockCache::new(1600, NUM_SHARDS);
        let mut newest = vec![None; NUM_SHARDS];
        for i in 0..500 {
            let key = key(1, i * 4100);
            cache.insert(key, block(100));
            newest[cache.shard_index(&key)] = Some(key);
        }
        for (shard, want) in cache.shards.iter().zip(newest) {
            assert_eq!(order(&shard.lock().unwrap()), [want.unwrap()]);
        }
    }

    #[test]
    fn a_block_has_to_fit_in_one_shard() {
        let cache = BlockCache::new(1600, NUM_SHARDS);
        cache.insert(key(1, 0), block(101));
        assert!(cache.get(&key(1, 0)).is_none());
        cache.insert(key(1, 0), block(100));
        assert!(cache.get(&key(1, 0)).is_some());
    }

    #[test]
    fn threads_inserting_the_same_block_cache_it_once() {
        const THREADS: usize = 8;
        let cache = BlockCache::new(1600, 1);
        // makes every thread start at the same moment
        let barrier = Barrier::new(THREADS);
        thread::scope(|s| {
            for _ in 0..THREADS {
                s.spawn(|| {
                    let mine = block(100);
                    barrier.wait();
                    cache.insert(key(1, 0), mine);
                });
            }
        });
        assert_eq!(blocks_per_shard(&cache), [1]);
        assert_eq!(cache.shards[0].lock().unwrap().used, 100);
    }

    /// Eight threads get and insert the same 64 blocks, with room for about a quarter of them,
    /// so there are hits, misses and evictions the whole time
    #[test]
    fn threads_always_get_the_block_they_asked_for() {
        // block i is 100 + i bytes, so its size says which one it is
        let blocks: Vec<_> = (0..64)
            .map(|i| (key(i % 3, i * 4100), block(100 + i as usize)))
            .collect();
        let cache = BlockCache::new(2400, 4);

        thread::scope(|s| {
            for thread in 0..8 {
                let (cache, blocks) = (&cache, &blocks);
                s.spawn(move || {
                    for step in 0..5_000 {
                        // each thread goes through the blocks in its own order
                        let (key, block) = &blocks[(step * (2 * thread + 1) + thread) % 64];
                        match cache.get(key) {
                            Some(got) => assert_eq!(got.size(), block.size(), "{key:?}"),
                            None => cache.insert(*key, Arc::clone(block)),
                        }
                    }
                });
            }
        });
        // also checks the links, `map`, `free` and `used` of every shard
        assert!(blocks_per_shard(&cache).iter().sum::<usize>() > 0);
    }

    #[test]
    fn a_shard_follows_the_module_doc_example() {
        let mut shard = Shard::new(300);
        for key in [key(3, 0), key(5, 4100), key(5, 0)] {
            shard.insert(key, block(100));
        }
        shard.get(&key(3, 0)).unwrap();
        shard.get(&key(5, 4100)).unwrap();
        assert_eq!(order(&shard), [key(5, 4100), key(3, 0), key(5, 0)]);

        shard.get(&key(5, 0)).unwrap();
        assert_eq!(order(&shard), [key(5, 0), key(5, 4100), key(3, 0)]);
        let slots = order(&shard)
            .iter()
            .map(|k| shard.map[k])
            .collect::<Vec<_>>();
        assert_eq!(slots, [2, 1, 0]);
    }

    #[test]
    #[should_panic(expected = "is wrong")]
    fn evicting_from_an_empty_shard_panics() {
        Shard::new(300).evict_tail();
    }

    #[test]
    #[cfg(debug_assertions)]
    #[should_panic(expected = "assertion")]
    fn pushing_a_slot_that_is_already_linked_panics() {
        full_shard().push_front(1);
    }

    #[test]
    fn a_shard_whose_lock_holder_panicked_is_not_used_again() {
        let cache = BlockCache::new(1600, 1);
        cache.insert(key(1, 0), block(100));
        thread::scope(|s| {
            let holder = s.spawn(|| {
                let _guard = cache.lock_shard(&key(1, 0));
                panic!("the holder panics on purpose");
            });
            assert!(holder.join().is_err());
            assert!(s.spawn(|| cache.get(&key(1, 0))).join().is_err());
        });
    }
}
