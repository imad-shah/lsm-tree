//! A sorted linked list with faster lanes stacked on top, so a search can skip most nodes
//!
//! Each node is one version of a key, sorted by [`InternalKey`]. Every node is on level 0,
//! and each level above holds about a quarter of the nodes from the one below
//!
//! Example: four versions, added in the order banana@1, apple@9, apple@3, apple@6
//!
//! ```text
//! level 2: head ------------------------> apple@3
//! level 1: head -> apple@9 -------------> apple@3
//! level 0: head -> apple@9 -> apple@6 -> apple@3 -> banana@1
//! ```
//!
//! A search starts at the head on the top level. It moves right while the next node sorts
//! before the target, then drops a level
//!
//! Example: searching for apple@5
//!
//! ```text
//! level 2: head ------------------------x apple@3
//!           v
//! level 1: head => apple@9 -------------x apple@3
//!                     v
//! level 0: head -> apple@9 => apple@6 --x apple@3 -> banana@1
//!                                            ^
//!                                          found
//! We start at level 2, see the next node is apple@3 (past the target), and drop.
//! On level 1, apple@9 sorts before apple@5, so we move to it, then see apple@3
//! is past the target again and drop. On level 0, we move to apple@6, see apple@3
//! is past the target, and return it.
//! ```
//!
//! Nodes live in a `Vec` in the order they were added, and links are indexes into it. The
//! links of every node share a second `Vec`.

use crate::entry::Entry;
use crate::keys::{InternalKey, SeqNum};

/// Maximum height of our skip list
const MAX_HEIGHT: usize = 16;

/// Index of a node in [`SkipList::nodes`]
///
/// As the current node, `None` means the head,
/// as the next node, `None` means the end
type Link = Option<usize>;

/// One version of a key, and its links
struct Node {
    /// The key and seq this node is sorted by
    key: InternalKey,
    /// The value or tombstone
    entry: Entry,
    /// Where this node's links start in [`SkipList::links`], with level 0 first
    links_start_idx: usize,
}

/// A sorted map from [`InternalKey`] to [`Entry`]
#[derive(Default)]
pub(crate) struct SkipList {
    /// Every node, in the order they were added
    nodes: Vec<Node>,
    /// The links of every node, one node after another
    links: Vec<Link>,
    /// The first node on each level
    head: [Link; MAX_HEIGHT],
    /// State for [`next_random`](Self::next_random)
    rng: u64,
}

impl SkipList {
    /// The newest entry for `key` at or before `seq`
    ///
    /// A deleted key comes back as `Some(Entry::Tombstone)`. `None` means the list has no
    /// version of `key` that old
    pub(crate) fn get(&self, key: &[u8], seq: SeqNum) -> Option<&Entry> {
        let target = InternalKey {
            user_key: key.to_vec(),
            seq,
        };
        let node = &self.nodes[self.lower_bound(&target)?];
        (node.key.user_key == key).then_some(&node.entry)
    }

    /// Adds `key` at a random height, or replaces its entry if it's already here
    pub(crate) fn insert(&mut self, key: InternalKey, entry: Entry) {
        let height = height_from(self.next_random());
        self.insert_at_height(key, entry, height);
    }

    pub(crate) fn iter(&self) -> Iter<'_> {
        Iter {
            list: self,
            upcoming: self.successor(None, 0),
        }
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.nodes.is_empty()
    }

    /// Returns the node after `current` on this `level`,
    /// where a `current` of `None` means the head
    fn successor(&self, current: Link, level: usize) -> Link {
        match current {
            Some(i) => self.links[self.nodes[i].links_start_idx + level],
            None => self.head[level],
        }
    }

    /// The first node at or after `target`, or `None` if every node sorts before it
    fn lower_bound(&self, target: &InternalKey) -> Link {
        let path = self.find_path(target);
        self.successor(path[0], 0)
    }

    /// Points `current` at `to` on this `level`,
    /// where a `current` of `None` means the head
    fn set_successor(&mut self, current: Link, level: usize, to: Link) {
        match current {
            Some(i) => {
                self.links[self.nodes[i].links_start_idx + level] = to;
            }
            None => self.head[level] = to,
        }
    }

    /// The last node before `target` on every level, where `None` means the head
    ///
    /// These are the nodes whose links change if `target` gets inserted
    fn find_path(&self, target: &InternalKey) -> [Link; MAX_HEIGHT] {
        let mut current: Link = None;
        let mut path = [None; MAX_HEIGHT];
        for level in (0..MAX_HEIGHT).rev() {
            while let Some(i) = self.successor(current, level) {
                if self.nodes[i].key < *target {
                    current = Some(i);
                } else {
                    break;
                }
            }
            path[level] = current;
        }
        path
    }

    /// Adds `key` on levels `0..height`, or replaces its entry if it's already here
    fn insert_at_height(&mut self, key: InternalKey, entry: Entry, height: usize) {
        debug_assert!((1..=MAX_HEIGHT).contains(&height));
        let path = self.find_path(&key);
        // node already exists, almost never happens
        // because engine gives every write a new seq
        if let Some(i) = self.successor(path[0], 0)
            && self.nodes[i].key == key
        {
            self.nodes[i].entry = entry;
            return;
        }
        // copy the old links onto the end of `links`, where the new node's links start
        let new_node_links_start = self.links.len();
        for (level, &before) in path.iter().enumerate().take(height) {
            self.links.push(self.successor(before, level));
        }
        let next_node = Node {
            key,
            entry,
            links_start_idx: new_node_links_start,
        };
        // update all the previous nodes to point to the `next_node`
        let new_node_index = self.nodes.len();
        self.nodes.push(next_node);
        for (level, &before) in path.iter().enumerate().take(height) {
            self.set_successor(before, level, Some(new_node_index));
        }
    }

    /// The next random number, using splitmix64
    ///
    /// fixed seed
    fn next_random(&mut self) -> u64 {
        self.rng = self.rng.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.rng;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }
}

/// Turns a random number into a height between 1 and [`MAX_HEIGHT`]
fn height_from(mut random: u64) -> usize {
    let mut height: usize = 1;
    while height < MAX_HEIGHT && random.is_multiple_of(4) {
        height += 1;
        random /= 4;
    }
    height
}

/// Walks level 0 of a [`SkipList`]
pub(crate) struct Iter<'a> {
    list: &'a SkipList,
    /// The node to return next, or `None` once they've all been returned
    upcoming: Link,
}

impl<'a> Iterator for Iter<'a> {
    type Item = (&'a InternalKey, &'a Entry);

    fn next(&mut self) -> Option<Self::Item> {
        let i = self.upcoming?;
        self.upcoming = self.list.successor(Some(i), 0);
        let node = &self.list.nodes[i];
        Some((&node.key, &node.entry))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_util::{ikey, val};
    use std::collections::BTreeMap;

    // index of each node of `mod_example`
    const BANANA_1: usize = 0;
    const APPLE_9: usize = 1;
    const APPLE_3: usize = 2;
    const APPLE_6: usize = 3;

    /// The list from the mod docs linked by hand so searches don't depend on inserts
    fn mod_example() -> SkipList {
        let node = |key, entry, links_start_idx| Node {
            key,
            entry,
            links_start_idx,
        };
        let mut head = [None; MAX_HEIGHT];
        head[..3].copy_from_slice(&[Some(APPLE_9), Some(APPLE_9), Some(APPLE_3)]);
        SkipList {
            nodes: vec![
                node(ikey(b"banana", 1), val(b"yellow"), 0),
                node(ikey(b"apple", 9), val(b"red"), 1),
                node(ikey(b"apple", 3), val(b"green"), 3),
                node(ikey(b"apple", 6), Entry::Tombstone, 6),
            ],
            links: vec![
                // banana@1
                None,
                // apple@9
                Some(APPLE_6),
                Some(APPLE_3),
                // apple@3
                Some(BANANA_1),
                None,
                None,
                // apple@6
                Some(APPLE_3),
            ],
            head,
            rng: 0,
        }
    }

    /// The links of node `i`, one per level it's on
    fn links_of(list: &SkipList, i: usize) -> &[Link] {
        let end = match list.nodes.get(i + 1) {
            Some(after) => after.links_start_idx,
            None => list.links.len(),
        };
        &list.links[list.nodes[i].links_start_idx..end]
    }

    /// The nodes on `level` in link order
    fn walk(list: &SkipList, level: usize) -> Vec<usize> {
        let mut found = Vec::new();
        let mut current = list.head[level];
        while let Some(i) = current {
            assert!(found.len() < list.nodes.len(), "level {level} has a loop");
            found.push(i);
            current = links_of(list, i)[level];
        }
        found
    }

    /// Checks that level 0 is sorted and has every node, and that each level above it
    /// has exactly the nodes tall enough to be there, in the same order
    fn check_links(list: &SkipList) {
        let base = walk(list, 0);
        assert_eq!(base.len(), list.nodes.len(), "level 0 is missing nodes");
        for pair in base.windows(2) {
            let (a, b) = (&list.nodes[pair[0]].key, &list.nodes[pair[1]].key);
            assert!(a < b, "{a:?} comes before {b:?}");
        }
        for level in 1..MAX_HEIGHT {
            let want: Vec<_> = base
                .iter()
                .copied()
                .filter(|&i| links_of(list, i).len() > level)
                .collect();
            assert_eq!(walk(list, level), want, "level {level}");
        }
    }

    #[test]
    fn follows_the_module_doc_example() {
        let mut list = SkipList::default();
        list.insert_at_height(ikey(b"banana", 1), val(b"yellow"), 1);
        list.insert_at_height(ikey(b"apple", 9), val(b"red"), 2);
        list.insert_at_height(ikey(b"apple", 3), val(b"green"), 3);
        list.insert_at_height(ikey(b"apple", 6), Entry::Tombstone, 1);

        let want = mod_example();
        check_links(&want);
        assert_eq!(list.head, want.head);
        assert_eq!(list.nodes.len(), want.nodes.len());
        for (got, want) in list.nodes.iter().zip(&want.nodes) {
            assert_eq!(got.key, want.key);
            assert_eq!(got.entry, want.entry);
            assert_eq!(got.links_start_idx, want.links_start_idx);
        }
        assert_eq!(list.links, want.links);
    }

    #[test]
    fn finds_the_first_node_at_or_after_the_target() {
        let list = mod_example();
        let cases = [
            (ikey(b"", 0), Some(APPLE_9)),
            (ikey(b"apple", u64::MAX), Some(APPLE_9)),
            (ikey(b"apple", 9), Some(APPLE_9)),
            (ikey(b"apple", 8), Some(APPLE_6)),
            (ikey(b"apple", 6), Some(APPLE_6)),
            (ikey(b"apple", 5), Some(APPLE_3)),
            (ikey(b"apple", 2), Some(BANANA_1)),
            (ikey(b"banana", 1), Some(BANANA_1)),
            (ikey(b"banana", 0), None),
            (ikey(b"cherry", 10), None),
        ];
        for (target, want) in cases {
            assert_eq!(list.lower_bound(&target), want, "target {target:?}");
        }
    }

    #[test]
    fn path_holds_the_last_node_before_the_target_on_each_level() {
        let list = mod_example();
        // the path on levels 0, 1 and 2
        let cases = [
            (ikey(b"apple", 10), [None, None, None]),
            (ikey(b"apple", 9), [None, None, None]),
            (ikey(b"apple", 8), [Some(APPLE_9), Some(APPLE_9), None]),
            (ikey(b"apple", 5), [Some(APPLE_6), Some(APPLE_9), None]),
            (ikey(b"apple", 2), [Some(APPLE_3); 3]),
            (
                ikey(b"cherry", 1),
                [Some(BANANA_1), Some(APPLE_3), Some(APPLE_3)],
            ),
        ];
        for (target, want) in cases {
            let path = list.find_path(&target);
            assert_eq!(path[..3], want, "target {target:?}");
            assert_eq!(path[3..], [None; MAX_HEIGHT - 3], "target {target:?}");
        }
    }

    #[test]
    fn get_stops_at_tombstones_and_other_keys() {
        let list = mod_example();
        assert_eq!(list.get(b"apple", 10), Some(&val(b"red")));
        assert_eq!(list.get(b"apple", 8), Some(&Entry::Tombstone));
        assert_eq!(list.get(b"apple", 5), Some(&val(b"green")));
        assert_eq!(list.get(b"apple", 2), None);
        assert_eq!(list.get(b"cherry", 10), None);
    }

    #[test]
    fn empty_list_finds_nothing() {
        let list = SkipList::default();
        assert_eq!(list.lower_bound(&ikey(b"apple", 1)), None);
        assert_eq!(list.get(b"apple", 1), None);
        assert!(list.iter().next().is_none());
    }

    #[test]
    fn lookups_match_a_linear_search() {
        let keys: [&[u8]; 6] = [b"", b"a", b"a\0", b"apple", b"banana", &[0xff]];
        let mut list = SkipList::default();
        let mut rows = Vec::new();
        for i in 0..200_u64 {
            let seq = [0, u64::MAX, i * 2][(i % 3) as usize];
            let key = ikey(keys[(i * 5 % 6) as usize], seq);
            if rows.iter().any(|(k, _)| *k == key) {
                continue;
            }
            let entry = if i % 4 == 0 {
                Entry::Tombstone
            } else {
                val(&i.to_be_bytes())
            };
            list.insert(key.clone(), entry.clone());
            rows.push((key, entry));
        }
        check_links(&list);

        for key in keys.into_iter().chain([b"cherry".as_slice()]) {
            for seq in (0..=400).chain([u64::MAX - 1, u64::MAX]) {
                let want = rows
                    .iter()
                    .filter(|(k, _)| k.user_key == key && k.seq <= seq)
                    .max_by_key(|(k, _)| k.seq)
                    .map(|(_, entry)| entry);
                assert_eq!(list.get(key, seq), want, "{key:?} at {seq}");
            }
        }
    }

    #[test]
    fn relinking_a_node_changes_only_that_link() {
        let mut list = mod_example();
        list.set_successor(None, 1, Some(APPLE_3));
        assert_eq!(
            list.head[..3],
            [Some(APPLE_9), Some(APPLE_3), Some(APPLE_3)]
        );

        list.set_successor(Some(APPLE_9), 0, None);
        assert_eq!(*links_of(&list, APPLE_9), [None, Some(APPLE_3)]);
    }

    #[test]
    fn nodes_can_go_at_the_front_middle_and_end() {
        let mut list = SkipList::default();
        list.insert_at_height(ikey(b"banana", 1), val(b"yellow"), 2);
        list.insert_at_height(ikey(b"apple", 1), val(b"red"), 1);
        list.insert_at_height(ikey(b"grape", 1), val(b"purple"), 3);
        list.insert_at_height(ikey(b"cherry", 1), val(b"pink"), 2);
        check_links(&list);

        assert_eq!(walk(&list, 0), [1, 0, 3, 2]);
        assert_eq!(walk(&list, 1), [0, 3, 2]);
        assert_eq!(walk(&list, 2), [2]);
    }

    #[test]
    fn a_node_taller_than_the_rest_starts_new_levels() {
        let mut list = mod_example();
        list.insert_at_height(ikey(b"apple", 5), val(b"pink"), MAX_HEIGHT);
        check_links(&list);

        assert_eq!(walk(&list, MAX_HEIGHT - 1), [4]);
        assert_eq!(list.get(b"apple", 5), Some(&val(b"pink")));
    }

    #[test]
    fn same_key_and_seq_replaces_the_entry() {
        let mut list = mod_example();
        list.insert_at_height(ikey(b"apple", 9), Entry::Tombstone, 5);
        check_links(&list);

        assert_eq!(list.nodes.len(), 4);
        assert_eq!(list.links.len(), 7);
        assert_eq!(list.get(b"apple", 9), Some(&Entry::Tombstone));
    }

    #[test]
    fn links_stay_right_after_every_insert() {
        let mut list = SkipList::default();
        let mut model = BTreeMap::new();
        for i in 0..500_u64 {
            let n = i * 7919 % 401;
            let key = ikey(&[(n % 20) as u8], n);
            let entry = val(&i.to_be_bytes());
            let height = 1 + (i * 31 % MAX_HEIGHT as u64) as usize;
            list.insert_at_height(key.clone(), entry.clone(), height);
            model.insert(key, entry);
            check_links(&list);
        }
        assert!(list.iter().eq(model.iter()));
    }

    #[test]
    fn keys_added_in_order_or_in_reverse_give_the_same_rows() {
        let mut ascending = SkipList::default();
        let mut descending = SkipList::default();
        for n in 0..300_u64 {
            ascending.insert(ikey(&n.to_be_bytes(), 1), val(b"red"));
            descending.insert(ikey(&(299 - n).to_be_bytes(), 1), val(b"red"));
        }
        check_links(&ascending);
        check_links(&descending);
        assert_eq!(ascending.iter().count(), 300);
        assert!(ascending.iter().eq(descending.iter()));
    }

    #[test]
    fn random_heights_thin_out_and_match_an_ordered_map() {
        let mut list = SkipList::default();
        let mut model = BTreeMap::new();
        for i in 0..2000_u64 {
            let n = i * 7919 % 1601;
            let key = ikey(&[(n % 50) as u8], n);
            let entry = val(&i.to_be_bytes());
            list.insert(key.clone(), entry.clone());
            model.insert(key, entry);
        }
        check_links(&list);
        assert!(list.iter().eq(model.iter()));

        let on_level = |level| walk(&list, level).len();
        assert_eq!(on_level(0), 1601);
        assert!((300..500).contains(&on_level(1)), "{}", on_level(1));
        assert!((60..140).contains(&on_level(2)), "{}", on_level(2));
    }

    #[test]
    fn each_winning_roll_adds_a_level_up_to_the_cap() {
        let cases = [
            // the first roll misses
            (1, 1),
            (2, 1),
            (3, 1),
            (5, 1),
            // 4 and 12 win once, then miss on 1 and 3
            (4, 2),
            (12, 2),
            (16, 3),
            (64, 4),
            // one below the cap, then right at it
            (4_u64.pow(14), 15),
            (4_u64.pow(15), 16),
            // these would go past the cap
            (4_u64.pow(20), 16),
            (0, 16),
        ];
        for (random, want) in cases {
            assert_eq!(height_from(random), want, "random {random}");
        }
    }

    #[test]
    fn rows_come_out_in_key_order_newest_version_first() {
        let list = mod_example();
        let rows: Vec<_> = list.iter().map(|(k, e)| (k.clone(), e.clone())).collect();
        assert_eq!(
            rows,
            [
                (ikey(b"apple", 9), val(b"red")),
                (ikey(b"apple", 6), Entry::Tombstone),
                (ikey(b"apple", 3), val(b"green")),
                (ikey(b"banana", 1), val(b"yellow")),
            ]
        );
    }

    #[test]
    fn exhausted_iterator_keeps_returning_none() {
        let list = mod_example();
        let mut rows = list.iter();
        assert_eq!(rows.by_ref().count(), 4);
        assert!(rows.next().is_none());
        assert!(rows.next().is_none());
    }

    #[test]
    fn two_iterators_dont_affect_each_other() {
        let list = mod_example();
        let mut first = list.iter();
        first.next();
        first.next();
        assert_eq!(list.iter().count(), 4);
        assert_eq!(first.count(), 2);
    }
}
