//! [`Engine::compact`] merges a few chosen tables into new ones in one level, and drops the
//! versions no reader can reach anymore. [`Engine::compact_all`] does that with every table.
//!
//! After a flush, [`Engine::compact_if_needed`] keeps compacting what the [`Picker`] chooses until
//! every level is below its limit. If that fails, the flush still counts and the next one tries
//! again. These compactions use the current seq as `oldest_live`, so they drop every older version.
//!
//! `oldest_live` is the oldest snapshot still in use, so every reader is at or above it (a
//! watermark). For each user key, from newest to oldest:
//!
//! - versions above `oldest_live` are kept, since a snapshot above it might still read one
//! - the newest version at or below `oldest_live` is kept if it's a value. That's what
//!   every reader at the watermark or above sees, unless a newer version hides it
//! - if that version is a tombstone, it's only kept while a table deeper than the output level
//!   covers the key. It could be hiding an older value there
//! - everything older than that is dropped, since no reader can reach it
//!
//! Example: with `oldest_live = 7`, and no deeper tables:
//!
//! ```text
//! input                   what happens
//! apple@9 -> tombstone    above 7, kept
//! apple@7 -> green        newest <= 7, kept & marked `settled_key`
//! apple@3 -> red          older than `settled_key`, dropped
//!
//! banana@8 -> yellow      above 7, kept
//! banana@6 -> tombstone   newest <= 7, dropped but marked `settled_key`
//! banana@2 -> green       older than `settled_key`, dropped
//!
//! cherry@5 -> pink        newest <= 7, kept & marked `settled_key`
//!
//! output: (apple@9 -> tombstone) (apple@7 -> green) (banana@8 -> yellow) (cherry@5 -> pink)
//! ```
//!
//! Notice that banana@6 was not propagated. Although it was the `settled_key`,
//! it was a tombstone with nothing deeper to hide, so it isn't needed anymore. We still mark it,
//! because it should shadow all older versions of banana.
//!
//! Compaction commits the same way a flush does. The new tables are written and synced first.
//! Then [`Manifest::append`] saves one edit that swaps the old tables for the new ones, and the
//! old files are deleted after that.
//!
//! [`Picker`]: super::picker::Picker
//! [`Manifest::append`]: super::manifest::Manifest::append

use super::levels::{Levels, NUM_LEVELS};
use super::version_edit::{DeletedFile, FileMeta, VersionEdit};
use super::{BLOCK_SIZE_TARGET, Engine, EngineError, SsTableHandle, delete_all, table_sources};
use crate::entry::Entry;
use crate::keys::SeqNum;
use crate::merge::MergeIterator;
use crate::record::Record;
use crate::sstable::{SsTableBuilder, SsTableBuilderError};
use std::io;
use std::path::PathBuf;

/// How big a compacted table can get before the next user key starts a new one
pub(super) const TABLE_SIZE_TARGET: u64 = 64 * 1024 * 1024;

/// What [`Engine::compact`] reports once the new tables are in place
///
/// Failing to delete an old file doesn't undo the compaction, since the engine already
/// reads from the new table. So those failures are reported here instead of as an error
#[derive(Debug, Default)]
pub(crate) struct CompactionOutcome {
    /// Old files that couldn't be deleted, each with the error from deleting it
    pub(super) cleanup_failures: Vec<(PathBuf, io::Error)>,
}

impl Engine {
    /// Merges the tables in `file_numbers` into new tables in `output_level`, saves the swap in
    /// the manifest, then deletes the old files
    ///
    /// The tables can come from different levels, and every other table stays as it is. Choosing
    /// nothing does nothing.
    ///
    /// Versions that no reader at `oldest_live` or above can see are dropped. A tombstone
    /// also has to stay while a table deeper than `output_level` covers its key,
    /// since it could be hiding an older value there.
    ///
    /// Once a new table reaches `table_size_target`, the next user key starts another one. All
    /// versions of a user key stay in the same table, even if that makes it bigger.
    ///
    /// The caller has to choose inputs that are safe to move. A table can't move below an older
    /// version of any of its keys, because lookups stop at the first version they find. So these
    /// have to come along:
    ///
    /// - for a table in level 0, every older level 0 table that overlaps it. Each one can make
    ///   the range bigger, so continue searching until no more join
    /// - then going down one level at a time, every table that overlaps the range so far. This
    ///   includes the levels between the inputs and `output_level`
    ///
    /// Leaving out an overlapping table in `output_level` is caught, and returned as
    /// [`EngineError::Levels`]. The others aren't checked, and reads would return old values
    ///
    /// Every file number has to be a live table, and `output_level` can't be 0. That's only
    /// checked in debug builds
    ///
    /// On any error the engine still uses the old tables. If it fails before the edit is saved, the
    /// new tables it created are deleted, so a retry on a full disk doesn't fill it up even more.
    ///
    /// If saving the edit fails, the new tables stay. The edit might be on disk anyway, and then
    /// the next open needs them. If it isn't, that open deletes them.
    ///
    /// # Errors
    ///
    /// - [`EngineError::Stopped`] if an earlier WAL write failed
    /// - [`EngineError::Read`] if an old table can't be read, or a new one can't be opened again
    /// - [`EngineError::Build`] if a new table can't be written
    /// - [`EngineError::Io`] if the data folder can't be synced
    /// - [`EngineError::Levels`] if the new tables would overlap others in `output_level`, or
    ///   there's no such level
    /// - [`EngineError::Manifest`] if the edit can't be saved
    pub(super) fn compact(
        &mut self,
        file_numbers: &[u64],
        output_level: u8,
        oldest_live: SeqNum,
    ) -> Result<CompactionOutcome, EngineError> {
        debug_assert!(output_level > 0, "level 0 is only for flushes");
        self.check_running()?;
        if file_numbers.is_empty() {
            return Ok(CompactionOutcome::default());
        }
        // gather all tables that are going to be affected by the compaction (`chosen`),
        // and all that aren't (`kept`)
        let (chosen, kept): (Vec<_>, Vec<_>) = self
            .sstables
            .iter()
            .cloned()
            .partition(|h| file_numbers.contains(&h.meta.file_number));
        debug_assert_eq!(
            chosen.len(),
            file_numbers.len(),
            "every input has to be a live table"
        );
        let records = MergeIterator::new(table_sources(chosen.iter()));
        let mut created: Vec<PathBuf> = Vec::new();
        // everything that can fail before the append goes in here, so there's one place to clean up
        let (new_files, levels) =
            match self.build_levels(records, kept, &mut created, output_level, oldest_live) {
                Ok(built) => built,
                Err(e) => {
                    // if a delete fails too, the next open tries again
                    delete_all(created);
                    return Err(e);
                }
            };
        let edit = VersionEdit {
            deleted_files: chosen
                .iter()
                .map(|h| DeletedFile {
                    level: h.meta.level,
                    file_number: h.meta.file_number,
                })
                .collect(),
            new_files,
            ..Default::default()
        };
        self.manifest.append(edit, self.seq)?;
        self.sstables = levels;
        let paths = chosen.iter().map(|h| self.table_path(h.meta.file_number));
        Ok(CompactionOutcome {
            cleanup_failures: delete_all(paths),
        })
    }

    /// Compacts what the [`Picker`](super::picker::Picker) chooses until no level needs it anymore.
    ///
    /// Each compaction saves its own edit, so the ones that finished stay if a later one fails.
    /// Nothing is read at an older seq yet, so it only keeps what a reader sees now.
    ///
    /// If only one table is chosen, there's nothing to merge it with. It moves to the output level
    /// by just saving an edit, and keeps its file and its file number.
    ///
    /// # Errors
    ///
    /// Same as [`Engine::compact`], from the first compaction that fails. The ones after it aren't
    /// tried, and old files that couldn't be deleted aren't reported.
    pub(super) fn compact_if_needed(&mut self) -> Result<CompactionOutcome, EngineError> {
        let mut cleanup_failures: Vec<(PathBuf, io::Error)> = Vec::new();
        loop {
            let tables: Vec<&FileMeta> = self.sstables.iter().map(|h| &h.meta).collect();
            let Some(compaction) = self.picker.pick(&tables) else {
                break;
            };
            if compaction.file_numbers.len() == 1 {
                self.move_table(compaction.file_numbers[0], compaction.output_level)?;
                continue;
            }
            cleanup_failures.extend(
                self.compact(&compaction.file_numbers, compaction.output_level, self.seq)?
                    .cleanup_failures,
            );
        }
        Ok(CompactionOutcome { cleanup_failures })
    }

    /// Moves a table to `output_level` without rewriting it.
    ///
    /// No table in that level can overlap it.
    ///
    /// # Errors
    ///
    /// - [`EngineError::Stopped`] if an earlier WAL write failed
    /// - [`EngineError::Levels`] if it overlaps another table in `output_level`
    /// - [`EngineError::Manifest`] if the edit can't be saved. The table is still in its old level
    fn move_table(&mut self, file_number: u64, output_level: u8) -> Result<(), EngineError> {
        self.check_running()?;
        let mut all_handles: Vec<SsTableHandle> = self.sstables.iter().cloned().collect();
        let handle = all_handles
            .iter_mut()
            .find(|h| h.meta.file_number == file_number)
            .expect("the picker only chooses live tables");
        let old_level = handle.meta.level;
        handle.meta.level = output_level;
        let edit = VersionEdit {
            deleted_files: vec![DeletedFile {
                level: old_level,
                file_number,
            }],
            new_files: vec![handle.meta.clone()],
            ..Default::default()
        };
        let levels = Levels::from_tables(all_handles)?;
        self.manifest.append(edit, self.seq)?;
        self.sstables = levels;
        Ok(())
    }

    /// Why the compaction after the last flush failed, or `None` if it worked
    ///
    /// Nothing is lost when that happens. Reads get slower until a later flush manages to compact.
    pub(crate) fn compaction_error(&self) -> Option<&EngineError> {
        self.compaction_error.as_ref()
    }

    /// Compacts every table into the deepest level that's active, level 1 if none are.
    ///
    /// The engine never needs this by itself. It's for freeing space right away, like after
    /// deleting most of the data
    ///
    /// # Errors
    ///
    /// Same as [`Engine::compact`]
    pub(crate) fn compact_all(
        &mut self,
        oldest_live: SeqNum,
    ) -> Result<CompactionOutcome, EngineError> {
        let output_level = self.sstables.deepest_level().unwrap_or(0).max(1);
        let file_numbers: Vec<u64> = self.sstables.iter().map(|h| h.meta.file_number).collect();
        self.compact(&file_numbers, output_level as u8, oldest_live)
    }

    /// Writes the new tables with [`Engine::write_compacted`], and arranges them with the `kept` ones
    ///
    /// Returns the metadata of the new tables, and the levels to use once the edit is saved.
    ///
    /// # Errors
    ///
    /// Same as [`Engine::write_compacted`], plus [`EngineError::Levels`] if the tables don't fit
    /// together. Either way, `created` has the path of every new file
    fn build_levels(
        &mut self,
        records: MergeIterator,
        kept: Vec<SsTableHandle>,
        created: &mut Vec<PathBuf>,
        output_level: u8,
        oldest_live: SeqNum,
    ) -> Result<(Vec<FileMeta>, Levels), EngineError> {
        let new_tables = self.write_compacted(records, created, output_level, oldest_live)?;
        let new_files = new_tables.iter().map(|h| h.meta.clone()).collect();
        let levels = Levels::from_tables(kept.into_iter().chain(new_tables).collect())?;
        Ok((new_files, levels))
    }

    /// Writes every record of `records` that the [`GarbageCollector`] keeps into new tables in
    /// `output_level`, and opens each one with [`Engine::finish_table`]
    ///
    /// Nothing is saved in the manifest yet. A table is only started once there's a record to
    /// put in it, because an sstable can't be empty
    ///
    /// The path of every file it creates is added to `created`, so the caller can delete them even
    /// if this fails
    ///
    /// # Errors
    ///
    /// Same as [`Engine::compact`], except that it never returns [`EngineError::Levels`] or
    /// [`EngineError::Stopped`]
    fn write_compacted(
        &mut self,
        records: MergeIterator,
        created: &mut Vec<PathBuf>,
        output_level: u8,
        oldest_live: SeqNum,
    ) -> Result<Vec<SsTableHandle>, EngineError> {
        let mut finished_tables: Vec<SsTableHandle> = Vec::new();
        let mut current: Option<UnfinishedTable> = None;
        let mut gc = GarbageCollector::new(oldest_live, self.tables_below(output_level));
        for record in records {
            // a read error stops the whole compaction. carrying on would write a table
            // missing every record after the bad block
            let record = record?;
            if !gc.keep(&record) {
                continue;
            }
            let full = current
                .take_if(|table| table.ends_before(&record.key.user_key, self.table_size_target));
            if let Some(table) = full {
                finished_tables.push(self.finish_table(
                    table.builder,
                    table.file_number,
                    output_level,
                )?);
            }
            let table = match &mut current {
                Some(table) => table,
                None => current.insert(self.start_table(created)?),
            };
            table.add(record)?;
        }
        if let Some(table) = current {
            finished_tables.push(self.finish_table(
                table.builder,
                table.file_number,
                output_level,
            )?);
        }
        Ok(finished_tables)
    }

    /// Creates the file for a new table, and adds its path to `created`
    ///
    /// # Errors
    ///
    /// - [`EngineError::Manifest`] if there's no file number left
    /// - [`EngineError::Build`] if the file can't be created
    fn start_table(&mut self, created: &mut Vec<PathBuf>) -> Result<UnfinishedTable, EngineError> {
        let file_number = self.manifest.take_file_number()?;
        let path = self.table_path(file_number);
        let builder = SsTableBuilder::new(&path, BLOCK_SIZE_TARGET)?;
        // only added once the file is ours. if something else already had that name, the cleanup
        // would delete it
        created.push(path);
        Ok(UnfinishedTable {
            file_number,
            builder,
            last_user_key: None,
        })
    }

    /// The metadata of every table in a level deeper than `level`
    fn tables_below(&self, level: u8) -> Vec<FileMeta> {
        (level as usize + 1..NUM_LEVELS)
            .flat_map(|level| self.sstables.level(level))
            .map(|h| h.meta.clone())
            .collect()
    }
}

/// A table that [`Engine::write_compacted`] is still adding records to
struct UnfinishedTable {
    file_number: u64,
    builder: SsTableBuilder,
    /// The user key of the last record added. `None` while the table is empty
    last_user_key: Option<Vec<u8>>,
}

impl UnfinishedTable {
    /// Whether `user_key` has to go into the next table instead of this one
    ///
    /// That's only true once this table has reached `size_target`, and `user_key` is a new key. All
    /// versions of a key stay in one table
    fn ends_before(&self, user_key: &[u8], size_target: u64) -> bool {
        self.builder.estimated_size() >= size_target
            && self.last_user_key.as_deref() != Some(user_key)
    }

    /// Adds `record` to the end of the table
    fn add(&mut self, record: Record) -> Result<(), SsTableBuilderError> {
        self.builder.add(&record.key, &record.entry)?;
        self.last_user_key = Some(record.key.user_key);
        Ok(())
    }
}

/// Decides which versions survive [`Engine::compact`], following the rules in the
/// module docs
///
/// Records have to come in ascending [`InternalKey`] order, so each user key's versions
/// show up newest first. That's why it only has to remember the last user key it settled,
/// the same way [`Visible`] does
///
/// [`InternalKey`]: crate::keys::InternalKey
/// [`Visible`]: crate::visible::Visible
struct GarbageCollector {
    /// The oldest snapshot still in use. Every version above it is kept
    oldest_live: SeqNum,
    /// The user key whose newest version <= `oldest_live` was already seen. Its
    /// older versions get dropped
    settled_key: Option<Vec<u8>>,
    /// Every table deeper than the output level. One of them could hold an
    /// older version that a tombstone hides
    deeper: Vec<FileMeta>,
}

impl GarbageCollector {
    fn new(oldest_live: SeqNum, deeper: Vec<FileMeta>) -> Self {
        Self {
            oldest_live,
            settled_key: None,
            deeper,
        }
    }

    /// Returns `true` if `record` goes into the compacted table
    fn keep(&mut self, record: &Record) -> bool {
        // keep any version newer than the watermark,
        // as readers above it may need them
        if record.key.seq > self.oldest_live {
            return true;
        }
        // reject versions that come after a selected/settled one,
        // they're older
        if self.settled_key.as_deref() == Some(record.key.user_key.as_slice()) {
            return false;
        }
        self.settled_key = Some(record.key.user_key.clone());

        match &record.entry {
            Entry::Value(_) => true,
            // if we encounter a tombstone, we can only drop it if we're sure
            // there are no matching keys in other tables in deeper levels
            Entry::Tombstone => self
                .deeper
                .iter()
                .any(|meta| meta.covers(&record.key.user_key)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_util::{rec, val};

    #[test]
    fn garbage_collector_follows_the_module_doc_example() {
        let records = [
            rec(b"apple", 9, Entry::Tombstone),
            rec(b"apple", 7, val(b"green")),
            rec(b"apple", 3, val(b"red")),
            rec(b"banana", 8, val(b"yellow")),
            rec(b"banana", 6, Entry::Tombstone),
            rec(b"banana", 2, val(b"green")),
            rec(b"cherry", 5, val(b"pink")),
        ];
        let mut gc = GarbageCollector::new(7, vec![]);
        let kept: Vec<bool> = records.iter().map(|r| gc.keep(r)).collect();
        assert_eq!(kept, [true, true, false, true, false, false, true]);
    }
}
