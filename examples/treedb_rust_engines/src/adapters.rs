use crate::{Engine, Op, Result};
use fjall::{Database as FjallDb, Keyspace, KeyspaceCreateOptions, OwnedWriteBatch, PersistMode};
use redb::{
    Database as RedbDb, Durability, ReadableDatabase, ReadableTable, TableDefinition, TableError,
};
use std::path::Path;

const DATA: TableDefinition<&[u8], &[u8]> = TableDefinition::new("kv");

pub struct Redb {
    db: RedbDb,
}

impl Redb {
    pub fn open(path: &Path) -> Result<Self> {
        Self::open_with_cache(path, None)
    }

    pub fn open_with_cache(path: &Path, cache_bytes: Option<usize>) -> Result<Self> {
        let mut builder = RedbDb::builder();
        if let Some(n) = cache_bytes {
            builder.set_cache_size(n);
        }
        let db = builder.create(path.join("redb.db"))?;
        let create = {
            let txn = db.begin_read()?;
            let missing = match txn.open_table(DATA) {
                Ok(_) => false,
                Err(TableError::TableDoesNotExist(_)) => true,
                Err(e) => return Err(e.into()),
            };
            missing
        };
        if create {
            let mut init = db.begin_write()?;
            init.set_durability(Durability::Immediate)?;
            drop(init.open_table(DATA)?);
            init.commit()?;
            // Persist the initial file name in the already-existing trial root.
            // This is setup only, not an extra sync in the timed write loop.
            std::fs::File::open(path)?.sync_all()?;
        }
        Ok(Self { db })
    }

    pub fn close(self) -> Result<()> {
        Ok(self.db.close()?)
    }
}

impl Engine for Redb {
    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        let txn = self.db.begin_read()?;
        let table = txn.open_table(DATA)?;
        let value = table.get(key)?.map(|guard| guard.value().to_vec());
        Ok(value)
    }

    fn write(&self, ops: &[Op<'_>]) -> Result<()> {
        if ops.is_empty() {
            return Ok(());
        }
        let mut txn = self.db.begin_write()?;
        txn.set_durability(Durability::Immediate)?;
        {
            let mut table = txn.open_table(DATA)?;
            for op in ops {
                match op {
                    Op::Set(k, v) => drop(table.insert(*k, *v)?),
                    Op::Delete(k) => drop(table.remove(*k)?),
                }
            }
        }
        // Never acknowledge a transaction before the durable commit.
        Ok(txn.commit()?)
    }

    fn scan(&self, start: &[u8], max: usize) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        if max == 0 {
            return Ok(Vec::new());
        }
        let txn = self.db.begin_read()?;
        let table = txn.open_table(DATA)?;
        let mut rows = Vec::with_capacity(max.min(1024));
        for row in table.range(start..)?.take(max) {
            let (key, val) = row?;
            rows.push((key.value().to_vec(), val.value().to_vec()));
        }
        Ok(rows)
    }

    fn settle(&self) -> Result<()> {
        // Immediate commits have already reached the durable committed root.
        // Do not force compaction or commit an empty write transaction.
        Ok(())
    }

    fn close(self: Box<Self>) -> Result<()> {
        Redb::close(*self)
    }
}

pub struct Fjall {
    // Drop the active keyspace handle before dropping the database.
    space: Keyspace,
    db: FjallDb,
}

impl Fjall {
    pub fn open(path: &Path) -> Result<Self> {
        Self::open_with_cache(path, None)
    }

    pub fn open_with_cache(path: &Path, cache_bytes: Option<usize>) -> Result<Self> {
        let mut builder = FjallDb::builder(path.join("fjall"));
        if let Some(n) = cache_bytes {
            builder = builder.cache_size(n as u64);
        }
        let db = builder.open()?;
        let create = !db.keyspace_exists("kv");
        let space = db.keyspace("kv", KeyspaceCreateOptions::default)?;
        if create {
            db.persist(PersistMode::SyncAll)?;
            std::fs::File::open(path)?.sync_all()?;
        }
        Ok(Self { space, db })
    }
}

impl Engine for Fjall {
    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        // Use a published snapshot rather than SeqNo::MAX. A competing
        // writer's half-applied, still unpublished batch must not leak.
        let snap = self.db.snapshot();
        let val = fjall::Readable::get(&snap, &self.space, key)?;
        Ok(val.map(|bytes| bytes.to_vec()))
    }

    fn write(&self, ops: &[Op<'_>]) -> Result<()> {
        if ops.is_empty() {
            return Ok(());
        }
        // One atomic, ordered write batch. SyncAll is performed while
        // holding the journal writer, before publishing the batch.
        let mut batch = OwnedWriteBatch::with_capacity(self.db.clone(), ops.len())
            .durability(Some(PersistMode::SyncAll));
        for op in ops {
            match op {
                Op::Set(k, v) => batch.insert(&self.space, *k, *v),
                Op::Delete(k) => batch.remove(&self.space, *k),
            }
        }
        Ok(batch.commit()?)
    }

    fn scan(&self, start: &[u8], max: usize) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        if max == 0 {
            return Ok(Vec::new());
        }
        let snap = self.db.snapshot();
        let mut rows = Vec::with_capacity(max.min(1024));
        for guard in fjall::Readable::range(&snap, &self.space, start..).take(max) {
            let (key, val) = guard.into_inner()?;
            rows.push((key.to_vec(), val.to_vec()));
        }
        Ok(rows)
    }

    fn settle(&self) -> Result<()> {
        // Journal durability fence, not forced LSM consolidation/compaction.
        Ok(self.db.persist(PersistMode::SyncAll)?)
    }

    fn close(self: Box<Self>) -> Result<()> {
        // Fjall exposes no fallible close. Report the persistence fence,
        // then drop the final handles so its workers and directory lock stop.
        self.settle()?;
        drop(self);
        Ok(())
    }
}
