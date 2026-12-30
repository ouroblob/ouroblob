//! The groups in the store of the cluster state. The record of a group is there as long
//! as the group is. For each volume there is one more, which only leads to it.

use ouroblob_meta::Meta;
use ouroblob_meta::Records;
use ouroblob_meta::StoredRecord;
use ouroblob_meta::read_record;
use ouroblob_types::ShelfId;
use ouroblob_types::Uuid;
use ouroblob_types::VolumeId;
use prost::Message;

use crate::Error;
use crate::GroupRecord;
use crate::GroupVolume;
use crate::Groups;
use crate::Read;
use crate::RecordCatalog;
use crate::WalkPage;
use crate::record_catalog::PAGE;

const GROUPS: &str = "group:";
/// Comes after the keys of all groups, which go on with a hexadecimal digit, and before
/// those of their volumes.
const GROUPS_END: &str = "group:g";

#[derive(Clone, PartialEq, Message)]
struct StoredGroup {
    #[prost(uint64, tag = "1")]
    created_ms: u64,
    #[prost(message, repeated, tag = "2")]
    data: Vec<StoredVolume>,
    #[prost(message, repeated, tag = "3")]
    parity: Vec<StoredVolume>,
}

#[derive(Clone, PartialEq, Message)]
struct StoredVolume {
    #[prost(uint64, tag = "1")]
    shelf: u64,
    #[prost(uint64, tag = "2")]
    volume: u64,
    #[prost(uint64, tag = "3")]
    length: u64,
}

fn group_key(id: Uuid) -> String {
    format!("{GROUPS}{id}")
}

fn volume_key(shelf: ShelfId, volume: VolumeId) -> String {
    format!("{GROUPS}volume:{:020}:{:020}", shelf.get(), volume.get())
}

fn encode(group: &GroupRecord) -> Vec<u8> {
    let stored = |volumes: &[GroupVolume]| {
        let volumes = volumes.iter().map(|GroupVolume { shelf, volume, length }| StoredVolume {
            shelf: shelf.get(),
            volume: volume.get(),
            length: *length,
        });
        volumes.collect()
    };
    let (data, parity) = (stored(&group.data), stored(&group.parity));
    StoredGroup { created_ms: group.created_ms, data, parity }.encode_to_vec()
}

fn invalid(key: &str, reason: String) -> Error {
    ouroblob_meta::Error::Invalid { key: key.to_owned(), reason }.into()
}

fn parse_id(key: &str, text: &str) -> Result<Uuid, Error> {
    text.parse().map_err(|error| invalid(key, format!("{error}")))
}

fn decode(key: &str, value: &[u8]) -> Result<GroupRecord, Error> {
    let id = parse_id(key, key.strip_prefix(GROUPS).unwrap_or_default())?;
    let stored = read_record::<StoredGroup>(key, value)?;
    let volumes = |volumes: Vec<StoredVolume>| {
        let volumes = volumes.into_iter().map(|StoredVolume { shelf, volume, length }| GroupVolume {
            shelf: ShelfId::new(shelf),
            volume: VolumeId::new(volume),
            length,
        });
        volumes.collect()
    };
    let (data, parity) = (volumes(stored.data), volumes(stored.parity));
    Ok(GroupRecord { id, created_ms: stored.created_ms, data, parity })
}

impl<S: Meta + Records> Groups for RecordCatalog<S> {
    async fn group_create(&self, group: &GroupRecord) -> Result<(), Error> {
        // Nothing else is ever written to any of these keys, so if one is there, it is ours
        self.store.record_put(&group_key(group.id), encode(group), None).await?;
        for GroupVolume { shelf, volume, .. } in group.volumes() {
            self.store.record_put(&volume_key(*shelf, *volume), group.id.to_string().into(), None).await?;
        }
        Ok(())
    }

    async fn group_find(
        &self,
        shelf: ShelfId,
        volume: VolumeId,
        read: Read,
    ) -> Result<Option<GroupRecord>, Error> {
        let key = volume_key(shelf, volume);
        let Some(id) = self.read(&key, read).await? else { return Ok(None) };
        let key = group_key(parse_id(&key, &String::from_utf8_lossy(&id))?);
        self.read(&key, read).await?.map(|value| decode(&key, &value)).transpose()
    }

    async fn group_list(&self) -> Result<Vec<GroupRecord>, Error> {
        let mut groups = Vec::new();
        let mut start = GROUPS.to_owned();
        loop {
            let page = self.store.record_scan(&start, GROUPS_END, PAGE).await?;
            for record in &page {
                groups.push(decode(&record.key, &record.value)?);
            }
            match page.last() {
                Some(last) if page.len() == PAGE => start = format!("{}\0", last.key),
                _ => return Ok(groups),
            }
        }
    }

    async fn group_walk(&self, start: Option<&str>, limit: usize) -> Result<WalkPage<GroupRecord>, Error> {
        let read = |stored: &StoredRecord| decode(&stored.key, &stored.value);
        self.walk_page((GROUPS, GROUPS_END), start, limit, read).await
    }

    async fn group_delete(&self, group: Uuid) -> Result<(), Error> {
        let key = group_key(group);
        let Some(value) = self.read(&key, Read::Fresh).await? else { return Ok(()) };
        for GroupVolume { shelf, volume, .. } in decode(&key, &value)?.volumes() {
            self.record_remove(&volume_key(*shelf, *volume)).await?;
        }
        // Last, as only this one says which others there are
        self.record_remove(&key).await
    }
}

#[cfg(test)]
#[path = "tests/record_groups.rs"]
pub(crate) mod tests;
