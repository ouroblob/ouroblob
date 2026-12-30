use std::iter;

use bytes::Bytes;
use futures_util::future::join_all;
use ouroblob_catalog::Catalog;
use ouroblob_catalog::Chunk;
use ouroblob_catalog::GroupRecord;
use ouroblob_catalog::Read;
use ouroblob_group::ReplicaVolumes;
use ouroblob_group::Scheme;
use ouroblob_group::restore;
use ouroblob_meta::Cluster;
use ouroblob_proto::replica::VolumeId;
use ouroblob_types::Offset;

use crate::nodes::Nodes;

/// Restores the data of a chunk of which no copy can be read, if one of them is in a group
/// and enough other volumes of that can be read.
pub(crate) async fn chunk_restore<C: Catalog, K: Cluster>(
    catalog: &C,
    nodes: &Nodes<K>,
    chunk: &Chunk,
) -> Option<Bytes> {
    for offset in &chunk.offsets {
        let group = catalog.group_find(offset.shelf, offset.volume, Read::Cached).await;
        if let Ok(Some(group)) = group
            && let Some(data) = copy_restore(nodes, &group, *offset, chunk).await
        {
            return Some(data);
        }
    }
    None
}

async fn copy_restore<K: Cluster>(
    nodes: &Nodes<K>,
    group: &GroupRecord,
    offset: Offset,
    chunk: &Chunk,
) -> Option<Bytes> {
    let scheme = Scheme::new(group.data.len(), group.parity.len()).ok()?;
    let number = group.number_of(offset.shelf, offset.volume)?;
    let places = group.volumes().map(async |volume| {
        let id = VolumeId { shelf: volume.shelf.get(), volume: volume.volume.get() };
        Some((nodes.replica_of(volume.shelf).await?, id))
    });
    let places = join_all(places).await;
    // Nobody knows how long the owner is that comes after the data
    let end = offset.position.checked_add(ouroblob_shelf::Chunk::max_size(chunk.length))?;
    let range = offset.position..end.min(group.data.get(number)?.length);
    let others = (0..scheme.volumes()).filter(|other| *other != number);
    for without in iter::once(None).chain(others.map(Some)) {
        let mut places = places.clone();
        if let Some(without) = without {
            places[without] = None;
        }
        let volumes = ReplicaVolumes::new(places);
        // Too few may be left without this one, but not without another one that is away
        let Ok(bytes) = restore(&volumes, scheme, number, range.clone()).await else { continue };
        // If its CRCs are wrong, one of the volumes is damaged, and nobody knows which
        if let Ok(restored) = ouroblob_shelf::Chunk::parse(offset, &bytes.into())
            // It may be another one, if a disk was put back to an older state
            && (restored.len, restored.crc) == (chunk.length, chunk.crc32c)
        {
            return restored.data;
        }
    }
    None
}
