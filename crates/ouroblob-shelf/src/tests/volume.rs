use std::fs;
use std::os::unix::fs::FileExt;

use futures_util::future::join_all;
use ouroblob_types::Disk;

use super::*;
use crate::Shelf;
use crate::ShelfOptions;
use crate::chunk::MAX_OWNER;
use crate::directory::Directory;
use crate::format::seal;
use crate::format::u16_at;

const SHELF: ShelfId = ShelfId::new(1);
const UUID: Uuid = Uuid::from_u128(7);
const ID: VolumeId = VolumeId::new(3);

struct Fixture {
    _dir: tempfile::TempDir,
    path: PathBuf,
}

async fn lock(dir: &tempfile::TempDir) -> Arc<Lock> {
    let dir = Directory::open(dir.path()).await.expect("opens it");
    Arc::new(Lock::take(&dir).await.expect("locks it"))
}

impl Fixture {
    async fn new() -> (Self, Rc<Volume>) {
        let dir = tempfile::tempdir().expect("a temporary directory");
        let path = dir.path().join("3.vol");
        let header = VolumeHeader { shelf: UUID, id: ID, created_ms: 1 };
        let file = compio::fs::OpenOptions::new().read(true).write(true).create_new(true).open(&path).await;
        let file = file.expect("creates it");
        let volume = Volume::create(file, path.clone(), SHELF, header, lock(&dir).await, Health::default());
        let volume = volume.await.expect("creates it");
        (Self { _dir: dir, path }, Rc::new(volume))
    }

    async fn open(&self) -> Volume {
        self.open_as(UUID, ID).await.expect("opens it")
    }

    async fn open_as(&self, uuid: Uuid, id: VolumeId) -> Result<Volume, Error> {
        let file = File::open(&self.path).await.expect("is there");
        Volume::open(file, self.path.clone(), SHELF, uuid, id).await
    }

    async fn inspect(&self) -> (u64, bool) {
        self.inspect_as(UUID).await
    }

    async fn inspect_as(&self, uuid: Uuid) -> (u64, bool) {
        let file = File::open(&self.path).await.expect("is there");
        let (len, footer) = Volume::inspect(&file, uuid, ID).await.expect("inspects it");
        (len, footer.is_some())
    }

    fn bytes(&self) -> Vec<u8> {
        fs::read(&self.path).expect("reads it")
    }

    fn file(&self) -> fs::File {
        fs::OpenOptions::new().read(true).write(true).open(&self.path).expect("opens it")
    }
}

/// Data in which no two blocks are the same.
fn data(len: usize) -> Bytes {
    (0..len).map(|at| (at % 251 + at / BLOCK) as u8).collect()
}

fn at(position: u64) -> Offset {
    Offset { shelf: SHELF, volume: ID, position }
}

async fn write(volume: &Volume, data: &Bytes) -> Offset {
    let crc = crc32c::crc32c(data);
    volume.write(Bytes::from_static(b"owner"), data.clone(), crc).await.expect("writes it")
}

/// Writes all at the same time, in a task each.
async fn write_together(volume: &Rc<Volume>, all: &[Bytes]) -> Vec<Offset> {
    let tasks: Vec<_> = all
        .iter()
        .map(|data| {
            let (volume, data) = (volume.clone(), data.clone());
            compio::runtime::spawn(async move { write(&volume, &data).await })
        })
        .collect();
    let mut offsets = Vec::new();
    for task in tasks {
        offsets.push(task.await.expect("doesn't panic"));
    }
    offsets
}

fn take(volume: Rc<Volume>) -> Volume {
    Rc::into_inner(volume).expect("no task has it any more")
}

#[compio::test]
async fn test_the_bytes_of_a_chunk() {
    let (fixture, volume) = Fixture::new().await;
    let cat = data(5120);
    let owner = Bytes::from_static(b"photos/cat.jpg");
    let first = {
        let (volume, cat) = (volume.clone(), cat.clone());
        compio::runtime::spawn(async move { volume.write(owner, cat.clone(), crc32c::crc32c(&cat)).await })
    };
    let next = {
        let volume = volume.clone();
        compio::runtime::spawn(async move { write(&volume, &data(1)).await })
    };
    let offset = first.await.expect("doesn't panic").expect("writes it");
    assert_eq!(offset.to_string(), "1:3:4096");
    assert_eq!(next.await.expect("doesn't panic").to_string(), "1:3:9304");

    let bytes = fixture.bytes();
    assert_eq!(bytes.len(), 3 * PAGE);
    assert_eq!(bytes[4096..4104], *b"CHNK\x01\0\x0e\0");
    assert_eq!(bytes[4104..4120], 7_u128.to_be_bytes());
    assert_eq!(bytes[4120..4128], 3_u64.to_le_bytes());
    assert_eq!(bytes[4128..4136], 4096_u64.to_le_bytes());
    assert_ne!(bytes[4136..4144], [0; 8], "the time");
    assert_eq!(bytes[4144..4148], 5120_u32.to_le_bytes());
    assert_eq!(bytes[4148..4152], crc32c::crc32c(&cat).to_le_bytes());
    assert_eq!(bytes[4152..4156], crc32c::crc32c(b"photos/cat.jpg").to_le_bytes());
    assert_eq!(bytes[4156..4160], crc32c::crc32c(&bytes[4096..4156]).to_le_bytes());
    assert_eq!(bytes[4160..4164], crc32c::crc32c(&cat).to_le_bytes());
    assert_eq!(bytes[4164..9284], cat);
    assert_eq!(bytes[9284..9298], *b"photos/cat.jpg");
    assert_eq!(bytes[9298..9304], [0; 6]);
    assert_eq!(bytes[9304..9310], *b"CHNK\0\0");
    assert!(bytes[9304 + chunk_size(1, 5)..].iter().all(|byte| *byte == 0));

    take(volume).close().await.expect("closes it");
    let footer = VolumeFooter::decode(&fixture.bytes()[3 * PAGE..]).expect("has a footer");
    assert_eq!((footer.shelf, footer.id, footer.chunks), (UUID, ID, 2));
    assert_eq!(footer.end, 9304 + chunk_size(1, 5) as u64);
}

#[compio::test]
async fn test_every_size_is_read_back() {
    let (fixture, volume) = Fixture::new().await;
    // Around the ends of the first read and of the blocks
    let sizes = [
        0,
        1,
        BLOCK - 69,
        BLOCK - 68,
        BLOCK - 67,
        BLOCK - 64,
        BLOCK - 1,
        BLOCK,
        BLOCK + 1,
        2 * BLOCK - 1,
        2 * BLOCK,
        2 * BLOCK + 1,
        MAX_DATA - 1,
        MAX_DATA,
    ];
    let mut written = Vec::new();
    for size in sizes {
        let data = data(size);
        let offset = write(&volume, &data).await;
        assert_eq!(volume.read(offset).await.expect("reads it"), data, "{size} bytes");
        written.push((offset, data));
    }
    let reader = fixture.open().await;
    for (offset, data) in &written {
        assert_eq!(reader.read(*offset).await.expect("reads it"), data, "{} bytes", data.len());
    }
    assert_eq!(reader.len(), volume.len());
    assert_eq!(volume.len(), fixture.bytes().len() as u64);
}

#[compio::test]
async fn test_ranges() {
    let (_fixture, volume) = Fixture::new().await;
    for size in [0, 1, 5120, BLOCK, 3 * BLOCK + 5, MAX_DATA] {
        let data = data(size);
        let offset = write(&volume, &data).await;
        let mut ends = vec![0, 1, 100, size / 2, size.saturating_sub(1), size];
        for block in 1..=3 {
            ends.extend([block * BLOCK - 65, block * BLOCK - 1, block * BLOCK, block * BLOCK + 1]);
        }
        ends.retain(|end| *end <= size);
        for &start in &ends {
            for &end in ends.iter().filter(|end| **end >= start) {
                let range = volume.read_range(offset, start as u64..end as u64).await.expect("reads it");
                assert_eq!(range, data[start..end], "{start}..{end} of {size}");
            }
        }
        #[expect(clippy::reversed_empty_ranges, reason = "it is wrong on purpose")]
        for range in [0..size as u64 + 1, size as u64 + 1..size as u64 + 1, 2..1, 0..u64::MAX] {
            let error = volume.read_range(offset, range.clone()).await.expect_err("isn't in the data");
            assert!(matches!(error, Error::InvalidArgument { .. }), "{range:?}: {error}");
        }
    }
}

#[compio::test]
async fn test_another_chunk_than_the_expected_one_is_not_read() {
    let (_fixture, volume) = Fixture::new().await;
    for size in [0, 100, 3 * BLOCK + 5] {
        let data = data(size);
        let offset = write(&volume, &data).await;
        let (crc, end) = (crc32c::crc32c(&data), size as u64);
        for range in [None, Some(0..end), Some(end..end), Some(end / 2..end)] {
            let expected = &data[range.clone().map_or(0..size, |range| range.start as usize..size)];
            let read = volume.read_expected(offset, crc, range.clone()).await;
            assert_eq!(read.expect("it is this one"), expected);
            let error = volume.read_expected(offset, crc ^ 1, range).await.expect_err("it is another one");
            assert!(matches!(error, Error::OtherChunk { offset: at } if at == offset), "{error}");
        }
    }
}

#[compio::test]
async fn test_a_range_ignores_damage_elsewhere() {
    let (fixture, volume) = Fixture::new().await;
    let data = data(3 * BLOCK);
    let offset = write(&volume, &data).await;
    // In the second block, after three CRCs
    fixture.file().write_all_at(&[0xff, 0, 0xff], 4096 + 76 + BLOCK as u64 + 50).expect("damages it");

    let block = BLOCK as u64;
    for range in [0..block, 2 * block..3 * block, 2 * block + 5..2 * block + 6] {
        let part = volume.read_range(offset, range.clone()).await.expect("is not damaged");
        assert_eq!(part, data[range.start as usize..range.end as usize]);
    }
    for range in [block..block + 1, 0..block + 1, 2 * block - 1..3 * block] {
        let error = volume.read_range(offset, range).await.expect_err("is damaged");
        assert!(matches!(error, Error::Damaged { .. }), "{error}");
    }
    assert!(matches!(volume.read(offset).await, Err(Error::Damaged { .. })));
}

#[compio::test]
async fn test_writes_at_the_same_time_share_a_batch() {
    let (fixture, volume) = Fixture::new().await;
    let all: Vec<_> = (0..50).map(|n| data(n * 100)).collect();
    let mut batches = vec![write_together(&volume, &all).await];
    batches.push(write_together(&volume, &all).await);

    let bytes = fixture.bytes();
    assert!(bytes.len().is_multiple_of(PAGE));
    let mut end = PAGE as u64;
    for offsets in batches {
        let mut position = end.next_multiple_of(PAGE as u64);
        for (index, (offset, data)) in offsets.iter().zip(&all).enumerate() {
            assert_eq!(offset.position, position, "there is no space between chunks");
            assert_eq!(u16_at(&bytes, position as usize + 4) == 1, index == 0, "flag of chunk {index}");
            assert_eq!(volume.read(*offset).await.expect("reads it"), data);
            position += chunk_size(data.len(), 5) as u64;
        }
        end = position;
    }
}

#[compio::test]
async fn test_large_writes_at_the_same_time() {
    let (_fixture, volume) = Fixture::new().await;
    let all = vec![data(MAX_DATA); 5];
    let offsets = write_together(&volume, &all).await;
    // Two fill a batch
    assert_eq!(offsets.iter().filter(|offset| offset.position.is_multiple_of(4096)).count(), 3);
    for offset in offsets {
        assert_eq!(volume.read(offset).await.expect("reads it"), all[0]);
    }
}

#[compio::test]
async fn test_wrong_arguments_are_refused() {
    let (fixture, volume) = Fixture::new().await;
    let longest_owner = Bytes::from(vec![1; MAX_OWNER]);
    for (owner, data, crc) in [
        (Bytes::from(vec![1; MAX_OWNER + 1]), Bytes::new(), 0),
        (Bytes::new(), data(MAX_DATA + 1), crc32c::crc32c(&data(MAX_DATA + 1))),
        (Bytes::new(), data(BLOCK + 1), crc32c::crc32c(&data(BLOCK + 1)) ^ 1),
        (Bytes::new(), Bytes::new(), 1),
    ] {
        let error = volume.write(owner, data, crc).await.expect_err("is wrong");
        assert!(matches!(error, Error::InvalidArgument { .. }), "{error}");
    }
    assert_eq!(fixture.bytes().len(), PAGE, "nothing was written");
    let offset = volume.write(longest_owner, data(1), crc32c::crc32c(&data(1))).await.expect("still works");
    assert_eq!(volume.read(offset).await.expect("reads it"), data(1));

    for other in [Offset { shelf: ShelfId::new(2), ..offset }, Offset { volume: VolumeId::new(4), ..offset }]
    {
        let error = volume.read(other).await.expect_err("is elsewhere");
        assert!(matches!(error, Error::InvalidArgument { .. }), "{error}");
    }
}

#[compio::test]
async fn test_an_offset_without_a_chunk() {
    let (fixture, volume) = Fixture::new().await;
    let offset = write(&volume, &data(5120)).await;
    let end = volume.len();
    take(volume).close().await.expect("closes it");
    let reader = fixture.open().await;
    for position in (0..end + 2 * PAGE as u64).chain([1 << 40, i64::MAX as u64, u64::MAX - 7, u64::MAX]) {
        if position == offset.position {
            continue;
        }
        for result in [reader.read(at(position)).await, reader.read_range(at(position), 0..0).await] {
            let error = result.expect_err("no chunk starts there");
            assert!(matches!(error, Error::NoChunk { .. }), "at {position}: {error}");
        }
    }
}

#[compio::test]
async fn test_every_damaged_byte_is_found() {
    let (fixture, volume) = Fixture::new().await;
    let file = fixture.file();
    for (size, step) in [(300, 1), (2 * BLOCK + 10, 97)] {
        let data = data(size);
        let start = write(&volume, &data).await.position;
        let bytes = fixture.bytes();
        // The header, the data and its CRCs
        let needed = (data_start(size) + size) as u64;
        for position in (start..start + chunk_size(size, 5) as u64).step_by(step) {
            let good = bytes[position as usize];
            for bad in [good ^ 1, good ^ 0x80, !good] {
                file.write_all_at(&[bad], position).expect("damages it");
                match volume.read(at(start)).await {
                    Err(Error::NoChunk { .. }) => assert!(position < start + 4, "at {position}"),
                    Err(Error::Damaged { .. }) => assert!((start + 4..start + needed).contains(&position)),
                    Err(error) => panic!("at {position}: {error}"),
                    // Nobody asked for the owner, or the zeros after it
                    Ok(read) => {
                        assert!(position >= start + needed, "at {position}");
                        assert_eq!(read, data);
                    }
                }
            }
            file.write_all_at(&[good], position).expect("repairs it");
        }
        assert_eq!(volume.read(at(start)).await.expect("is repaired"), data);
    }
}

#[compio::test]
async fn test_a_chunk_that_is_cut_off() {
    let (fixture, volume) = Fixture::new().await;
    let data = data(BLOCK + 10);
    let start = write(&volume, &data).await.position;
    let needed = (data_start(data.len()) + data.len()) as u64;
    let bytes = fixture.bytes();
    let file = fixture.file();
    for len in (1..needed).step_by(61).chain([needed - 1, needed - 4, needed - 5, 64]) {
        file.write_all_at(&bytes, 0).expect("repairs it");
        file.set_len(start + len).expect("cuts it");
        let error = fixture.open().await.read(at(start)).await.expect_err("is cut off");
        match error {
            Error::NoChunk { .. } => assert!(len < 4),
            Error::Damaged { .. } => {}
            _ => panic!("{len} bytes: {error}"),
        }
        // Zeros, as a crash may leave them
        file.set_len(start + needed).expect("extends it");
        let result = volume.read(at(start)).await;
        assert!(matches!(result, Err(Error::Damaged { .. } | Error::NoChunk { .. })), "{len} bytes");
    }
}

#[compio::test]
async fn test_a_far_range_of_a_damaged_chunk() {
    let (fixture, volume) = Fixture::new().await;
    let data = data(5 * BLOCK);
    let start = write(&volume, &data).await.position;
    let bytes = fixture.bytes();
    let file = fixture.file();
    let range = 4 * BLOCK as u64 + 10..4 * BLOCK as u64 + 20;
    let data_start = start + 64 + 5 * 4;
    // The header, the CRC of the block, and the block, but not the rest
    let needed = (0..64).chain(80..84).map(|at| start + at).chain([data_start + 4 * BLOCK as u64]);
    for position in needed {
        let good = bytes[position as usize];
        file.write_all_at(&[!good], position).expect("damages it");
        let error = volume.read_range(at(start), range.clone()).await.expect_err("is damaged");
        assert!(matches!(error, Error::Damaged { .. } | Error::NoChunk { .. }), "{error}");
        file.write_all_at(&[good], position).expect("repairs it");
    }
    let part = volume.read_range(at(start), range.clone()).await.expect("is repaired");
    assert_eq!(part, data[range.start as usize..range.end as usize]);

    for end in [data_start + 5 * BLOCK as u64 - 1, data_start + 4 * BLOCK as u64, data_start - 1] {
        file.set_len(end).expect("cuts it");
        let error = volume.read_range(at(start), range.clone()).await.expect_err("is cut off");
        assert!(matches!(error, Error::Damaged { .. }), "{error}");
    }
}

#[compio::test]
async fn test_a_misplaced_chunk_is_not_returned() {
    let (fixture, volume) = Fixture::new().await;
    let first = write(&volume, &data(100)).await.position;
    let second = write(&volume, &data(200)).await.position;
    let bytes = fixture.bytes();
    let file = fixture.file();
    let chunk = &bytes[first as usize..second as usize];
    file.write_all_at(chunk, second).expect("misplaces it");
    let error = volume.read(at(second)).await.expect_err("is the first one");
    assert!(matches!(error, Error::Damaged { .. }), "{error}");

    // The same place in another shelf or volume
    for field in [8, 24] {
        let mut other = chunk.to_vec();
        other[field] ^= 1;
        seal(&mut other[..64]);
        file.write_all_at(&other, first).expect("replaces it");
        let error = volume.read(at(first)).await.expect_err("is from elsewhere");
        assert!(matches!(error, Error::Damaged { .. }), "{error}");
    }
}

#[compio::test]
async fn test_a_volume_opened_to_read_is_never_written() {
    let (fixture, volume) = Fixture::new().await;
    let offset = write(&volume, &data(10)).await;
    volume.sync().await.expect("syncs it");
    let before = fixture.bytes();
    let reader = fixture.open().await;
    assert_eq!((reader.id(), reader.len()), (ID, before.len() as u64));
    let error = reader.write(Bytes::new(), Bytes::new(), 0).await.expect_err("is only to read");
    assert!(matches!(error, Error::NotWritable { .. }), "{error}");
    assert!(matches!(reader.sync().await, Err(Error::NotWritable { .. })));
    assert_eq!(reader.read(offset).await.expect("reads it"), data(10));
    reader.close().await.expect("closes it");
    assert_eq!(fixture.bytes(), before);
}

#[compio::test]
async fn test_inspect_and_open() {
    let (fixture, volume) = Fixture::new().await;
    assert_eq!(fixture.inspect().await, (4096, false));
    let offset = write(&volume, &data(5120)).await;
    assert_eq!(fixture.inspect().await, (3 * 4096, false));
    take(volume).close().await.expect("closes it");
    assert_eq!(fixture.inspect().await, (4 * 4096, true));
    assert_eq!(fixture.open().await.read(offset).await.expect("reads it"), data(5120));

    let other = Uuid::from_u128(8);
    assert_eq!(fixture.inspect_as(other).await, (4 * 4096, false), "a footer of another shelf");
    let error = fixture.open_as(other, ID).await.expect_err("another shelf");
    assert!(matches!(error, Error::Invalid { .. }), "{error}");
    let error = fixture.open_as(UUID, VolumeId::new(4)).await.expect_err("another volume");
    assert!(matches!(error, Error::Invalid { .. }), "{error}");

    // A footer that is not at the end of the chunks
    let file = fixture.file();
    let footer = fixture.bytes()[3 * PAGE..].to_vec();
    file.write_all_at(&footer, 4 * 4096).expect("adds one");
    assert_eq!(fixture.inspect().await, (5 * 4096, false));
    file.set_len(4 * 4096 - 1).expect("cuts it");
    assert_eq!(fixture.inspect().await, (4 * 4096 - 1, false));
    // What a crash in the middle of creating it may leave
    file.set_len(0).expect("empties it");
    assert_eq!(fixture.inspect().await, (0, false));
    let error = fixture.open_as(UUID, ID).await.expect_err("is empty");
    assert!(matches!(error, Error::Invalid { .. }), "{error}");
}

#[compio::test]
async fn test_an_empty_volume_can_be_closed() {
    let (fixture, volume) = Fixture::new().await;
    volume.sync().await.expect("syncs it");
    take(volume).close().await.expect("closes it");
    assert_eq!(fixture.inspect().await, (2 * 4096, true));
}

#[compio::test]
async fn test_another_thread_reads_while_this_one_writes() {
    let (fixture, volume) = Fixture::new().await;
    let path = fixture.path.clone();
    let (sender, receiver) = std::sync::mpsc::channel::<(Offset, usize)>();
    let reader = std::thread::spawn(move || {
        let runtime = compio::runtime::Runtime::new().expect("a runtime");
        runtime.block_on(async {
            let file = File::open(&path).await.expect("is there");
            let volume = Volume::open(file, path, SHELF, UUID, ID).await.expect("opens it");
            let mut count = 0;
            for (offset, len) in receiver {
                assert_eq!(volume.read(offset).await.expect("reads it"), data(len));
                count += 1;
            }
            count
        })
    });
    for round in 0..50 {
        let all: Vec<_> = (0..4).map(|n| data(round * 1000 + n * 30_000)).collect();
        for (offset, data) in write_together(&volume, &all).await.into_iter().zip(&all) {
            sender.send((offset, data.len())).expect("the reader is there");
        }
    }
    drop(sender);
    assert_eq!(reader.join().expect("doesn't panic"), 200);
}

#[test]
fn test_a_runtime_that_goes_away_leaves_nobody_waiting() {
    let runtime = || compio::runtime::Runtime::new().expect("a runtime");
    let first = runtime();
    let (_fixture, volume) = first.block_on(Fixture::new());
    let data = data(MAX_DATA);
    let mut write = Box::pin(volume.write(Bytes::new(), data.clone(), crc32c::crc32c(&data)));
    // Starts the task that writes, and doesn't wait for it
    let polled =
        first.block_on(std::future::poll_fn(|context| std::task::Poll::Ready(write.as_mut().poll(context))));
    assert!(polled.is_pending());
    drop(first);

    let second = runtime();
    let error = second.block_on(write).expect_err("nobody knows what was written");
    assert!(matches!(error, Error::NotWritable { .. }), "{error}");
    let error = second.block_on(volume.sync()).expect_err("nobody knows what was written");
    assert!(matches!(error, Error::NotWritable { .. }), "{error}");
}

const OPTIONS: ShelfOptions =
    ShelfOptions { id: ShelfId::new(1), uuid: Uuid::from_u128(7), disk: Disk::Ssd, create: true };

/// A volume on a shelf of its own, and the chunks that were written to it.
struct ChunkedVolume {
    dir: tempfile::TempDir,
    id: VolumeId,
    chunks: Vec<Chunk>,
}

impl ChunkedVolume {
    /// Writes a batch for each list of lengths. Its writer goes away without closing
    /// it, as after a crash, unless it is to be `closed`.
    async fn new(batches: &[&[usize]], closed: bool) -> Self {
        let dir = tempfile::tempdir().expect("a temporary directory");
        let shelf = Shelf::open(dir.path(), OPTIONS).await.expect("creates it");
        let writer = shelf.volume_create().await.expect("creates it");
        let mut chunks = Vec::new();
        for batch in batches {
            let writes = batch.iter().enumerate().map(async |(index, len)| {
                let data: Bytes = (0..*len).map(|at| (at % 251 + index) as u8).collect();
                let owner = Bytes::from(format!("owner of {len}"));
                let crc = crc32c::crc32c(&data);
                let offset = writer.write(owner.clone(), data.clone(), crc).await.expect("writes it");
                Chunk { offset, owner, written_ms: 0, len: *len as u64, crc, data: Some(data) }
            });
            chunks.extend(join_all(writes).await);
        }
        let id = writer.id();
        if closed {
            writer.close().await.expect("closes it");
        }
        Self { dir, id, chunks }
    }

    fn path(&self) -> PathBuf {
        self.dir.path().join("volumes/1.vol")
    }

    /// Goes through the volume, which is opened anew. Returns the indexes of the chunks,
    /// and the positions of what is damaged.
    async fn walk(&self, with_data: bool) -> Vec<Result<usize, u64>> {
        let file = File::open(self.path()).await.expect("is there");
        let volume = Volume::open(file, self.path(), OPTIONS.id, OPTIONS.uuid, self.id);
        let volume = volume.await.expect("opens it");
        let mut chunks = if with_data { volume.chunks_with_data().await } else { volume.chunks().await };
        let mut found = Vec::new();
        while let Some(next) = chunks.next().await {
            found.push(match next {
                Ok(chunk) => {
                    let index = self.chunks.iter().position(|written| written.offset == chunk.offset);
                    let index = index.expect("was written");
                    assert!(chunk.written_ms > 0);
                    let data = self.chunks[index].data.clone().filter(|_| with_data);
                    assert_eq!(
                        chunk,
                        Chunk { written_ms: chunk.written_ms, data, ..self.chunks[index].clone() }
                    );
                    Ok(index)
                }
                Err(Error::Damaged { offset, .. }) => Err(offset.position),
                Err(error) => panic!("{error}"),
            });
        }
        found
    }
}

#[compio::test]
async fn test_all_chunks_come_in_order() {
    let small = vec![100; 5000];
    let batches: [&[usize]; 5] =
        [&[0, 1, 5000], &small, &[WINDOW - 1, WINDOW, 2 * WINDOW + 1], &[8 * WINDOW, 3], &[7]];
    for closed in [true, false] {
        let fixture = ChunkedVolume::new(&batches, closed).await;
        let all: Vec<_> = (0..fixture.chunks.len()).map(Ok).collect();
        assert_eq!(fixture.walk(true).await, all);
        assert_eq!(fixture.walk(false).await, all);
    }
}

#[compio::test]
async fn test_an_empty_volume_has_no_chunks() {
    for closed in [true, false] {
        assert_eq!(ChunkedVolume::new(&[], closed).await.walk(true).await, []);
    }
}

#[compio::test]
async fn test_a_volume_that_is_written_ends_where_it_is_now() {
    let dir = tempfile::tempdir().expect("a temporary directory");
    let shelf = Shelf::open(dir.path(), OPTIONS).await.expect("creates it");
    let volume = shelf.volume_create().await.expect("creates it");
    for count in 1..=3 {
        volume.write(Bytes::new(), Bytes::new(), 0).await.expect("writes it");
        let mut chunks = volume.chunks().await;
        for _ in 0..count {
            chunks.next().await.expect("is there").expect("is fine");
        }
        assert!(chunks.next().await.is_none());
    }
}

/// Three batches of three chunks, on two pages each.
const BATCHES: [&[usize]; 3] = [&[1000, 5000, 100]; 3];

#[compio::test]
async fn test_only_what_is_damaged_is_missing() {
    let fixture = ChunkedVolume::new(&BATCHES, true).await;
    let at = fixture.chunks[4].offset.position;
    let owner = (data_start(5000) + 5000) as u64;
    let bytes = fs::read(fixture.path()).expect("reads it");
    // Where it is damaged, and what is found without the data and with it
    let after_header = [Ok(0), Ok(1), Ok(2), Ok(3), Err(at), Ok(6), Ok(7), Ok(8)];
    let only_it = [Ok(0), Ok(1), Ok(2), Ok(3), Err(at), Ok(5), Ok(6), Ok(7), Ok(8)];
    let nothing: Vec<_> = (0..9).map(Ok).collect();
    let cases: [(u64, &[_], &[_]); 5] = [
        (0, &after_header, &after_header),
        (HEADER as u64 - 1, &after_header, &after_header),
        (HEADER as u64, &nothing, &only_it),
        (owner - 1, &nothing, &only_it),
        (owner, &only_it, &only_it),
    ];
    for (place, without, with) in cases {
        let mut damaged = bytes.clone();
        damaged[(at + place) as usize] ^= 1;
        fs::write(fixture.path(), damaged).expect("damages it");
        assert_eq!(fixture.walk(false).await, without, "{place}");
        assert_eq!(fixture.walk(true).await, with, "{place}");
    }
}

#[compio::test]
async fn test_chunks_that_became_zeros_are_missed() {
    let fixture = ChunkedVolume::new(&BATCHES, true).await;
    let bytes = fs::read(fixture.path()).expect("reads it");
    let position = |index: usize| fixture.chunks[index].offset.position;
    let last = position(8) + chunk_size(100, fixture.chunks[8].owner.len()) as u64;
    // From a chunk on to the end of its batch: the last one, or all of them
    for (first, end, batch) in [(5, 6, 1), (8, 9, 2), (0, 3, 0), (3, 6, 1), (6, 9, 2)] {
        let from = position(first) as usize;
        let to = if batch == 2 { bytes.len() - PAGE } else { position(3 * batch + 3) as usize };
        let mut damaged = bytes.clone();
        damaged[from..to].fill(0);
        fs::write(fixture.path(), damaged).expect("damages it");
        let mut expected: Vec<_> = (0..first).map(Ok).collect();
        // An empty rest of a page is noticed only at the end
        let noticed = first % 3 == 0 || batch == 2;
        expected.extend(noticed.then_some(Err(from as u64)));
        expected.extend((end..9).map(Ok));
        expected.extend((!noticed).then_some(Err(last)));
        assert_eq!(fixture.walk(true).await, expected, "{first}..{end}");
    }
}

#[compio::test]
async fn test_a_volume_without_a_footer_may_end_anywhere() {
    let fixture = ChunkedVolume::new(&BATCHES, false).await;
    let bytes = fs::read(fixture.path()).expect("reads it");
    let ends: Vec<_> = fixture
        .chunks
        .iter()
        .map(|chunk| {
            let len = chunk.len as usize;
            chunk.offset.position as usize + chunk_size(len, chunk.owner.len())
        })
        .collect();
    for len in (PAGE..=bytes.len()).step_by(61) {
        fs::write(fixture.path(), &bytes[..len]).expect("cuts it");
        let whole = ends.iter().filter(|end| **end <= len).count();
        let mut found = fixture.walk(true).await;
        if found.last().is_some_and(Result::is_err) {
            found.pop();
        }
        assert_eq!(found, (0..whole).map(Ok).collect::<Vec<_>>(), "{len} bytes");
    }
}

/// The data of a chunk may be anything, also a volume.
#[compio::test]
async fn test_no_chunk_is_found_in_the_data_of_another() {
    let fixture = ChunkedVolume::new(&BATCHES, true).await;
    let shelf = Shelf::open(fixture.dir.path(), OPTIONS).await.expect("opens it");
    let volume = shelf.volume_create().await.expect("creates it");
    let bytes = fs::read(fixture.path()).expect("reads it");
    let start = data_start(bytes.len() + PAGE);
    // At the start of a page of the new volume, as they were in the old one
    let data = Bytes::from([vec![0; PAGE - start], bytes].concat());
    let offset = volume.write(Bytes::new(), data.clone(), crc32c::crc32c(&data)).await.expect("writes it");
    let id = volume.id();
    volume.close().await.expect("closes it");
    let path = fixture.dir.path().join("volumes/2.vol");
    let mut bytes = fs::read(&path).expect("reads it");
    bytes[offset.position as usize] ^= 1;
    fs::write(&path, bytes).expect("damages it");
    let volume = shelf.volume_open(id).await.expect("opens it");
    let mut chunks = volume.chunks().await;
    assert!(matches!(chunks.next().await, Some(Err(Error::Damaged { .. }))));
    assert!(chunks.next().await.is_none());
}
