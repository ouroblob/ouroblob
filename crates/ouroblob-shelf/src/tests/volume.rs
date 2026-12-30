use std::fs;

use super::*;
use crate::chunk::BLOCK;
use crate::chunk::chunk_size;
use crate::format::PAGE;
use crate::volume_footer::VolumeFooter;

const SHELF: ShelfId = ShelfId::new(1);
const UUID: Uuid = Uuid::from_u128(7);
const ID: VolumeId = VolumeId::new(3);

struct Fixture {
    _dir: tempfile::TempDir,
    path: PathBuf,
}

impl Fixture {
    async fn new() -> (Self, Rc<Volume>) {
        let dir = tempfile::tempdir().expect("a temporary directory");
        let path = dir.path().join("3.vol");
        let header = VolumeHeader { shelf: UUID, id: ID, created_ms: 1 };
        let volume = Volume::create(path.clone(), SHELF, header).await.expect("creates it");
        (Self { _dir: dir, path }, Rc::new(volume))
    }

    fn bytes(&self) -> Vec<u8> {
        fs::read(&self.path).expect("reads it")
    }
}

/// Data in which no two blocks are the same.
fn data(len: usize) -> Bytes {
    (0..len).map(|at| (at % 251 + at / BLOCK) as u8).collect()
}

async fn write(volume: &Volume, data: &Bytes) -> Offset {
    let crc = crc32c::crc32c(data);
    volume.write(Bytes::from_static(b"owner"), data.clone(), crc).await.expect("writes it")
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
