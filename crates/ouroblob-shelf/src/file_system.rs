use std::fs;
use std::fs::File;
use std::io;
use std::os::unix::fs::MetadataExt;
use std::path::Path;

use ouroblob_types::Uuid;
use rustix::ioctl;

use crate::blocking;
use crate::error::Error;
use crate::space::Space;

/// Where udev has a link to the device of each file system, named by its UUID.
const BY_UUID: &str = "/dev/disk/by-uuid";

/// The file system that a directory is on.
///
/// Its UUID and size are needed to register a shelf, so this works before the
/// shelf is opened. It doesn't need root. A simulation has no file system to
/// ask, so simulated builds don't have this type.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct FileSystem {
    /// Its UUID.
    pub uuid: Uuid,
    /// Its size, without what it keeps for root.
    pub capacity_bytes: u64,
}

impl FileSystem {
    /// Finds out about the file system of `dir`, which must exist.
    ///
    /// # Errors
    ///
    /// When `dir` can't be read, or its file system has no UUID or doesn't
    /// tell it.
    pub async fn of(dir: impl AsRef<Path>) -> Result<Self, Error> {
        let dir = dir.as_ref().to_path_buf();
        blocking::run(move || Self::read(&dir)).await
    }

    fn read(dir: &Path) -> Result<Self, Error> {
        let file = File::open(dir).map_err(Error::io(dir))?;
        let device_number = file.metadata().map_err(Error::io(dir))?.dev();
        let uuid = match uuid_from_kernel(&file) {
            Ok(uuid) => uuid,
            // The kernel is older than 6.9, or the file system can't say
            Err(source) => uuid_from_links(Path::new(BY_UUID), device_number)
                .ok_or_else(|| Error::NoUuid { dir: dir.into(), source })?,
        };
        let capacity_bytes = Space::read(dir).map_err(Error::io(dir))?.total;
        Ok(Self { uuid, capacity_bytes })
    }
}

/// Asks the kernel for the UUID of the file system of `file`.
#[allow(unsafe_code)]
fn uuid_from_kernel(file: &File) -> io::Result<Uuid> {
    /// `struct fsuuid2` of `linux/fs.h`.
    #[repr(C)]
    struct FsUuid {
        len: u8,
        uuid: [u8; 16],
    }
    const FS_IOC_GETFSUUID: ioctl::Opcode = ioctl::opcode::read::<FsUuid>(0x15, 0);

    // SAFETY: the kernel writes a whole `struct fsuuid2` for this opcode, and
    // `FsUuid` has its layout. It is only bytes, so that any content is valid.
    let answer = unsafe { ioctl::ioctl(file, ioctl::Getter::<FS_IOC_GETFSUUID, FsUuid>::new()) }?;
    let uuid = Uuid::from_bytes(answer.uuid);
    if usize::from(answer.len) != answer.uuid.len() || uuid.is_nil() {
        return Err(io::Error::new(io::ErrorKind::Unsupported, "it has no UUID of 16 bytes"));
    }
    Ok(uuid)
}

/// Finds the UUID as the name of the link in `links` that leads to the device.
fn uuid_from_links(links: &Path, device_number: u64) -> Option<Uuid> {
    fs::read_dir(links).ok()?.flatten().find_map(|link| {
        // Other systems than Linux ones have shorter ids, which don't parse
        let uuid = Uuid::parse_str(link.file_name().to_str()?).ok()?;
        let device = fs::metadata(link.path()).ok()?;
        (device.rdev() == device_number && !uuid.is_nil()).then_some(uuid)
    })
}
