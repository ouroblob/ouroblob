use std::fmt::Display;
use std::fs;
use std::fs::File;
use std::io;
use std::os::fd::AsRawFd;
use std::os::unix::fs::MetadataExt;
use std::path::Path;
use std::path::PathBuf;

use ouroblob_types::Disk;
use ouroblob_types::Uuid;
use rustix::fs::AtFlags;
use rustix::fs::StatxAttributes;
use rustix::fs::StatxFlags;
use rustix::io::Errno;
use rustix::ioctl;

use crate::blocking;
use crate::error::Error;
use crate::space::Space;

/// Where udev has a link to the device of each file system, named by its UUID.
const BY_UUID: &str = "/dev/disk/by-uuid";

/// Where the kernel tells about its devices.
const SYSFS: &str = "/sys";

/// The file system that a directory is on.
///
/// Its UUID and size are needed to register a shelf, so this works before the
/// shelf is opened. It doesn't need root. A simulation has no file system to
/// ask, so simulated builds don't have this type.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct FileSystem {
    /// Its UUID, or that of the directory from [`with_uuid`](Self::with_uuid).
    pub uuid: Uuid,
    /// Its size, also of what it keeps for root. It doesn't change with its use.
    pub capacity_bytes: u64,
    /// Whether something is mounted exactly at the directory. `None` if the
    /// kernel can't tell, as before Linux 5.8.
    pub mount_point: Option<bool>,
    /// For people: its type, such as `ext4`. Empty if unknown.
    pub kind: String,
    /// For people: the name of its device, such as `vda2`. Empty if unknown.
    pub device: String,
    /// For people: the serial number of its disk. Empty if unknown.
    pub serial: String,
}

impl FileSystem {
    /// Finds out about the file system of `dir`, which must exist.
    ///
    /// # Errors
    ///
    /// When `dir` can't be read, or its file system has no UUID.
    pub async fn of(dir: impl AsRef<Path>) -> Result<Self, Error> {
        let dir = dir.as_ref().to_path_buf();
        blocking::run(move || Self::read(&dir, None)).await
    }

    /// Like [`of`](Self::of), for a directory that has a UUID of its own, such as
    /// that of [`Shelf::uuid_create`](crate::Shelf::uuid_create). The file system
    /// needs none.
    ///
    /// # Errors
    ///
    /// When `dir` can't be read.
    pub async fn with_uuid(dir: impl AsRef<Path>, uuid: Uuid) -> Result<Self, Error> {
        let dir = dir.as_ref().to_path_buf();
        blocking::run(move || Self::read(&dir, Some(uuid))).await
    }

    /// Finds out whether `dir`, which must exist, is on an SSD or a hard disk.
    /// It's what Linux says, and virtual machines often call an SSD a hard disk.
    ///
    /// # Errors
    ///
    /// When `dir` can't be read, or its disk isn't known, as for a file system
    /// in memory or on the network.
    pub async fn disk(dir: impl AsRef<Path>) -> Result<Disk, Error> {
        let dir = dir.as_ref().to_path_buf();
        blocking::run(move || Self::read_disk(&dir)).await
    }

    fn read_disk(dir: &Path) -> Result<Disk, Error> {
        let file = File::open(dir).map_err(Error::io(dir))?;
        let number = file.metadata().map_err(Error::io(dir))?.dev();
        let mount = Mount::of(&file).unwrap_or_default();
        device_name(Path::new(SYSFS), number, &mount.source)
            .ok_or_else(|| {
                let reason = format!("no disk is known for {:?} of type {:?}", mount.source, mount.kind);
                io::Error::new(io::ErrorKind::NotFound, reason)
            })
            .and_then(|device| fs::canonicalize(Path::new(SYSFS).join("class/block").join(device)))
            .and_then(|device| disk_kind(&device))
            .map_err(|source| Error::UnknownDisk { dir: dir.into(), source })
    }

    fn read(dir: &Path, own: Option<Uuid>) -> Result<Self, Error> {
        let file = File::open(dir).map_err(Error::io(dir))?;
        let device_number = file.metadata().map_err(Error::io(dir))?.dev();
        let mount_point = is_mount_point(&file);
        let uuid = match own.map_or_else(|| uuid_from_kernel(&file), Ok) {
            Ok(uuid) => uuid,
            // The kernel is older than 6.9, or the file system can't say
            Err(source) => match uuid_from_links(Path::new(BY_UUID), device_number) {
                Some(uuid) => uuid,
                None if has_no_uuid(&source) => {
                    return Err(Error::NoUuid { dir: dir.into(), mount_point, source });
                }
                None => return Err(Error::io(dir)(source)),
            },
        };
        let capacity_bytes = Space::of(&file).map_err(Error::io(dir))?.total;

        let mount = Mount::of(&file).unwrap_or_default();
        let device = device_name(Path::new(SYSFS), device_number, &mount.source).unwrap_or_default();
        let serial = fs::canonicalize(Path::new(SYSFS).join("class/block").join(&device))
            .ok()
            .filter(|_| !device.is_empty())
            .and_then(|device| serial_number(&device))
            .unwrap_or_default();
        Ok(Self { uuid, capacity_bytes, mount_point, kind: mount.kind, device, serial })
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

/// Whether the kernel said that there is no UUID, and not that it can't be read. One
/// before 6.9 says so for every file system.
fn has_no_uuid(error: &io::Error) -> bool {
    error.kind() == io::ErrorKind::Unsupported || error.raw_os_error() == Some(Errno::NOTTY.raw_os_error())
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

/// Whether `file` is where something is mounted, if the kernel can tell.
fn is_mount_point(file: &File) -> Option<bool> {
    let found = rustix::fs::statx(file, "", AtFlags::EMPTY_PATH, StatxFlags::empty()).ok()?;
    let known = found.stx_attributes_mask.contains(StatxAttributes::MOUNT_ROOT);
    known.then(|| found.stx_attributes.contains(StatxAttributes::MOUNT_ROOT))
}

/// What the kernel says about a mount.
#[derive(Debug, Default, PartialEq, Eq)]
struct Mount {
    kind: String,
    source: String,
}

impl Mount {
    /// The mount that `file` was opened through.
    fn of(file: &File) -> Option<Self> {
        let info = fs::read_to_string(format!("/proc/self/fdinfo/{}", file.as_raw_fd())).ok()?;
        let id = info.lines().find_map(|line| line.strip_prefix("mnt_id:"))?.trim();
        Self::find(&fs::read_to_string("/proc/self/mountinfo").ok()?, id)
    }

    /// Finds the mount with `id` in the text of `mountinfo`, with lines such as
    /// `28 1 254:2 / / rw,relatime shared:1 - ext4 /dev/vda2 rw`.
    fn find(mounts: &str, id: &str) -> Option<Self> {
        let line = mounts.lines().find(|line| line.split(' ').next() == Some(id))?;
        let mut fields = line.split_once(" - ")?.1.split(' ');
        Some(Self { kind: fields.next()?.into(), source: fields.next()?.into() })
    }
}

/// The name of the device with that number. Some file systems, such as btrfs,
/// have a number of their own: then it's the name in the source of the mount.
fn device_name(sysfs: &Path, number: u64, source: &str) -> Option<String> {
    let (major, minor) = (rustix::fs::major(number), rustix::fs::minor(number));
    let path = fs::canonicalize(sysfs.join(format!("dev/block/{major}:{minor}")))
        .ok()
        .or_else(|| device_of_source(&sysfs.join("class/block"), source))
        .or_else(|| source.starts_with("/dev/").then(|| fs::canonicalize(source).ok())?)?;
    Some(path.file_name()?.to_str()?.into())
}

/// Finds the directory of the device that `source` names, such as `/dev/sda1`,
/// among those in `devices`. In a container, `/dev` doesn't have the device.
fn device_of_source(devices: &Path, source: &str) -> Option<PathBuf> {
    let name = source.strip_prefix("/dev/")?;
    // LVM and dm-crypt: the kernel calls it `dm-0`, and knows the other name
    if let Some(name) = name.strip_prefix("mapper/") {
        return fs::read_dir(devices).ok()?.flatten().map(|device| device.path()).find(|device| {
            fs::read_to_string(device.join("dm/name")).is_ok_and(|found| found.trim_end() == name)
        });
    }
    Some(devices.join(name)).filter(|device| device.exists())
}

/// The directory in sysfs of the disk that a device is, or is a partition of.
fn whole_disk(device: &Path) -> &Path {
    // The directory of a partition is in the one of its disk
    device.parent().filter(|_| device.join("partition").exists()).unwrap_or(device)
}

/// Tells the kind of the disk of a device, from its directory in sysfs. LVM,
/// dm-crypt and md say that they are a hard disk if any disk below them is one.
fn disk_kind(device: &Path) -> io::Result<Disk> {
    let path = whole_disk(device).join("queue/rotational");
    let problem = |kind, what: &dyn Display| io::Error::new(kind, format!("{}: {what}", path.display()));
    let rotational = fs::read_to_string(&path).map_err(|error| problem(error.kind(), &error))?;
    match rotational.trim_end() {
        "0" => Ok(Disk::Ssd),
        "1" => Ok(Disk::Hdd),
        _ => Err(problem(io::ErrorKind::InvalidData, &"it is neither 0 nor 1")),
    }
}

/// The serial number of the disk of a device, from its directory in sysfs.
fn serial_number(device: &Path) -> Option<String> {
    let disk = whole_disk(device);
    // virtio has the first one, NVMe the second
    let text = ["serial", "device/serial"].iter().find_map(|name| fs::read(disk.join(name)).ok());
    // SCSI and SATA: page 0x80 of the vital product data, after its header
    let serial = text.or_else(|| Some(fs::read(disk.join("device/vpd_pg80")).ok()?.get(4..)?.to_vec()))?;
    let serial = String::from_utf8_lossy(&serial);
    Some(serial.trim_matches(|c: char| c.is_whitespace() || c == '\0').into())
}

#[cfg(test)]
#[path = "tests/file_system.rs"]
mod tests;
