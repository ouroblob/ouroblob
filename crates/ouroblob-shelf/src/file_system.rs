//! All files here are read through the runtime. Those of `/proc`, `/sys` and `/run` are in
//! memory, but the kernel can still take a while for them.

use std::ffi::OsString;
use std::fmt::Display;
use std::io;
use std::os::fd::AsFd;
use std::os::fd::AsRawFd;
use std::os::unix::ffi::OsStringExt;
use std::os::unix::fs::MetadataExt;
use std::path::Path;
use std::path::PathBuf;

use compio::fs::File;
use compio::fs::OpenOptions;
use ouroblob_types::Disk;
use ouroblob_types::Uuid;
use rustix::fs::AtFlags;
use rustix::fs::StatxAttributes;
use rustix::fs::StatxFlags;
use rustix::io::Errno;
use rustix::ioctl;

use crate::directory::Directory;
use crate::directory::Space;
use crate::error::Error;

/// Where udev keeps what it knows about devices, in files such as `b254:2`.
const UDEV: &str = "/run/udev/data";

/// Where the kernel tells what is mounted.
const MOUNTS: &str = "/proc/self/mountinfo";

/// Where the kernel tells about its devices.
const SYSFS: &str = "/sys";

/// How many devices of LVM and dm-crypt to look through for one with a name.
const MAX_MAPPED: u32 = 256;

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
    /// Finds out about the file system of `dir`.
    ///
    /// # Errors
    ///
    /// When `dir` can't be read, or its file system has no UUID.
    pub async fn of(dir: &Directory) -> Result<Self, Error> {
        Self::read(dir, None).await
    }

    /// Like [`of`](Self::of), for a directory that has a UUID of its own, such as
    /// that of [`Shelf::uuid_create`](crate::Shelf::uuid_create). The file system
    /// needs none.
    ///
    /// # Errors
    ///
    /// When `dir` can't be read.
    pub async fn with_uuid(dir: &Directory, uuid: Uuid) -> Result<Self, Error> {
        Self::read(dir, Some(uuid)).await
    }

    /// Finds out whether `dir` is on an SSD or a hard disk.
    /// It's what Linux says, and virtual machines often call an SSD a hard disk.
    ///
    /// # Errors
    ///
    /// When `dir` can't be read, or its disk isn't known, as for a file system
    /// in memory or on the network.
    pub async fn disk(dir: &Directory) -> Result<Disk, Error> {
        let (file, number) = open(dir).await?;
        let mount = Mount::of(&file).await.unwrap_or_default();
        let kind = match find_device(Path::new(SYSFS), number, &mount.source).await {
            Some(device) => disk_kind(&device).await,
            None => {
                let reason = format!("no disk is known for {:?} of type {:?}", mount.source, mount.kind);
                Err(io::Error::new(io::ErrorKind::NotFound, reason))
            }
        };
        kind.map_err(|source| Error::UnknownDisk { dir: dir.path().into(), source })
    }

    /// Returns the names of the directories in `dir` where something is mounted. This looks at
    /// none of them, as one may have a disk that hangs.
    ///
    /// # Errors
    ///
    /// When `dir` or the list of the kernel can't be read.
    pub async fn mounted_in(dir: impl AsRef<Path>) -> Result<Vec<OsString>, Error> {
        let dir = dir.as_ref();
        let file = File::open(dir).await.map_err(Error::io(dir))?;
        let read = async {
            // The kernel has its path without links in memory
            let link = format!("/proc/self/fd/{}", file.as_raw_fd());
            let path = rustix::fs::readlink(link, Vec::new())?;
            Ok(mounted_in(&read_text(MOUNTS).await?, &mount_id(&file).await?, path.as_bytes()))
        };
        read.await.map_err(Error::io(dir))
    }

    async fn read(dir: &Directory, own: Option<Uuid>) -> Result<Self, Error> {
        let (file, number) = open(dir).await?;
        let mount_point = is_mount_point(&file);
        let uuid = match own.map_or_else(|| uuid_from_kernel(&file), Ok) {
            Ok(uuid) => uuid,
            // The kernel is older than 6.9, or the file system can't say
            Err(source) => match uuid_from_udev(Path::new(UDEV), number).await {
                Some(uuid) => uuid,
                None if has_no_uuid(&source) => {
                    return Err(Error::NoUuid { dir: dir.path().into(), mount_point, source });
                }
                None => return Err(Error::io(dir.path())(source)),
            },
        };
        let capacity_bytes = Space::of(&file).map_err(Error::io(dir.path()))?.total;

        let mount = Mount::of(&file).await.unwrap_or_default();
        let (mut device, mut serial) = (String::new(), String::new());
        if let Some(found) = find_device(Path::new(SYSFS), number, &mount.source).await {
            device = device_name(&found).await.unwrap_or_default();
            serial = serial_number(&found).await.unwrap_or_default();
        }
        Ok(Self { uuid, capacity_bytes, mount_point, kind: mount.kind, device, serial })
    }
}

/// Opens a directory as a file. Returns the number of its device, too.
async fn open(dir: &Directory) -> Result<(File, u64), Error> {
    let file = dir.open_file(".", OpenOptions::new().read(true)).await?;
    let number = file.metadata().await.map_err(Error::io(dir.path()))?.dev();
    Ok((file, number))
}

/// Reads a text that the kernel or udev has.
async fn read_text(path: impl AsRef<Path>) -> io::Result<String> {
    let text = compio::fs::read(path).await?;
    Ok(String::from_utf8_lossy(&text).into_owned())
}

/// Asks the kernel for the UUID of the file system of `file`. It has that in memory, with the
/// superblock, so this never waits for the disk.
#[allow(unsafe_code)]
fn uuid_from_kernel(file: impl AsFd) -> io::Result<Uuid> {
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

/// Finds the UUID of the file system on a device in what udev knows. An old kernel tells
/// it only there.
async fn uuid_from_udev(udev: &Path, number: u64) -> Option<Uuid> {
    let known = read_text(udev.join(format!("b{}", device_id(number)))).await.ok()?;
    let uuid = known.lines().find_map(|line| line.strip_prefix("E:ID_FS_UUID="))?;
    // Other systems than Linux ones have shorter ids, which don't parse
    Uuid::parse_str(uuid.trim_end()).ok().filter(|uuid| !uuid.is_nil())
}

/// The number of a device as the kernel writes it, such as `254:2`.
fn device_id(number: u64) -> String {
    format!("{}:{}", rustix::fs::major(number), rustix::fs::minor(number))
}

/// Whether `file` is where something is mounted, if the kernel can tell. It has that in
/// memory for an open file.
fn is_mount_point(file: impl AsFd) -> Option<bool> {
    let flags = AtFlags::EMPTY_PATH | AtFlags::STATX_DONT_SYNC;
    let found = rustix::fs::statx(file, "", flags, StatxFlags::empty()).ok()?;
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
    async fn of(file: &File) -> Option<Self> {
        Self::find(&read_text(MOUNTS).await.ok()?, &mount_id(file).await.ok()?)
    }

    /// Finds the mount with `id` in the text of `mountinfo`, with lines such as
    /// `28 1 254:2 / / rw,relatime shared:1 - ext4 /dev/vda2 rw`.
    fn find(mounts: &str, id: &str) -> Option<Self> {
        let line = mounts.lines().find(|line| line.split(' ').next() == Some(id))?;
        let mut fields = line.split_once(" - ")?.1.split(' ');
        Some(Self { kind: fields.next()?.into(), source: fields.next()?.into() })
    }
}

/// The id of the mount that `file` was opened through.
async fn mount_id(file: &File) -> io::Result<String> {
    let info = read_text(format!("/proc/self/fdinfo/{}", file.as_raw_fd())).await?;
    let id = info.lines().find_map(|line| line.strip_prefix("mnt_id:"));
    Ok(id.ok_or(io::ErrorKind::InvalidData)?.trim().to_owned())
}

/// Finds the names of what is mounted directly in `dir`, in the text of `mountinfo`. They count
/// only if `dir` itself is on the mount with that id: another one may be mounted over them.
fn mounted_in(mounts: &str, id: &str, dir: &[u8]) -> Vec<OsString> {
    let names = mounts.lines().filter_map(|line| {
        let mut fields = line.split(' ').skip(1);
        let (parent, path) = (fields.next()?, fields.nth(2)?);
        // Spaces and such are written as `\040`
        let (mut left, mut bytes) = (path.as_bytes(), Vec::new());
        while let Some((byte, rest)) = left.split_first() {
            let code = rest.get(..3).filter(|_| *byte == b'\\');
            let code = code.and_then(|code| u8::from_str_radix(str::from_utf8(code).ok()?, 8).ok());
            bytes.push(code.unwrap_or(*byte));
            left = if code.is_some() { &rest[3..] } else { rest };
        }
        let name = bytes.strip_prefix(dir)?;
        // Only the root ends with a slash
        let name = if dir == b"/" { name } else { name.strip_prefix(b"/")? };
        (parent == id && !name.is_empty() && !name.contains(&b'/')).then(|| OsString::from_vec(name.to_vec()))
    });
    names.collect()
}

/// Finds the directory in sysfs of the device with that number. Some file systems, such as
/// btrfs, have a number of their own: then it's the device in the source of the mount.
async fn find_device(sysfs: &Path, number: u64, source: &str) -> Option<PathBuf> {
    let by_number = |number| sysfs.join("dev/block").join(device_id(number));
    if exists(&by_number(number)).await {
        return Some(by_number(number));
    }
    let name = source.strip_prefix("/dev/")?;
    // In a container, `/dev` doesn't have the device
    let devices = sysfs.join("class/block");
    if exists(&devices.join(name)).await {
        return Some(devices.join(name));
    }
    let number = compio::fs::metadata(source).await.map(|device| device.rdev());
    if let Ok(number) = number
        && exists(&by_number(number)).await
    {
        return Some(by_number(number));
    }
    // LVM and dm-crypt: the kernel calls it `dm-0`, and knows the other name
    let name = name.strip_prefix("mapper/")?;
    for index in 0..MAX_MAPPED {
        let device = devices.join(format!("dm-{index}"));
        if read_text(device.join("dm/name")).await.is_ok_and(|found| found.trim_end() == name) {
            return Some(device);
        }
    }
    None
}

async fn exists(path: &Path) -> bool {
    compio::fs::metadata(path).await.is_ok()
}

/// The name of a device, from its directory in sysfs.
async fn device_name(device: &Path) -> Option<String> {
    let event = read_text(device.join("uevent")).await.ok()?;
    event.lines().find_map(|line| line.strip_prefix("DEVNAME=")).map(str::to_owned)
}

/// The directory in sysfs of the disk that a device is, or is a partition of.
async fn whole_disk(device: &Path) -> PathBuf {
    // The directory of a partition is in the one of its disk, also if `device` is a link
    if exists(&device.join("partition")).await { device.join("..") } else { device.into() }
}

/// Tells the kind of the disk of a device, from its directory in sysfs. LVM,
/// dm-crypt and md say that they are a hard disk if any disk below them is one.
async fn disk_kind(device: &Path) -> io::Result<Disk> {
    let path = whole_disk(device).await.join("queue/rotational");
    let problem = |kind, what: &dyn Display| io::Error::new(kind, format!("{}: {what}", path.display()));
    let rotational = read_text(&path).await.map_err(|error| problem(error.kind(), &error))?;
    match rotational.trim_end() {
        "0" => Ok(Disk::Ssd),
        "1" => Ok(Disk::Hdd),
        _ => Err(problem(io::ErrorKind::InvalidData, &"it is neither 0 nor 1")),
    }
}

/// The serial number of the disk of a device, from its directory in sysfs.
async fn serial_number(device: &Path) -> Option<String> {
    let disk = whole_disk(device).await;
    // virtio has the first one, NVMe the second, and SCSI and SATA the last: page 0x80 of
    // the vital product data, after its header
    for (name, header) in [("serial", 0), ("device/serial", 0), ("device/vpd_pg80", 4)] {
        if let Ok(serial) = compio::fs::read(disk.join(name)).await {
            let serial = String::from_utf8_lossy(serial.get(header..)?).into_owned();
            return Some(serial.trim_matches(|c: char| c.is_whitespace() || c == '\0').into());
        }
    }
    None
}

#[cfg(test)]
#[path = "tests/file_system.rs"]
mod tests;
