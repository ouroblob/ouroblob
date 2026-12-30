use std::fs;
use std::os::unix::fs::symlink;

use super::*;

const UUID: Uuid = Uuid::from_u128(0xf222_513b_ded1_49fa_b591_20ce_86a2_fe7f);

fn temp_dir() -> tempfile::TempDir {
    tempfile::tempdir().expect("a temporary directory")
}

/// The machine may have no disk with a UUID, as in some containers. Then there
/// must be an error.
#[compio::test]
async fn test_a_directory_has_the_file_system_of_its_parent() {
    let here = env!("CARGO_MANIFEST_DIR");
    match FileSystem::of(here).await {
        Ok(found) => {
            assert!(!found.uuid.is_nil());
            assert!(found.capacity_bytes > 0);
            assert!(!found.kind.is_empty(), "{found:?}");
            let same = FileSystem::of(Path::new(here).join("src")).await.expect("the same one");
            assert_eq!(same, found);
        }
        Err(error) => assert!(matches!(error, Error::NoUuid { .. }), "{error}"),
    }
}

#[compio::test]
async fn test_the_kernel_and_udev_agree() {
    let (file, number) = open(Path::new(env!("CARGO_MANIFEST_DIR"))).await.expect("opens it");
    // Only where both ways work
    if let (Ok(kernel), Some(udev)) = (uuid_from_kernel(&file), uuid_from_udev(Path::new(UDEV), number).await)
    {
        assert_eq!(kernel, udev);
    }
}

#[compio::test]
async fn test_a_file_system_without_a_uuid_is_an_error() {
    // The kernel may be too old to tell what is a mount point
    let known = is_mount_point(fs::File::open("/proc").expect("opens it")).is_some();
    for (dir, mounted) in [("/proc", true), ("/proc/self", false)] {
        let error = FileSystem::of(dir).await.expect_err("it has none");
        let Error::NoUuid { mount_point, .. } = error else { panic!("{error}") };
        assert_eq!(mount_point, known.then_some(mounted), "{dir}");
    }
}

#[test]
fn test_only_some_errors_mean_that_there_is_no_uuid() {
    for (code, none) in
        [(Errno::NOTTY, true), (Errno::OPNOTSUPP, true), (Errno::IO, false), (Errno::STALE, false)]
    {
        assert_eq!(has_no_uuid(&code.into()), none, "{code}");
    }
}

#[compio::test]
async fn test_a_missing_directory_is_an_error() {
    let temp = temp_dir();
    let error = FileSystem::of(temp.path().join("missing")).await.expect_err("missing");
    assert!(matches!(error, Error::Io { .. }), "{error}");
}

#[compio::test]
async fn test_udev_tells_the_uuid_of_a_device() {
    let temp = temp_dir();
    let number = rustix::fs::makedev(8, 1);
    assert_eq!(uuid_from_udev(temp.path(), number).await, None);
    let nil = Uuid::nil();
    for (known, expected) in [
        ("S:disk/by-id/virtio-disk\n".to_owned(), None),
        // An id that isn't a UUID
        ("E:ID_FS_UUID=12CE-A600\n".to_owned(), None),
        (format!("E:ID_FS_UUID={nil}\n"), None),
        (format!("E:ID_FS_TYPE=ext4\nE:ID_FS_UUID={UUID}\nE:ID_FS_UUID_ENC=1\n"), Some(UUID)),
    ] {
        fs::write(temp.path().join("b8:1"), known).expect("writes it");
        assert_eq!(uuid_from_udev(temp.path(), number).await, expected);
    }
}

#[test]
fn test_a_mount_point_is_told_from_other_directories() {
    let temp = temp_dir();
    let link = temp.path().join("link");
    symlink("/proc", &link).expect("links it");
    let mounted = |path: &Path| is_mount_point(fs::File::open(path).expect("opens it"));
    // The kernel may be too old to tell
    if let Some(proc) = mounted(Path::new("/proc")) {
        assert!(proc);
        assert_eq!(mounted(&link), Some(true));
        assert_eq!(mounted(temp.path()), Some(false));
        assert_eq!(mounted(Path::new("/proc/self")), Some(false));
    }
}

#[test]
fn test_a_mount_is_found_by_its_id() {
    let mounts = "\
        28 1 254:2 / / rw,relatime shared:1 - ext4 /dev/vda2 rw\n\
        2 28 0:40 /sub /data rw master:1 propagate_from:2 - btrfs /dev/sda1 rw,subvol=/sub\n\
        31 28 0:41 / /run rw - tmpfs tmpfs rw\n";
    let mount = |kind: &str, source: &str| Some(Mount { kind: kind.into(), source: source.into() });
    assert_eq!(Mount::find(mounts, "28"), mount("ext4", "/dev/vda2"));
    assert_eq!(Mount::find(mounts, "2"), mount("btrfs", "/dev/sda1"));
    assert_eq!(Mount::find(mounts, "31"), mount("tmpfs", "tmpfs"));
    assert_eq!(Mount::find(mounts, "3"), None);
}

/// Makes the directory of a device in a sysfs of its own.
fn create_device(sysfs: &Path, dir: &str, name: &str) {
    let dir = sysfs.join(dir);
    fs::create_dir_all(&dir).expect("creates it");
    fs::write(dir.join("uevent"), format!("MAJOR=8\nDEVNAME={name}\nDEVTYPE=disk\n")).expect("writes it");
}

async fn found_name(sysfs: &Path, number: u64, source: &str) -> Option<String> {
    device_name(&find_device(sysfs, number, source).await?).await
}

#[compio::test]
async fn test_a_device_is_found_by_its_number_first() {
    let temp = temp_dir();
    create_device(temp.path(), "devices/sda/sda1", "sda1");
    create_device(temp.path(), "class/block/sdb1", "sdb1");
    fs::create_dir_all(temp.path().join("dev/block")).expect("creates it");
    symlink("../../devices/sda/sda1", temp.path().join("dev/block/8:1")).expect("links it");
    let number = rustix::fs::makedev(8, 1);
    assert_eq!(found_name(temp.path(), number, "/dev/sdb1").await.as_deref(), Some("sda1"));
}

#[compio::test]
async fn test_a_device_without_a_number_of_its_own_is_found_by_its_source() {
    let temp = temp_dir();
    create_device(temp.path(), "class/block/sdb1", "sdb1");
    // The number of `/dev/null`, as if that was the name of a disk
    create_device(temp.path(), "dev/block/1:3", "sdc");
    for (index, name) in ["group-other\n", "group-data\n"].iter().enumerate() {
        create_device(temp.path(), &format!("class/block/dm-{index}/dm"), "");
        create_device(temp.path(), &format!("class/block/dm-{index}"), &format!("dm-{index}"));
        fs::write(temp.path().join(format!("class/block/dm-{index}/dm/name")), name).expect("writes it");
    }
    for (source, name) in [
        ("/dev/sdb1", Some("sdb1")),
        ("/dev/null", Some("sdc")),
        ("/dev/mapper/group-data", Some("dm-1")),
        ("/dev/mapper/group", None),
        ("/dev/missing", None),
        ("sdb1", None),
        ("tmpfs", None),
    ] {
        assert_eq!(found_name(temp.path(), 0, source).await.as_deref(), name, "{source}");
    }
}

#[compio::test]
async fn test_a_partition_is_on_the_disk_that_it_is_a_part_of() {
    let temp = temp_dir();
    create_device(temp.path(), "devices/sda/sda1", "sda1");
    fs::write(temp.path().join("devices/sda/sda1/partition"), "1\n").expect("writes it");
    fs::create_dir(temp.path().join("devices/sda/queue")).expect("creates it");
    fs::write(temp.path().join("devices/sda/queue/rotational"), "0\n").expect("writes it");
    fs::create_dir_all(temp.path().join("dev/block")).expect("creates it");
    symlink("../../devices/sda/sda1", temp.path().join("dev/block/8:1")).expect("links it");
    let device = find_device(temp.path(), rustix::fs::makedev(8, 1), "").await.expect("finds it");
    assert_eq!(disk_kind(&device).await.expect("it says it"), Disk::Ssd);
}

#[compio::test]
async fn test_a_file_system_without_a_disk_is_an_error() {
    let error = FileSystem::disk("/proc").await.expect_err("it has none");
    assert!(matches!(error, Error::UnknownDisk { .. }), "{error}");
    assert!(error.to_string().contains("\"proc\""), "{error}");
}

#[compio::test]
async fn test_the_kind_of_a_disk_is_what_linux_says() {
    let temp = temp_dir();
    let part = temp.path().join("sda1");
    fs::create_dir_all(&part).expect("creates it");
    fs::create_dir(temp.path().join("queue")).expect("creates it");
    fs::write(part.join("partition"), "1\n").expect("writes it");
    let error = disk_kind(&part).await.expect_err("it says nothing");
    assert_eq!(error.kind(), io::ErrorKind::NotFound);
    assert!(error.to_string().contains("queue/rotational"), "{error}");

    let say = |text: &str| fs::write(temp.path().join("queue/rotational"), text).expect("writes it");
    say("0\n");
    assert_eq!(disk_kind(&part).await.expect("it says it"), Disk::Ssd);
    assert_eq!(disk_kind(temp.path()).await.expect("it says it"), Disk::Ssd);
    say("1\n");
    assert_eq!(disk_kind(&part).await.expect("it says it"), Disk::Hdd);
    assert_eq!(disk_kind(temp.path()).await.expect("it says it"), Disk::Hdd);
    say("");
    let error = disk_kind(&part).await.expect_err("it says nothing");
    assert_eq!(error.kind(), io::ErrorKind::InvalidData);
}

#[compio::test]
async fn test_the_serial_number_is_that_of_the_disk() {
    let temp = temp_dir();
    let part = temp.path().join("sda1");
    fs::create_dir_all(&part).expect("creates it");
    fs::create_dir(temp.path().join("device")).expect("creates it");
    fs::write(part.join("partition"), "1\n").expect("writes it");
    assert_eq!(serial_number(&part).await, None);

    let write = |name: &str, content: &[u8]| fs::write(temp.path().join(name), content).expect("writes it");
    write("device/vpd_pg80", b"\0\x80\0\x08  SCSI1 ");
    assert_eq!(serial_number(&part).await.as_deref(), Some("SCSI1"));
    write("device/serial", b"NVME1   \n");
    assert_eq!(serial_number(&part).await.as_deref(), Some("NVME1"));
    write("serial", b"VIRTIO1\n");
    assert_eq!(serial_number(&part).await.as_deref(), Some("VIRTIO1"));
    assert_eq!(serial_number(temp.path()).await.as_deref(), Some("VIRTIO1"));
}

#[test]
fn test_what_is_mounted_in_a_directory_is_found_by_the_text_of_the_kernel() {
    let mounts = r"
28 1 254:2 / / rw,relatime shared:1 - ext4 /dev/vda2 rw
40 28 8:1 / /ouroblob/disk1 rw - xfs /dev/sda1 rw
41 28 8:2 / /ouroblob/my\040disk\134 rw shared:2 - xfs /dev/sdb1 rw
42 40 8:3 / /ouroblob/disk1/deeper rw - xfs /dev/sdc1 rw
43 28 8:4 / /ouroblob2 rw - xfs /dev/sdd1 rw
44 28 8:5 / /ouroblob rw - xfs /dev/sde1 rw
45 44 8:6 / /ouroblob/disk3 rw - xfs /dev/sdf1 rw
";
    assert_eq!(mounted_in(mounts, "28", b"/ouroblob"), ["disk1", "my disk\\"]);
    // Another disk was mounted over them
    assert_eq!(mounted_in(mounts, "44", b"/ouroblob"), ["disk3"]);
    assert_eq!(mounted_in(mounts, "28", b"/"), ["ouroblob2", "ouroblob"]);
    assert!(mounted_in(mounts, "28", b"/other").is_empty());
}

#[compio::test]
async fn test_the_kernel_tells_what_is_mounted_in_a_directory() {
    let mounted = async |dir: &Path| FileSystem::mounted_in(dir).await;
    assert!(mounted(Path::new("/")).await.expect("lists them").contains(&"proc".into()));
    // Also through a link
    let temp = temp_dir();
    symlink("/", temp.path().join("root")).expect("links it");
    assert!(mounted(&temp.path().join("root")).await.expect("lists them").contains(&"proc".into()));
    assert!(mounted(temp.path()).await.expect("lists them").is_empty());
    assert!(mounted(&temp.path().join("missing")).await.expect_err("isn't there").is_not_found());
}
