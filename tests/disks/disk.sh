#!/bin/sh
# Makes disks for the test of disks that fail, and lets them fail: files as loop devices, below
# device mapper, which can do all that. `just disk-test` uses it, and cleans up with it.
# Usage: disk.sh FOLDER COMMAND [NAME [ARGUMENT...]]
#
# check                 says what is missing here, and fails then
# make NAME KIND SIZE   makes a disk with a file system of that kind, ext4 or xfs
# mount NAME DIR        mounts it, for whoever has called this
# umount DIR            unmounts it
# works NAME            lets it work, whatever it was before
# fails-reads NAME, fails-writes NAME, fails NAME   lets it fail, with the error of a disk
# hangs NAME            lets it answer nothing, until it `works` again
# pull NAME DIR         does what is left for the kernel when it is pulled out: it is gone at
#                       once, also for those who still have files of it open
# is-free NAME          whether nobody has files of it open any more, once it is unmounted
# fill DIR              takes all of the space on it
# empty DIR             gives that back
# forget-files          drops what the system remembers of files, so that it asks the disks
# clean-up              removes all of it, whatever state it is in. Nothing else is touched
set -eu
folder=${1:?the folder} command=${2:?the command} name=${3:-}
# Those of other runs have another number in their names
prefix=ouroblob-test-$(printf %s "$folder" | cksum | cut -d ' ' -f 1)
device=$prefix-$name
case $folder in /*/ouroblob-test-disks-*) ;; *) echo "disk.sh: not a folder of this test: $folder" >&2 && exit 2 ;; esac

if [ "$(id -u)" != 0 ]; then
    if ! sudo -n true 2> /dev/null; then
        echo "disk.sh: this needs root, or sudo without a password, to make disks" >&2
        exit 1
    fi
    exec sudo -n "$0" "$@"
fi

# Puts the disk on another table. Nothing is flushed before, as that would wait for the disk
load() {
    dmsetup suspend --noflush --nolockfs "$device"
    dmsetup load "$device" --table "$1"
    dmsetup resume "$device"
}

case $command in
make | works | fails-reads | fails-writes | fails)
    if [ "$command" = make ]; then
        truncate --size "$5" "$folder/$name.img"
        losetup --find --show "$folder/$name.img" > "$folder/$name.loop"
    fi
    loop=$(cat "$folder/$name.loop")
    sectors=$(blockdev --getsz "$loop")
    ;;
esac

case $command in
check)
    for tool in losetup dmsetup blockdev mkfs.ext4 mkfs.xfs fallocate findmnt udevadm; do
        command -v "$tool" > /dev/null || { echo "disk.sh: this needs $tool" >&2 && exit 1; }
    done
    modprobe -a loop dm-mod dm-flakey ext4 xfs 2> /dev/null || true
    if ! dmsetup targets | grep -q '^flakey'; then
        echo "disk.sh: this needs the module dm-flakey, on Ubuntu from linux-modules-extra-$(uname -r)" >&2
        exit 1
    fi
    ;;
make)
    dmsetup create "$device" --table "0 $sectors linear $loop 0"
    case $4 in
    # Without what it keeps for root, so that a full one is full
    ext4) mkfs.ext4 -q -m 0 "/dev/mapper/$device" ;;
    xfs) mkfs.xfs -q "/dev/mapper/$device" ;;
    *) echo "disk.sh: no such kind: $4" >&2 && exit 2 ;;
    esac
    # It tells programs the UUID, before Linux 6.9
    udevadm settle
    ;;
mount)
    mkdir -p "$4"
    mount "/dev/mapper/$device" "$4"
    chown "${SUDO_UID:-0}:${SUDO_GID:-0}" "$4"
    ;;
umount) umount "$name" ;;
works) load "0 $sectors linear $loop 0" ;;
# It is up for 0 seconds, and down for a day
fails-reads) load "0 $sectors flakey $loop 0 0 86400 1 error_reads" ;;
fails-writes) load "0 $sectors flakey $loop 0 0 86400 1 error_writes" ;;
fails) load "0 $sectors error" ;;
hangs) dmsetup suspend --noflush --nolockfs "$device" ;;
pull)
    "$0" "$folder" fails "$name"
    umount --lazy "$4"
    ;;
is-free) [ "$(dmsetup info --columns --noheadings -o open "$device" | tr -d ' ')" = 0 ] ;;
fill)
    free=$(($(stat --file-system --format '%a * %S' "$name")))
    # Most of it at once, without writing it
    fallocate --length $((free * 95 / 100)) "$name/filler"
    dd if=/dev/zero of="$name/filler-rest" bs=1M 2> /dev/null || true
    dd if=/dev/zero of="$name/filler-end" bs=512 2> /dev/null || true
    sync --file-system "$name"
    ;;
empty) rm -f "$name/filler" "$name/filler-rest" "$name/filler-end" ;;
forget-files)
    sync
    echo 3 > /proc/sys/vm/drop_caches
    ;;
clean-up)
    set +e
    for device in $(dmsetup ls | awk -v prefix="$prefix-" 'index($1, prefix) == 1 { print $1 }'); do
        # What still waits for it ends with an error
        size=$(dmsetup table "$device" | awk '{ print $2; exit }')
        load "0 $size error"
        findmnt --noheadings --output TARGET --source "/dev/mapper/$device" | while read -r mounted; do
            umount --lazy "$mounted"
        done
        dmsetup remove --force --retry "$device" || dmsetup remove --deferred "$device"
    done
    for file in "$folder"/*.loop; do
        [ -e "$file" ] && losetup --detach "$(cat "$file")"
    done
    rm -rf --one-file-system "$folder"
    # Whether anything is left
    ! dmsetup ls | grep -q "^$prefix-" && ! losetup --list --noheadings --output BACK-FILE | grep -q "^$folder/"
    ;;
*) echo "disk.sh: no such command: $command" >&2 && exit 2 ;;
esac
