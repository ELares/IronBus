#!/bin/sh
# SPDX-License-Identifier: MIT OR Apache-2.0
# Makes a small disk with the given file system and mounts it at a new directory, for the tests that fill one up:
# small-disk.sh <ext4|xfs|btrfs|f2fs|zfs|nfs> <directory>
set -eu
fs=$1
dir=$2
img=$dir.img
install() {
  sudo apt-get update > /dev/null
  sudo apt-get install -y "$1" > /dev/null
}
# Not all of them can be as small as ext4.
case $fs in
  ext4 | nfs) truncate --size 96M "$img" ;;
  btrfs) truncate --size 256M "$img" ;;
  *) truncate --size 160M "$img" ;;
esac
mkdir "$dir"
case $fs in
  ext4) mkfs.ext4 -q "$img"; sudo mount "$img" "$dir" ;;
  xfs) install xfsprogs; mkfs.xfs -q --unsupported "$img"; sudo mount "$img" "$dir" ;;
  btrfs) install btrfs-progs; mkfs.btrfs -q "$img"; sudo mount "$img" "$dir" ;;
  f2fs) install f2fs-tools; mkfs.f2fs -q "$img"; sudo mount "$img" "$dir" ;;
  zfs) install zfsutils-linux; sudo zpool create -m "$dir" small "$img" ;;
  nfs)
    install nfs-kernel-server
    mkfs.ext4 -q "$img"
    sudo mkdir "$dir.server"
    sudo mount "$img" "$dir.server"
    echo "$dir.server 127.0.0.1(rw,sync,no_subtree_check,no_root_squash)" | sudo tee -a /etc/exports > /dev/null
    sudo exportfs -ra
    sudo systemctl restart nfs-kernel-server
    sudo mount -t nfs -o vers=4.2 "127.0.0.1:$dir.server" "$dir"
    ;;
  *) echo "error: unknown file system $fs" >&2; exit 1 ;;
esac
sudo chown "$(id -u)" "$dir"
df -hT "$dir"
