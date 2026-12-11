#!/bin/bash
# Node user data for the `local` storage profile (SETUP.md, section 3): formats the instance-store NVMe
# as XFS and mounts it at /mnt/nvme with noatime. It runs before kubelet starts. Local PVs are
# directories under /mnt/nvme/local-path, shared by the pods on the node.
set -euxo pipefail

MOUNT=/mnt/nvme
mapfile -t devs < <(lsblk -dpno NAME,MODEL | awk '/Instance Storage/ {print $1}')
if [ "${#devs[@]}" -ne 1 ]; then
  echo "expected exactly 1 instance-store NVMe device, found ${#devs[@]}" >&2
  exit 1
fi
dev="${devs[0]}"

blkid "$dev" >/dev/null || mkfs.xfs -f "$dev"
uuid="$(blkid -s UUID -o value "$dev")"
mkdir -p "$MOUNT"
grep -q "$uuid" /etc/fstab || echo "UUID=$uuid $MOUNT xfs defaults,noatime,nofail 0 2" >>/etc/fstab
mountpoint -q "$MOUNT" || mount "$MOUNT"
mkdir -p "$MOUNT/local-path"
