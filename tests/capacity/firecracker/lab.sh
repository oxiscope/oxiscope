#!/usr/bin/env bash
# Linux host only. All resources are isolated under WORK and the oxilab0 tap.
set -euo pipefail
usage() { echo 'usage: lab.sh prepare WORK ROOTFS KERNEL BINARY | boot WORK | stop WORK' >&2; exit 2; }
[ "$#" -ge 2 ] || usage
command=$1
work=$(realpath -m "$2")
fixtures=$(cd -- "$(dirname -- "$0")" && pwd)
[[ "$work" = /var/tmp/oxiscope-* ]] || { echo 'WORK must be /var/tmp/oxiscope-*' >&2; exit 2; }
case "$command" in
 prepare)
  [ "$#" = 5 ] || usage
  rootfs=$(realpath "$3"); kernel=$(realpath "$4"); binary=$(realpath "$5")
  [ ! -e "$work" ] || { echo 'WORK already exists; choose a new directory' >&2; exit 1; }
  umask 077
  mkdir -p "$work/root"
  cp --reflink=auto "$rootfs" "$work/rootfs.ext4"
  cp "$kernel" "$work/vmlinux"
  sha256sum "$kernel" "$rootfs" "$binary" > "$work/asset-sha256.txt"
  sudo mount -o loop "$work/rootfs.ext4" "$work/root"
  trap 'sudo umount "$work/root"' EXIT
  for executable in usr/sbin/sshd usr/sbin/ip usr/bin/bash usr/bin/ssh-keygen; do
    [ -x "$work/root/$executable" ] || { echo "Prepared rootfs missing $executable" >&2; exit 1; }
  done
  sudo install -m 755 "$binary" "$work/root/usr/local/bin/oxiscope"
  sudo install -m 755 "$fixtures/guest-init.sh" "$work/root/oxiscope-init"
  sudo install -m 755 "$fixtures/guest-service.sh" "$work/root/usr/local/bin/oxiscope-lab-service"
  sudo install -m 755 "$fixtures/guest-monitor.sh" "$work/root/usr/local/bin/oxiscope-lab-monitor"
  ssh-keygen -q -t ed25519 -N '' -f "$work/id_ed25519"
  sudo mkdir -p "$work/root/root/.ssh" "$work/root/data"
  sudo chmod 700 "$work/root/root/.ssh"
  sudo install -m 600 "$work/id_ed25519.pub" "$work/root/root/.ssh/authorized_keys"
  # Generate fresh host keys in the copied rootfs, without reusing golden identities.
  sudo rm -f "$work/root"/etc/ssh/ssh_host_*key*
  sudo chroot "$work/root" ssh-keygen -A
  sudo umount "$work/root"
  trap - EXIT
  touch "$work/data.ext4"
  # On btrfs, disable COW/compression before writing. Other filesystems may reject it.
  if [ "$(stat -f -c %T "$work")" = btrfs ]; then sudo chattr +C "$work/data.ext4"; fi
  truncate -s 2G "$work/data.ext4"
  mkfs.ext4 -q -F "$work/data.ext4"
  jq --arg work "$work" '."boot-source".kernel_image_path=($work+"/vmlinux") | .drives[0].path_on_host=($work+"/rootfs.ext4") | .drives[1].path_on_host=($work+"/data.ext4")' "$fixtures/measured-config.json" > "$work/config.json"
  printf '%s\n' oxiscope-firecracker-lab-v1 > "$work/owner"
 ;;
 boot)
  [ "$(cat "$work/owner")" = oxiscope-firecracker-lab-v1 ]
  [ ! -e "$work/api.sock" ] || { echo 'API socket exists; stop previous VM first' >&2; exit 1; }
  if ip link show oxilab0 >/dev/null 2>&1; then echo 'oxilab0 already exists; refusing to reuse it' >&2; exit 1; fi
  sudo ip tuntap add dev oxilab0 mode tap user "$(id -un)"
  sudo ip addr add 172.30.247.1/30 dev oxilab0
  sudo ip link set oxilab0 up
  touch "$work/owns-tap"
  nohup firecracker --api-sock "$work/api.sock" --config-file "$work/config.json" > "$work/console.log" 2>&1 < /dev/null &
  echo $! > "$work/pid"
  echo "VM launched; inspect $work/console.log and SSH root@172.30.247.2 with $work/id_ed25519"
 ;;
 stop)
  [ "$(cat "$work/owner")" = oxiscope-firecracker-lab-v1 ]
  if [ -f "$work/pid" ]; then
    pid=$(cat "$work/pid")
    if [ -r "/proc/$pid/cmdline" ]; then
      args=$(tr '\0' '\n' < "/proc/$pid/cmdline")
      [[ "$args" = *"$work/config.json"* ]] || { echo 'PID ownership mismatch' >&2; exit 1; }
      kill -TERM "$pid"
      for _attempt in $(seq 1 100); do
        [ ! -e "/proc/$pid" ] && break
        sleep .1
      done
      [ ! -e "/proc/$pid" ] || { echo 'VM still running; refusing resource cleanup' >&2; exit 1; }
    fi
  fi
  if [ -f "$work/owns-tap" ]; then sudo ip link delete oxilab0; rm "$work/owns-tap"; fi
  rm -f "$work/api.sock" "$work/pid"
  echo 'VM stopped. Disk images and private SSH key retained in WORK for inspection.'
 ;;
 *) usage;;
esac
