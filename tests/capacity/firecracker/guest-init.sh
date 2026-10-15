#!/bin/bash
mount -t proc proc /proc
mount -t sysfs sysfs /sys
mount -t devtmpfs devtmpfs /dev
mount -t tmpfs -o size=16m tmpfs /run
mkdir -p /run/sshd
mount /dev/vdb /data
ip link set lo up
ip addr add 172.30.247.2/30 dev eth0
ip link set eth0 up
/usr/sbin/sshd -o PermitRootLogin=prohibit-password -o PasswordAuthentication=no -o UsePAM=no
while true; do sleep 3600 & wait $!; done
