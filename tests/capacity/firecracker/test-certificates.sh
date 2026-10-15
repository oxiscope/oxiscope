#!/usr/bin/env bash
# Isolated test CA; never add it to a machine's global trust store.
set -euo pipefail
[ "$#" = 1 ] || { echo 'usage: test-certificates.sh NEW_DIRECTORY' >&2; exit 2; }
[ ! -e "$1" ] || { echo 'refusing to overwrite existing certificates' >&2; exit 1; }
umask 077
mkdir -p "$1"
cd "$1"
openssl req -x509 -newkey rsa:2048 -nodes -days 7 -subj '/CN=Oxiscope isolated lab CA' -keyout ca.key -out ca.crt -addext 'basicConstraints=critical,CA:TRUE' -addext 'keyUsage=critical,keyCertSign,cRLSign'
openssl req -newkey rsa:2048 -nodes -subj '/CN=localhost' -keyout server.key -out server.csr
printf '%s\n' 'subjectAltName=DNS:localhost,IP:127.0.0.1' 'basicConstraints=critical,CA:FALSE' 'keyUsage=critical,digitalSignature,keyEncipherment' 'extendedKeyUsage=serverAuth' > server.ext
openssl x509 -req -in server.csr -CA ca.crt -CAkey ca.key -CAcreateserial -days 7 -out server.crt -extfile server.ext
openssl verify -CAfile ca.crt -verify_ip 127.0.0.1 server.crt
