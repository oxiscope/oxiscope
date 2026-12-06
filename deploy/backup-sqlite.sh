#!/usr/bin/env bash
# Online SQLite backup for Oxiscope using SQLite `.backup` (safe while serving traffic).
set -euo pipefail

DB_PATH="${OXISCOPE_DB:-/var/lib/oxiscope/oxiscope.sqlite}"
BACKUP_DIR="${OXISCOPE_BACKUP_DIR:-/var/backups/oxiscope}"
RETENTION_DAYS="${OXISCOPE_BACKUP_RETENTION_DAYS:-14}"

if [[ ! -f "$DB_PATH" ]]; then
    echo "Database not found at $DB_PATH" >&2
    exit 1
fi

install -d -m 0700 "$BACKUP_DIR"

STAMP="$(date -u +%Y%m%dT%H%M%SZ)"
TMP_DB="$BACKUP_DIR/.oxiscope-${STAMP}.sqlite"
TMP_GZ="$BACKUP_DIR/.oxiscope-${STAMP}.sqlite.gz"
FINAL_GZ="$BACKUP_DIR/oxiscope-${STAMP}.sqlite.gz"
FINAL_SHA="$BACKUP_DIR/oxiscope-${STAMP}.sqlite.gz.sha256"

cleanup() {
    rm -f "$TMP_DB" "$TMP_GZ"
}
trap cleanup EXIT

sqlite3 "$DB_PATH" ".timeout 5000" ".backup '${TMP_DB}'"

INTEGRITY="$(sqlite3 "$TMP_DB" "PRAGMA integrity_check;")"
if [[ "$INTEGRITY" != "ok" ]]; then
    echo "SQLite integrity_check failed: $INTEGRITY" >&2
    exit 1
fi

gzip -c "$TMP_DB" > "$TMP_GZ"
chmod 0600 "$TMP_GZ"
mv "$TMP_GZ" "$FINAL_GZ"
rm -f "$TMP_DB"

SHA256="$(sha256sum "$FINAL_GZ" | awk '{print $1}')"
printf '%s  %s\n' "$SHA256" "$(basename "$FINAL_GZ")" > "$FINAL_SHA"
chmod 0600 "$FINAL_SHA"

find "$BACKUP_DIR" -maxdepth 1 -type f \
    \( -name 'oxiscope-*.sqlite.gz' -o -name 'oxiscope-*.sqlite.gz.sha256' \) \
    -mtime "+${RETENTION_DAYS}" -delete

BYTES="$(stat -c%s "$FINAL_GZ")"
printf '{"status":"ok","backup":"%s","sha256":"%s","bytes":%s}\n' "$FINAL_GZ" "$SHA256" "$BYTES"
