//! Segmented write-ahead log: pre-allocated 64 MB segments, CRC32-framed
//! records, group fsync. Truncated only after confirmed object-store upload.
//! Crash-consistency contract: docs/rfcs/0002-segment-format.md §4.
