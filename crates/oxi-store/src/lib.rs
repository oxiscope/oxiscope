//! Memtables, Parquet segment writer, TWCS compaction, rollups, tiered
//! object-store access. Segment format: docs/rfcs/0002-segment-format.md.

use std::fs::File;
use std::path::{Path, PathBuf};

use arrow::datatypes::SchemaRef;
use arrow::record_batch::RecordBatch;
use parquet::arrow::ArrowWriter;
use parquet::basic::{Compression, ZstdLevel};
use parquet::file::properties::{EnabledStatistics, WriterProperties};
use parquet::schema::types::ColumnPath;

#[derive(Debug, thiserror::Error)]
pub enum StoreError {
    #[error(transparent)]
    Parquet(#[from] parquet::errors::ParquetError),
    #[error(transparent)]
    Arrow(#[from] arrow::error::ArrowError),
    #[error(transparent)]
    Io(#[from] std::io::Error),
}

pub type Result<T> = std::result::Result<T, StoreError>;

/// Metadata for one written segment file — the POC subset of the catalog row
/// defined in RFC 0002 §3.
#[derive(Debug, Clone)]
pub struct SegmentMeta {
    pub path: PathBuf,
    pub rows: usize,
    pub bytes: u64,
}

/// Segment writer properties per RFC 0002 §1: zstd-3, ~1M-row row groups,
/// page-level statistics, bloom filters on the named needle columns.
pub fn segment_writer_props(bloom_columns: &[&str]) -> WriterProperties {
    let mut builder = WriterProperties::builder()
        .set_compression(Compression::ZSTD(
            ZstdLevel::try_new(3).expect("zstd level 3 is valid"),
        ))
        .set_max_row_group_row_count(Some(1024 * 1024))
        .set_statistics_enabled(EnabledStatistics::Page);
    for col in bloom_columns {
        builder = builder
            .set_column_bloom_filter_enabled(ColumnPath::new(vec![col.to_string()]), true);
    }
    builder.build()
}

/// Writes RecordBatches into size-bounded immutable Parquet segments inside
/// one directory, rotating at `rows_per_segment`. Input batches are assumed
/// already sorted by the table sort key (RFC 0002: `(service_name, timestamp)`).
pub struct SegmentWriter {
    dir: PathBuf,
    schema: SchemaRef,
    props: WriterProperties,
    rows_per_segment: usize,
    current: Option<(ArrowWriter<File>, PathBuf, usize)>,
    finished: Vec<SegmentMeta>,
}

impl SegmentWriter {
    pub fn new(
        dir: impl AsRef<Path>,
        schema: SchemaRef,
        rows_per_segment: usize,
        bloom_columns: &[&str],
    ) -> Result<Self> {
        std::fs::create_dir_all(dir.as_ref())?;
        Ok(Self {
            dir: dir.as_ref().to_path_buf(),
            schema,
            props: segment_writer_props(bloom_columns),
            rows_per_segment,
            current: None,
            finished: Vec::new(),
        })
    }

    pub fn write(&mut self, batch: &RecordBatch) -> Result<()> {
        if self.current.is_none() {
            let path = self.dir.join(format!("seg-{}.parquet", ulid::Ulid::new()));
            let file = File::create(&path)?;
            let writer = ArrowWriter::try_new(file, self.schema.clone(), Some(self.props.clone()))?;
            self.current = Some((writer, path, 0));
        }
        let (writer, _, rows) = self.current.as_mut().expect("just ensured");
        writer.write(batch)?;
        *rows += batch.num_rows();
        if *rows >= self.rows_per_segment {
            self.rotate()?;
        }
        Ok(())
    }

    fn rotate(&mut self) -> Result<()> {
        if let Some((writer, path, rows)) = self.current.take() {
            writer.close()?;
            let bytes = std::fs::metadata(&path)?.len();
            self.finished.push(SegmentMeta { path, rows, bytes });
        }
        Ok(())
    }

    pub fn finish(mut self) -> Result<Vec<SegmentMeta>> {
        self.rotate()?;
        Ok(self.finished)
    }
}
