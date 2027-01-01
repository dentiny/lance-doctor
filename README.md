# lance-doctor

Read-only pre-flight health diagnostics for [Lance](https://lancedb.github.io/lance/) datasets.

`lance-doctor` inspects Lance dataset manifests, file sizes, external `DatasetBasePath` references, Blob V2 inline storage descriptors, and column compression opportunities without ever mutating the target dataset (`LIST` / `HEAD` / `GET` only).

## Built-in Doctors

| Doctor | Default Criteria | What It Checks |
|---|---|---|
| `StorageVersionDoctor` | `min_version = 2.2` | Manifest format version and every active Lance data file version (0 extra object-store I/O). |
| `FileSizeDoctor` | `tiny_file_threshold = 512 MiB` | Active data file count and count of tiny files below threshold (uses cached manifest sizes with concurrent `HEAD` fallback). |
| `DeletionDoctor` | `max_deleted_percent = 30%` | Reports an error for every active data file whose owning fragment has `>= 30%` soft-deleted rows (uses cached manifest counts with concurrent fallback). |
| `BasePathDoctor` | `head_concurrency = 256` | Missing `base_id` references, unused zombie `base_paths`, and full concurrent `HEAD` reachability across every active data file. |
| `BlobInlineDoctor` | `inline_threshold = 64 KiB`, `256` rows/fragment | Samples Blob V2 descriptor structs (`kind`, `size`) per fragment concurrently without fetching blob payloads; counts small blobs (`<= 64 KiB`, Lance 2.3 default) stored out-of-line. |
| `CompressionDoctor` | `min_savings_percent = 10%` | Powered by [`lance-compression-estimation`](https://github.com/dentiny/lance-compression-inspector); reports columns where better encoding/compression saves at least the configured percentage of file storage. |

## Try It Locally (`testdata/sick.lance`)

This repository includes a small demo dataset at `testdata/sick.lance` (~516 KiB) with intentional health issues covering all five doctors:
- Mixed Lance `v2.2` and `v2.3` fragments (`StorageVersionDoctor`)
- 3 tiny data files well below `512 MiB` (`FileSizeDoctor`)
- A stale unused external `BasePath` with `id = 99` (`BasePathDoctor`)
- `512 B` Blob V2 values forced out-of-line via `blob-inline-size-threshold = 0` (`BlobInlineDoctor`)
- An uncompressed repetitive JSON column (`raw_json`) with `> 30%` Zstd savings (`CompressionDoctor`)

### Human Output

```bash
cargo run -- testdata/sick.lance --min-version 2.3
```

```text
lance-doctor v0.1.0
Dataset : testdata/sick.lance
Snapshot: branch=main  version=4  rows=768  fragments=3  data_files=3  base_paths=1  size=87.1 KiB

[storage_version] manifest=v2.2 (min=v2.3, below_min=true) | files=2/3 below min | versions=[v2.2=2, v2.3=1]
[file_size]       tiny_files=3/3 (< 512.0 MiB)
[base_path]       base_paths=1 | checked_files=3 | missing_base_ids=0 | unused_base_ids=1 | unreachable_files=0
                  unused base_ids : [99]
[blob_inline]     columns=1 (threshold=64.0 KiB, sample_rows/fragment=256)
                  column=media configured=0 B sampled=768 undersized_out_of_line=768
[compression]     optimizable_columns=3 (min_savings=10%)
                  column=raw_json savings=34% (9.8 KiB) plan=miniblock/auto/zstd:9/v2.2 file=.../testdata/sick.lance/data/01110001101000111010110092146e4da2a5c5e82ae9e582f7.lance
                  column=raw_json savings=34% (10.4 KiB) plan=miniblock/auto/zstd:9/v2.2 file=.../testdata/sick.lance/data/01110011010001101011011168209b411f893f44cb1e650b3f.lance
                  column=raw_json savings=33% (9.7 KiB) plan=miniblock/auto/zstd:9/v2.3 file=.../testdata/sick.lance/data/101001110001101010011011f9daed4fbc83790a7d56f31796.lance

Elapsed: 462ms
```

### JSON Output (`--output json`)

```bash
cargo run -- testdata/sick.lance --min-version 2.3 --output json
```

```json
{
  "dataset_uri": "testdata/sick.lance",
  "branch": "main",
  "version": 4,
  "snapshot": {
    "rows": 768,
    "fragments": 3,
    "data_files": 3,
    "base_paths": 1,
    "total_data_bytes": 89211
  },
  "file_size": {
    "total_file_count": 3,
    "tiny_file_count": 3,
    "tiny_file_threshold_bytes": 536870912
  },
  "compression": {
    "min_savings_percent": 10,
    "optimizable_columns": [
      {
        "file": ".../testdata/sick.lance/data/01110001101000111010110092146e4da2a5c5e82ae9e582f7.lance",
        "column": "raw_json",
        "recommended_plan": "miniblock/auto/zstd:9/v2.2",
        "savings_bytes": 10059,
        "savings_percent": 34
      },
      {
        "file": ".../testdata/sick.lance/data/01110011010001101011011168209b411f893f44cb1e650b3f.lance",
        "column": "raw_json",
        "recommended_plan": "miniblock/auto/zstd:9/v2.2",
        "savings_bytes": 10652,
        "savings_percent": 34
      },
      {
        "file": ".../testdata/sick.lance/data/101001110001101010011011f9daed4fbc83790a7d56f31796.lance",
        "column": "raw_json",
        "recommended_plan": "miniblock/auto/zstd:9/v2.3",
        "savings_bytes": 9933,
        "savings_percent": 33
      }
    ]
  },
  "base_path": {
    "total_base_paths": 1,
    "missing_base_ids": [],
    "unused_base_ids": [99],
    "checked_file_count": 3,
    "unreachable_files": []
  },
  "storage_version": {
    "min_version": { "major": 2, "minor": 3 },
    "manifest_version": { "major": 2, "minor": 2 },
    "manifest_below_min": true,
    "total_file_count": 3,
    "below_min_file_count": 2,
    "versions_found": { "2.2": 2, "2.3": 1 }
  },
  "blob_inline": {
    "inline_threshold_bytes": 65536,
    "sample_rows_per_fragment": 256,
    "columns": [
      {
        "column": "media",
        "configured_threshold_bytes": 0,
        "sampled_blob_count": 768,
        "undersized_out_of_line_count": 768
      }
    ]
  },
  "elapsed_ms": 456
}
```

## CLI Usage

```bash
# Run all doctors with defaults
lance-doctor <DATASET>

# Check a specific branch or historical version
lance-doctor s3://my-bucket/table.lance --branch exp --version 42

# Run only selected doctors or disable slow ones
lance-doctor <DATASET> --only storage-version,base-path
lance-doctor <DATASET> --disable compression

# Customize thresholds
lance-doctor <DATASET> \
  --tiny-file-threshold-mib 256 \
  --max-deleted-percent 30 \
  --min-version 2.2 \
  --blob-inline-threshold-kib 64 \
  --blob-sample-rows 256 \
  --min-compression-savings-percent 10 \
  --concurrency 256
```

## Library Usage

The `lance-doctor` library operates directly on an already-opened `&lance::Dataset` (local, S3, OpenDAL, etc.):

```rust
use lance::Dataset;
use lance_doctor::{FileSizeDoctor, LanceDoctor};

let dataset = Dataset::open("/path/to/table.lance").await?;

let report = LanceDoctor::default()
    .with_file_size(FileSizeDoctor::new(256 * 1024 * 1024))
    .without_compression()
    .check(&dataset)
    .await?;

println!("{}", serde_json::to_string_pretty(&report)?);
```

Each doctor (`FileSizeDoctor`, `DeletionDoctor`, `CompressionDoctor`, `BasePathDoctor`, `StorageVersionDoctor`, `BlobInlineDoctor`) can also be instantiated and called independently.

## License

MIT
