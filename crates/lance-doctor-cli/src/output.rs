//! Human-readable terminal printer for [`lance_doctor::DoctorReport`].

use lance_doctor::{
    BasePathReport, BlobInlineReport, CompressionReport, DeletionReport, DoctorReport,
    FileSizeReport, StorageVersionReport,
};

/// Print a concise human-readable summary of `report` to stdout.
pub fn print_human(report: &DoctorReport) {
    println!("lance-doctor v{}", env!("CARGO_PKG_VERSION"));
    println!("Dataset : {}", report.dataset_uri);
    println!(
        "Snapshot: branch={}  version={}  rows={}  fragments={}  data_files={}  base_paths={}  size={}",
        report.branch,
        report.version,
        report.snapshot.rows,
        report.snapshot.fragments,
        report.snapshot.data_files,
        report.snapshot.base_paths,
        format_bytes(report.snapshot.total_data_bytes),
    );
    println!();

    if let Some(sv) = &report.storage_version {
        print_storage_version(sv);
    }
    if let Some(fs) = &report.file_size {
        print_file_size(fs);
    }
    if let Some(del) = &report.deletion {
        print_deletion(del);
    }
    if let Some(bp) = &report.base_path {
        print_base_path(bp);
    }
    if let Some(bi) = &report.blob_inline {
        print_blob_inline(bi);
    }
    if let Some(comp) = &report.compression {
        print_compression(comp);
    }

    println!();
    println!("Elapsed: {}ms", report.elapsed_ms);
}

fn print_storage_version(sv: &StorageVersionReport) {
    let versions: Vec<String> = sv
        .versions_found
        .iter()
        .map(|(ver, count)| format!("v{ver}={count}"))
        .collect();
    println!(
        "[storage_version] manifest=v{} (min=v{}, below_min={}) | files={}/{} below min | versions=[{}]",
        sv.manifest_version,
        sv.min_version,
        sv.manifest_below_min,
        sv.below_min_file_count,
        sv.total_file_count,
        versions.join(", "),
    );
}

fn print_file_size(fs: &FileSizeReport) {
    println!(
        "[file_size]       tiny_files={}/{} (< {})",
        fs.tiny_file_count,
        fs.total_file_count,
        format_bytes(fs.tiny_file_threshold_bytes),
    );
}

fn print_deletion(del: &DeletionReport) {
    println!(
        "[deletion]        checked_files={} | exceeded_files={} (>= {}%)",
        del.total_file_count,
        del.exceeded_files.len(),
        del.max_deleted_percent,
    );
    for file in &del.exceeded_files {
        println!(
            "                  error: fragment={} base_id={:?} path={} ({})",
            file.fragment_id, file.base_id, file.path, file.error,
        );
    }
}

fn print_base_path(bp: &BasePathReport) {
    println!(
        "[base_path]       base_paths={} | checked_files={} | missing_base_ids={} | unused_base_ids={} | unreachable_files={}",
        bp.total_base_paths,
        bp.checked_file_count,
        bp.missing_base_ids.len(),
        bp.unused_base_ids.len(),
        bp.unreachable_files.len(),
    );
    if !bp.missing_base_ids.is_empty() {
        println!("                  missing base_ids: {:?}", bp.missing_base_ids);
    }
    if !bp.unused_base_ids.is_empty() {
        println!("                  unused base_ids : {:?}", bp.unused_base_ids);
    }
    for file in &bp.unreachable_files {
        println!(
            "                  unreachable: fragment={} base_id={:?} path={} ({})",
            file.fragment_id, file.base_id, file.path, file.error,
        );
    }
}

fn print_blob_inline(bi: &BlobInlineReport) {
    if bi.columns.is_empty() {
        println!(
            "[blob_inline]     no Blob V2 columns (threshold={})",
            format_bytes(bi.inline_threshold_bytes),
        );
        return;
    }

    println!(
        "[blob_inline]     columns={} (threshold={}, sample_rows/fragment={})",
        bi.columns.len(),
        format_bytes(bi.inline_threshold_bytes),
        bi.sample_rows_per_fragment,
    );
    for col in &bi.columns {
        let configured = col
            .configured_threshold_bytes
            .map_or_else(|| "default".to_string(), format_bytes);
        println!(
            "                  column={} configured={} sampled={} undersized_out_of_line={}",
            col.column, configured, col.sampled_blob_count, col.undersized_out_of_line_count,
        );
    }
}

fn print_compression(comp: &CompressionReport) {
    println!(
        "[compression]     optimizable_columns={} (min_savings={}%)",
        comp.optimizable_columns.len(),
        comp.min_savings_percent,
    );
    for col in &comp.optimizable_columns {
        println!(
            "                  column={} savings={}% ({}) plan={} file={}",
            col.column,
            col.savings_percent,
            format_bytes(col.savings_bytes),
            col.recommended_plan,
            col.file,
        );
    }
}

#[allow(clippy::cast_precision_loss)]
fn format_bytes(bytes: u64) -> String {
    const KIB: f64 = 1024.0;
    const MIB: f64 = 1024.0 * KIB;
    const GIB: f64 = 1024.0 * MIB;
    const TIB: f64 = 1024.0 * GIB;

    let b = bytes as f64;
    if b >= TIB {
        format!("{:.1} TiB", b / TIB)
    } else if b >= GIB {
        format!("{:.1} GiB", b / GIB)
    } else if b >= MIB {
        format!("{:.1} MiB", b / MIB)
    } else if b >= KIB {
        format!("{:.1} KiB", b / KIB)
    } else {
        format!("{bytes} B")
    }
}
