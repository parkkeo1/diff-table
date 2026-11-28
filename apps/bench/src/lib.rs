//! Benchmarks of diff-table. Each file in `benches/` is one suite with its own `main`, and this
//! library holds what the suites share.
//!
//! - `ingest` loads a wide table through a feed, updates it, and can hold a steady rate to
//!   measure latency. It runs on a local cluster, or on worker groups over loopback TCP.
//! - `links` measures flat batches and the TCP transport.
//!
//! Run a suite with `cargo bench -p diff-table-bench --bench <suite> -- [flags]`, and add
//! `--help` to see its flags.

pub mod cluster;
pub mod workload;

/// Returns the peak resident memory of the process, in bytes, or 0 if the system does not
/// report it.
#[must_use]
pub fn peak_rss() -> u64 {
    let mut usage = std::mem::MaybeUninit::<libc::rusage>::uninit();
    // SAFETY: getrusage writes a whole `rusage` to the pointer when it returns 0, and the
    // pointer is valid for that write.
    #[allow(unsafe_code)]
    let status = unsafe { libc::getrusage(libc::RUSAGE_SELF, usage.as_mut_ptr()) };
    if status != 0 {
        return 0;
    }
    // SAFETY: getrusage returned 0, so it initialized `usage`.
    #[allow(unsafe_code)]
    let usage = unsafe { usage.assume_init() };
    let max = u64::try_from(usage.ru_maxrss).unwrap_or(0);
    // macOS reports bytes, and Linux reports kilobytes.
    if cfg!(target_os = "macos") {
        max
    } else {
        max.saturating_mul(1024)
    }
}

/// Formats `n` with a suffix: k, M, or G.
#[must_use]
pub fn human(n: f64) -> String {
    match n {
        n if n >= 1e9 => format!("{:.2}G", n / 1e9),
        n if n >= 1e6 => format!("{:.2}M", n / 1e6),
        n if n >= 1e3 => format!("{:.1}k", n / 1e3),
        n => format!("{n:.0}"),
    }
}
