//! The CPU device: one synthetic device whose memory is the host's RAM.
//!
//! Total is physical RAM (`MemTotal`, `ullTotalPhys`, `hw.memsize`) and free
//! is what the OS could deliver now (`MemAvailable − SReclaimable / 2`,
//! `min(ullAvailPhys, ullAvailPageFile)`, macOS `mps::available_bytes`),
//! matching the worker's `"ram"` reading. On Linux both are bounded by the
//! cgroup memory limit, since `/proc/meminfo` is not namespaced. Under
//! strict overcommit the remaining commit also bounds free memory. See
//! docs/unified-memory-admission.md "Backend C: CPU".

use std::path::PathBuf;

use super::gpu::{GpuInfo, GpuMemory};
use super::rocm::capacity_gb_up_4;

/// The CPU device's key, as used in `[inference_local.vram.gpu."CPU"]`. It
/// must not start with `GPU-`, which marks a CUDA UUID.
pub(super) const DEVICE_KEY: &str = "CPU";

/// RAM the CPU device always keeps free for the kernel and other processes: a
/// tenth of the machine, at most [`RAM_RESERVE_MAX_MB`] and at least
/// [`RAM_RESERVE_MIN_MB`], or a quarter of a machine too small for that. A
/// configured margin can raise it, never lower it.
pub(super) fn ram_reserve_mb(total_mb: u64) -> u64 {
    (total_mb / 10).clamp(RAM_RESERVE_MIN_MB.min(total_mb / 4), RAM_RESERVE_MAX_MB)
}

const RAM_RESERVE_MIN_MB: u64 = 2 * 1024;
const RAM_RESERVE_MAX_MB: u64 = 16 * 1024;

/// Default knee bucket-dispersion band on the CPU device, wider than
/// [`super::ledger::KNEE_MAX_BUCKET_DISPERSION`] because a quiet CPU host's
/// buckets already reach about 0.2. A config value overrides it.
pub(super) const DEFAULT_KNEE_MAX_BUCKET_DISPERSION: f64 = 0.35;

/// Where this host's RAM statistics are read from (injectable for tests).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct MemRoots {
    /// `MemTotal`, `MemAvailable` and `SReclaimable`. Linux only.
    pub meminfo: PathBuf,
    /// The visible cgroup mount. Linux only.
    pub cgroup: PathBuf,
}

impl Default for MemRoots {
    fn default() -> Self {
        Self {
            meminfo: PathBuf::from("/proc/meminfo"),
            cgroup: PathBuf::from("/sys/fs/cgroup"),
        }
    }
}

/// A systemd scope may have the smallest limit while other processes in
/// its parent slice leave less room there. Take the two minima separately,
/// pairing each limit with that same group's working set. Match memory.py.
fn cgroup_bounds_mb(roots: &MemRoots) -> Option<(u64, u64)> {
    let root = &roots.cgroup;
    let membership = roots.meminfo.with_file_name("self").join("cgroup");
    let leaf = std::fs::read_to_string(membership).ok().and_then(|text| {
        let path = text.lines().find_map(|line| line.strip_prefix("0::/"))?;
        // A cgroup outside the reader's namespace can start with /../.
        path.split('/')
            .all(|part| !matches!(part, "" | "." | ".."))
            .then(|| root.join(path))
    });
    let leaf = leaf.as_ref().unwrap_or(root);
    let bounds = leaf
        .ancestors()
        .take_while(|dir| dir.starts_with(root))
        .filter_map(|dir| {
            let limit = bytes_file_mb(&dir.join("memory.max"))?;
            let used = working_set_mb(dir, "memory.current", FILE_LRU_V2);
            Some((limit, limit.saturating_sub(used)))
        })
        .reduce(|(total, free), (limit, room)| (total.min(limit), free.min(room)));
    bounds.or_else(|| {
        let dir = root.join("memory");
        let limit = bytes_file_mb(&dir.join("memory.limit_in_bytes"))?;
        let used = working_set_mb(&dir, "memory.usage_in_bytes", FILE_LRU_V1);
        Some((limit, limit.saturating_sub(used)))
    })
}

/// Exclude reclaimable file pages, as MemAvailable does on the host.
fn working_set_mb(dir: &std::path::Path, usage: &str, keys: [&str; 2]) -> u64 {
    let used = bytes_file_mb(&dir.join(usage)).unwrap_or(0);
    used.saturating_sub(file_lru_mb(&dir.join("memory.stat"), keys))
}

/// The two file-LRU rows of a `memory.stat`, under v2's names and v1's.
const FILE_LRU_V2: [&str; 2] = ["active_file", "inactive_file"];
const FILE_LRU_V1: [&str; 2] = ["total_active_file", "total_inactive_file"];

/// A cgroup file holding one byte count, in MiB. `None` for `max` and for
/// anything that is not a number.
fn bytes_file_mb(path: &std::path::Path) -> Option<u64> {
    let text = std::fs::read_to_string(path).ok()?;
    text.trim().parse::<u64>().ok().map(|bytes| bytes / MIB)
}

/// The named `key value` rows of a `memory.stat`, summed, in MiB. An absent
/// file or row contributes zero: less cache subtracted is the safe direction.
fn file_lru_mb(path: &std::path::Path, keys: [&str; 2]) -> u64 {
    let Ok(text) = std::fs::read_to_string(path) else {
        return 0;
    };
    text.lines()
        .filter_map(|line| {
            let (name, value) = line.split_once(' ')?;
            keys.contains(&name)
                .then(|| value.trim().parse::<u64>().ok())?
        })
        .sum::<u64>()
        / MIB
}

const MIB: u64 = 1024 * 1024;

/// A discrete GPU worker's current resident set, in the same units as
/// its own reported RSS. On unsupported hosts or after a worker exits the
/// caller keeps the last reported level.
pub(super) fn process_rss_mb(pid: u32) -> Option<u64> {
    #[cfg(target_os = "linux")]
    {
        let status = PathBuf::from(format!("/proc/{pid}/status"));
        super::rocm::meminfo_mb(&status, "VmRSS")
    }
    #[cfg(target_os = "windows")]
    {
        sys::process_rss_mb(pid)
    }
    #[cfg(not(any(target_os = "linux", target_os = "windows")))]
    {
        let _ = pid;
        None
    }
}

/// This host's physical RAM in MiB, or `None` when it could not be read.
pub(super) fn probe(roots: &MemRoots) -> Option<u64> {
    ram_total_mb(roots).filter(|mb| *mb > 0)
}

/// The CPU device for `ram_mb` MiB of RAM. `total_mb` is all of it; the
/// ledger keeps [`ram_reserve_mb`] of it free.
pub(super) fn gpu(ram_mb: u64) -> GpuInfo {
    GpuInfo {
        index: 0,
        uuid: DEVICE_KEY.to_owned(),
        name: gpu_name(ram_mb),
        total_mb: ram_mb,
        compute_cap: None,
        bdf: None,
        gfx_target_version: None,
        // Unified, so a replica death counts as a negative sample.
        unified_ram_mb: Some(ram_mb),
        vram_carveout_mb: None,
    }
}

/// The device name: `CPU (64 GB)`, RAM rounded up to 4 GiB.
pub(super) fn gpu_name(ram_mb: u64) -> String {
    format!("CPU ({} GB)", capacity_gb_up_4(ram_mb))
}

/// The device's live free reading (`ram_available` bounded by physical RAM),
/// or `None` when RAM statistics could not be read.
pub(super) fn query_memory(key: &str, ram_mb: u64, roots: &MemRoots) -> Option<Vec<GpuMemory>> {
    let available = ram_available_mb(roots)?;
    Some(vec![GpuMemory {
        uuid: key.to_owned(),
        total_mb: ram_mb,
        free_mb: free_mb(ram_mb, available),
        gtt: None,
    }])
}

/// What the OS could deliver, bounded by the RAM that exists.
fn free_mb(ram_mb: u64, ram_available_mb: u64) -> u64 {
    ram_available_mb.min(ram_mb)
}

/// Physical RAM in MiB, or `None`. Only Linux reads `roots`.
#[cfg_attr(not(target_os = "linux"), allow(unused_variables))]
fn ram_total_mb(roots: &MemRoots) -> Option<u64> {
    #[cfg(target_os = "linux")]
    {
        let total = super::rocm::meminfo_mb(&roots.meminfo, "MemTotal")?;
        Some(cgroup_bounds_mb(roots).map_or(total, |(limit, _)| limit.min(total)))
    }
    #[cfg(target_os = "windows")]
    {
        sys::total_mb()
    }
    #[cfg(target_os = "macos")]
    {
        super::mps::physical_ram_mb()
    }
    #[cfg(not(any(target_os = "linux", target_os = "windows", target_os = "macos")))]
    {
        None
    }
}

/// The Linux reading shared by the CPU and ROCm backends. Reading a
/// sysfs fixture on another OS must use its matching meminfo and cgroup.
pub(super) fn linux_ram_available_mb(roots: &MemRoots) -> Option<u64> {
    let mut available = super::rocm::ram_deliverable_mb(&roots.meminfo)?;
    // In strict overcommit mode a private mapping must fit the remaining
    // system commit even when physical RAM is plentiful. In modes 0 and 1
    // Committed_AS can legitimately exceed CommitLimit.
    let mode = roots
        .meminfo
        .with_file_name("sys")
        .join("vm/overcommit_memory");
    if std::fs::read_to_string(mode).is_ok_and(|value| value.trim() == "2")
        && let Some(limit) = super::rocm::meminfo_mb(&roots.meminfo, "CommitLimit")
        && let Some(committed) = super::rocm::meminfo_mb(&roots.meminfo, "Committed_AS")
    {
        available = available.min(limit.saturating_sub(committed));
    }
    Some(cgroup_bounds_mb(roots).map_or(available, |(_, room)| available.min(room)))
}

/// RAM the OS could deliver now, in MiB, as the worker's `"ram"` reading
/// counts it. On Linux that is [`super::rocm::ram_deliverable_mb`], bounded
/// by cgroups and any strict commit limit.
#[cfg_attr(not(target_os = "linux"), allow(unused_variables))]
pub(super) fn ram_available_mb(roots: &MemRoots) -> Option<u64> {
    #[cfg(target_os = "linux")]
    {
        linux_ram_available_mb(roots)
    }
    #[cfg(target_os = "windows")]
    {
        sys::available_mb()
    }
    #[cfg(target_os = "macos")]
    {
        super::mps::ram_available_mb()
    }
    #[cfg(not(any(target_os = "linux", target_os = "windows", target_os = "macos")))]
    {
        None
    }
}

#[cfg(target_os = "windows")]
mod sys {
    //! `GlobalMemoryStatusEx`.

    use std::ptr;

    use windows_sys::Win32::System::SystemInformation::{GlobalMemoryStatusEx, MEMORYSTATUSEX};

    const MIB: u64 = 1024 * 1024;

    fn status() -> Option<MEMORYSTATUSEX> {
        let mut status = MEMORYSTATUSEX {
            dwLength: u32::try_from(std::mem::size_of::<MEMORYSTATUSEX>()).ok()?,
            ..Default::default()
        };
        // SAFETY: the out-buffer is a whole `MEMORYSTATUSEX` and its
        // `dwLength` says so, as `GlobalMemoryStatusEx` documents.
        let ok = unsafe { GlobalMemoryStatusEx(ptr::from_mut(&mut status)) };
        (ok != 0).then_some(status)
    }

    pub(super) fn total_mb() -> Option<u64> {
        status()
            .map(|status| status.ullTotalPhys / MIB)
            .filter(|mb| *mb > 0)
    }

    /// Read WorkingSetSize like psutil's rss. PrivateUsage measures
    /// committed bytes, which can far exceed the resident working set.
    pub(super) fn process_rss_mb(pid: u32) -> Option<u64> {
        use windows_sys::Win32::{
            Foundation::CloseHandle,
            System::{
                ProcessStatus::{K32GetProcessMemoryInfo, PROCESS_MEMORY_COUNTERS},
                Threading::{OpenProcess, PROCESS_QUERY_LIMITED_INFORMATION},
            },
        };

        let mut counters = PROCESS_MEMORY_COUNTERS {
            cb: u32::try_from(std::mem::size_of::<PROCESS_MEMORY_COUNTERS>()).ok()?,
            ..Default::default()
        };
        // SAFETY: this opens a non-inheritable handle with query access only.
        let handle = unsafe { OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION, 0, pid) };
        if handle.is_null() {
            return None;
        }
        // SAFETY: the initialized structure and its size describe the whole
        // output buffer. This call owns the handle and closes it once.
        let ok = unsafe {
            let ok = K32GetProcessMemoryInfo(handle, ptr::from_mut(&mut counters), counters.cb);
            CloseHandle(handle);
            ok
        };
        (ok != 0).then_some(counters.WorkingSetSize as u64 / MIB)
    }

    pub(super) fn available_mb() -> Option<u64> {
        status().map(|status| available_bytes(&status) / MIB)
    }

    /// Free physical memory, bounded by the commit left at the pagefile's
    /// current size: beyond it Windows refuses the allocation or grows the
    /// pagefile.
    fn available_bytes(status: &MEMORYSTATUSEX) -> u64 {
        status.ullAvailPhys.min(status.ullAvailPageFile)
    }

    #[cfg(test)]
    mod tests {
        use super::*;

        #[test]
        fn free_ram_is_the_lower_of_physical_and_commit() {
            let gib = 1024 * 1024 * 1024;
            let status = |phys, commit| MEMORYSTATUSEX {
                ullAvailPhys: phys,
                ullAvailPageFile: commit,
                ..Default::default()
            };
            assert_eq!(available_bytes(&status(12 * gib, 3 * gib)), 3 * gib);
            assert_eq!(available_bytes(&status(12 * gib, 40 * gib)), 12 * gib);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Worker-side and server-side sampling both require the resident
    /// working set. A missing process must not look like a memory release.
    #[cfg(any(target_os = "linux", target_os = "windows"))]
    #[test]
    fn a_live_process_has_an_rss_and_a_missing_process_has_no_reading() {
        assert!(process_rss_mb(std::process::id()).is_some_and(|rss| rss > 0));
        assert_eq!(process_rss_mb(u32::MAX), None);
    }

    /// A 64 GiB machine as its kernel counts it: a percent or so short of the
    /// sticker capacity, because firmware took its reservations before the
    /// kernel counted.
    const RAM_MB: u64 = 64 * 1024 - 700;

    /// The GPU is one constant-keyed row whose name is the calibration
    /// keyspace and whose total is the machine's RAM — deterministic from that
    /// one fact and nothing else.
    #[test]
    fn the_gpu_is_derived_from_the_hosts_ram() {
        let gpu = gpu(RAM_MB);
        assert_eq!(gpu.uuid, "CPU");
        assert_eq!(gpu.name, "CPU (64 GB)");
        assert_eq!(gpu.index, 0);
        assert_eq!(
            gpu.total_mb, RAM_MB,
            "the total is RAM itself: nothing here is a seed"
        );
        assert_eq!(
            gpu.unified_ram_mb,
            Some(RAM_MB),
            "the unified flag, which makes a worker death a negative sample"
        );
        assert!(gpu.unified());
        assert_eq!(gpu.compute_cap, None, "no CUDA analogue exists");
        assert_eq!(gpu.bdf, None);
        assert_eq!(gpu.gfx_target_version, None);
        assert_eq!(gpu.vram_carveout_mb, None, "the GPU is the machine");
    }

    /// The name carries the capacity on a 4 GiB grid, so the kernel's own
    /// reservations — which move with a kernel update or a boot parameter —
    /// cannot split one machine's profiles in two.
    #[test]
    fn the_name_rounds_capacity_up_to_a_four_gib_grid() {
        assert_eq!(gpu_name(RAM_MB), "CPU (64 GB)");
        assert_eq!(gpu_name(64 * 1024), "CPU (64 GB)");
        assert_eq!(gpu_name(16 * 1024 - 400), "CPU (16 GB)");
        assert_eq!(gpu_name(8 * 1024 - 300), "CPU (8 GB)");
        // Never zero, and never a figure below the grid.
        assert_eq!(gpu_name(1), "CPU (4 GB)");
        // A 65 GiB machine is not a 64 GiB one: the grid separates sizes, it
        // does not collapse them.
        assert_eq!(gpu_name(65 * 1024), "CPU (68 GB)");
    }

    /// The refresh hands the ledger what the OS says it could deliver,
    /// bounded only by the RAM that exists.
    #[test]
    fn free_is_available_ram_bounded_by_physical_ram() {
        assert_eq!(free_mb(RAM_MB, 20 * 1024), 20 * 1024);
        assert_eq!(free_mb(RAM_MB, 0), 0, "a machine under real pressure");
        assert_eq!(
            free_mb(RAM_MB, RAM_MB + 4096),
            RAM_MB,
            "no reading may exceed the RAM that physically exists"
        );
    }

    /// A tenth of the machine, never over 16 GiB nor under 2, except that a
    /// machine under 8 GiB keeps a quarter of its RAM.
    #[test]
    fn the_ram_reserve_is_a_tenth_of_ram_within_bounds() {
        for (ram_mb, reserve_mb) in [
            (2 * 1024, 512),
            (4 * 1024, 1_024),
            // A 4 and an 8 GB machine as their kernels count them.
            (3_900, 975),
            (7_800, 1_950),
            (8 * 1024, 2_048),
            (15_900, 2_048),
            (16 * 1024, 2_048),
            (20 * 1024, 2_048),
            (32 * 1024, 3_276),
            (128 * 1024, 13_107),
            (160 * 1024, 16_384),
            (512 * 1024, 16_384),
        ] {
            assert_eq!(ram_reserve_mb(ram_mb), reserve_mb, "{ram_mb} MiB");
        }
        assert_eq!(ram_reserve_mb(0), 0);
    }

    /// Linux free RAM is `MemAvailable` less half of `SReclaimable`: slab the
    /// kernel counts as available but may not all free before it kills a
    /// process. The cgroup limit still bounds what is left.
    #[cfg(target_os = "linux")]
    #[test]
    fn linux_free_ram_leaves_out_half_the_reclaimable_slab() {
        let dir = tempfile::tempdir().expect("tempdir");
        let meminfo = |case: &str, body: &str| {
            let path = dir.path().join(case);
            std::fs::write(&path, body).expect("write meminfo");
            MemRoots {
                meminfo: path,
                cgroup: dir.path().join("no-cgroup"),
            }
        };
        let slab = meminfo(
            "slab",
            "MemTotal:       131737460 kB\nMemAvailable:   31339520 kB\n\
             Slab:            9000000 kB\nSReclaimable:    6144000 kB\n",
        );
        assert_eq!(ram_available_mb(&slab), Some(30_605 - 3_000));
        let sample = query_memory(DEVICE_KEY, 128_649, &slab).expect("a reading");
        assert_eq!(sample[0].free_mb, 27_605);

        let no_row = meminfo("no-row", "MemAvailable:   31339520 kB\n");
        assert_eq!(ram_available_mb(&no_row), Some(30_605));
        let all_slab = meminfo(
            "all-slab",
            "MemAvailable:    1024000 kB\nSReclaimable:    4096000 kB\n",
        );
        assert_eq!(ram_available_mb(&all_slab), Some(0));

        let limited = roots_with(
            dir.path(),
            "limited",
            &[
                ("memory.max", "17179869184\n"),
                ("memory.current", "6442450944\n"),
            ],
        );
        std::fs::write(
            &limited.meminfo,
            "MemTotal:       131737460 kB\nMemAvailable:   31339520 kB\n\
             SReclaimable:    6144000 kB\n",
        )
        .expect("write meminfo");
        assert_eq!(ram_available_mb(&limited), Some(10 * 1024));
    }

    /// Linux in strict overcommit mode can deny a private allocation long
    /// before the physical or cgroup limit is reached. Other modes and
    /// incomplete procfs readings retain the normal physical bound.
    #[cfg(target_os = "linux")]
    #[test]
    fn strict_overcommit_limits_available_ram_by_remaining_commit() {
        let dir = tempfile::tempdir().unwrap();
        let roots = roots_with(
            dir.path(),
            "strict",
            &[
                ("memory.max", "8589934592"),
                ("memory.current", "1073741824"),
            ],
        );
        let mode = roots
            .meminfo
            .with_file_name("sys")
            .join("vm/overcommit_memory");
        std::fs::create_dir_all(mode.parent().unwrap()).unwrap();
        let set_commit = |rows: &str| {
            std::fs::write(&roots.meminfo, format!("MemAvailable: 10485760 kB\n{rows}")).unwrap();
        };
        set_commit("CommitLimit: 12582912 kB\nCommitted_AS: 10485760 kB\n");
        assert_eq!(ram_available_mb(&roots), Some(7 * 1024));
        for value in ["0", "1", "unknown"] {
            std::fs::write(&mode, value).unwrap();
            assert_eq!(ram_available_mb(&roots), Some(7 * 1024));
        }
        std::fs::write(&mode, "2\n").unwrap();
        assert_eq!(ram_available_mb(&roots), Some(2 * 1024));
        set_commit("CommitLimit: 12582912 kB\nCommitted_AS: 14680064 kB\n");
        assert_eq!(ram_available_mb(&roots), Some(0));
        set_commit("CommitLimit: 12582912 kB\nCommitted_AS: 1024 kB\n");
        assert_eq!(ram_available_mb(&roots), Some(7 * 1024));
        set_commit("CommitLimit: 12582912 kB\n");
        assert_eq!(ram_available_mb(&roots), Some(7 * 1024));
    }

    /// Fixture roots for one cgroup layout: `files` is written under a
    /// temporary cgroup tree beside a 64 GiB `/proc/meminfo`.
    #[cfg(target_os = "linux")]
    fn roots_with(dir: &std::path::Path, case: &str, files: &[(&str, &str)]) -> MemRoots {
        let dir = &dir.join(case);
        std::fs::create_dir_all(dir).expect("mkdir");
        let meminfo = dir.join("meminfo");
        std::fs::write(
            &meminfo,
            format!(
                "MemTotal:       {} kB\nMemAvailable:   {} kB\n",
                RAM_MB * 1024,
                40 * 1024 * 1024
            ),
        )
        .expect("write meminfo");
        let cgroup = dir.join("cgroup");
        for (name, body) in files {
            let path = cgroup.join(name);
            std::fs::create_dir_all(path.parent().expect("a parent")).expect("mkdir");
            std::fs::write(&path, body).expect("write");
        }
        std::fs::create_dir_all(&cgroup).expect("mkdir");
        MemRoots { meminfo, cgroup }
    }

    /// `/proc/meminfo` is not namespaced, so a container would otherwise read
    /// the whole machine. The cgroup limit bounds both the device total and
    /// its free reading, on v2 and on v1, and an unlimited or absent cgroup
    /// leaves the host's own figures alone.
    #[cfg(target_os = "linux")]
    #[test]
    fn a_cgroup_limit_bounds_the_device() {
        let dir = tempfile::tempdir().expect("tempdir");
        let gib16 = 16 * 1024;

        // cgroup v2: a 16 GiB limit, 9 GiB of it spent, 3 of those in the page
        // cache the kernel reclaims before it kills anything.
        let v2 = roots_with(
            dir.path(),
            "v2",
            &[
                ("memory.max", "17179869184\n"),
                ("memory.current", "9663676416\n"),
                (
                    "memory.stat",
                    "anon 1234\nactive_file 2147483648\ninactive_file 1073741824\nslab 99\n",
                ),
            ],
        );
        assert_eq!(cgroup_bounds_mb(&v2), Some((gib16, 10 * 1024)));

        // cgroup v1: the same facts under the controller's own names.
        let v1 = roots_with(
            dir.path(),
            "v1",
            &[
                ("memory/memory.limit_in_bytes", "17179869184\n"),
                ("memory/memory.usage_in_bytes", "9663676416\n"),
                (
                    "memory/memory.stat",
                    "total_active_file 2147483648\ntotal_inactive_file 1073741824\n",
                ),
            ],
        );
        assert_eq!(cgroup_bounds_mb(&v1), Some((gib16, 10 * 1024)));

        // The reclaimable half is **both** file LRUs. A live container under
        // `--memory 16g` measured `inactive_file 0 / active_file 543 MB`:
        // subtracting only the inactive list would leave every one of those
        // pages priced as spent, on the one reading admission turns on.
        let active_only = roots_with(
            dir.path(),
            "active-only",
            &[
                ("memory.max", "17179869184\n"),
                ("memory.current", "9663676416\n"),
                ("memory.stat", "inactive_file 0\nactive_file 3221225472\n"),
            ],
        );
        assert_eq!(cgroup_bounds_mb(&active_only), Some((gib16, 10 * 1024)));

        // Unlimited (v2 writes `max`), and no cgroup files at all.
        let unlimited = roots_with(dir.path(), "unlimited", &[("memory.max", "max\n")]);
        assert_eq!(cgroup_bounds_mb(&unlimited), None);
        let absent = roots_with(dir.path(), "absent", &[]);
        assert_eq!(cgroup_bounds_mb(&absent), None);

        assert_eq!(ram_total_mb(&v2), Some(gib16), "the total is the limit");
        assert_eq!(
            ram_available_mb(&v2),
            Some(gib16 - 6 * 1024),
            "and free is what the limit leaves, not the host's 40 GiB"
        );
        assert_eq!(ram_total_mb(&v1), Some(gib16));
        assert_eq!(ram_available_mb(&v1), Some(gib16 - 6 * 1024));
        for roots in [&unlimited, &absent] {
            assert_eq!(ram_total_mb(roots), Some(RAM_MB));
            assert_eq!(ram_available_mb(roots), Some(40 * 1024));
        }
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn nested_cgroups_bound_capacity_and_room_independently() {
        let dir = tempfile::tempdir().unwrap();
        let roots = roots_with(
            dir.path(),
            "slice",
            &[
                ("parent/memory.max", "8589934592"),
                ("parent/memory.current", "7516192768"),
                ("parent/memory.stat", "active_file 1073741824"),
                ("parent/app/memory.max", "6442450944"),
                ("parent/app/memory.current", "1073741824"),
            ],
        );
        let membership = roots.meminfo.with_file_name("self").join("cgroup");
        std::fs::create_dir(membership.parent().unwrap()).unwrap();
        std::fs::write(&membership, "0::/parent/app\n").unwrap();
        assert_eq!(ram_total_mb(&roots), Some(6 * 1024));
        assert_eq!(ram_available_mb(&roots), Some(2 * 1024));
        std::fs::write(&membership, "0::/../cgroup/parent\n").unwrap();
        assert_eq!(ram_total_mb(&roots), Some(RAM_MB));
    }

    /// The Linux reader is the `/proc/meminfo` parser `rocm.rs` already owns,
    /// asked for the two rows this backend needs. Driven from a fixture so it
    /// is exercised on every platform, not only the one it runs on.
    #[test]
    fn the_two_meminfo_rows_are_read_in_mib() {
        use super::super::rocm::meminfo_mb;

        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("meminfo");
        std::fs::write(
            &path,
            "MemTotal:       65806848 kB\nMemFree:         1234567 kB\n\
             MemAvailable:   41943040 kB\nBuffers:           98765 kB\n",
        )
        .expect("write");
        assert_eq!(meminfo_mb(&path, "MemTotal"), Some(65_806_848 / 1024));
        assert_eq!(meminfo_mb(&path, "MemAvailable"), Some(40 * 1024));
        assert_eq!(meminfo_mb(&path, "MemUnknown"), None);
    }

    /// A machine whose RAM cannot be read is unknown, not a zero-sized GPU:
    /// a GPU with no memory would admit nothing while looking priced.
    #[test]
    fn an_unreadable_host_is_unknown() {
        let roots = MemRoots {
            meminfo: PathBuf::from("this/path/does/not/exist"),
            ..MemRoots::default()
        };
        // Only Linux consults the path; every other platform answers from a
        // syscall that does not care about it, so this is asserted where it
        // is the actual reader.
        #[cfg(target_os = "linux")]
        assert_eq!(probe(&roots), None);
        #[cfg(target_os = "linux")]
        assert_eq!(query_memory(DEVICE_KEY, RAM_MB, &roots), None);
        #[cfg(not(target_os = "linux"))]
        let _ = roots;
    }

    /// On the platforms with a reader, the real host answers a plausible
    /// figure — the one thing a fixture cannot check.
    #[cfg(any(target_os = "windows", target_os = "macos"))]
    #[test]
    fn this_host_reports_its_own_memory() {
        let roots = MemRoots::default();
        let total = probe(&roots).expect("this platform has a RAM reader");
        assert!(total >= 512, "a machine with under 512 MiB of RAM: {total}");
        let sample = query_memory(DEVICE_KEY, total, &roots).expect("a live free reading");
        assert_eq!(sample.len(), 1);
        assert_eq!(sample[0].uuid, DEVICE_KEY);
        assert_eq!(sample[0].total_mb, total);
        assert!(sample[0].free_mb <= total);
    }
}
