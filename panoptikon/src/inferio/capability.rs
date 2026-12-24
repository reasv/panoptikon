//! Host GPU compute-capability probe and per-model availability overlay.
//!
//! `nvidia-smi --query-gpu=compute_cap` (available since driver R470) is
//! the source: no torch import (~100 ms vs seconds), independent of venv
//! state, and any failure degrades to "unknown", which never filters
//! anything. ROCm/MPS/CPU hosts are not queried and are unknown by
//! design — the only capability floors shipped today are
//! CUDA-specific (bf16 + FlashAttention 2 want sm_80+), and the Python
//! impls carry their own load-time backstop guard. A model that loads on
//! some backends only lists them in its `accelerators` metadata.
//! The query itself runs in `gpu.rs`, together with the GPU identity probe.

use std::io::Read;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::{Mutex, PoisonError};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use serde_json::Value as JsonValue;

/// Compute capabilities of the visible NVIDIA GPUs; `None` = unknown host.
#[derive(Debug, Clone)]
pub struct HostComputeCaps(Option<Vec<(u32, u32)>>);

impl HostComputeCaps {
    /// Unknown capabilities, which never filter anything.
    pub fn unknown() -> Self {
        Self(None)
    }

    /// Build from probed capabilities; empty means unknown.
    pub fn from_caps(caps: Vec<(u32, u32)>) -> Self {
        if caps.is_empty() {
            Self(None)
        } else {
            tracing::info!(compute_caps = %join_caps(&caps), "detected GPU compute capabilities");
            Self(Some(caps))
        }
    }

    /// Whether ANY visible device meets `floor` (e.g. `8.0`); `None` when
    /// the host is unknown. Tenths-integer compare, no float equality.
    pub fn meets_floor(&self, floor: f64) -> Option<bool> {
        let caps = self.0.as_ref()?;
        let floor_tenths = (floor * 10.0).round() as i64;
        Some(
            caps.iter()
                .any(|(major, minor)| i64::from(major * 10 + minor) >= floor_tenths),
        )
    }

    fn describe(&self) -> String {
        match &self.0 {
            Some(caps) => join_caps(caps),
            None => "unknown".to_string(),
        }
    }
}

fn supports(allowed: &[JsonValue], backend: &str) -> bool {
    allowed.iter().any(|name| name.as_str() == Some(backend))
}

/// A model can opt into CPU fallback on a backend its engine cannot use.
/// An id overrides its group. An absent list keeps the default placement.
pub(super) fn prefers_cpu(
    registry: &super::registry::Registry,
    inference_id: &str,
    backend: &str,
) -> bool {
    let Some((group, id)) = inference_id.split_once('/') else {
        return false;
    };
    let Some(group) = registry.groups.get(group) else {
        return false;
    };
    group
        .inference_ids
        .get(id)
        .and_then(|entry| {
            entry
                .metadata
                .get("accelerators")
                .or_else(|| group.group_metadata.get("accelerators"))
        })
        .and_then(JsonValue::as_array)
        .is_some_and(|allowed| !supports(allowed, backend) && supports(allowed, "cpu"))
}

/// Mark a model unavailable if neither this host's backend nor CPU is
/// listed in its `accelerators` (id first, then group), or if it provably
/// misses the id's numeric `min_compute_capability` on the default backend.
pub fn overlay_metadata(root: &mut JsonValue, caps: &HostComputeCaps, backend: &str) {
    let Some(groups) = root.as_object_mut() else {
        return;
    };
    for group in groups.values_mut() {
        let group_accelerators = group.pointer("/group_metadata/accelerators").cloned();
        let Some(ids) = group
            .get_mut("inference_ids")
            .and_then(JsonValue::as_object_mut)
        else {
            continue;
        };
        for meta in ids.values_mut() {
            let Some(obj) = meta.as_object_mut() else {
                continue;
            };
            if let Some(accelerators) = obj
                .get("accelerators")
                .or(group_accelerators.as_ref())
                .and_then(JsonValue::as_array)
                && !supports(accelerators, backend)
            {
                if supports(accelerators, "cpu") {
                    continue;
                }
                let names: Vec<&str> = accelerators.iter().filter_map(JsonValue::as_str).collect();
                let reason = format!(
                    "Runs only on {} (this host runs models on {backend})",
                    names.join(", ")
                );
                mark_unavailable(obj, reason);
                continue;
            }
            let Some(floor) = obj
                .get("min_compute_capability")
                .and_then(JsonValue::as_f64)
            else {
                continue;
            };
            if caps.meets_floor(floor) == Some(false) {
                let tenths = (floor * 10.0).round() as i64;
                let reason = format!(
                    "Requires an NVIDIA GPU with compute capability >= {}.{} (detected: {})",
                    tenths / 10,
                    tenths % 10,
                    caps.describe(),
                );
                mark_unavailable(obj, reason);
            }
        }
    }
}

fn mark_unavailable(obj: &mut serde_json::Map<String, JsonValue>, reason: String) {
    obj.insert("unavailable".to_string(), JsonValue::Bool(true));
    obj.insert("unavailable_reason".to_string(), JsonValue::String(reason));
}

/// One `major.minor` capability field as nvidia-smi prints it, else `None`.
pub(super) fn parse_compute_cap(field: &str) -> Option<(u32, u32)> {
    let (major, minor) = field.trim().split_once('.')?;
    Some((
        major.trim().parse::<u32>().ok()?,
        minor.trim().parse::<u32>().ok()?,
    ))
}

fn join_caps(caps: &[(u32, u32)]) -> String {
    caps.iter()
        .map(|(major, minor)| format!("{major}.{minor}"))
        .collect::<Vec<_>>()
        .join(", ")
}

/// Same locations the setup accelerator probes use: PATH, plus the
/// Windows driver install location that never touches PATH.
pub(super) fn find_nvidia_smi() -> Option<PathBuf> {
    let path = std::env::var_os("PATH");
    if let Some(path) = path {
        for dir in std::env::split_paths(&path) {
            if dir.as_os_str().is_empty() {
                continue;
            }
            let name = if cfg!(windows) {
                "nvidia-smi.exe"
            } else {
                "nvidia-smi"
            };
            let candidate = dir.join(name);
            if candidate.is_file() {
                return Some(candidate);
            }
        }
    }
    if cfg!(windows)
        && let Some(root) = std::env::var_os("SystemRoot")
    {
        let candidate = Path::new(&root).join("System32/nvidia-smi.exe");
        if candidate.is_file() {
            return Some(candidate);
        }
    }
    None
}

/// Poll interval while waiting for the probe child.
const PROBE_POLL_INTERVAL: Duration = Duration::from_millis(5);

/// How long a probe that timed out is not repeated: callers wait for it.
const PROBE_RETRY_AFTER: Duration = Duration::from_secs(180);

/// A timed-out probe child and the threads draining its pipes.
struct TimedOut {
    retry_at: Instant,
    child: Child,
    drains: [JoinHandle<Vec<u8>>; 2],
}

impl TimedOut {
    /// Whether the child (reaped here) or a holder of its pipes still lives.
    fn lingers(&mut self) -> bool {
        matches!(self.child.try_wait(), Ok(None)) || !self.drains.iter().all(|d| d.is_finished())
    }
}

/// Runs a command with a time limit. After a time-out it answers `None` at once
/// for [`PROBE_RETRY_AFTER`], and until the old run is gone, so none pile up.
pub(super) struct TimedProbe(Mutex<Vec<TimedOut>>);

/// The one for `nvidia-smi`.
pub(super) static NVIDIA_SMI: TimedProbe = TimedProbe::new();

impl TimedProbe {
    const fn new() -> Self {
        Self(Mutex::new(Vec::new()))
    }

    /// Run to completion, or kill the child's whole process group after
    /// `timeout` and return, even if something survives and holds the pipes.
    pub(super) fn output(
        &self,
        mut cmd: Command,
        timeout: Duration,
    ) -> Option<std::process::Output> {
        let timed_out = || self.0.lock().unwrap_or_else(PoisonError::into_inner);
        {
            let mut old = timed_out();
            old.retain_mut(|run| run.lingers() || Instant::now() < run.retry_at);
            if !old.is_empty() {
                return None;
            }
        }
        cmd.stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        // Own process group (console-signal group on Windows), for the kill below.
        crate::process_tree::detach_from_console(&mut cmd);
        let mut child = cmd.spawn().ok()?;
        let drains = [drain(child.stdout.take()), drain(child.stderr.take())];
        let deadline = Instant::now() + timeout;
        while Instant::now() < deadline {
            // Reaped only once its pipes are closed: the kill below may
            // signal the group of an unreaped child only.
            if drains.iter().all(|drain| drain.is_finished()) {
                match child.try_wait() {
                    Ok(Some(status)) => {
                        let [stdout, stderr] = drains.map(drained);
                        return Some(std::process::Output {
                            status,
                            stdout,
                            stderr,
                        });
                    }
                    Ok(None) => {}
                    // Unwaitable is as good as gone.
                    Err(_) => break,
                }
            }
            std::thread::sleep(PROBE_POLL_INTERVAL);
        }
        // Group, then the child.
        crate::process_tree::kill_process_group_pid(Some(child.id()));
        let _ = child.kill();
        tracing::warn!(
            command = ?cmd.get_program(),
            timeout_secs = timeout.as_secs(),
            retry_after_secs = PROBE_RETRY_AFTER.as_secs(),
            "the probe command did not answer in time; it is not run again for now"
        );
        timed_out().push(TimedOut {
            retry_at: Instant::now() + PROBE_RETRY_AFTER,
            child,
            drains,
        });
        None
    }
}

/// Read one of the child's pipes to EOF on its own thread, so a full pipe
/// cannot block the child. A missing pipe or a failed read yields empty output.
fn drain<R: Read + Send + 'static>(pipe: Option<R>) -> JoinHandle<Vec<u8>> {
    std::thread::spawn(move || {
        let mut buf = Vec::new();
        if let Some(mut pipe) = pipe {
            let _ = pipe.read_to_end(&mut buf);
        }
        buf
    })
}

/// What a finished [`drain`] read; empty if the thread panicked.
fn drained(pipe: JoinHandle<Vec<u8>>) -> Vec<u8> {
    pipe.join().unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    /// A child that answers in time yields what a plain `output()` would:
    /// status, stdout and stderr.
    #[cfg(unix)]
    #[test]
    fn a_probe_that_answers_returns_its_output() {
        let mut cmd = Command::new("sh");
        cmd.arg("-c").arg("printf out; printf err >&2");
        let output = TimedProbe::new()
            .output(cmd, Duration::from_secs(5))
            .expect("the probe answered");
        assert!(output.status.success());
        assert_eq!(output.stdout, b"out");
        assert_eq!(output.stderr, b"err");
    }

    /// A drain thread that panicked costs only the stream it was reading:
    /// the child answered, so the probe stands with that stream empty.
    #[test]
    fn a_panicking_drain_thread_costs_only_its_own_stream() {
        const PANIC: &str = "the drain thread died";
        struct PanicsOnRead;
        impl Read for PanicsOnRead {
            fn read(&mut self, _buf: &mut [u8]) -> std::io::Result<usize> {
                std::panic::panic_any(PANIC);
            }
        }
        // The panic is the point; keep it off the test log.
        let read = crate::test_utils::quiet_panics(PANIC, || drained(drain(Some(PanicsOnRead))));
        assert!(read.is_empty(), "the stream is empty, and the probe stands");
    }

    /// Giving up on a probe must end the probe: an abandoned child keeps
    /// running, so a binary slower than the caller's retry backoff would pile
    /// up processes. The child here would create a marker one second in; the
    /// timeout is 200 ms, and the marker must never appear.
    #[cfg(unix)]
    #[test]
    fn a_timed_out_probe_child_is_killed_rather_than_abandoned() {
        let marker = std::env::temp_dir().join(format!("panoptikon-f13-{}", std::process::id()));
        let _ = std::fs::remove_file(&marker);
        let mut cmd = Command::new("sh");
        cmd.arg("-c")
            .arg(format!("sleep 1; : > '{}'", marker.display()));

        let started = Instant::now();
        assert!(
            TimedProbe::new()
                .output(cmd, Duration::from_millis(200))
                .is_none(),
            "the probe did not answer within its timeout"
        );
        assert!(
            started.elapsed() < Duration::from_millis(900),
            "and it gave up at the timeout rather than at the child's pace: {:?}",
            started.elapsed()
        );

        // Well past the point the child would have written it.
        std::thread::sleep(Duration::from_millis(1_500));
        assert!(
            !marker.exists(),
            "the timed-out child kept running: {}",
            marker.display()
        );
        let _ = std::fs::remove_file(&marker);
    }

    /// `setsid` escapes the kill and holds the pipes, as a process stuck in
    /// the driver does. It costs one time limit, not one per call, and no
    /// second process joins it.
    #[cfg(target_os = "linux")]
    #[test]
    fn a_stuck_probe_is_neither_waited_for_nor_repeated() {
        let probe = TimedProbe::new();
        let run = |script: &str| {
            let mut cmd = Command::new("sh");
            cmd.arg("-c").arg(script);
            probe.output(cmd, Duration::from_millis(200))
        };
        let started = Instant::now();
        assert!(run("setsid sleep 3").is_none());
        assert!(run("echo out").is_none(), "the retry time is not over");
        let retry_now = || probe.0.lock().unwrap()[0].retry_at = Instant::now();
        retry_now();
        assert!(run("echo out").is_none(), "the stuck process still lives");
        assert!(started.elapsed() < Duration::from_secs(2), "nobody waited");
        std::thread::sleep(Duration::from_secs(4).saturating_sub(started.elapsed()));
        assert_eq!(run("echo out").expect("it runs again").stdout, b"out\n");
    }

    #[test]
    fn parses_a_capability_field() {
        assert_eq!(parse_compute_cap("8.6"), Some((8, 6)));
        assert_eq!(parse_compute_cap(" 12.0 "), Some((12, 0)));
    }

    #[test]
    fn garbage_or_na_field_is_unknown() {
        assert_eq!(parse_compute_cap(""), None);
        assert_eq!(parse_compute_cap("N/A"), None);
        assert_eq!(parse_compute_cap("8"), None);
        assert_eq!(
            parse_compute_cap("Failed to initialize NVML: Driver error"),
            None
        );
    }

    #[test]
    fn meets_floor_boundaries() {
        let caps = HostComputeCaps::from_caps(vec![(7, 5)]);
        assert_eq!(caps.meets_floor(7.5), Some(true));
        assert_eq!(caps.meets_floor(8.0), Some(false));
        // ANY device qualifying is enough.
        let mixed = HostComputeCaps::from_caps(vec![(6, 1), (8, 6)]);
        assert_eq!(mixed.meets_floor(8.0), Some(true));
        assert_eq!(HostComputeCaps::unknown().meets_floor(8.0), None);
        // 10.x majors compare above 9.x, not lexicographically.
        let blackwell = HostComputeCaps::from_caps(vec![(12, 0)]);
        assert_eq!(blackwell.meets_floor(8.0), Some(true));
    }

    #[test]
    fn overlay_marks_only_failing_ids() {
        let mut body = json!({
            "doctr": {
                "group_metadata": {"name": "OCR"},
                "inference_ids": {
                    "dots_ocr": {
                        "description": "gated",
                        "min_compute_capability": 8.0
                    },
                    "doctr|db_resnet50": {"description": "open"}
                }
            }
        });
        let caps = HostComputeCaps::from_caps(vec![(6, 1)]);
        overlay_metadata(&mut body, &caps, "cuda");
        let gated = &body["doctr"]["inference_ids"]["dots_ocr"];
        assert_eq!(gated["unavailable"], json!(true));
        let reason = gated["unavailable_reason"].as_str().unwrap();
        assert!(reason.contains(">= 8.0"), "reason: {reason}");
        assert!(reason.contains("6.1"), "reason: {reason}");
        let open = &body["doctr"]["inference_ids"]["doctr|db_resnet50"];
        assert!(open.get("unavailable").is_none());
    }

    #[test]
    fn overlay_untouched_when_satisfied_or_unknown() {
        let template = json!({
            "doctr": {
                "group_metadata": {},
                "inference_ids": {
                    "dots_ocr": {"min_compute_capability": 8.0}
                }
            }
        });
        let mut satisfied = template.clone();
        overlay_metadata(
            &mut satisfied,
            &HostComputeCaps::from_caps(vec![(8, 9)]),
            "cuda",
        );
        assert_eq!(satisfied, template);

        let mut unknown = template.clone();
        overlay_metadata(&mut unknown, &HostComputeCaps::unknown(), "cuda");
        assert_eq!(unknown, template);
    }

    /// A model that lists the backends it loads on is unavailable on any
    /// other, whatever the capability probe knows.
    #[test]
    fn overlay_marks_ids_whose_accelerators_leave_out_the_host_backend() {
        let template = json!({
            "doctr": {
                "group_metadata": {},
                "inference_ids": {
                    "dots_ocr": {"accelerators": ["cuda"], "min_compute_capability": 8.0},
                    "doctr|db_resnet50": {"description": "open"}
                }
            }
        });
        for backend in ["rocm", "mps", "cpu"] {
            let mut body = template.clone();
            overlay_metadata(&mut body, &HostComputeCaps::unknown(), backend);
            let ids = &body["doctr"]["inference_ids"];
            assert_eq!(ids["dots_ocr"]["unavailable"], json!(true), "{backend}");
            assert!(ids["doctr|db_resnet50"].get("unavailable").is_none());
        }
        let mut cuda = template.clone();
        overlay_metadata(&mut cuda, &HostComputeCaps::unknown(), "cuda");
        assert_eq!(cuda, template);
        overlay_metadata(&mut cuda, &HostComputeCaps::from_caps(vec![(7, 5)]), "cuda");
        assert_eq!(
            cuda["doctr"]["inference_ids"]["dots_ocr"]["unavailable"],
            json!(true)
        );
    }

    #[test]
    fn overlay_ignores_non_numeric_floor() {
        let template = json!({
            "g": {
                "group_metadata": {},
                "inference_ids": {
                    "id": {"min_compute_capability": "high"}
                }
            }
        });
        let mut body = template.clone();
        overlay_metadata(&mut body, &HostComputeCaps::from_caps(vec![(6, 1)]), "cuda");
        assert_eq!(body, template);
    }

    #[test]
    fn shipped_whisper_uses_cpu_off_cuda_and_respects_model_overrides() {
        use crate::inferio::registry::{Registry, RegistryConfig};

        let shipped = Path::new(env!("CARGO_MANIFEST_DIR")).join("../python/inferio/config");
        let custom = tempfile::tempdir().unwrap();
        std::fs::write(
            custom.path().join("override.toml"),
            r#"
allow_override = true
[group.whisper.inference_ids.tiny]
config.impl_class = "custom_speech"
metadata.accelerators = ["rocm"]
"#,
        )
        .unwrap();
        let registry = Registry::load(&RegistryConfig {
            config_dirs: vec![shipped, custom.path().to_owned()],
        })
        .unwrap();
        assert_eq!(
            registry.spawn_spec("whisper/tiny").unwrap().impl_class,
            "custom_speech"
        );
        for backend in ["cuda", "rocm", "mps", "cpu"] {
            let mut body = registry.metadata_json();
            overlay_metadata(&mut body, &HostComputeCaps::unknown(), backend);
            let ids = &body["whisper"]["inference_ids"];
            assert!(ids["large-v3"].get("unavailable").is_none());
            assert_eq!(
                prefers_cpu(&registry, "whisper/large-v3", backend),
                matches!(backend, "rocm" | "mps")
            );
            assert!(!prefers_cpu(&registry, "whisper/tiny", backend));
            assert_eq!(ids["tiny"].get("unavailable").is_some(), backend != "rocm");
            assert!(!prefers_cpu(&registry, "doctr/dots_ocr", backend));
            assert_eq!(
                body["doctr"]["inference_ids"]["dots_ocr"]
                    .get("unavailable")
                    .is_some(),
                matches!(backend, "mps" | "cpu")
            );
        }
    }
}
