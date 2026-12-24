//! Whether the web UI shows the NVIDIA sysmem fallback notice: on Windows,
//! when local inference reports an NVIDIA GPU, until the user dismisses it.
//! The notice text lives in `ui/components/DesktopUpdateRibbon.tsx`.

use crate::supervisor::Supervisor;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::ffi::OsStr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use tauri::{AppHandle, Manager as _};

#[derive(Debug, Default, Serialize)]
pub struct SysmemFallbackNotice {
    pub visible: bool,
    /// The interpreter the inference workers run as, for an NVIDIA program
    /// setting; `None` when it cannot be read.
    pub worker_python: Option<String>,
    /// `[inference_local].python` names the interpreter, so the managed
    /// `runtime\venv` does not run the workers.
    pub python_configured: bool,
}

#[derive(Debug, Deserialize)]
struct Health {
    #[serde(default)]
    gpus: Vec<HealthGpu>,
    #[serde(default)]
    vram: Vec<HealthBudget>,
}

#[derive(Debug, Deserialize)]
struct HealthGpu {
    /// Reported only for NVIDIA GPUs.
    compute_cap: Option<String>,
}

#[derive(Debug, Deserialize)]
struct HealthBudget {
    /// `"cuda"` for every GPU nvidia-smi listed.
    #[serde(default)]
    device_kind: Option<String>,
}

impl Health {
    /// A compute capability, or a ledger row of kind `cuda`. The ledger has
    /// a row for every nvidia-smi GPU from startup, including one whose
    /// capability nvidia-smi did not report, and one for a GPU hidden by an
    /// unmappable `CUDA_VISIBLE_DEVICES` from its first load.
    fn has_nvidia_gpu(&self) -> bool {
        self.gpus.iter().any(|gpu| gpu.compute_cap.is_some())
            || self
                .vram
                .iter()
                .any(|row| row.device_kind.as_deref() == Some("cuda"))
    }
}

pub async fn status(app: &AppHandle) -> SysmemFallbackNotice {
    let supervisor = app.state::<Arc<Supervisor>>();
    let dismissed = supervisor
        .settings
        .lock()
        .await
        .typed
        .notices
        .sysmem_fallback_dismissed;
    let server_root = &supervisor.paths.server_root;
    let config_path = supervisor.server_config_path();
    // With remote inference, `/api/inference/health` describes the remote host.
    let health = if cfg!(windows)
        && !dismissed
        && crate::server_config::local_inference_enabled(server_root, &config_path).unwrap_or(false)
    {
        fetch_health(supervisor.snapshot().await.port).await
    } else {
        None
    };
    if !shows(dismissed, health.as_ref()) {
        return SysmemFallbackNotice::default();
    }
    let dotenv = dotenv_values(&server_root.join(".env"));
    let setting = python_setting(server_root, &config_path, &|name: &str| {
        std::env::var(name)
            .ok()
            .or_else(|| dotenv.get(name).cloned())
    });
    SysmemFallbackNotice {
        visible: true,
        python_configured: !matches!(setting, PythonSetting::Managed),
        worker_python: notice_python(server_root, &setting).map(|path| path.display().to_string()),
    }
}

pub async fn dismiss(app: &AppHandle) -> anyhow::Result<()> {
    let supervisor = app.state::<Arc<Supervisor>>();
    let mut document = supervisor.settings.lock().await;
    let previous = document.clone();
    document.typed.notices.sysmem_fallback_dismissed = true;
    if let Err(error) = document.save() {
        *document = previous;
        return Err(error);
    }
    Ok(())
}

async fn fetch_health(port: u16) -> Option<Health> {
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(1))
        .build()
        .ok()?;
    let response = client
        .get(crate::local_browser_url(port, "/api/inference/health"))
        .send()
        .await
        .ok()?;
    response.error_for_status().ok()?.json().await.ok()
}

/// Shown until dismissed once the Server reports an NVIDIA GPU. The driver
/// setting cannot be read, so it is never inferred.
fn shows(dismissed: bool, health: Option<&Health>) -> bool {
    !dismissed && health.is_some_and(Health::has_nvidia_gpu)
}

/// `[inference_local].python` as the Server reads it at startup.
#[derive(Debug, PartialEq, Eq)]
enum PythonSetting {
    /// Absent: the managed venv.
    Managed,
    /// The configured path, templates substituted, not yet resolved.
    Configured(PathBuf),
    /// Set, but to a value this cannot evaluate exactly as the Server does.
    Unknown,
}

/// The Server substitutes `${VAR}` templates from its environment at
/// startup: the one Desktop passes on, then the root `.env` for names it
/// lacks. Only a whole-value template is evaluated.
fn python_setting(
    server_root: &Path,
    config_path: &Path,
    environment: &dyn Fn(&str) -> Option<String>,
) -> PythonSetting {
    let Some(config) = std::fs::read_to_string(config_path)
        .ok()
        .and_then(|source| toml::from_str::<toml::Value>(&source).ok())
    else {
        return PythonSetting::Unknown;
    };
    let Some(raw) = config
        .get("inference_local")
        .and_then(|local| local.get("python"))
    else {
        return PythonSetting::Managed;
    };
    let Some(text) = raw.as_str() else {
        return PythonSetting::Unknown;
    };
    let value = if !text.contains('$') {
        text.to_owned()
    } else {
        let Some(binding) = panoptikon_config::whole_value_env_binding(text)
            .filter(|binding| !binding.fallback.is_some_and(|text| text.contains('}')))
        else {
            return PythonSetting::Unknown;
        };
        match environment(binding.variable) {
            Some(value) if !(binding.fallback_on_empty && value.is_empty()) => value,
            _ => match binding.fallback {
                Some(fallback) => fallback.to_owned(),
                // An unset `${VAR}` stops the Server from starting.
                None => return PythonSetting::Unknown,
            },
        }
    };
    if value.is_empty() {
        return PythonSetting::Unknown;
    }
    // The Server resolves relative paths against its root.
    PythonSetting::Configured(server_root.join(value))
}

/// The interpreter to name in the notice for `setting`.
fn notice_python(server_root: &Path, setting: &PythonSetting) -> Option<PathBuf> {
    match setting {
        // The managed venv's `Scripts\python.exe` is always a launcher.
        PythonSetting::Managed => {
            venv_home_interpreter(&managed_venv(server_root), OsStr::new("python.exe"))
        }
        PythonSetting::Configured(python) => configured_interpreter(python),
        PythonSetting::Unknown => None,
    }
}

/// The managed venv, as `resources::managed_venv_dir` picks it: `runtime/venv`
/// unless the root holds a dev tree (`python/inferio_worker`), whose venv is
/// `python/.venv`, falling back to a legacy root `.venv`.
fn managed_venv(server_root: &Path) -> PathBuf {
    if !server_root.join("python/inferio_worker").is_dir() {
        return server_root.join("runtime/venv");
    }
    let managed = server_root.join("python/.venv");
    let legacy = server_root.join(".venv");
    let exists = |venv: &Path| venv.join("Scripts").join("python.exe").is_file();
    if !exists(&managed) && exists(&legacy) {
        legacy
    } else {
        managed
    }
}

/// The process that uses the GPU when `python` is started. A venv
/// interpreter (a `pyvenv.cfg` beside it or one level up, the two places
/// Python looks) only launches the same-named executable in the `home`
/// folder as a child process; any other interpreter runs itself.
fn configured_interpreter(python: &Path) -> Option<PathBuf> {
    let parent = python.parent()?;
    let name = python.file_name()?;
    for dir in [Some(parent), parent.parent()].into_iter().flatten() {
        if dir.join("pyvenv.cfg").is_file() {
            return venv_home_interpreter(dir, name);
        }
    }
    real_path(python)
}

/// `name` in the `home` folder of the venv whose `pyvenv.cfg` is in `dir`;
/// `None` without one, never the venv's own launcher.
fn venv_home_interpreter(dir: &Path, name: &OsStr) -> Option<PathBuf> {
    let config = std::fs::read_to_string(dir.join("pyvenv.cfg")).ok()?;
    let home = config.lines().find_map(|line| {
        let (key, value) = line.split_once('=')?;
        (key.trim() == "home").then(|| value.trim())
    })?;
    real_path(&Path::new(home).join(name))
}

/// An existing file's real path. Resolves a version link (e.g.
/// `cpython-3.12-…`) to the real directory, without the `\\?\` prefix.
fn real_path(path: &Path) -> Option<PathBuf> {
    let path = std::fs::canonicalize(path)
        .ok()
        .filter(|path| path.is_file())?;
    let text = path.to_str()?;
    Some(PathBuf::from(text.strip_prefix(r"\\?\").unwrap_or(text)))
}

fn dotenv_values(path: &Path) -> BTreeMap<String, String> {
    std::fs::read_to_string(path)
        .map(|source| {
            panoptikon_config::parse_dotenv(&source)
                .values
                .into_iter()
                .collect()
        })
        .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn health(caps: &[Option<&str>], kinds: &[&str]) -> Health {
        Health {
            gpus: caps
                .iter()
                .map(|cap| HealthGpu {
                    compute_cap: cap.map(str::to_owned),
                })
                .collect(),
            vram: kinds
                .iter()
                .map(|kind| HealthBudget {
                    device_kind: Some((*kind).to_owned()),
                })
                .collect(),
        }
    }

    #[test]
    fn shows_for_an_nvidia_gpu_until_dismissed() {
        let nvidia = health(&[None, Some("12.0")], &["cuda", "cpu"]);
        assert!(shows(false, Some(&nvidia)));
        assert!(!shows(true, Some(&nvidia)));
    }

    /// nvidia-smi without a compute capability (an old driver's `[N/A]`), or
    /// a masked GPU adopted at its first load: only the ledger row says CUDA.
    #[test]
    fn shows_for_an_nvidia_gpu_without_a_compute_capability() {
        assert!(shows(false, Some(&health(&[None, None], &["cuda", "cpu"]))));
        assert!(!shows(true, Some(&health(&[None], &["cuda"]))));
    }

    /// CPU, ROCm and MPS devices report no compute capability.
    #[test]
    fn hidden_without_an_nvidia_gpu_or_an_answer() {
        assert!(!shows(false, Some(&health(&[None], &["cpu"]))));
        assert!(!shows(
            false,
            Some(&health(&[None, None], &["rocm", "cpu"]))
        ));
        assert!(!shows(false, Some(&health(&[None], &["mps"]))));
        assert!(!shows(false, Some(&health(&[], &[]))));
        assert!(!shows(false, None));
    }

    #[test]
    fn dismissal_survives_a_restart() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("desktop.toml");
        let mut document = crate::settings::SettingsDocument::defaults(path.clone()).unwrap();
        assert!(!document.typed.notices.sysmem_fallback_dismissed);
        document.typed.notices.sysmem_fallback_dismissed = true;
        document.save().unwrap();
        let restored = crate::settings::SettingsDocument::load_path(&path).unwrap();
        assert!(restored.typed.notices.sysmem_fallback_dismissed);
    }

    #[test]
    fn health_report_parses_only_the_gpu_fields() {
        let report: Health = serde_json::from_str(
            r#"{"status":"ok","gpus":[{"uuid":"CPU-0","compute_cap":null},
                {"uuid":"GPU-1","name":"NVIDIA GeForce RTX 5090","compute_cap":"12.0"}]}"#,
        )
        .unwrap();
        assert!(shows(false, Some(&report)));
    }

    /// The `HealthReport` shape of a host whose nvidia-smi reported no
    /// capability: `gpus[].compute_cap` is null, `vram[].device_kind` says CUDA.
    #[test]
    fn health_report_without_a_compute_capability() {
        let report = |kind: &str| -> Health {
            serde_json::from_str(&format!(
                r#"{{"status":"ok","gpus":[
                    {{"index":0,"uuid":"GPU-1","name":"NVIDIA GeForce GTX 1080","total_mb":8192,"compute_cap":null}},
                    {{"index":0,"uuid":"CPU","name":"CPU","total_mb":65536,"compute_cap":null}}],
                  "vram":[
                    {{"gpu_uuid":"CPU","gpu_name":"CPU","device_kind":"cpu","reserve_rule":"ram_floor"}},
                    {{"gpu_uuid":"GPU-1","gpu_name":"NVIDIA GeForce GTX 1080","device_kind":"{kind}","reserve_rule":"flat_default"}}]}}"#
            ))
            .unwrap()
        };
        assert!(shows(false, Some(&report("cuda"))));
        assert!(!shows(false, Some(&report("rocm"))));
    }

    fn write(path: &Path, text: &str) {
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, text).unwrap();
    }

    fn real(path: &Path) -> PathBuf {
        real_path(path).unwrap()
    }

    /// A base interpreter `home/python.exe` and a venv at `venv` on it.
    fn venv(venv: &Path, home: &Path) {
        write(&home.join("python.exe"), "");
        write(&venv.join("Scripts").join("python.exe"), "");
        write(
            &venv.join("pyvenv.cfg"),
            &format!("home = {}\nversion_info = 3.12.9\n", home.display()),
        );
    }

    fn no_environment(_: &str) -> Option<String> {
        None
    }

    /// The Server root with a config holding `inference_local`.
    fn root(local: &str) -> (tempfile::TempDir, PathBuf) {
        let temp = tempfile::tempdir().unwrap();
        let config = temp.path().join("config/server/desktop.toml");
        write(
            &config,
            &format!("[inference_local]\nenabled = true\n{local}"),
        );
        (temp, config)
    }

    fn named(
        root: &Path,
        config: &Path,
        environment: &dyn Fn(&str) -> Option<String>,
    ) -> Option<PathBuf> {
        notice_python(root, &python_setting(root, config, environment))
    }

    #[test]
    fn worker_python_is_the_managed_venv_home_interpreter() {
        let (temp, config) = root("");
        let home = temp.path().join("runtime/python/cpython-3.12.9");
        venv(&temp.path().join("runtime/venv"), &home);
        assert_eq!(
            python_setting(temp.path(), &config, &no_environment),
            PythonSetting::Managed
        );
        assert_eq!(
            named(temp.path(), &config, &no_environment),
            Some(real(&home.join("python.exe")))
        );
        std::fs::remove_file(temp.path().join("runtime/venv/pyvenv.cfg")).unwrap();
        // The venv's python.exe is a launcher, never the answer.
        assert_eq!(named(temp.path(), &config, &no_environment), None);
    }

    /// KL-kl1-F6: the configured interpreter, not the managed venv.
    #[test]
    fn worker_python_follows_a_configured_base_interpreter() {
        let custom = tempfile::tempdir().unwrap();
        let python = custom.path().join("conda/envs/pan/python.exe");
        write(&python, "");
        let (temp, config) = root(&format!("python = '{}'\n", python.display()));
        venv(
            &temp.path().join("runtime/venv"),
            &temp.path().join("runtime/python/cpython-3.12.9"),
        );
        assert_eq!(
            named(temp.path(), &config, &no_environment),
            Some(real(&python))
        );
    }

    #[test]
    fn worker_python_follows_a_configured_venv_to_its_home() {
        let custom = tempfile::tempdir().unwrap();
        let home = custom.path().join("Python312");
        venv(&custom.path().join("myvenv"), &home);
        let python = custom.path().join("myvenv/Scripts/python.exe");
        let (temp, config) = root(&format!("python = '{}'\n", python.display()));
        assert_eq!(
            named(temp.path(), &config, &no_environment),
            Some(real(&home.join("python.exe")))
        );
        // A launcher starts the executable of its own name in `home`.
        write(&home.join("pythonw.exe"), "");
        let pythonw = custom.path().join("myvenv/Scripts/pythonw.exe");
        let (temp, config) = root(&format!("python = '{}'\n", pythonw.display()));
        assert_eq!(
            named(temp.path(), &config, &no_environment),
            Some(real(&home.join("pythonw.exe")))
        );
    }

    #[test]
    fn a_relative_configured_python_resolves_against_the_server_root() {
        let (temp, config) = root("python = 'tools/py/python.exe'\n");
        write(&temp.path().join("tools/py/python.exe"), "");
        assert_eq!(
            named(temp.path(), &config, &no_environment),
            Some(real(&temp.path().join("tools/py/python.exe")))
        );
    }

    #[test]
    fn a_templated_python_uses_the_server_environment() {
        let (temp, config) = root("python = '${PAN_PY:-fallback/python.exe}'\n");
        write(&temp.path().join("fallback/python.exe"), "");
        write(&temp.path().join("env/python.exe"), "");
        assert_eq!(
            named(temp.path(), &config, &no_environment),
            Some(real(&temp.path().join("fallback/python.exe")))
        );
        let set = |name: &str| (name == "PAN_PY").then(|| "env/python.exe".to_owned());
        assert_eq!(
            named(temp.path(), &config, &set),
            Some(real(&temp.path().join("env/python.exe")))
        );
        // `:-` also falls back on an empty value.
        let empty = |_: &str| Some(String::new());
        assert_eq!(
            named(temp.path(), &config, &empty),
            Some(real(&temp.path().join("fallback/python.exe")))
        );
    }

    /// Never the managed venv once `python` is set, and never a guess.
    #[test]
    fn an_unreadable_configured_python_names_nothing() {
        for local in [
            "python = 'missing/python.exe'\n",
            "python = ''\n",
            "python = '${PAN_PY}'\n",
            "python = '${HOME}/py/python.exe'\n",
            "python = 3\n",
        ] {
            let (temp, config) = root(local);
            venv(
                &temp.path().join("runtime/venv"),
                &temp.path().join("runtime/python/cpython-3.12.9"),
            );
            let setting = python_setting(temp.path(), &config, &no_environment);
            assert_ne!(setting, PythonSetting::Managed, "{local}");
            assert_eq!(notice_python(temp.path(), &setting), None, "{local}");
        }
    }

    #[test]
    fn the_dev_layout_uses_its_own_venv() {
        let (temp, config) = root("");
        std::fs::create_dir_all(temp.path().join("python/inferio_worker")).unwrap();
        let home = temp.path().join("base");
        venv(&temp.path().join(".venv"), &home);
        assert_eq!(
            named(temp.path(), &config, &no_environment),
            Some(real(&home.join("python.exe")))
        );
        let dev_home = temp.path().join("dev-base");
        venv(&temp.path().join("python/.venv"), &dev_home);
        assert_eq!(
            named(temp.path(), &config, &no_environment),
            Some(real(&dev_home.join("python.exe")))
        );
    }
}
