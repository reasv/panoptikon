use anyhow::{Context as _, Result, bail};
use panoptikon_config::{DotenvDocument, TomlDocument, whole_value_env_binding};
use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    net::{Ipv4Addr, TcpListener},
    ops::RangeInclusive,
    path::Path,
};

const LAN_ENDPOINT: &str = "lan";
const LAN_POLICY: &str = "desktop_lan";
const LOCAL_POLICY: &str = "desktop";
/// Policies the Desktop app owns and may stamp `search_cache` on.
const MANAGED_POLICIES: [&str; 2] = [LOCAL_POLICY, LAN_POLICY];

#[derive(Debug, Clone, Serialize)]
pub struct ConfigField<T> {
    pub value: T,
    pub source: ConfigFieldSource,
}

#[derive(Debug, Clone, Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ConfigFieldSource {
    Toml,
    Environment { variable: String },
}

#[derive(Debug, Clone, Serialize)]
pub struct ServerConfigurationView {
    pub revision: String,
    pub local_port: ConfigField<u16>,
    pub lan: LanConfigurationView,
    pub performance: PerformanceConfigurationView,
    pub search_cache: SearchCacheConfigurationView,
    pub databases: Vec<String>,
    /// `[inference_local.python_env] accelerator`, resolved the way the
    /// Server resolves it (inherited environment first, then `.env`).
    pub accelerator: ConfigField<String>,
    pub accelerator_choices: Vec<&'static str>,
    /// `HSA_OVERRIDE_GFX_VERSION` as Desktop's managed `.env` sets it; empty
    /// when absent. Never read from the inherited environment.
    pub gfx_override: String,
    /// True when the Server manages the Python environment itself: local
    /// inference enabled, no explicit `python` interpreter, `auto_setup` on.
    /// Any of those keys that does not resolve reads as unmanaged.
    pub managed_python: bool,
}

#[derive(Debug, Clone, Serialize)]
pub struct SearchCacheConfigurationView {
    /// `[search] cache_size_mb` — applied live via the gateway API, not via
    /// the save-and-restart flow.
    pub size_mb: ConfigField<u64>,
    /// False when any Desktop-managed policy sets `search_cache = false`.
    pub policy_enabled: bool,
}

#[derive(Debug, Clone, Serialize)]
pub struct LanConfigurationView {
    pub mode: LanMode,
    pub port: u16,
    pub port_source: ConfigFieldSource,
    pub allowed_databases: Option<Vec<String>>,
    pub default_database: String,
    pub explanation: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum LanMode {
    Disabled,
    Managed,
    Custom,
}

#[derive(Debug, Clone, Serialize)]
pub struct PerformanceConfigurationView {
    pub prewarm_enabled: ConfigField<bool>,
    pub prewarm_lazy: ConfigField<bool>,
    pub loader_concurrency: ConfigField<u64>,
    pub intermediate_data_budget_mb: ConfigField<u64>,
    pub embedding_cache_size: ConfigField<u64>,
    pub gpu_memory: GpuMemoryView,
    pub advanced: AdvancedInferenceView,
}

/// Local-inference keys most people never set. `None` when the key is absent:
/// the Server's default.
#[derive(Debug, Clone, Serialize)]
pub struct AdvancedInferenceView {
    pub max_concurrent_loads: Option<ConfigField<u32>>,
    pub load_failure_cooldown_secs: Option<ConfigField<u32>>,
    pub load_failure_cooldown_max_secs: Option<ConfigField<u32>>,
    pub cap_fraction: Option<ConfigField<f64>>,
    pub knee_max_bucket_dispersion: Option<ConfigField<f64>>,
    pub batch_sizing: Option<ConfigField<String>>,
}

/// `[inference_local.vram] margin`: the memory kept free on each GPU on top of
/// what other programs use.
#[derive(Debug, Clone, Serialize)]
pub struct GpuMemoryView {
    /// `[inference_local] enabled`; the setting has no effect without it.
    pub local_inference: bool,
    /// `None` when the key is absent: the Server's default reserve.
    pub margin: Option<ConfigField<f64>>,
    /// The default keeps 1 GiB free on each NVIDIA GPU where the driver spills
    /// to system RAM (Windows, WSL2: the Server's test); elsewhere 10 % of
    /// what other programs use, at most 1 GiB and at least 3 % of the GPU; in
    /// RAM (the CPU device, or a Mac's GPU) a tenth of RAM, 2 GiB to 16 GiB,
    /// whatever the margin.
    pub flat_default: bool,
    /// GPUs with their own `margin` in the file, which the Desktop leaves
    /// as written.
    pub custom_gpus: usize,
}

#[derive(Debug, Clone, Deserialize)]
pub struct ServerConfigurationUpdate {
    pub revision: String,
    pub local_port: u16,
    pub lan: LanConfigurationUpdate,
    pub performance: PerformanceConfigurationUpdate,
    /// Enable/disable the search result cache for Desktop-managed policies.
    /// Rides the normal save-and-restart flow (policies load at startup).
    pub search_cache_enabled: bool,
}

#[derive(Debug, Clone, Deserialize)]
pub struct LanConfigurationUpdate {
    pub enabled: bool,
    pub port: u16,
    /// `None` means every database; `Some` is an explicit non-empty allowlist.
    pub allowed_databases: Option<Vec<String>>,
    pub default_database: String,
}

#[derive(Debug, Clone, Deserialize)]
pub struct PerformanceConfigurationUpdate {
    pub prewarm_enabled: bool,
    pub prewarm_lazy: bool,
    pub loader_concurrency: u64,
    pub intermediate_data_budget_mb: u64,
    pub embedding_cache_size: u64,
    /// `None` removes the key, restoring the default reserve.
    pub gpu_margin: Option<f64>,
    pub advanced: AdvancedInferenceUpdate,
}

/// `None` removes the key, restoring the Server's default.
#[derive(Debug, Clone, Default, Deserialize)]
pub struct AdvancedInferenceUpdate {
    pub max_concurrent_loads: Option<u32>,
    pub load_failure_cooldown_secs: Option<u32>,
    pub load_failure_cooldown_max_secs: Option<u32>,
    pub cap_fraction: Option<f64>,
    pub knee_max_bucket_dispersion: Option<f64>,
    pub batch_sizing: Option<String>,
}

const GPU_MARGIN_PATH: [&str; 3] = ["inference_local", "vram", "margin"];
const GPU_CAP_PATH: [&str; 3] = ["inference_local", "vram", "cap_fraction"];
const NOISE_PATH: [&str; 3] = ["inference_local", "vram", "knee_max_bucket_dispersion"];
const SIZING_PATH: [&str; 3] = ["inference_local", "vram", "batch_sizing"];
const MAX_LOADS_PATH: [&str; 2] = ["inference_local", "max_concurrent_loads"];
const COOLDOWN_PATH: [&str; 2] = ["inference_local", "load_failure_cooldown_secs"];
const COOLDOWN_MAX_PATH: [&str; 2] = ["inference_local", "load_failure_cooldown_max_secs"];
const ACCELERATOR_PATH: [&str; 3] = ["inference_local", "python_env", "accelerator"];
const GFX_OVERRIDE_VARIABLE: &str = "HSA_OVERRIDE_GFX_VERSION";
const ACCELERATORS: [&str; 5] = ["auto", "cpu", "cuda", "rocm", "mps"];

pub fn load(server_root: &Path, config_path: &Path) -> Result<ServerConfigurationView> {
    let source = fs::read_to_string(config_path).with_context(|| {
        format!(
            "failed to read Server configuration '{}'",
            config_path.display()
        )
    })?;
    let value: toml::Value = toml::from_str(&source)
        .with_context(|| format!("invalid Server configuration '{}'", config_path.display()))?;
    let env_path = server_root.join(".env");
    let dotenv_source = fs::read_to_string(&env_path).unwrap_or_default();
    let environment = environment_values(&env_path)?;
    view_from_value(server_root, &source, &dotenv_source, &value, &environment)
}

/// Resolve the primary listener before the sidecar is reachable, including a
/// whole-value template backed by Desktop's managed `.env` file.
pub fn effective_local_port(server_root: &Path, config_path: &Path, fallback: u16) -> Result<u16> {
    if !config_path.exists() {
        return Ok(fallback);
    }
    let source = fs::read_to_string(config_path)?;
    let value: toml::Value = toml::from_str(&source)?;
    let Some(raw) = lookup(&value, &["server", "port"]) else {
        return Ok(fallback);
    };
    Ok(resolve_value(raw, &environment_values(&server_root.join(".env"))?)?.0)
}

/// `[inference_local] enabled`, which the Server defaults to false. When it
/// is false, `/api/inference/*` describes another machine.
pub fn local_inference_enabled(server_root: &Path, config_path: &Path) -> Result<bool> {
    let value: toml::Value = toml::from_str(&fs::read_to_string(config_path)?)?;
    let Some(raw) = lookup(&value, &["inference_local", "enabled"]) else {
        return Ok(false);
    };
    Ok(resolve_value(raw, &environment_values(&server_root.join(".env"))?)?.0)
}

pub fn save(
    server_root: &Path,
    config_path: &Path,
    active_local_port: Option<u16>,
    update: &ServerConfigurationUpdate,
) -> Result<ServerConfigurationView> {
    validate_update(update)?;
    let source = fs::read_to_string(config_path).with_context(|| {
        format!(
            "failed to read Server configuration '{}'",
            config_path.display()
        )
    })?;
    let before: toml::Value = toml::from_str(&source)
        .with_context(|| format!("invalid Server configuration '{}'", config_path.display()))?;
    let env_path = server_root.join(".env");
    let dotenv_source = fs::read_to_string(&env_path).unwrap_or_default();
    let environment = environment_values(&env_path)?;
    let current = view_from_value(server_root, &source, &dotenv_source, &before, &environment)?;
    if current.revision != update.revision {
        bail!("Server configuration changed on disk; reload it before saving");
    }
    if current.lan.mode == LanMode::Custom {
        let requested_change = update.lan.enabled
            || update.lan.port != current.lan.port
            || update.lan.allowed_databases != current.lan.allowed_databases
            || update.lan.default_database != current.lan.default_database;
        if requested_change {
            bail!(
                "the existing LAN endpoint or policy uses advanced settings; edit the TOML file directly"
            );
        }
    }

    preflight_ports(active_local_port, &current, update)?;

    let mut after = before.clone();
    let mut env_updates = BTreeMap::new();
    if update.local_port != current.local_port.value {
        set_env_aware(
            &mut after,
            &["server", "port"],
            toml::Value::Integer(update.local_port.into()),
            update.local_port.to_string(),
            &mut env_updates,
        )?;
    }
    if update.performance.prewarm_enabled != current.performance.prewarm_enabled.value {
        set_env_aware(
            &mut after,
            &["inference_local", "prewarm", "enabled"],
            toml::Value::Boolean(update.performance.prewarm_enabled),
            update.performance.prewarm_enabled.to_string(),
            &mut env_updates,
        )?;
    }
    if update.performance.prewarm_lazy != current.performance.prewarm_lazy.value {
        set_env_aware(
            &mut after,
            &["inference_local", "prewarm", "lazy"],
            toml::Value::Boolean(update.performance.prewarm_lazy),
            update.performance.prewarm_lazy.to_string(),
            &mut env_updates,
        )?;
    }
    if update.performance.loader_concurrency != current.performance.loader_concurrency.value {
        set_env_aware(
            &mut after,
            &["jobs", "loader_concurrency"],
            toml::Value::Integer(update.performance.loader_concurrency as i64),
            update.performance.loader_concurrency.to_string(),
            &mut env_updates,
        )?;
    }
    if update.performance.intermediate_data_budget_mb
        != current.performance.intermediate_data_budget_mb.value
    {
        set_env_aware(
            &mut after,
            &["jobs", "intermediate_data_budget_mb"],
            toml::Value::Integer(update.performance.intermediate_data_budget_mb as i64),
            update.performance.intermediate_data_budget_mb.to_string(),
            &mut env_updates,
        )?;
    }
    if update.performance.embedding_cache_size != current.performance.embedding_cache_size.value {
        set_env_aware(
            &mut after,
            &["search", "embedding_cache_size"],
            toml::Value::Integer(update.performance.embedding_cache_size as i64),
            update.performance.embedding_cache_size.to_string(),
            &mut env_updates,
        )?;
    }
    let (now, new) = (&current.performance, &update.performance);
    let env = &mut env_updates;
    let margin = &now.gpu_memory.margin;
    set_optional(
        &mut after,
        &GPU_MARGIN_PATH,
        margin,
        new.gpu_margin,
        0.0..=1.0,
        env,
    )?;
    let (now, new) = (&now.advanced, &new.advanced);
    let (loads, cap) = (&now.max_concurrent_loads, &now.cap_fraction);
    set_optional(
        &mut after,
        &MAX_LOADS_PATH,
        loads,
        new.max_concurrent_loads,
        1..=64,
        env,
    )?;
    set_optional(
        &mut after,
        &GPU_CAP_PATH,
        cap,
        new.cap_fraction,
        0.01..=1.0,
        env,
    )?;
    set_optional(
        &mut after,
        &NOISE_PATH,
        &now.knee_max_bucket_dispersion,
        new.knee_max_bucket_dispersion,
        0.01..=1.0,
        env,
    )?;
    set_or_remove(
        &mut after,
        &SIZING_PATH,
        &now.batch_sizing,
        new.batch_sizing.clone(),
        env,
    )?;
    let (first, last) = (
        &now.load_failure_cooldown_secs,
        &now.load_failure_cooldown_max_secs,
    );
    let (new_first, new_last) = (
        new.load_failure_cooldown_secs,
        new.load_failure_cooldown_max_secs,
    );
    set_optional(
        &mut after,
        &COOLDOWN_PATH,
        first,
        new_first,
        0..=86_400,
        env,
    )?;
    set_optional(
        &mut after,
        &COOLDOWN_MAX_PATH,
        last,
        new_last,
        0..=86_400,
        env,
    )?;
    let lan_changed = match current.lan.mode {
        LanMode::Disabled => update.lan.enabled,
        LanMode::Managed => {
            !update.lan.enabled
                || update.lan.port != current.lan.port
                || update.lan.allowed_databases != current.lan.allowed_databases
                || update.lan.default_database != current.lan.default_database
        }
        LanMode::Custom => false,
    };
    if lan_changed {
        update_managed_lan(
            &mut after,
            &update.lan,
            (current.lan.mode == LanMode::Managed).then_some(current.lan.port),
            &mut env_updates,
        )?;
    }
    // After LAN handling so a regenerated desktop_lan policy is re-stamped.
    apply_policy_search_cache(&mut after, update.search_cache_enabled)?;

    commit_and_reload(
        server_root,
        config_path,
        &env_path,
        &source,
        &dotenv_source,
        &before,
        &after,
        &env_updates,
        &BTreeSet::new(),
    )
}

/// Persist `[search] cache_size_mb` alone. Deliberately outside the normal
/// save-and-restart flow: the caller applies the value to the running
/// gateway via `PUT /api/search/cache` after this returns (TOML first —
/// persistence is the harder half to retry).
pub fn save_search_cache_size(
    server_root: &Path,
    config_path: &Path,
    size_mb: u64,
) -> Result<ServerConfigurationView> {
    if size_mb > 65_536 {
        bail!("search result cache size must be at most 65536 MB");
    }
    let source = fs::read_to_string(config_path).with_context(|| {
        format!(
            "failed to read Server configuration '{}'",
            config_path.display()
        )
    })?;
    let before: toml::Value = toml::from_str(&source)
        .with_context(|| format!("invalid Server configuration '{}'", config_path.display()))?;
    let env_path = server_root.join(".env");
    let dotenv_source = fs::read_to_string(&env_path).unwrap_or_default();
    let mut after = before.clone();
    let mut env_updates = BTreeMap::new();
    set_env_aware(
        &mut after,
        &["search", "cache_size_mb"],
        toml::Value::Integer(size_mb as i64),
        size_mb.to_string(),
        &mut env_updates,
    )?;
    commit_and_reload(
        server_root,
        config_path,
        &env_path,
        &source,
        &dotenv_source,
        &before,
        &after,
        &env_updates,
        &BTreeSet::new(),
    )
}

#[allow(clippy::too_many_arguments)]
fn commit_and_reload(
    server_root: &Path,
    config_path: &Path,
    env_path: &Path,
    source: &str,
    dotenv_source: &str,
    before: &toml::Value,
    after: &toml::Value,
    env_updates: &BTreeMap<String, String>,
    env_removals: &BTreeSet<String>,
) -> Result<ServerConfigurationView> {
    let mut document = TomlDocument::parse(source)?;
    document.patch_values(before, after)?;
    let rendered = document.to_string();
    let mut dotenv = DotenvDocument::parse(dotenv_source);
    dotenv.apply(env_updates, env_removals);
    let rendered_dotenv = dotenv.to_string();

    if rendered != source {
        panoptikon_config::atomic_write(config_path, rendered.as_bytes())?;
    }
    if rendered_dotenv != dotenv_source
        && let Err(error) =
            panoptikon_config::atomic_write_private(env_path, rendered_dotenv.as_bytes())
    {
        if rendered != source {
            let _ = panoptikon_config::atomic_write(config_path, source.as_bytes());
        }
        return Err(error).context("failed to commit environment-backed settings");
    }
    load(server_root, config_path)
}

/// True unless any Desktop-managed policy sets `search_cache = false`.
fn policy_search_cache_enabled(root: &toml::Value) -> bool {
    let Some(policies) = lookup(root, &["policies"]).and_then(toml::Value::as_array) else {
        return true;
    };
    !policies.iter().any(|policy| {
        MANAGED_POLICIES.contains(&table_name(policy).unwrap_or_default())
            && lookup(policy, &["search_cache"]).and_then(toml::Value::as_bool) == Some(false)
    })
}

/// Stamp the enable state on every Desktop-managed policy: disabled writes
/// `search_cache = false`; enabled removes the key (the gateway default is
/// true), keeping user TOML files free of noise.
fn apply_policy_search_cache(root: &mut toml::Value, enabled: bool) -> Result<()> {
    let Some(policies) = root
        .as_table_mut()
        .context("Server configuration root is not a table")?
        .get_mut("policies")
        .and_then(toml::Value::as_array_mut)
    else {
        return Ok(());
    };
    for policy in policies.iter_mut() {
        if !MANAGED_POLICIES.contains(&table_name(policy).unwrap_or_default()) {
            continue;
        }
        let Some(table) = policy.as_table_mut() else {
            continue;
        };
        if enabled {
            table.remove("search_cache");
        } else {
            table.insert("search_cache".into(), toml::Value::Boolean(false));
        }
    }
    Ok(())
}

fn view_from_value(
    server_root: &Path,
    source: &str,
    dotenv_source: &str,
    value: &toml::Value,
    environment: &BTreeMap<String, String>,
) -> Result<ServerConfigurationView> {
    let local_port = resolved_field(value, &["server", "port"], 6342, environment)?;
    let lan = inspect_lan(value, environment)?;
    let performance = PerformanceConfigurationView {
        prewarm_enabled: resolved_field(
            value,
            &["inference_local", "prewarm", "enabled"],
            true,
            environment,
        )?,
        prewarm_lazy: resolved_field(
            value,
            &["inference_local", "prewarm", "lazy"],
            true,
            environment,
        )?,
        loader_concurrency: resolved_field(value, &["jobs", "loader_concurrency"], 8, environment)?,
        intermediate_data_budget_mb: resolved_field(
            value,
            &["jobs", "intermediate_data_budget_mb"],
            1024,
            environment,
        )?,
        embedding_cache_size: resolved_field(
            value,
            &["search", "embedding_cache_size"],
            1024,
            environment,
        )?,
        gpu_memory: GpuMemoryView {
            local_inference: resolved_field(
                value,
                &["inference_local", "enabled"],
                false,
                environment,
            )
            .is_ok_and(|field| field.value),
            margin: optional_field(value, &GPU_MARGIN_PATH, environment)?,
            flat_default: cfg!(windows) || Path::new("/dev/dxg").exists(),
            custom_gpus: lookup(value, &["inference_local", "vram", "gpu"])
                .and_then(toml::Value::as_table)
                .map_or(0, |gpus| {
                    gpus.values()
                        .filter(|gpu| gpu.get("margin").is_some())
                        .count()
                }),
        },
        advanced: AdvancedInferenceView {
            max_concurrent_loads: optional_field(value, &MAX_LOADS_PATH, environment)?,
            load_failure_cooldown_secs: optional_field(value, &COOLDOWN_PATH, environment)?,
            load_failure_cooldown_max_secs: optional_field(value, &COOLDOWN_MAX_PATH, environment)?,
            cap_fraction: optional_field(value, &GPU_CAP_PATH, environment)?,
            knee_max_bucket_dispersion: optional_field(value, &NOISE_PATH, environment)?,
            batch_sizing: optional_field(value, &SIZING_PATH, environment)?,
        },
    };
    let search_cache = SearchCacheConfigurationView {
        size_mb: resolved_field(value, &["search", "cache_size_mb"], 128, environment)?,
        policy_enabled: policy_search_cache_enabled(value),
    };
    let data_folder = resolved_string(value, &["data_folder"], "data", environment)?;
    let mut databases = database_names(&server_root.join(data_folder));
    if !databases.contains(&lan.default_database) {
        databases.push(lan.default_database.clone());
    }
    databases.sort();
    databases.dedup();
    let dotenv_values = panoptikon_config::parse_dotenv(dotenv_source).values;
    let gfx_override = dotenv_values
        .iter()
        .rev()
        .find(|(key, _)| key == GFX_OVERRIDE_VARIABLE)
        .map(|(_, value)| value.clone())
        .unwrap_or_default();
    // A custom template can point at an arbitrary environment variable.
    // Never return its contents unless they name a known accelerator.
    let mut accelerator = accelerator_field(value, &dotenv_values).unwrap_or(ConfigField {
        value: String::new(),
        source: ConfigFieldSource::Toml,
    });
    if !ACCELERATORS.contains(&accelerator.value.as_str()) {
        accelerator.value.clear();
    }
    let accelerator_choices = ACCELERATORS
        .into_iter()
        .filter(|choice| validate_accelerator(choice).is_ok())
        .collect();
    // Server startup (including the enabled and auto_setup gates) gives
    // inherited variables precedence over the managed file.
    let mut startup_environment = dotenv_values.into_iter().collect::<BTreeMap<_, _>>();
    startup_environment.extend(std::env::vars());
    let managed_python = managed_python(value, &startup_environment);
    Ok(ServerConfigurationView {
        revision: revision(source, dotenv_source),
        local_port,
        lan,
        performance,
        search_cache,
        databases,
        accelerator,
        accelerator_choices,
        gfx_override,
        managed_python,
    })
}

/// Persist the managed Python environment's accelerator and, on Linux, the
/// `.env` `HSA_OVERRIDE_GFX_VERSION` (empty removes it). Only writes; the
/// caller runs setup and restarts. Unchanged values are left as written.
pub fn save_accelerator(
    server_root: &Path,
    config_path: &Path,
    revision: &str,
    accelerator: &str,
    gfx_override: &str,
) -> Result<ServerConfigurationView> {
    let accelerator = accelerator.trim();
    let gfx_override = gfx_override.trim();
    validate_accelerator(accelerator)?;
    if !gfx_override.is_empty() && !valid_gfx_version(gfx_override) {
        bail!("the GFX version override must look like 10.3.0 (three numbers)");
    }
    let source = fs::read_to_string(config_path).with_context(|| {
        format!(
            "failed to read Server configuration '{}'",
            config_path.display()
        )
    })?;
    let before: toml::Value = toml::from_str(&source)
        .with_context(|| format!("invalid Server configuration '{}'", config_path.display()))?;
    let env_path = server_root.join(".env");
    let dotenv_source = fs::read_to_string(&env_path).unwrap_or_default();
    let environment = environment_values(&env_path)?;
    let current = view_from_value(server_root, &source, &dotenv_source, &before, &environment)?;
    if current.revision != revision {
        bail!("Server configuration changed on disk; reload it before saving");
    }
    if !current.managed_python {
        bail!(
            "the Python environment is not managed by the Server (local inference off, an \
             explicit python interpreter, or auto_setup disabled); edit the TOML file directly"
        );
    }

    let mut after = before.clone();
    let mut env_updates = BTreeMap::new();
    let mut env_removals = BTreeSet::new();
    if accelerator != current.accelerator.value {
        match lookup(&before, &ACCELERATOR_PATH) {
            None => insert_path(
                &mut after,
                &ACCELERATOR_PATH,
                toml::Value::String(accelerator.into()),
            )?,
            Some(toml::Value::String(raw)) => match whole_value_env_binding(raw) {
                None if raw.contains("${") => {
                    bail!(
                        "the accelerator uses a partial environment template; edit the TOML file directly"
                    )
                }
                None => insert_path(
                    &mut after,
                    &ACCELERATOR_PATH,
                    toml::Value::String(accelerator.into()),
                )?,
                Some(binding) => {
                    let variable = binding.variable;
                    if variable == GFX_OVERRIDE_VARIABLE || env_binding_count(&before, variable) > 1
                    {
                        bail!(
                            "the accelerator's variable {variable} also sets other settings; \
                             edit the TOML file directly"
                        );
                    }
                    if std::env::var_os(variable).is_some() {
                        bail!(
                            "the accelerator is set by {variable} in the environment Panoptikon \
                             was started with, which overrides .env; change it there"
                        );
                    }
                    env_updates.insert(variable.to_owned(), accelerator.to_owned());
                }
            },
            Some(_) => {
                bail!("the accelerator setting is not a string; edit the TOML file directly")
            }
        }
    }
    if gfx_override != current.gfx_override {
        if !gfx_override.is_empty() {
            validate_accelerator("rocm")?;
            if !matches!(accelerator, "auto" | "rocm") {
                bail!("a new GFX override requires ROCm or Auto");
            }
        }
        if env_binding_count(&before, GFX_OVERRIDE_VARIABLE) > 0 {
            bail!("{GFX_OVERRIDE_VARIABLE} also sets a Server setting; edit .env directly");
        }
        if std::env::var_os(GFX_OVERRIDE_VARIABLE).is_some() {
            bail!(
                "{GFX_OVERRIDE_VARIABLE} is set in the environment Panoptikon was started \
                 with, which overrides .env; change it there"
            );
        }
        if gfx_override.is_empty() {
            env_removals.insert(GFX_OVERRIDE_VARIABLE.to_owned());
        } else {
            env_updates.insert(GFX_OVERRIDE_VARIABLE.to_owned(), gfx_override.to_owned());
        }
    }
    commit_and_reload(
        server_root,
        config_path,
        &env_path,
        &source,
        &dotenv_source,
        &before,
        &after,
        &env_updates,
        &env_removals,
    )
}

fn validate_accelerator(accelerator: &str) -> Result<()> {
    if !ACCELERATORS.contains(&accelerator) {
        bail!("the accelerator must be one of auto, cpu, cuda, rocm or mps");
    }
    let supported = match accelerator {
        "cuda" => cfg!(any(target_os = "linux", target_os = "windows")),
        "rocm" => cfg!(all(target_os = "linux", target_arch = "x86_64")),
        "mps" => cfg!(all(target_os = "macos", target_arch = "aarch64")),
        _ => true,
    };
    if !supported {
        bail!("the {accelerator} accelerator is not available on this platform");
    }
    Ok(())
}

fn valid_gfx_version(value: &str) -> bool {
    let parts = value.split('.').collect::<Vec<_>>();
    parts.len() == 3
        && parts
            .iter()
            .all(|part| (1..=3).contains(&part.len()) && part.bytes().all(|b| b.is_ascii_digit()))
}

/// The accelerator as the Server resolves it: an inherited variable wins
/// over `.env` (`load_process_dotenv` never overrides one).
fn accelerator_field(
    root: &toml::Value,
    dotenv_values: &[(String, String)],
) -> Result<ConfigField<String>> {
    let Some(raw) = lookup(root, &ACCELERATOR_PATH) else {
        return Ok(ConfigField {
            value: "auto".into(),
            source: ConfigFieldSource::Toml,
        });
    };
    let text = raw
        .as_str()
        .context("inference_local.python_env.accelerator is not a string")?;
    let Some(binding) = whole_value_env_binding(text) else {
        return Ok(ConfigField {
            value: text.into(),
            source: ConfigFieldSource::Toml,
        });
    };
    let configured = std::env::var(binding.variable).ok().or_else(|| {
        dotenv_values
            .iter()
            .rev()
            .find(|(key, _)| key == binding.variable)
            .map(|(_, value)| value.clone())
    });
    let value = match configured {
        Some(value) if !(binding.fallback_on_empty && value.is_empty()) => value,
        _ => binding
            .fallback
            .with_context(|| {
                format!(
                    "environment variable {} is not configured",
                    binding.variable
                )
            })?
            .into(),
    };
    Ok(ConfigField {
        value,
        source: ConfigFieldSource::Environment {
            variable: binding.variable.into(),
        },
    })
}

fn managed_python(root: &toml::Value, environment: &BTreeMap<String, String>) -> bool {
    let enabled = resolved_field(root, &["inference_local", "enabled"], false, environment)
        .is_ok_and(|field| field.value);
    let auto_setup = resolved_field(
        root,
        &["inference_local", "python_env", "auto_setup"],
        true,
        environment,
    )
    .is_ok_and(|field| field.value);
    enabled && auto_setup && lookup(root, &["inference_local", "python"]).is_none()
}

/// How many string values in the TOML are whole-value bindings of `variable`
/// or mention it in any template.
fn env_binding_count(value: &toml::Value, variable: &str) -> usize {
    match value {
        toml::Value::String(text) => usize::from(
            text.contains(&format!("${{{variable}}}"))
                || text.contains(&format!("${{{variable}:"))
                || text.contains(&format!("${{{variable}-"))
                || text.contains(&format!("${variable}")),
        ),
        toml::Value::Array(items) => items
            .iter()
            .map(|item| env_binding_count(item, variable))
            .sum(),
        toml::Value::Table(table) => table
            .values()
            .map(|item| env_binding_count(item, variable))
            .sum(),
        _ => 0,
    }
}

fn validate_update(update: &ServerConfigurationUpdate) -> Result<()> {
    if update.local_port == 0 || (update.lan.enabled && update.lan.port == 0) {
        bail!("ports must be between 1 and 65535");
    }
    if update.lan.enabled && update.local_port == update.lan.port {
        bail!("the local and LAN listeners need different ports");
    }
    if !(1..=256).contains(&update.performance.loader_concurrency) {
        bail!("loader concurrency must be between 1 and 256");
    }
    if !(64..=1_048_576).contains(&update.performance.intermediate_data_budget_mb) {
        bail!("intermediate-data memory must be between 64 MiB and 1 TiB");
    }
    if update.performance.embedding_cache_size > 65_536 {
        bail!("embedding cache size must be at most 65536");
    }
    if update.lan.enabled
        && let Some(databases) = &update.lan.allowed_databases
    {
        let databases = databases
            .iter()
            .map(|value| value.trim())
            .filter(|value| !value.is_empty())
            .collect::<BTreeSet<_>>();
        if databases.is_empty() {
            bail!("choose at least one LAN database, or allow all databases");
        }
        if !databases.contains(update.lan.default_database.trim()) {
            bail!("the default LAN database must be in the LAN allowlist");
        }
    }
    Ok(())
}

fn preflight_ports(
    active_local_port: Option<u16>,
    current: &ServerConfigurationView,
    update: &ServerConfigurationUpdate,
) -> Result<()> {
    if active_local_port != Some(update.local_port) {
        TcpListener::bind((Ipv4Addr::LOCALHOST, update.local_port)).with_context(|| {
            format!(
                "local port {} is unavailable; choose another port",
                update.local_port
            )
        })?;
    }
    let current_lan_unchanged = current.lan.mode == LanMode::Managed
        && update.lan.enabled
        && current.lan.port == update.lan.port
        && active_local_port.is_some();
    if update.lan.enabled && !current_lan_unchanged {
        TcpListener::bind((Ipv4Addr::UNSPECIFIED, update.lan.port)).with_context(|| {
            format!(
                "LAN port {} is unavailable; choose another port",
                update.lan.port
            )
        })?;
    }
    Ok(())
}

fn inspect_lan(
    root: &toml::Value,
    environment: &BTreeMap<String, String>,
) -> Result<LanConfigurationView> {
    let endpoints = lookup(root, &["server", "endpoints"])
        .and_then(toml::Value::as_array)
        .cloned()
        .unwrap_or_default();
    let policies = lookup(root, &["policies"])
        .and_then(toml::Value::as_array)
        .cloned()
        .unwrap_or_default();
    let endpoint_position = endpoints
        .iter()
        .position(|item| table_name(item) == Some(LAN_ENDPOINT));
    let policy_position = policies
        .iter()
        .position(|item| table_name(item) == Some(LAN_POLICY));
    let endpoint = endpoint_position.and_then(|index| endpoints.get(index));
    let policy = policy_position.and_then(|index| policies.get(index));
    let conflicting_policy = policies.iter().any(|item| {
        table_name(item) != Some(LAN_POLICY)
            && lookup(item, &["match", "endpoints"])
                .and_then(toml::Value::as_array)
                .is_some_and(|items| items.iter().any(|item| item.as_str() == Some(LAN_ENDPOINT)))
    });
    if endpoint.is_none() && policy.is_none() && !conflicting_policy {
        return Ok(LanConfigurationView {
            mode: LanMode::Disabled,
            port: 6343,
            port_source: ConfigFieldSource::Toml,
            allowed_databases: None,
            default_database: "default".into(),
            explanation: None,
        });
    }
    let Some(endpoint) = endpoint else {
        return Ok(custom_lan(
            "A desktop_lan policy exists without the matching lan endpoint.",
        ));
    };
    let Some(policy) = policy else {
        return Ok(custom_lan(
            "A lan endpoint exists without the matching desktop_lan policy.",
        ));
    };
    let endpoint_host = lookup(endpoint, &["host"])
        .and_then(toml::Value::as_str)
        .unwrap_or("127.0.0.1");
    let matches_only_lan = lookup(policy, &["match", "endpoints"])
        .and_then(toml::Value::as_array)
        .is_some_and(|items| items.len() == 1 && items[0].as_str() == Some(LAN_ENDPOINT))
        && lookup(policy, &["match", "hosts"])
            .and_then(toml::Value::as_array)
            .is_none_or(Vec::is_empty);
    let safe_shape = endpoint_host == "0.0.0.0"
        && matches_only_lan
        && lookup(policy, &["ruleset"]).and_then(toml::Value::as_str) == Some("allow_all")
        && lookup(policy, &["identity"]).is_none()
        && !conflicting_policy
        && endpoint_position == endpoints.len().checked_sub(1)
        && policy_position == policies.len().checked_sub(1)
        && lookup(policy, &["client", "desktop"]).and_then(toml::Value::as_bool) != Some(true);
    if !safe_shape {
        return Ok(custom_lan(
            "The existing LAN endpoint or policy uses settings the simplified UI does not manage.",
        ));
    }
    let (port, port_variable) = resolve_value::<u16>(
        lookup(endpoint, &["port"]).context("the lan endpoint has no port")?,
        environment,
    )?;
    let index = lookup(policy, &["index_db"]).context("desktop_lan has no index_db policy")?;
    let user =
        lookup(policy, &["user_data_db"]).context("desktop_lan has no user_data_db policy")?;
    let index_allow = parse_allow(lookup(index, &["allow"]))?;
    let user_allow = parse_allow(lookup(user, &["allow"]))?;
    let index_default = lookup(index, &["default"])
        .and_then(toml::Value::as_str)
        .unwrap_or("default");
    let user_default = lookup(user, &["default"])
        .and_then(toml::Value::as_str)
        .unwrap_or("default");
    if index_allow != user_allow
        || index_default != user_default
        || lookup(index, &["tenant_default"]).is_some()
        || lookup(index, &["tenant_prefix_template"]).is_some()
        || lookup(user, &["tenant_default"]).is_some()
        || lookup(user, &["tenant_prefix_template"]).is_some()
    {
        return Ok(custom_lan(
            "Index and user-data access use different or tenant-aware policies.",
        ));
    }
    Ok(LanConfigurationView {
        mode: LanMode::Managed,
        port,
        port_source: port_variable.map_or(ConfigFieldSource::Toml, |variable| {
            ConfigFieldSource::Environment { variable }
        }),
        allowed_databases: index_allow,
        default_database: index_default.into(),
        explanation: None,
    })
}

fn custom_lan(explanation: &str) -> LanConfigurationView {
    LanConfigurationView {
        mode: LanMode::Custom,
        port: 6343,
        port_source: ConfigFieldSource::Toml,
        allowed_databases: None,
        default_database: "default".into(),
        explanation: Some(explanation.into()),
    }
}

fn update_managed_lan(
    root: &mut toml::Value,
    update: &LanConfigurationUpdate,
    current_port: Option<u16>,
    env_updates: &mut BTreeMap<String, String>,
) -> Result<()> {
    let table = root
        .as_table_mut()
        .context("Server configuration root is not a table")?;
    let endpoint_index = table
        .get("server")
        .and_then(|server| server.get("endpoints"))
        .and_then(toml::Value::as_array)
        .and_then(|endpoints| {
            endpoints
                .iter()
                .position(|item| table_name(item) == Some(LAN_ENDPOINT))
        });
    let existing_port = endpoint_index
        .and_then(|index| {
            table
                .get("server")?
                .get("endpoints")?
                .as_array()?
                .get(index)
        })
        .and_then(|endpoint| endpoint.get("port"))
        .cloned();
    let policy_index = table
        .get("policies")
        .and_then(toml::Value::as_array)
        .and_then(|policies| {
            policies
                .iter()
                .position(|item| table_name(item) == Some(LAN_POLICY))
        });
    {
        let server = ensure_table(table, "server")?;
        let _endpoints = server
            .entry("endpoints")
            .or_insert_with(|| toml::Value::Array(Vec::new()))
            .as_array_mut()
            .context("server.endpoints is not an array")?;
    }
    {
        let _policies = table
            .entry("policies")
            .or_insert_with(|| toml::Value::Array(Vec::new()))
            .as_array_mut()
            .context("policies is not an array")?;
    }
    if !update.enabled {
        if let Some(index) = endpoint_index {
            ensure_table(table, "server")?
                .get_mut("endpoints")
                .and_then(toml::Value::as_array_mut)
                .expect("validated above")
                .remove(index);
        }
        if let Some(index) = policy_index {
            table
                .get_mut("policies")
                .and_then(toml::Value::as_array_mut)
                .expect("validated above")
                .remove(index);
        }
        return Ok(());
    }

    let port_value = if let Some(raw @ toml::Value::String(_)) = existing_port {
        if let Some(binding) = raw.as_str().and_then(whole_value_env_binding) {
            if current_port != Some(update.port) {
                env_updates.insert(binding.variable.into(), update.port.to_string());
            }
            raw
        } else {
            toml::Value::Integer(update.port.into())
        }
    } else {
        toml::Value::Integer(update.port.into())
    };
    let endpoint = toml::Value::Table(toml::Table::from_iter([
        ("name".into(), toml::Value::String(LAN_ENDPOINT.into())),
        ("host".into(), toml::Value::String("0.0.0.0".into())),
        ("port".into(), port_value),
    ]));
    let endpoints = ensure_table(table, "server")?
        .get_mut("endpoints")
        .and_then(toml::Value::as_array_mut)
        .expect("validated above");
    if let Some(index) = endpoint_index {
        endpoints[index] = endpoint;
    } else {
        endpoints.push(endpoint);
    }
    let allow = match &update.allowed_databases {
        None => toml::Value::String("*".into()),
        Some(databases) => {
            let mut databases = databases
                .iter()
                .map(|value| value.trim().to_owned())
                .filter(|value| !value.is_empty())
                .collect::<Vec<_>>();
            databases.sort();
            databases.dedup();
            toml::Value::Array(databases.into_iter().map(toml::Value::String).collect())
        }
    };
    let db_policy = || {
        toml::Value::Table(toml::Table::from_iter([
            (
                "default".into(),
                toml::Value::String(update.default_database.trim().into()),
            ),
            ("allow".into(), allow.clone()),
        ]))
    };
    let policy = toml::Value::Table(toml::Table::from_iter([
        ("name".into(), toml::Value::String(LAN_POLICY.into())),
        ("ruleset".into(), toml::Value::String("allow_all".into())),
        (
            "match".into(),
            toml::Value::Table(toml::Table::from_iter([(
                "endpoints".into(),
                toml::Value::Array(vec![toml::Value::String(LAN_ENDPOINT.into())]),
            )])),
        ),
        ("index_db".into(), db_policy()),
        ("user_data_db".into(), db_policy()),
        (
            "client".into(),
            toml::Value::Table(toml::Table::from_iter([
                (
                    "home_redirect".into(),
                    toml::Value::String("/search".into()),
                ),
                ("desktop".into(), toml::Value::Boolean(false)),
            ])),
        ),
    ]));
    let policies = table
        .get_mut("policies")
        .and_then(toml::Value::as_array_mut)
        .expect("validated above");
    if let Some(index) = policy_index {
        policies[index] = policy;
    } else {
        policies.push(policy);
    }
    Ok(())
}

fn set_env_aware(
    root: &mut toml::Value,
    path: &[&str],
    literal: toml::Value,
    environment_value: String,
    env_updates: &mut BTreeMap<String, String>,
) -> Result<()> {
    let binding = lookup(root, path)
        .and_then(toml::Value::as_str)
        .and_then(whole_value_env_binding)
        .map(|binding| binding.variable.to_owned());
    if let Some(variable) = binding {
        env_updates.insert(variable, environment_value);
        return Ok(());
    }
    insert_path(root, path, literal)
}

/// [`set_or_remove`] for a number. One the user did not change is left as
/// written, even out of range.
fn set_optional<T>(
    root: &mut toml::Value,
    path: &[&str],
    now: &Option<ConfigField<T>>,
    new: Option<T>,
    allowed: RangeInclusive<T>,
    env_updates: &mut BTreeMap<String, String>,
) -> Result<()>
where
    T: Copy + PartialOrd + std::fmt::Display + Into<toml::Value>,
{
    if let Some(value) = new
        && now.as_ref().map(|field| field.value) != new
        && !allowed.contains(&value)
    {
        bail!(
            "{} must be between {} and {}",
            path.last().copied().unwrap_or_default(),
            allowed.start(),
            allowed.end()
        );
    }
    set_or_remove(root, path, now, new, env_updates)
}

/// Writes a key that is absent by default, or removes it when `new` is `None`.
fn set_or_remove<T>(
    root: &mut toml::Value,
    path: &[&str],
    now: &Option<ConfigField<T>>,
    new: Option<T>,
    env_updates: &mut BTreeMap<String, String>,
) -> Result<()>
where
    T: PartialEq + std::fmt::Display + Into<toml::Value>,
{
    let (key, parents) = path.split_last().context("empty configuration path")?;
    match (now, new) {
        (now, Some(value)) if now.as_ref().is_none_or(|field| field.value != value) => {
            let text = value.to_string();
            set_env_aware(root, path, value.into(), text, env_updates)?;
        }
        (Some(field), None) => {
            if let ConfigFieldSource::Environment { variable } = &field.source {
                bail!("{key} is set by {variable} in .env; edit it there");
            }
            let parent = parents
                .iter()
                .try_fold(root, |table, key| table.get_mut(key));
            if let Some(table) = parent.and_then(toml::Value::as_table_mut) {
                table.remove(*key);
            }
        }
        _ => {}
    }
    Ok(())
}

fn optional_field<T>(
    root: &toml::Value,
    path: &[&str],
    environment: &BTreeMap<String, String>,
) -> Result<Option<ConfigField<T>>>
where
    T: Clone + Default + std::str::FromStr + serde::de::DeserializeOwned,
    T::Err: std::fmt::Display,
{
    lookup(root, path)
        .map(|_| resolved_field(root, path, T::default(), environment))
        .transpose()
}

fn resolved_field<T>(
    root: &toml::Value,
    path: &[&str],
    default: T,
    environment: &BTreeMap<String, String>,
) -> Result<ConfigField<T>>
where
    T: Clone + std::str::FromStr + serde::de::DeserializeOwned,
    T::Err: std::fmt::Display,
{
    let Some(raw) = lookup(root, path) else {
        return Ok(ConfigField {
            value: default,
            source: ConfigFieldSource::Toml,
        });
    };
    let (value, variable) = resolve_value(raw, environment)?;
    Ok(ConfigField {
        value,
        source: variable.map_or(ConfigFieldSource::Toml, |variable| {
            ConfigFieldSource::Environment { variable }
        }),
    })
}

fn resolve_value<T>(
    raw: &toml::Value,
    environment: &BTreeMap<String, String>,
) -> Result<(T, Option<String>)>
where
    T: std::str::FromStr + serde::de::DeserializeOwned,
    T::Err: std::fmt::Display,
{
    if let Some(template) = raw.as_str() {
        let Some(binding) = whole_value_env_binding(template) else {
            // Text only where text is wanted; a number has to be one.
            let value = raw.clone().try_into().with_context(|| {
                format!("'{template}' is not a whole-value environment template")
            })?;
            return Ok((value, None));
        };
        let configured = environment.get(binding.variable).map(String::as_str);
        let text = match configured {
            Some(value) if !(binding.fallback_on_empty && value.is_empty()) => value,
            _ => binding.fallback.with_context(|| {
                format!(
                    "environment variable {} is not configured",
                    binding.variable
                )
            })?,
        };
        let value = text
            .parse::<T>()
            .map_err(|error| anyhow::anyhow!(error.to_string()))?;
        return Ok((value, Some(binding.variable.into())));
    }
    let value = raw
        .clone()
        .try_into()
        .context("configuration value has the wrong type")?;
    Ok((value, None))
}

fn resolved_string(
    root: &toml::Value,
    path: &[&str],
    default: &str,
    environment: &BTreeMap<String, String>,
) -> Result<String> {
    let Some(raw) = lookup(root, path) else {
        return Ok(default.into());
    };
    if let Some(value) = raw.as_str() {
        if let Some(binding) = whole_value_env_binding(value) {
            let configured = environment.get(binding.variable).map(String::as_str);
            return Ok(match configured {
                Some(value) if !(binding.fallback_on_empty && value.is_empty()) => value.into(),
                _ => binding
                    .fallback
                    .with_context(|| {
                        format!(
                            "environment variable {} is not configured",
                            binding.variable
                        )
                    })?
                    .into(),
            });
        }
        return Ok(value.into());
    }
    bail!("configuration path {} is not a string", path.join("."))
}

fn environment_values(path: &Path) -> Result<BTreeMap<String, String>> {
    let mut values = std::env::vars().collect::<BTreeMap<_, _>>();
    match fs::read_to_string(path) {
        Ok(source) => {
            let parsed = panoptikon_config::parse_dotenv(&source);
            for diagnostic in &parsed.diagnostics {
                tracing::warn!("{}: {diagnostic}", path.display());
            }
            values.extend(parsed.values);
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => {
            return Err(error).with_context(|| format!("failed to read {}", path.display()));
        }
    }
    Ok(values)
}

fn parse_allow(value: Option<&toml::Value>) -> Result<Option<Vec<String>>> {
    match value {
        Some(toml::Value::String(value)) if value == "*" => Ok(None),
        Some(toml::Value::Array(values)) => values
            .iter()
            .map(|value| {
                value
                    .as_str()
                    .map(str::to_owned)
                    .context("database allowlists must contain strings")
            })
            .collect::<Result<Vec<_>>>()
            .map(Some),
        _ => bail!("database allow must be '*' or an array"),
    }
}

fn database_names(data_folder: &Path) -> Vec<String> {
    fs::read_dir(data_folder.join("index"))
        .into_iter()
        .flatten()
        .filter_map(Result::ok)
        .filter(|entry| entry.file_type().is_ok_and(|kind| kind.is_dir()))
        .filter_map(|entry| entry.file_name().into_string().ok())
        .collect()
}

fn table_name(value: &toml::Value) -> Option<&str> {
    value.get("name").and_then(toml::Value::as_str)
}

fn lookup<'a>(root: &'a toml::Value, path: &[&str]) -> Option<&'a toml::Value> {
    path.iter().try_fold(root, |value, key| value.get(*key))
}

fn insert_path(root: &mut toml::Value, path: &[&str], value: toml::Value) -> Result<()> {
    let (last, parents) = path.split_last().context("empty configuration path")?;
    let mut table = root
        .as_table_mut()
        .context("Server configuration root is not a table")?;
    for key in parents {
        table = ensure_table(table, key)?;
    }
    table.insert((*last).into(), value);
    Ok(())
}

fn ensure_table<'a>(table: &'a mut toml::Table, key: &str) -> Result<&'a mut toml::Table> {
    table
        .entry(key)
        .or_insert_with(|| toml::Value::Table(toml::Table::new()))
        .as_table_mut()
        .with_context(|| format!("{key} is not a table"))
}

fn revision(source: &str, dotenv: &str) -> String {
    let mut hash = Sha256::new();
    hash.update(source.as_bytes());
    hash.update([0]);
    hash.update(dotenv.as_bytes());
    format!("{:x}", hash.finalize())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fixture() -> &'static str {
        include_str!("../../../config/server/desktop.toml")
    }

    fn unchanged_update(current: &ServerConfigurationView) -> ServerConfigurationUpdate {
        ServerConfigurationUpdate {
            revision: current.revision.clone(),
            local_port: current.local_port.value,
            lan: LanConfigurationUpdate {
                enabled: current.lan.mode == LanMode::Managed,
                port: current.lan.port,
                allowed_databases: current.lan.allowed_databases.clone(),
                default_database: current.lan.default_database.clone(),
            },
            performance: PerformanceConfigurationUpdate {
                prewarm_enabled: current.performance.prewarm_enabled.value,
                prewarm_lazy: current.performance.prewarm_lazy.value,
                loader_concurrency: current.performance.loader_concurrency.value,
                intermediate_data_budget_mb: current.performance.intermediate_data_budget_mb.value,
                embedding_cache_size: current.performance.embedding_cache_size.value,
                gpu_margin: current
                    .performance
                    .gpu_memory
                    .margin
                    .as_ref()
                    .map(|field| field.value),
                advanced: AdvancedInferenceUpdate {
                    max_concurrent_loads: value(&current.performance.advanced.max_concurrent_loads),
                    load_failure_cooldown_secs: value(
                        &current.performance.advanced.load_failure_cooldown_secs,
                    ),
                    load_failure_cooldown_max_secs: value(
                        &current.performance.advanced.load_failure_cooldown_max_secs,
                    ),
                    cap_fraction: value(&current.performance.advanced.cap_fraction),
                    knee_max_bucket_dispersion: value(
                        &current.performance.advanced.knee_max_bucket_dispersion,
                    ),
                    batch_sizing: value(&current.performance.advanced.batch_sizing),
                },
            },
            search_cache_enabled: current.search_cache.policy_enabled,
        }
    }

    fn value<T: Clone>(field: &Option<ConfigField<T>>) -> Option<T> {
        field.as_ref().map(|field| field.value.clone())
    }

    #[test]
    fn local_inference_follows_the_server_config() {
        let root = tempfile::tempdir().unwrap();
        let config = root.path().join("desktop.toml");
        fs::write(&config, fixture()).unwrap();
        assert!(local_inference_enabled(root.path(), &config).unwrap());
        fs::write(
            &config,
            fixture().replace("[inference_local]\nenabled = true", "[inference_local]"),
        )
        .unwrap();
        assert!(!local_inference_enabled(root.path(), &config).unwrap());
        fs::write(&config, "[inference_local]\nenabled = false\n").unwrap();
        assert!(!local_inference_enabled(root.path(), &config).unwrap());
    }

    #[test]
    fn gpu_margin_round_trips_and_leaves_other_gpus_alone() {
        let root = tempfile::tempdir().unwrap();
        let config = root.path().join("desktop.toml");
        let gpu = "[inference_local.vram.gpu.\"GPU-1\"]\nmargin = 0.3\n";
        let source = format!("{}\n{gpu}", fixture());
        fs::write(&config, &source).unwrap();
        let current = load(root.path(), &config).unwrap();
        let memory = &current.performance.gpu_memory;
        assert!(memory.local_inference);
        assert!(memory.margin.is_none());
        assert_eq!(memory.custom_gpus, 1);

        // Absent stays absent through an unrelated save.
        let mut update = unchanged_update(&current);
        update.performance.loader_concurrency += 1;
        let saved = save(root.path(), &config, Some(6342), &update).unwrap();
        assert!(saved.performance.gpu_memory.margin.is_none());
        assert!(
            !fs::read_to_string(&config)
                .unwrap()
                .contains("\nmargin = 0.25")
        );

        let mut update = unchanged_update(&saved);
        update.performance.gpu_margin = Some(0.25);
        let saved = save(root.path(), &config, Some(6342), &update).unwrap();
        assert_eq!(
            saved.performance.gpu_memory.margin.as_ref().unwrap().value,
            0.25
        );
        let parsed: toml::Value = toml::from_str(&fs::read_to_string(&config).unwrap()).unwrap();
        assert_eq!(
            lookup(&parsed, &GPU_MARGIN_PATH).and_then(toml::Value::as_float),
            Some(0.25)
        );

        // Back to the default removes the key; the per-GPU margin stays.
        let mut update = unchanged_update(&saved);
        update.performance.gpu_margin = None;
        let saved = save(root.path(), &config, Some(6342), &update).unwrap();
        assert!(saved.performance.gpu_memory.margin.is_none());
        assert_eq!(saved.performance.gpu_memory.custom_gpus, 1);
        let text = fs::read_to_string(&config).unwrap();
        assert!(text.ends_with(gpu), "{text}");
        let parsed: toml::Value = toml::from_str(&text).unwrap();
        assert!(lookup(&parsed, &GPU_MARGIN_PATH).is_none());

        let mut update = unchanged_update(&saved);
        update.performance.gpu_margin = Some(1.5);
        let error = save(root.path(), &config, Some(6342), &update).unwrap_err();
        assert!(error.to_string().contains("between 0 and 1"), "{error}");
    }

    #[test]
    fn advanced_inference_settings_round_trip_and_an_empty_one_removes_its_key() {
        let root = tempfile::tempdir().unwrap();
        let config = root.path().join("desktop.toml");
        fs::write(&config, fixture()).unwrap();
        let current = load(root.path(), &config).unwrap();
        assert!(current.performance.advanced.cap_fraction.is_none());

        let mut update = unchanged_update(&current);
        update.performance.advanced = AdvancedInferenceUpdate {
            max_concurrent_loads: Some(2),
            load_failure_cooldown_secs: Some(0),
            load_failure_cooldown_max_secs: Some(60),
            cap_fraction: Some(0.8),
            knee_max_bucket_dispersion: Some(0.3),
            batch_sizing: Some("throughput".into()),
        };
        let saved = save(root.path(), &config, Some(6342), &update).unwrap();
        let parsed: toml::Value = toml::from_str(&fs::read_to_string(&config).unwrap()).unwrap();
        for (path, value) in [
            (&MAX_LOADS_PATH[..], toml::Value::Integer(2)),
            (&COOLDOWN_PATH, toml::Value::Integer(0)),
            (&COOLDOWN_MAX_PATH, toml::Value::Integer(60)),
            (&GPU_CAP_PATH, toml::Value::Float(0.8)),
            (&NOISE_PATH, toml::Value::Float(0.3)),
            (&SIZING_PATH, toml::Value::String("throughput".into())),
        ] {
            assert_eq!(lookup(&parsed, path), Some(&value), "{path:?}");
        }

        let mut update = unchanged_update(&saved);
        update.performance.advanced.cap_fraction = Some(0.0);
        assert!(save(root.path(), &config, Some(6342), &update).is_err());
        update.performance.advanced = AdvancedInferenceUpdate {
            max_concurrent_loads: Some(2),
            ..Default::default()
        };
        save(root.path(), &config, Some(6342), &update).unwrap();
        let parsed: toml::Value = toml::from_str(&fs::read_to_string(&config).unwrap()).unwrap();
        assert!(lookup(&parsed, &MAX_LOADS_PATH).is_some(), "it stays");
        for path in [
            &COOLDOWN_PATH[..],
            &COOLDOWN_MAX_PATH,
            &GPU_CAP_PATH,
            &NOISE_PATH,
            &SIZING_PATH,
        ] {
            assert!(lookup(&parsed, path).is_none(), "{path:?}");
        }
    }

    /// The GPU memory view counts only the GPU tables that set their own
    /// margin, and its local-inference flag follows `[inference_local]
    /// enabled`.
    #[test]
    fn the_gpu_memory_view_counts_custom_margins_and_follows_local_inference() {
        let root = tempfile::tempdir().unwrap();
        let config = root.path().join("desktop.toml");
        let gpus = concat!(
            "[inference_local.vram.gpu.\"GPU-1\"]\nmargin = 0.3\n",
            "[inference_local.vram.gpu.\"GPU-2\"]\ncap_fraction = 0.5\n",
            "[inference_local.vram.gpu.\"GPU-3\"]\n",
            "[inference_local.vram.gpu.\"GPU-4\"]\nmargin = 0.1\ncap_fraction = 0.9\n",
            "[inference_local.vram.gpu.\"CPU\"]\nmargin = 0.2\n",
        );
        fs::write(&config, format!("{}\n{gpus}", fixture())).unwrap();
        let memory = load(root.path(), &config).unwrap().performance.gpu_memory;
        assert!(memory.local_inference);
        assert_eq!(memory.custom_gpus, 3, "GPU-1, GPU-4 and CPU set a margin");

        let disabled = fixture().replace("[inference_local]\nenabled = true", "[inference_local]");
        assert_ne!(
            disabled,
            fixture(),
            "the shipped file enables local inference"
        );
        fs::write(&config, format!("{disabled}\n{gpus}")).unwrap();
        let memory = load(root.path(), &config).unwrap().performance.gpu_memory;
        assert!(!memory.local_inference);
        assert_eq!(memory.custom_gpus, 3);
    }

    /// The `desktop.toml` an existing install was seeded with (the file is
    /// create-once): the shipped file without the blocks this branch added.
    fn seeded_before_vram_fixture() -> String {
        let new = fixture();
        let cut = |from: &str, to: &str| (new.find(from).unwrap(), new.find(to).unwrap());
        let (a, b) = cut("# How many models may load", "[inference_local.python_env]");
        let (c, d) = cut("# How much of each GPU", "# Backend video transcoding");
        let old = format!("{}{}{}", &new[..a], &new[b..c], &new[d..]);
        assert!(!old.contains("[inference_local.vram]"));
        old
    }

    /// An upgraded install has no `[inference_local.vram]` table: a custom
    /// margin creates it in place, and the accelerator setup saves around it.
    #[test]
    fn an_upgraded_config_takes_a_gpu_margin_and_an_accelerator() {
        let root = tempfile::tempdir().unwrap();
        let config = root.path().join("desktop.toml");
        let source = seeded_before_vram_fixture().replace(
            "${PANOPTIKON_ACCELERATOR:-auto}",
            "${PK_TEST_ACC_UPGRADE:-auto}",
        );
        fs::write(&config, &source).unwrap();
        let current = load(root.path(), &config).unwrap();
        assert!(current.performance.gpu_memory.margin.is_none());
        assert!(current.managed_python);
        assert_eq!(current.accelerator.value, "auto");

        let mut update = unchanged_update(&current);
        update.performance.gpu_margin = Some(0.25);
        let saved = save(root.path(), &config, Some(6342), &update).unwrap();
        assert_eq!(
            saved.performance.gpu_memory.margin.as_ref().unwrap().value,
            0.25
        );
        let text = fs::read_to_string(&config).unwrap();
        let parsed: toml::Value = toml::from_str(&text).unwrap();
        assert_eq!(
            lookup(&parsed, &GPU_MARGIN_PATH).and_then(toml::Value::as_float),
            Some(0.25)
        );
        // Comments and the rest of the user's file survive.
        assert!(
            text.starts_with("# Panoptikon Server configuration"),
            "{text}"
        );
        assert!(text.contains("accelerator = \"${PK_TEST_ACC_UPGRADE:-auto}\""));

        let saved = save_accelerator(root.path(), &config, &saved.revision, "cpu", "").unwrap();
        assert_eq!(saved.accelerator.value, "cpu");
        assert_eq!(
            saved.performance.gpu_memory.margin.as_ref().unwrap().value,
            0.25
        );
        assert_eq!(fs::read_to_string(&config).unwrap(), text);
        assert_eq!(
            fs::read_to_string(root.path().join(".env")).unwrap(),
            "PK_TEST_ACC_UPGRADE=\"cpu\"\n"
        );
    }

    #[test]
    fn a_written_gpu_margin_is_kept_unless_changed() {
        let root = tempfile::tempdir().unwrap();
        let config = root.path().join("desktop.toml");
        // Above the Server's clamp, and an integer: an unrelated save keeps it.
        let source = fixture().replace("# margin = 0.10", "margin = 5");
        fs::write(&config, &source).unwrap();
        let current = load(root.path(), &config).unwrap();
        assert_eq!(
            current
                .performance
                .gpu_memory
                .margin
                .as_ref()
                .unwrap()
                .value,
            5.0
        );
        let mut update = unchanged_update(&current);
        update.performance.loader_concurrency += 1;
        save(root.path(), &config, Some(6342), &update).unwrap();
        assert!(
            fs::read_to_string(&config)
                .unwrap()
                .contains("\nmargin = 5\n")
        );

        let source = fixture().replace("# margin = 0.10", "margin = \"${GPU_MARGIN:-0.1}\"");
        fs::write(&config, &source).unwrap();
        let current = load(root.path(), &config).unwrap();
        let mut update = unchanged_update(&current);
        update.performance.gpu_margin = Some(0.2);
        save(root.path(), &config, Some(6342), &update).unwrap();
        assert_eq!(fs::read_to_string(&config).unwrap(), source);
        assert_eq!(
            fs::read_to_string(root.path().join(".env")).unwrap(),
            "GPU_MARGIN=\"0.2\"\n"
        );
        let current = load(root.path(), &config).unwrap();
        let mut update = unchanged_update(&current);
        update.performance.gpu_margin = None;
        let error = save(root.path(), &config, Some(6342), &update).unwrap_err();
        assert!(error.to_string().contains("GPU_MARGIN"), "{error}");
    }

    #[test]
    fn managed_lan_round_trip_is_recognized() {
        let root = tempfile::tempdir().unwrap();
        let config = root.path().join("desktop.toml");
        fs::write(&config, fixture()).unwrap();
        let current = load(root.path(), &config).unwrap();
        assert_eq!(current.lan.mode, LanMode::Disabled);
        let update = ServerConfigurationUpdate {
            revision: current.revision,
            local_port: current.local_port.value,
            lan: LanConfigurationUpdate {
                enabled: true,
                port: 16433,
                allowed_databases: Some(vec!["private".into(), "default".into()]),
                default_database: "default".into(),
            },
            performance: PerformanceConfigurationUpdate {
                prewarm_enabled: true,
                prewarm_lazy: false,
                loader_concurrency: 4,
                intermediate_data_budget_mb: 512,
                embedding_cache_size: 8,
                gpu_margin: None,
                advanced: AdvancedInferenceUpdate::default(),
            },
            search_cache_enabled: true,
        };
        let saved = save(root.path(), &config, Some(6342), &update).unwrap();
        assert_eq!(
            saved.lan.mode,
            LanMode::Managed,
            "{:?}",
            saved.lan.explanation
        );
        assert_eq!(saved.lan.allowed_databases.unwrap(), ["default", "private"]);
        let text = fs::read_to_string(config).unwrap();
        assert!(text.starts_with("# Panoptikon Server configuration"));
    }

    #[test]
    fn environment_bound_values_update_dotenv_without_replacing_template() {
        let root = tempfile::tempdir().unwrap();
        let config = root.path().join("desktop.toml");
        let source = fixture().replace("port = 6342", "port = \"${PORT:-6342}\"");
        fs::write(&config, &source).unwrap();
        let current = load(root.path(), &config).unwrap();
        let update = ServerConfigurationUpdate {
            revision: current.revision,
            local_port: 16434,
            lan: LanConfigurationUpdate {
                enabled: false,
                port: 16435,
                allowed_databases: None,
                default_database: "default".into(),
            },
            performance: PerformanceConfigurationUpdate {
                prewarm_enabled: current.performance.prewarm_enabled.value,
                prewarm_lazy: current.performance.prewarm_lazy.value,
                loader_concurrency: current.performance.loader_concurrency.value,
                intermediate_data_budget_mb: current.performance.intermediate_data_budget_mb.value,
                embedding_cache_size: current.performance.embedding_cache_size.value,
                gpu_margin: current
                    .performance
                    .gpu_memory
                    .margin
                    .as_ref()
                    .map(|field| field.value),
                advanced: AdvancedInferenceUpdate::default(),
            },
            search_cache_enabled: current.search_cache.policy_enabled,
        };
        save(root.path(), &config, Some(6342), &update).unwrap();
        assert_eq!(fs::read_to_string(&config).unwrap(), source);
        assert_eq!(
            fs::read_to_string(root.path().join(".env")).unwrap(),
            "PORT=\"16434\"\n"
        );
    }

    #[test]
    fn search_cache_size_saves_without_touching_other_settings() {
        let root = tempfile::tempdir().unwrap();
        let config = root.path().join("desktop.toml");
        fs::write(&config, fixture()).unwrap();
        let current = load(root.path(), &config).unwrap();
        assert_eq!(current.search_cache.size_mb.value, 128, "gateway default");

        let saved = save_search_cache_size(root.path(), &config, 256).unwrap();
        assert_eq!(saved.search_cache.size_mb.value, 256);
        let text = fs::read_to_string(&config).unwrap();
        assert!(text.contains("cache_size_mb = 256"));
        assert!(text.starts_with("# Panoptikon Server configuration"));
        // The dedicated save path must leave everything else untouched.
        assert_eq!(saved.local_port.value, current.local_port.value);
        assert_eq!(saved.lan.mode, current.lan.mode);

        assert!(save_search_cache_size(root.path(), &config, 100_000).is_err());
    }

    #[test]
    fn search_cache_toggle_stamps_managed_policies_and_survives_lan_regen() {
        let root = tempfile::tempdir().unwrap();
        let config = root.path().join("desktop.toml");
        fs::write(&config, fixture()).unwrap();
        let current = load(root.path(), &config).unwrap();
        assert!(current.search_cache.policy_enabled);

        // Disable while also enabling the managed LAN endpoint: both the
        // local `desktop` policy and the regenerated `desktop_lan` policy
        // must carry the stamp.
        let mut update = unchanged_update(&current);
        update.lan = LanConfigurationUpdate {
            enabled: true,
            // Not 16437: the LAN-port availability probe binds the port, and
            // `environment_bound_lan_port_keeps_its_reference` probes 16437
            // concurrently under the parallel test runner.
            port: 16439,
            allowed_databases: None,
            default_database: "default".into(),
        };
        update.search_cache_enabled = false;
        let saved = save(root.path(), &config, Some(6342), &update).unwrap();
        assert!(!saved.search_cache.policy_enabled);
        let parsed: toml::Value = toml::from_str(&fs::read_to_string(&config).unwrap()).unwrap();
        let policies = lookup(&parsed, &["policies"])
            .and_then(toml::Value::as_array)
            .unwrap();
        for name in MANAGED_POLICIES {
            let policy = policies
                .iter()
                .find(|policy| table_name(policy) == Some(name))
                .unwrap_or_else(|| panic!("{name} policy present"));
            assert_eq!(
                lookup(policy, &["search_cache"]).and_then(toml::Value::as_bool),
                Some(false),
                "{name} policy stamped"
            );
        }
        // The stamped LAN policy still reads as Managed in the simple UI.
        assert_eq!(saved.lan.mode, LanMode::Managed);

        // Re-enabling removes the keys instead of writing `true`.
        let mut update = unchanged_update(&saved);
        update.search_cache_enabled = true;
        let saved = save(root.path(), &config, Some(6342), &update).unwrap();
        assert!(saved.search_cache.policy_enabled);
        let text = fs::read_to_string(&config).unwrap();
        assert!(!text.contains("search_cache"));
    }

    #[test]
    fn custom_lan_policy_is_read_only_in_simplified_editor() {
        let root = tempfile::tempdir().unwrap();
        let config = root.path().join("desktop.toml");
        let source = format!(
            "{}\n[[server.endpoints]]\nname='lan'\nhost='0.0.0.0'\nport=16436\n",
            fixture()
        );
        fs::write(&config, source).unwrap();
        let current = load(root.path(), &config).unwrap();
        assert_eq!(current.lan.mode, LanMode::Custom);
    }

    #[test]
    fn stale_revision_and_occupied_recovery_port_are_rejected_before_writing() {
        let root = tempfile::tempdir().unwrap();
        let config = root.path().join("desktop.toml");
        fs::write(&config, fixture()).unwrap();
        let current = load(root.path(), &config).unwrap();
        let update = unchanged_update(&current);
        fs::write(&config, format!("{}\n# external edit\n", fixture())).unwrap();
        let error = save(root.path(), &config, Some(6342), &update)
            .unwrap_err()
            .to_string();
        assert!(error.contains("changed on disk"), "{error}");

        fs::write(&config, fixture()).unwrap();
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        let occupied = listener.local_addr().unwrap().port();
        let current = load(root.path(), &config).unwrap();
        let mut update = unchanged_update(&current);
        update.local_port = occupied;
        let error = save(root.path(), &config, None, &update)
            .unwrap_err()
            .to_string();
        assert!(error.contains("unavailable"), "{error}");
        assert_eq!(fs::read_to_string(config).unwrap(), fixture());
    }

    #[test]
    fn accelerator_choices_and_config_do_not_expose_unrelated_values() {
        let root = tempfile::tempdir().unwrap();
        let config = root.path().join("desktop.toml");
        let source = fixture().replace("${PANOPTIKON_ACCELERATOR:-auto}", "${PK_TEST_OTHER}");
        fs::write(&config, source).unwrap();
        fs::write(root.path().join(".env"), "PK_TEST_OTHER=unrelated").unwrap();
        let view = load(root.path(), &config).unwrap();
        assert!(view.accelerator.value.is_empty());
        assert!(view.accelerator_choices.contains(&"auto"));
        assert_eq!(
            view.accelerator_choices.contains(&"rocm"),
            cfg!(all(target_os = "linux", target_arch = "x86_64"))
        );
        assert_eq!(
            view.accelerator_choices.contains(&"mps"),
            cfg!(all(target_os = "macos", target_arch = "aarch64"))
        );
        assert!(save_accelerator(root.path(), &config, &view.revision, "cpu", "10.3.0").is_err());
    }

    #[test]
    fn accelerator_view_reads_toml_and_managed_dotenv_only() {
        let root = tempfile::tempdir().unwrap();
        let config = root.path().join("desktop.toml");
        let source = fixture().replace(
            "${PANOPTIKON_ACCELERATOR:-auto}",
            "${PK_TEST_ACC_VIEW:-auto}",
        );
        fs::write(&config, &source).unwrap();
        let current = load(root.path(), &config).unwrap();
        assert_eq!(current.accelerator.value, "auto");
        assert!(matches!(
            &current.accelerator.source,
            ConfigFieldSource::Environment { variable } if variable == "PK_TEST_ACC_VIEW"
        ));
        assert_eq!(current.gfx_override, "");
        assert!(current.managed_python);

        fs::write(
            root.path().join(".env"),
            "# keep\nPK_TEST_ACC_VIEW=cpu\nHSA_OVERRIDE_GFX_VERSION=10.3.0\n",
        )
        .unwrap();
        let current = load(root.path(), &config).unwrap();
        assert_eq!(current.accelerator.value, "cpu");
        assert_eq!(current.gfx_override, "10.3.0");

        for unmanaged in [
            source.replace(
                "[inference_local]\nenabled = true",
                "[inference_local]\nenabled = false",
            ),
            source.replace("# auto_setup = true", "auto_setup = false"),
            source.replace(
                "[inference_local]\nenabled = true",
                "[inference_local]\nenabled = true\npython = \"/usr/bin/python3\"",
            ),
            source.replace(
                "# auto_setup = true",
                "auto_setup = \"${PK_TEST_UNSET_AUTO}\"",
            ),
        ] {
            assert_ne!(unmanaged, source);
            fs::write(&config, &unmanaged).unwrap();
            let current = load(root.path(), &config).unwrap();
            assert!(!current.managed_python, "{unmanaged}");
            let error =
                save_accelerator(root.path(), &config, &current.revision, "cpu", "").unwrap_err();
            assert!(error.to_string().contains("not managed"), "{error}");
        }
    }

    #[test]
    fn accelerator_save_writes_bound_variable_and_preserves_the_rest() {
        let root = tempfile::tempdir().unwrap();
        let config = root.path().join("desktop.toml");
        let source = fixture().replace(
            "${PANOPTIKON_ACCELERATOR:-auto}",
            "${PK_TEST_ACC_BOUND:-auto}",
        );
        fs::write(&config, &source).unwrap();
        fs::write(root.path().join(".env"), "# comment\nOTHER=1\n").unwrap();
        let current = load(root.path(), &config).unwrap();
        let saved = save_accelerator(root.path(), &config, &current.revision, "cpu", "").unwrap();
        assert_eq!(saved.accelerator.value, "cpu");
        assert_eq!(fs::read_to_string(&config).unwrap(), source);
        assert_eq!(
            fs::read_to_string(root.path().join(".env")).unwrap(),
            "# comment\nOTHER=1\nPK_TEST_ACC_BOUND=\"cpu\"\n"
        );

        // A stale revision writes nothing.
        let error =
            save_accelerator(root.path(), &config, &current.revision, "auto", "").unwrap_err();
        assert!(error.to_string().contains("changed on disk"), "{error}");

        // Invalid inputs are rejected before anything is read.
        for bad in ["", "AUTO", "cu128", "rocm6"] {
            assert!(save_accelerator(root.path(), &config, &saved.revision, bad, "").is_err());
        }
        for bad in [
            "10.3",
            "10.3.0.1",
            "a.b.c",
            "10.3.0;rm",
            "1000.0.0",
            "-1.0.0",
        ] {
            let error =
                save_accelerator(root.path(), &config, &saved.revision, "auto", bad).unwrap_err();
            assert!(error.to_string().contains("GFX"), "{bad}: {error}");
        }
        if !cfg!(target_os = "macos") {
            assert!(save_accelerator(root.path(), &config, &saved.revision, "mps", "").is_err());
        }

        // An ordinary save still works and keeps the accelerator.
        let mut update = unchanged_update(&saved);
        update.performance.loader_concurrency += 1;
        let saved = save(root.path(), &config, Some(6342), &update).unwrap();
        assert_eq!(saved.accelerator.value, "cpu");
    }

    #[test]
    fn accelerator_save_writes_literal_or_inserts_missing_key() {
        let root = tempfile::tempdir().unwrap();
        let config = root.path().join("desktop.toml");
        let source = fixture().replace("\"${PANOPTIKON_ACCELERATOR:-auto}\"", "\"auto\"");
        fs::write(&config, &source).unwrap();
        let current = load(root.path(), &config).unwrap();
        let saved = save_accelerator(root.path(), &config, &current.revision, "cpu", "").unwrap();
        assert_eq!(saved.accelerator.value, "cpu");
        let text = fs::read_to_string(&config).unwrap();
        assert_eq!(
            text,
            source.replace("accelerator = \"auto\"", "accelerator = \"cpu\"")
        );
        assert!(!root.path().join(".env").exists());

        let source = fixture().replace("accelerator = \"${PANOPTIKON_ACCELERATOR:-auto}\"", "");
        fs::write(&config, &source).unwrap();
        let current = load(root.path(), &config).unwrap();
        assert_eq!(current.accelerator.value, "auto");
        let saved = save_accelerator(root.path(), &config, &current.revision, "cpu", "").unwrap();
        assert_eq!(saved.accelerator.value, "cpu");
        assert!(
            fs::read_to_string(&config)
                .unwrap()
                .starts_with("# Panoptikon Server configuration")
        );
    }

    #[test]
    fn accelerator_save_rejects_unsafe_aliases() {
        let root = tempfile::tempdir().unwrap();
        let config = root.path().join("desktop.toml");
        for source in [
            // The variable also binds another setting.
            fixture()
                .replace(
                    "${PANOPTIKON_ACCELERATOR:-auto}",
                    "${PK_TEST_ACC_ALIAS:-auto}",
                )
                .replace("port = 6342", "port = \"${PK_TEST_ACC_ALIAS:-6342}\""),
            // Bound to the GFX override itself.
            fixture().replace(
                "${PANOPTIKON_ACCELERATOR:-auto}",
                "${HSA_OVERRIDE_GFX_VERSION:-auto}",
            ),
            // A partial template.
            fixture().replace(
                "${PANOPTIKON_ACCELERATOR:-auto}",
                "${PK_TEST_ACC_ALIAS:-au}to",
            ),
        ] {
            fs::write(&config, &source).unwrap();
            let current = load(root.path(), &config).unwrap();
            assert!(
                save_accelerator(root.path(), &config, &current.revision, "cpu", "").is_err(),
                "{source}"
            );
            assert_eq!(fs::read_to_string(&config).unwrap(), source);
            assert!(!root.path().join(".env").exists());
        }
    }

    #[cfg(all(target_os = "linux", target_arch = "x86_64"))]
    #[test]
    fn gfx_override_is_set_and_cleared_in_dotenv() {
        if std::env::var_os(GFX_OVERRIDE_VARIABLE).is_some() {
            return;
        }
        let root = tempfile::tempdir().unwrap();
        let config = root.path().join("desktop.toml");
        let source = fixture().replace(
            "${PANOPTIKON_ACCELERATOR:-auto}",
            "${PK_TEST_ACC_GFX:-auto}",
        );
        fs::write(&config, &source).unwrap();
        fs::write(root.path().join(".env"), "# comment\nOTHER=1\n").unwrap();
        let current = load(root.path(), &config).unwrap();
        let saved =
            save_accelerator(root.path(), &config, &current.revision, "rocm", " 10.3.0 ").unwrap();
        assert_eq!(saved.gfx_override, "10.3.0");
        assert_eq!(saved.accelerator.value, "rocm");
        let dotenv = fs::read_to_string(root.path().join(".env")).unwrap();
        assert!(dotenv.starts_with("# comment\nOTHER=1\n"), "{dotenv}");
        assert!(
            dotenv.contains("HSA_OVERRIDE_GFX_VERSION=\"10.3.0\""),
            "{dotenv}"
        );

        let saved = save_accelerator(root.path(), &config, &saved.revision, "rocm", "").unwrap();
        assert_eq!(saved.gfx_override, "");
        assert_eq!(
            fs::read_to_string(root.path().join(".env")).unwrap(),
            "# comment\nOTHER=1\nPK_TEST_ACC_GFX=\"rocm\"\n"
        );
        assert_eq!(fs::read_to_string(&config).unwrap(), source);

        // A TOML setting bound to the override variable blocks changing it.
        let aliased = source.replace(
            "port = 6342",
            "port = \"${HSA_OVERRIDE_GFX_VERSION:-6342}\"",
        );
        fs::write(&config, &aliased).unwrap();
        let current = load(root.path(), &config).unwrap();
        assert!(
            save_accelerator(root.path(), &config, &current.revision, "rocm", "11.0.0").is_err()
        );
    }

    #[test]
    fn environment_bound_lan_port_keeps_its_reference() {
        let root = tempfile::tempdir().unwrap();
        let config = root.path().join("desktop.toml");
        fs::write(&config, fixture()).unwrap();
        let current = load(root.path(), &config).unwrap();
        let mut update = unchanged_update(&current);
        update.lan = LanConfigurationUpdate {
            enabled: true,
            port: 16437,
            allowed_databases: None,
            default_database: "default".into(),
        };
        save(root.path(), &config, Some(6342), &update).unwrap();
        let source = fs::read_to_string(&config)
            .unwrap()
            .replace("port = 16437", "port = \"${LAN_PORT:-16437}\"");
        fs::write(&config, &source).unwrap();
        let current = load(root.path(), &config).unwrap();
        let mut update = unchanged_update(&current);
        update.lan.port = 16438;
        save(root.path(), &config, Some(6342), &update).unwrap();
        assert_eq!(fs::read_to_string(&config).unwrap(), source);
        assert_eq!(
            fs::read_to_string(root.path().join(".env")).unwrap(),
            "LAN_PORT=\"16438\"\n"
        );
    }
}
