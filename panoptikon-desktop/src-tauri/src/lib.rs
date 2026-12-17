mod host_env;
mod host_open;
mod lifecycle;
mod paths;
mod relay;
mod server_config;
mod settings;
mod share_cache;
mod supervisor;
mod sysmem_notice;
mod updates;

use crate::{
    lifecycle::{ActivationIntent, LifecycleState, activation_intent},
    paths::DesktopPaths,
    relay::{PathMapping, RelayAction, RelayHandle, RelayState},
    settings::SettingsDocument,
    supervisor::{StatusSnapshot, Supervisor},
};
use serde::{Deserialize, Serialize};
use std::{
    panic::AssertUnwindSafe,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};
use tauri::{
    AppHandle, Emitter as _, Listener as _, Manager as _, WebviewUrl, WebviewWindow,
    WebviewWindowBuilder,
    menu::{CheckMenuItem, MenuBuilder, MenuItem},
    tray::TrayIconBuilder,
};
use tauri_plugin_autostart::ManagerExt as _;
use tauri_plugin_dialog::DialogExt;
use tauri_plugin_opener::OpenerExt as _;
use tokio::sync::Mutex;
use uuid::Uuid;

const DEV_IDENTIFIER: &str = "app.panoptikon.desktop.dev";
const PROD_SERVER_CONFIG: &str = "config/server/desktop.toml";
const DEV_SERVER_CONFIG: &str = "config/server/desktop-dev.toml";
const PROD_SERVER_PORT: u16 = 6342;
const DEV_SERVER_PORT: u16 = 16342;
const SETUP_WINDOW_WIDTH: f64 = 1200.0;
const SETUP_WINDOW_HEIGHT: f64 = 800.0;

/// Set at compile time by packagers whose installs are updated through the
/// package manager (the Nix package sets it). The in-app updater cannot
/// replace such an install, so it stays off.
const PACKAGE_MANAGED_UPDATES: bool = option_env!("PANOPTIKON_PACKAGE_MANAGED_UPDATES").is_some();

pub(crate) fn updates_disabled(app: &AppHandle) -> bool {
    PACKAGE_MANAGED_UPDATES || cfg!(debug_assertions) || app.config().identifier == DEV_IDENTIFIER
}

/// Why updates are off, as (tray label, full sentence). Only meaningful when
/// `updates_disabled` is true.
pub(crate) fn updates_disabled_text() -> (&'static str, &'static str) {
    disabled_text(PACKAGE_MANAGED_UPDATES)
}

fn disabled_text(package_managed: bool) -> (&'static str, &'static str) {
    if package_managed {
        (
            "Updates managed by package manager",
            "Updates for this installation come from your package manager",
        )
    } else {
        (
            "Updates disabled (development build)",
            "Update checks are disabled in development builds",
        )
    }
}

struct RuntimeState {
    relay_handle: Mutex<Option<RelayHandle>>,
    tray: Mutex<Option<TrayUi>>,
    startup_warnings: Vec<String>,
    pending_open: AtomicBool,
    interactive_startup_seen: AtomicBool,
    automated_setup_seen: AtomicBool,
    automated_setup_failed: AtomicBool,
    setup_start_notified: AtomicBool,
    setup_completion_notified: AtomicBool,
    startup_activity: Mutex<Option<String>>,
    setup_failure: Mutex<Option<String>>,
    shutdown: ShutdownGate,
    /// Dropped on `RunEvent::Exit` so the non-blocking log appender flushes.
    log_guard: std::sync::Mutex<Option<tracing_appender::non_blocking::WorkerGuard>>,
}

/// One supervised shutdown per process, whichever path ends it. A
/// host-initiated exit (⌘Q, Dock → Quit) cannot be intercepted and surfaces
/// only as `RunEvent::Exit` on the main thread, so that arm runs the shutdown
/// blocking; UI updates, which wait on the main thread, are skipped meanwhile.
struct ShutdownGate {
    started: AtomicBool,
    main_thread_parked: AtomicBool,
}

impl ShutdownGate {
    fn new() -> Self {
        Self {
            started: AtomicBool::new(false),
            main_thread_parked: AtomicBool::new(false),
        }
    }

    /// True for the first caller only; later callers must skip the shutdown.
    fn begin(&self) -> bool {
        !self.started.swap(true, Ordering::AcqRel)
    }

    fn park_main_thread(&self) {
        self.main_thread_parked.store(true, Ordering::Release);
    }

    /// False while the main thread is blocked inside `RunEvent::Exit`.
    fn ui_reachable(&self) -> bool {
        !self.main_thread_parked.load(Ordering::Acquire)
    }
}

struct TrayUi {
    status: MenuItem<tauri::Wry>,
    restart: MenuItem<tauri::Wry>,
    local: CheckMenuItem<tauri::Wry>,
    autostart: CheckMenuItem<tauri::Wry>,
    updates: MenuItem<tauri::Wry>,
}

/// PYTHONPATH with the entries under `appdir` dropped: `None` when the
/// value has no such entries (leave it alone), `Some(None)` when nothing
/// survives (remove the variable), `Some(Some(v))` otherwise. A poisoned
/// value also sheds its empty segments — Python reads those as "add cwd to
/// sys.path" and they come from the launcher's blind `:$PYTHONPATH`
/// concatenation over an unset variable, not from the user.
#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
fn pythonpath_without_appdir(path: &str, appdir: &std::path::Path) -> Option<Option<String>> {
    let (dropped, kept): (Vec<&str>, Vec<&str>) = path
        .split(':')
        .partition(|entry| std::path::Path::new(entry).starts_with(appdir));
    if dropped.is_empty() {
        return None;
    }
    let kept: Vec<&str> = kept.into_iter().filter(|entry| !entry.is_empty()).collect();
    if kept.is_empty() {
        Some(None)
    } else {
        Some(Some(kept.join(":")))
    }
}

/// The AppImage AppRun script exports PYTHONHOME and PYTHONPATH pointing
/// into the transient /tmp mount whether or not Python is bundled (it
/// isn't). Every Python the sidecar later spawns — uv build backends, the
/// managed venv, inferio workers — inherits them and dies before main with
/// "init_fs_encoding: ... No module named 'encodings'". Strip the poisoned
/// entries here, before anything else can spawn a child; values that do not
/// point into the mount (user-set) are kept.
#[cfg(target_os = "linux")]
fn scrub_appimage_python_env() {
    use std::path::Path;
    let Some(appdir) = std::env::var_os("APPDIR") else {
        return;
    };
    let appdir = std::path::PathBuf::from(appdir);
    if let Ok(home) = std::env::var("PYTHONHOME")
        && Path::new(&home).starts_with(&appdir)
    {
        // SAFETY: called from `run()` before the Tauri builder starts any
        // thread; the process is still single-threaded.
        unsafe { std::env::remove_var("PYTHONHOME") };
    }
    if let Ok(path) = std::env::var("PYTHONPATH")
        && let Some(scrubbed) = pythonpath_without_appdir(&path, &appdir)
    {
        // SAFETY: as above — still single-threaded.
        unsafe {
            match scrubbed {
                None => std::env::remove_var("PYTHONPATH"),
                Some(value) => std::env::set_var("PYTHONPATH", value),
            }
        }
    }
}

pub fn run() {
    #[cfg(target_os = "linux")]
    scrub_appimage_python_env();
    let builder = tauri::Builder::default()
        // Normative ordering: a secondary instance must exit before any
        // path, logging, tray, Relay, updater, or sidecar state is created.
        .plugin(tauri_plugin_single_instance::init(|app, args, _cwd| {
            route_activation(app.clone(), activation_intent(&args));
        }))
        .plugin(tauri_plugin_shell::init())
        .plugin(tauri_plugin_dialog::init())
        .plugin(tauri_plugin_opener::init())
        .plugin(tauri_plugin_autostart::init(
            tauri_plugin_autostart::MacosLauncher::LaunchAgent,
            Some(vec!["--background"]),
        ))
        .plugin(tauri_plugin_updater::Builder::new().build())
        .on_window_event(|_window, _event| {
            #[cfg(target_os = "macos")]
            if matches!(_event, tauri::WindowEvent::Destroyed) {
                schedule_macos_activation_policy_sync(_window.app_handle().clone());
            }
        })
        .invoke_handler(tauri::generate_handler![
            get_status, get_startup_warnings, open_action_command, open_setup_command, restart_server, set_local_server_enabled,
            set_start_at_login, open_known_folder, log_tail, choose_scan_folders, open_panoptikon_page,
            relay_status, relay_pending, relay_pairing_progress, close_relay_pairing_window,
            relay_approve, relay_reject, choose_relay_pairing_folder, relay_revoke,
            relay_set_mappings, relay_mapping_pending, relay_resolve_mapping, relay_mapping_preview,
            choose_relay_folder, choose_relay_mapping_folder, close_relay_mapping_window,
            file_action_commands, set_file_action_commands,
            choose_file_action_application, choose_file_action_test_file, test_file_action,
            get_server_configuration, set_server_configuration, setup_accelerator,
            get_search_cache_stats, clear_search_result_cache, set_search_cache_size,
            set_relay_enabled, set_share_cache_max_bytes, clear_share_cache,
            updates::get_update_state, updates::check_for_updates,
            updates::open_update_window, updates::close_update_window,
            updates::open_update_link, updates::set_automatic_update_checks,
            updates::schedule_update_reminder, updates::snooze_update_ribbon,
            updates::dismiss_update_ribbon, updates::install_update,
            quit_desktop
        ])
        .setup(|app| {
            let development = app.config().identifier == DEV_IDENTIFIER;
            let (server_config, default_port) = if development {
                (DEV_SERVER_CONFIG, DEV_SERVER_PORT)
            } else {
                (PROD_SERVER_CONFIG, PROD_SERVER_PORT)
            };
            let resolver = app.path();
            let paths = DesktopPaths::new(
                resolver.app_config_dir()?,
                resolver.app_local_data_dir()?,
                resolver.app_log_dir()?,
            );
            paths.ensure_shell_dirs()?;
            let log_guard = init_logging(&paths)?;
            let mut startup_warnings = Vec::new();
            let settings = match SettingsDocument::load(&paths) {
                Ok(settings) => settings,
                Err(error) => {
                    startup_warnings.push(error.to_string());
                    SettingsDocument::defaults(paths.desktop_settings.clone())?
                }
            };
            let relay_config = match relay::load_config(&paths.relay_settings, development, &mut startup_warnings) {
                Ok(config) => config,
                Err(error) => {
                    startup_warnings.push(error.to_string());
                    relay::RelayConfig::desktop_default(development)
                }
            };
            let supervisor = Arc::new(Supervisor::new(
                paths.clone(),
                settings,
                server_config,
                default_port,
            ));
            let opener = app.handle().clone();
            let action_handler = Arc::new(move |action: RelayAction, path: std::path::PathBuf, command: relay::CommandSpec| {
                if !command.program.trim().is_empty() || !command.shell_command.trim().is_empty() {
                    return execute_file_action_command(&command, &path, action);
                }
                match action {
                    RelayAction::OpenFile => host_open::open_path(&opener, &path)?,
                    RelayAction::RevealInFolder => opener.opener().reveal_item_in_dir(path)?,
                    RelayAction::CopyToClipboard => copy_files_to_clipboard_on_host(&opener, &path)?,
                }
                Ok(())
            });
            let pairing_attention_app = app.handle().clone();
            let pairing_attention_handler = Arc::new(move || {
                if let Err(error) = show_relay_pairing_window(&pairing_attention_app, true) {
                    tracing::warn!(%error, "failed to show Relay pairing window");
                }
            });
            let mapping_attention_app = app.handle().clone();
            let mapping_attention_handler = Arc::new(move || {
                if let Err(error) = show_relay_mapping_window(&mapping_attention_app, true) {
                    tracing::warn!(%error, "failed to show Relay mapping window");
                }
            });
            let relay_state = Arc::new(RelayState::new(
                relay_config,
                paths.relay_settings.clone(),
                paths.share_cache.clone(),
                action_handler,
                pairing_attention_handler,
                mapping_attention_handler,
            ));
            app.manage(supervisor.clone());
            app.manage(relay_state.clone());
            app.manage(Arc::new(updates::UpdateCoordinator::new()));
            updates::initialize_bridge(app)?;
            if let Err(error) = tauri::async_runtime::block_on(async {
                app.state::<Arc<updates::UpdateCoordinator>>()
                    .normalize_installed_version(app.handle())
                    .await
            }) {
                // Updater bookkeeping must never prevent the application from
                // starting. A later check can repair the persisted state.
                tracing::warn!(%error, "failed to normalize Desktop update state");
            }
            let has_startup_warnings = !startup_warnings.is_empty();
            app.manage(RuntimeState {
                relay_handle: Mutex::new(None),
                tray: Mutex::new(None),
                startup_warnings,
                pending_open: AtomicBool::new(false),
                interactive_startup_seen: AtomicBool::new(false),
                automated_setup_seen: AtomicBool::new(false),
                automated_setup_failed: AtomicBool::new(false),
                setup_start_notified: AtomicBool::new(false),
                setup_completion_notified: AtomicBool::new(false),
                startup_activity: Mutex::new(None),
                setup_failure: Mutex::new(None),
                shutdown: ShutdownGate::new(),
                log_guard: std::sync::Mutex::new(Some(log_guard)),
            });
            let restart_app = app.handle().clone();
            app.listen("desktop-internal-restart", move |_| {
                let restart_app = restart_app.clone();
                tauri::async_runtime::spawn(async move {
                    if let Err(error) = Supervisor::start(restart_app.clone()).await {
                        restart_app.state::<Arc<Supervisor>>().set_state(&restart_app, LifecycleState::Failed(error.to_string())).await;
                        notify_startup_result(&restart_app, false).await;
                        if restart_app.state::<RuntimeState>().pending_open.load(Ordering::Acquire) {
                            let _ = show_launch_window(&restart_app, true);
                        }
                    }
                });
            });

            let tray_result = std::panic::catch_unwind(AssertUnwindSafe(|| create_tray(app.handle())));
            match tray_result {
                Ok(Ok(tray)) => {
                    let runtime = app.state::<RuntimeState>();
                    tauri::async_runtime::block_on(async { *runtime.tray.lock().await = Some(tray); });
                    sync_macos_activation_policy(app.handle());
                }
                Ok(Err(error)) => {
                    tracing::error!(%error, "tray initialization failed; using visible control fallback");
                    show_control_window(app.handle(), true)?;
                }
                Err(_) => {
                    tracing::error!("tray backend panicked; using visible control fallback");
                    show_control_window(app.handle(), true)?;
                }
            }
            if has_startup_warnings {
                show_control_window(app.handle(), true)?;
            }

            let relay_app = app.handle().clone();
            tauri::async_runtime::spawn(async move {
                if relay_state.config().await.enabled {
                    match relay::start(relay_state).await {
                        Ok(handle) => *relay_app.state::<RuntimeState>().relay_handle.lock().await = Some(handle),
                        Err(error) => {
                            supervisor.set_state(&relay_app, LifecycleState::Failed(format!("Relay startup failed: {error}"))).await;
                            let _ = show_control_window(&relay_app, true);
                        }
                    }
                }
            });
            let start_app = app.handle().clone();
            tauri::async_runtime::spawn(async move {
                if let Err(error) = Supervisor::start(start_app.clone()).await {
                    start_app.state::<Arc<Supervisor>>().set_state(&start_app, LifecycleState::Failed(error.to_string())).await;
                    notify_startup_result(&start_app, false).await;
                    if start_app.state::<RuntimeState>().pending_open.load(Ordering::Acquire) {
                        let _ = show_launch_window(&start_app, true);
                    }
                }
            });
            updates::start(app.handle().clone());
            let intent = activation_intent(&std::env::args().collect::<Vec<_>>());
            if intent == ActivationIntent::Open { route_activation(app.handle().clone(), intent); }
            Ok(())
        });

    let app = builder
        .build(tauri::generate_context!())
        .expect("error while building Panoptikon Desktop");
    app.run(|app, event| {
        // Only the macOS-only Reopen arm below reads `app`.
        #[cfg(not(target_os = "macos"))]
        let _ = &app;
        match event {
            #[cfg(target_os = "macos")]
            tauri::RunEvent::Reopen {
                has_visible_windows: false,
                ..
            } => {
                // Launch Services sends a native reopen request when the user
                // clicks a pinned Dock icon for an already-running app. It
                // does not start a secondary process, so the single-instance
                // callback never sees this activation.
                route_activation(app.clone(), ActivationIntent::Open);

                // Reconcile after the native activation has completed. When
                // Open needs a bundled window, show_desktop_window promotes
                // us back to Regular; the usual browser path has no bundled
                // window and must leave the tray process as an Accessory.
                schedule_macos_activation_policy_sync(app.clone());
            }
            tauri::RunEvent::ExitRequested {
                code: None, api, ..
            } => {
                // Closing the last webview must not terminate the tray process.
                // Explicit Quit and updater restart requests carry an exit code
                // and are therefore allowed through.
                api.prevent_exit();
            }
            tauri::RunEvent::Exit => on_exit(app),
            _ => {}
        }
    });
}

/// The last callback before exit, on the main thread: the only place a
/// host-initiated exit can stop the Relay and the Server sidecar.
fn on_exit(app: &AppHandle) {
    let Some(runtime) = app.try_state::<RuntimeState>() else {
        return;
    };
    runtime.shutdown.park_main_thread();
    tauri::async_runtime::block_on(supervised_shutdown(app, "the host"));
    tracing::info!(target: "panoptikon_desktop", "Desktop shell exiting");
    if let Some(guard) = runtime
        .log_guard
        .lock()
        .ok()
        .and_then(|mut guard| guard.take())
    {
        drop(guard);
    }
}

fn init_logging(
    paths: &DesktopPaths,
) -> anyhow::Result<tracing_appender::non_blocking::WorkerGuard> {
    let appender = tracing_appender::rolling::daily(&paths.log_dir, "panoptikon-desktop.log");
    let (writer, guard) = tracing_appender::non_blocking(appender);
    use tracing_subscriber::prelude::*;
    let subscriber = tracing_subscriber::registry()
        .with(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()),
        )
        .with(
            tracing_subscriber::fmt::layer()
                .with_ansi(false)
                .with_writer(writer),
        );
    let _ = subscriber.try_init();
    Ok(guard)
}

#[cfg(any(target_os = "macos", test))]
fn should_use_macos_accessory_policy(tray_available: bool, any_window_visible: bool) -> bool {
    tray_available && !any_window_visible
}

#[cfg(target_os = "macos")]
fn sync_macos_activation_policy(app: &AppHandle) {
    let any_window_visible = app
        .webview_windows()
        .values()
        .any(|window| window.is_visible().unwrap_or(false));
    let tray_available = app.tray_by_id("panoptikon-desktop").is_some();
    let policy = if should_use_macos_accessory_policy(tray_available, any_window_visible) {
        tauri::ActivationPolicy::Accessory
    } else {
        tauri::ActivationPolicy::Regular
    };
    if let Err(error) = app.set_activation_policy(policy) {
        tracing::warn!(%error, "failed to update macOS activation policy");
    }
}

#[cfg(not(target_os = "macos"))]
fn sync_macos_activation_policy(_app: &AppHandle) {}

#[cfg(target_os = "macos")]
fn schedule_macos_activation_policy_sync(app: AppHandle) {
    tauri::async_runtime::spawn(async move {
        // A Destroyed event can arrive before Tauri removes the window from
        // the application manager. Reconcile on the next executor turn so
        // visibility is derived from the post-destruction window set.
        tokio::task::yield_now().await;
        sync_macos_activation_policy(&app);
    });
}

fn show_desktop_window(window: &WebviewWindow, focus: bool) -> tauri::Result<()> {
    #[cfg(target_os = "macos")]
    if let Err(error) = window
        .app_handle()
        .set_activation_policy(tauri::ActivationPolicy::Regular)
    {
        tracing::warn!(%error, "failed to show Panoptikon in the macOS Dock");
    }
    window.show()?;
    if focus {
        window.unminimize()?;
        window.set_focus()?;
    }
    Ok(())
}

pub(crate) fn hide_desktop_window(window: &WebviewWindow) -> tauri::Result<()> {
    window.hide()?;
    sync_macos_activation_policy(window.app_handle());
    Ok(())
}

fn create_tray(app: &AppHandle) -> tauri::Result<TrayUi> {
    let status = MenuItem::with_id(app, "status", "Status: Installing", false, None::<&str>)?;
    let restart = MenuItem::with_id(app, "restart", "Restart Panoptikon", true, None::<&str>)?;
    let (local_enabled, update_target) = tauri::async_runtime::block_on(async {
        let supervisor = app.state::<Arc<Supervisor>>();
        let settings = supervisor.settings.lock().await;
        (
            settings.typed.local_server.enabled,
            settings.typed.updates.latest_version.clone(),
        )
    });
    let autostart_enabled = app.autolaunch().is_enabled().unwrap_or(false);
    let updates_disabled = updates_disabled(app);
    let local = CheckMenuItem::with_id(
        app,
        "local",
        "Run Local Panoptikon",
        true,
        local_enabled,
        None::<&str>,
    )?;
    let autostart = CheckMenuItem::with_id(
        app,
        "autostart",
        "Start Panoptikon automatically",
        true,
        autostart_enabled,
        None::<&str>,
    )?;
    let updates = MenuItem::with_id(
        app,
        "updates",
        update_menu_label(update_target.as_deref(), updates_disabled),
        !updates_disabled,
        None::<&str>,
    )?;
    let menu = MenuBuilder::new(app)
        .text("open", "Open Panoptikon")
        .item(&status)
        .separator()
        .item(&restart)
        .item(&local)
        .text("settings", "Settings…")
        .text("logs", "View Logs")
        .text("data", "Open Data Folder")
        .item(&updates)
        .separator()
        .item(&autostart)
        .text("quit", "Quit Panoptikon")
        .build()?;
    let mut tray = TrayIconBuilder::with_id("panoptikon-desktop")
        .menu(&menu)
        .tooltip("Panoptikon Desktop");
    if let Some(icon) = app.default_window_icon().cloned() {
        tray = tray.icon(icon);
    }
    tray.on_menu_event(|app, event| match event.id().as_ref() {
        "open" => route_activation(app.clone(), ActivationIntent::Open),
        "restart" => {
            let app = app.clone();
            tauri::async_runtime::spawn(async move {
                if let Err(error) = Supervisor::restart(app.clone()).await {
                    app.state::<Arc<Supervisor>>()
                        .set_state(&app, LifecycleState::Failed(error.to_string()))
                        .await;
                    notify_startup_result(&app, false).await;
                }
            });
        }
        "local" => {
            let app = app.clone();
            tauri::async_runtime::spawn(async move {
                let was_enabled = app
                    .state::<Arc<Supervisor>>()
                    .settings
                    .lock()
                    .await
                    .typed
                    .local_server
                    .enabled;
                if was_enabled {
                    // The tray cannot present the same explicit confirmation
                    // as the bundled control UI. Restore its checkmark and
                    // route the user to the confirmed disable action there.
                    if let Some(tray) = app.state::<RuntimeState>().tray.lock().await.as_ref() {
                        let _ = tray.local.set_checked(true);
                    }
                    let _ = show_control_window(&app, true);
                } else {
                    let _ = set_local_enabled_inner(app, true, true).await;
                }
            });
        }
        "settings" => {
            let _ = show_control_window(app, true);
        }
        "logs" => {
            let _ = open_folder(app, "logs");
        }
        "data" => {
            let _ = open_folder(app, "server_root");
        }
        "updates" => {
            let app = app.clone();
            tauri::async_runtime::spawn(async move {
                let coordinator = app
                    .state::<Arc<updates::UpdateCoordinator>>()
                    .inner()
                    .clone();
                let known = coordinator.view(&app).await.available;
                if updates::show_update_window(&app, true).is_ok() && !known {
                    let _ = coordinator.check(&app, updates::CheckReason::Manual).await;
                }
            });
        }
        "autostart" => {
            let app = app.clone();
            tauri::async_runtime::spawn(async move {
                let enabled = !app.autolaunch().is_enabled().unwrap_or(false);
                let _ = set_autostart_inner(&app, enabled).await;
            });
        }
        "quit" => {
            let app = app.clone();
            tauri::async_runtime::spawn(async move {
                quit_inner(app, "the tray menu").await;
            });
        }
        _ => {}
    })
    .build(app)?;
    Ok(TrayUi {
        status,
        restart,
        local,
        autostart,
        updates,
    })
}

pub(crate) async fn update_update_tray(app: &AppHandle) {
    let target = {
        let supervisor = app.state::<Arc<Supervisor>>();
        supervisor
            .settings
            .lock()
            .await
            .typed
            .updates
            .latest_version
            .clone()
    };
    if let Some(tray) = app.state::<RuntimeState>().tray.lock().await.as_ref() {
        let disabled = updates_disabled(app);
        let _ = tray
            .updates
            .set_text(update_menu_label(target.as_deref(), disabled));
        let _ = tray.updates.set_enabled(!disabled);
    }
}

fn update_menu_label(target: Option<&str>, updates_disabled: bool) -> String {
    if updates_disabled {
        return updates_disabled_text().0.into();
    }
    target
        .map(|version| format!("Update to {version}…"))
        .unwrap_or_else(|| "Check for Updates…".into())
}

pub(crate) async fn update_tray(app: &AppHandle, state: &LifecycleState) {
    if let Some(tray) = app.state::<RuntimeState>().tray.lock().await.as_ref() {
        let _ = tray.status.set_text(format!("Status: {}", state.label()));
        let _ = tray.restart.set_enabled(!matches!(
            state,
            LifecycleState::LocalServerDisabled | LifecycleState::Stopping
        ));
    }
}

fn route_activation(app: AppHandle, intent: ActivationIntent) {
    if intent != ActivationIntent::Open {
        return;
    }
    tauri::async_runtime::spawn(async move {
        // The tray menu and a second launch have nowhere to show an error, so
        // a failure here used to be indistinguishable from a dead click. Put
        // it in the log the user can read back from settings, and show the
        // control window so the click does something.
        if let Err(error) = open_action_inner(&app).await {
            app.state::<Arc<Supervisor>>()
                .record(format!("could not open Panoptikon: {error}"))
                .await;
            let _ = show_control_window(&app, true);
        }
    });
}

async fn open_action_inner(app: &AppHandle) -> Result<(), String> {
    let supervisor = app.state::<Arc<Supervisor>>().inner().clone();
    let snapshot = supervisor.snapshot().await;
    if !snapshot.local_server_enabled {
        return show_control_window(app, true).map_err(|e| e.to_string());
    }
    if snapshot.state != LifecycleState::Ready {
        if matches!(
            snapshot.state,
            LifecycleState::Installing
                | LifecycleState::Starting
                | LifecycleState::SettingUp
                | LifecycleState::Restarting
        ) {
            app.state::<RuntimeState>()
                .pending_open
                .store(true, Ordering::Release);
            return show_launch_window(app, true).map_err(|e| e.to_string());
        }
        if matches!(
            snapshot.state,
            LifecycleState::Degraded(_) | LifecycleState::Failed(_)
        ) {
            return show_launch_window(app, true).map_err(|e| e.to_string());
        }
        return show_control_window(app, true).map_err(|e| e.to_string());
    }
    if fetch_setup_status(snapshot.port).await?.ready {
        close_launch_window(app);
        host_open::open_url(app, &local_browser_url(snapshot.port, "/search"))
            .map_err(|e| e.to_string())
    } else {
        show_setup_window(app, snapshot.port, SetupMode::Onboarding).map_err(|e| e.to_string())
    }
}

#[derive(Serialize)]
struct LaunchView {
    kind: &'static str,
    activity: Option<String>,
    error: Option<String>,
    diagnostics: String,
}

#[derive(Debug, Deserialize)]
struct DesktopSetupStatus {
    ready: bool,
}

async fn fetch_setup_status(port: u16) -> Result<DesktopSetupStatus, String> {
    let response = reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(3))
        .build()
        .map_err(|error| error.to_string())?
        .get(local_browser_url(port, "/api/desktop/setup-status"))
        .send()
        .await
        .map_err(|error| format!("failed to read Desktop setup status: {error}"))?;
    if !response.status().is_success() {
        return Err(format!(
            "Desktop setup status returned HTTP {}",
            response.status()
        ));
    }
    response
        .json()
        .await
        .map_err(|error| format!("invalid Desktop setup status: {error}"))
}

fn lifecycle_kind(state: &LifecycleState) -> &'static str {
    match state {
        LifecycleState::Installing => "installing",
        LifecycleState::Starting => "starting",
        LifecycleState::SettingUp => "setting_up",
        LifecycleState::Ready => "ready",
        LifecycleState::Degraded(_) => "degraded",
        LifecycleState::LocalServerDisabled => "local_server_disabled",
        LifecycleState::Stopping => "stopping",
        LifecycleState::Failed(_) => "failed",
        LifecycleState::Restarting => "restarting",
        LifecycleState::Exited => "exited",
    }
}

pub(crate) async fn refresh_launch_window(app: &AppHandle) {
    let Some(window) = app.get_webview_window("launch") else {
        return;
    };
    if !window
        .url()
        .is_ok_and(|url| url.path().ends_with("/launch.html"))
    {
        return;
    }
    let supervisor = app.state::<Arc<Supervisor>>().inner().clone();
    let snapshot = supervisor.snapshot().await;
    let runtime = app.state::<RuntimeState>();
    let error = match &snapshot.state {
        LifecycleState::Failed(detail) | LifecycleState::Degraded(detail) => Some(detail.clone()),
        _ => runtime.setup_failure.lock().await.clone(),
    };
    let activity = if matches!(snapshot.state, LifecycleState::Installing) {
        runtime.startup_activity.lock().await.clone()
    } else {
        None
    };
    let logs = supervisor.tail(150).await;
    let diagnostics = format!(
        "Panoptikon Desktop {}\nOS: {} {}\nState: {}\nPort: {}\nServer root: {}\n\nRecent output:\n{}",
        app.package_info().version,
        std::env::consts::OS,
        std::env::consts::ARCH,
        snapshot.state_label,
        snapshot.port,
        snapshot.server_root,
        if logs.is_empty() {
            "No output yet.".into()
        } else {
            logs.join("\n")
        },
    );
    let view = LaunchView {
        kind: lifecycle_kind(&snapshot.state),
        activity,
        error,
        diagnostics,
    };
    if let Ok(json) = serde_json::to_string(&view) {
        let _ = window.eval(format!("window.updateLaunchState?.({json})"));
    }
}

pub(crate) fn show_launch_window(app: &AppHandle, focus: bool) -> tauri::Result<()> {
    app.state::<RuntimeState>()
        .interactive_startup_seen
        .store(true, Ordering::Release);
    let window = if let Some(window) = app.get_webview_window("launch") {
        if !window.url()?.path().ends_with("/launch.html") {
            window.destroy()?;
            return show_launch_window(app, focus);
        }
        window
    } else {
        WebviewWindowBuilder::new(app, "launch", WebviewUrl::App("launch.html".into()))
            .title("Starting Panoptikon")
            .inner_size(720.0, 720.0)
            .min_inner_size(540.0, 540.0)
            .visible(false)
            .on_page_load(|window, payload| {
                if payload.event() == tauri::webview::PageLoadEvent::Finished
                    && payload.url().path().ends_with("/launch.html")
                {
                    let app = window.app_handle().clone();
                    tauri::async_runtime::spawn(async move { refresh_launch_window(&app).await });
                }
            })
            .build()?
    };
    let close_app = app.clone();
    window.on_window_event(move |event| {
        if let tauri::WindowEvent::CloseRequested { .. } = event {
            close_app
                .state::<RuntimeState>()
                .pending_open
                .store(false, Ordering::Release);
        }
    });
    show_desktop_window(&window, focus)?;
    let refresh_app = app.clone();
    tauri::async_runtime::spawn(async move { refresh_launch_window(&refresh_app).await });
    Ok(())
}

fn close_launch_window(app: &AppHandle) {
    if let Some(window) = app.get_webview_window("launch") {
        let _ = window.destroy();
    }
}

pub(crate) async fn open_pending_action(app: &AppHandle) {
    if app
        .state::<RuntimeState>()
        .pending_open
        .swap(false, Ordering::AcqRel)
        && let Err(error) = open_action_inner(app).await
    {
        tracing::warn!(%error, "failed to fulfill pending Desktop open action");
        let _ = show_control_window(app, true);
    }
}

/// Anchors in the bundled control window.
pub(crate) const ACCELERATOR_SETTING: &str = "accelerator";
pub(crate) const GPU_MEMORY_SETTING: &str = "gpu-memory";

pub(crate) fn show_control_window(app: &AppHandle, focus: bool) -> tauri::Result<()> {
    show_desktop_window(&control_window(app, "index.html")?, focus)
}

/// Show the control window at one setting. A new window reads the anchor from
/// its URL; an open one receives it as the `desktop-show-setting` event.
pub(crate) fn show_control_setting(app: &AppHandle, setting: &str) -> tauri::Result<()> {
    let open = app.get_webview_window("control").is_some();
    let window = control_window(app, &format!("index.html#{setting}"))?;
    show_desktop_window(&window, true)?;
    if open {
        window.emit("desktop-show-setting", setting)?;
    }
    Ok(())
}

/// The control window, built at `page` if it does not exist yet.
fn control_window(app: &AppHandle, page: &str) -> tauri::Result<WebviewWindow> {
    Ok(if let Some(window) = app.get_webview_window("control") {
        window
    } else {
        let window = WebviewWindowBuilder::new(app, "control", WebviewUrl::App(page.into()))
            .title("Panoptikon Desktop")
            .inner_size(780.0, 1000.0)
            .min_inner_size(560.0, 480.0)
            .visible(false)
            .build()?;
        let close_window = window.clone();
        window.on_window_event(move |event| {
            if let tauri::WindowEvent::CloseRequested { api, .. } = event {
                api.prevent_close();
                let _ = hide_desktop_window(&close_window);
            }
        });
        window
    })
}

fn show_relay_pairing_window(app: &AppHandle, focus: bool) -> tauri::Result<()> {
    let window = if let Some(window) = app.get_webview_window("relay-pairing") {
        window
    } else {
        let window =
            WebviewWindowBuilder::new(app, "relay-pairing", WebviewUrl::App("pairing.html".into()))
                .title("Pair with Panoptikon Relay")
                .inner_size(560.0, 620.0)
                .min_inner_size(460.0, 500.0)
                .visible(false)
                .build()?;
        let close_app = app.clone();
        window.on_window_event(move |event| {
            if let tauri::WindowEvent::CloseRequested { .. } = event {
                let close_app = close_app.clone();
                tauri::async_runtime::spawn(async move {
                    if let Err(error) = close_app
                        .state::<Arc<RelayState>>()
                        .cancel_incomplete_pairings()
                        .await
                    {
                        tracing::warn!(%error, "failed to cancel closed Relay pairing window");
                    }
                });
            }
        });
        window
    };
    show_desktop_window(&window, focus)?;
    Ok(())
}

fn show_relay_mapping_window(app: &AppHandle, focus: bool) -> tauri::Result<()> {
    let window = if let Some(window) = app.get_webview_window("relay-mapping") {
        window
    } else {
        let window =
            WebviewWindowBuilder::new(app, "relay-mapping", WebviewUrl::App("mapping.html".into()))
                .title("Add a Panoptikon Relay mapping")
                .inner_size(620.0, 620.0)
                .min_inner_size(480.0, 500.0)
                .visible(false)
                .build()?;
        let close_app = app.clone();
        window.on_window_event(move |event| {
            if let tauri::WindowEvent::CloseRequested { .. } = event {
                let close_app = close_app.clone();
                tauri::async_runtime::spawn(async move {
                    if let Err(error) = close_app
                        .state::<Arc<RelayState>>()
                        .cancel_pending_actions()
                        .await
                    {
                        tracing::warn!(%error, "failed to cancel closed Relay mapping window");
                    }
                });
            }
        });
        window
    };
    show_desktop_window(&window, focus)?;
    Ok(())
}

#[derive(Clone, Copy)]
enum SetupMode {
    Onboarding,
    NewDatabase,
}

impl SetupMode {
    fn query(self) -> &'static str {
        match self {
            Self::Onboarding => "onboarding",
            Self::NewDatabase => "new-database",
        }
    }

    fn title(self) -> &'static str {
        match self {
            Self::Onboarding => "Set up Panoptikon",
            Self::NewDatabase => "New Panoptikon database",
        }
    }
}

fn show_setup_window(app: &AppHandle, port: u16, mode: SetupMode) -> tauri::Result<()> {
    let url = local_browser_url(port, &format!("/desktop/setup?mode={}", mode.query()))
        .parse()
        .map_err(tauri::Error::InvalidUrl)?;
    let window = if let Some(window) = app.get_webview_window("launch") {
        window.navigate(url)?;
        window.set_title(mode.title())?;
        window.set_size(tauri::LogicalSize::new(
            SETUP_WINDOW_WIDTH,
            SETUP_WINDOW_HEIGHT,
        ))?;
        window
    } else {
        WebviewWindowBuilder::new(app, "launch", WebviewUrl::External(url))
            .title(mode.title())
            .inner_size(SETUP_WINDOW_WIDTH, SETUP_WINDOW_HEIGHT)
            .visible(false)
            .build()?
    };
    show_desktop_window(&window, true)
}

fn send_clickable_notification(app: &AppHandle, title: &str, body: &str) {
    let app_handle = app.clone();
    let title = title.to_owned();
    let body = body.to_owned();
    #[cfg(windows)]
    let identifier = app.config().identifier.clone();
    let product_name = app.package_info().name.clone();
    tauri::async_runtime::spawn_blocking(move || {
        let mut notification = notify_rust::Notification::new();
        notification
            .appname(&product_name)
            .summary(&title)
            .body(&body)
            .auto_icon()
            .action("open", "Open Panoptikon");
        // app_id ties the toast to the installed shortcut; Windows-only API.
        #[cfg(windows)]
        notification.app_id(&identifier);
        match notification.show() {
            Ok(handle) => {
                let clicked = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
                let clicked_response = clicked.clone();
                if let Err(error) =
                    handle.wait_for_response(move |response: &notify_rust::NotificationResponse| {
                        clicked_response.store(
                            matches!(
                                response,
                                notify_rust::NotificationResponse::Default
                                    | notify_rust::NotificationResponse::Action(_)
                            ),
                            Ordering::Release,
                        );
                    })
                {
                    tracing::warn!(%error, "failed to wait for Desktop notification response");
                }
                if clicked.load(Ordering::Acquire) {
                    route_activation(app_handle, ActivationIntent::Open);
                }
            }
            Err(error) => tracing::warn!(%error, "failed to show Desktop notification"),
        }
    });
}

pub(crate) async fn observe_server_progress(app: &AppHandle, line: &str) {
    let runtime = app.state::<RuntimeState>();
    let lower = line.to_ascii_lowercase();
    let activity = if lower.contains("running setup automatically") {
        runtime.automated_setup_seen.store(true, Ordering::Release);
        if !runtime.setup_start_notified.swap(true, Ordering::AcqRel) {
            send_clickable_notification(
                app,
                "Panoptikon preparation has started",
                "Python setup is running in the background and may take a while. Click to view progress.",
            );
        }
        Some("Checking the local AI environment…")
    } else if lower.contains("accelerator selected") {
        Some("Selecting the best AI runtime for this computer…")
    } else if lower.contains("creating the managed venv") {
        Some("Creating the local AI environment…")
    } else if lower.contains("syncing the locked environment") {
        Some("Downloading and installing local AI components…")
    } else if lower.contains("python inference environment is ready") {
        Some("Local AI components are ready. Starting Panoptikon…")
    } else {
        None
    };
    if let Some(activity) = activity {
        *runtime.startup_activity.lock().await = Some(activity.into());
        if runtime.automated_setup_seen.load(Ordering::Acquire) {
            app.state::<Arc<Supervisor>>()
                .set_state(app, LifecycleState::Installing)
                .await;
        } else {
            refresh_launch_window(app).await;
        }
    }
    if lower.contains("automatic python environment setup failed") {
        runtime
            .automated_setup_failed
            .store(true, Ordering::Release);
        let detail = "The local AI environment could not be prepared. Panoptikon can start, but AI features will be unavailable until this is fixed.".to_owned();
        *runtime.setup_failure.lock().await = Some(detail.clone());
        app.state::<Arc<Supervisor>>()
            .set_state(app, LifecycleState::Degraded(detail))
            .await;
        notify_startup_result(app, false).await;
    }
}

pub(crate) async fn notify_startup_result(app: &AppHandle, ready: bool) {
    let runtime = app.state::<RuntimeState>();
    let automated_setup = runtime.automated_setup_seen.load(Ordering::Acquire);
    let interactive_startup = runtime.interactive_startup_seen.load(Ordering::Acquire);
    if (ready && !automated_setup && !interactive_startup)
        || runtime
            .setup_completion_notified
            .swap(true, Ordering::AcqRel)
    {
        return;
    }
    if ready && !runtime.automated_setup_failed.load(Ordering::Acquire) {
        let default_database_ready =
            match fetch_setup_status(app.state::<Arc<Supervisor>>().snapshot().await.port).await {
                Ok(status) => status.ready,
                Err(error) => {
                    tracing::warn!(%error, "could not determine default database readiness");
                    false
                }
            };
        send_clickable_notification(
            app,
            if automated_setup {
                "Panoptikon preparation is complete"
            } else {
                "Panoptikon is ready"
            },
            if default_database_ready {
                "Panoptikon is ready. Click to open Search."
            } else {
                "Panoptikon is ready. Click to set up your first database."
            },
        );
    } else {
        send_clickable_notification(
            app,
            if automated_setup {
                "Panoptikon preparation needs attention"
            } else {
                "Panoptikon could not start"
            },
            if automated_setup {
                "Automatic preparation did not complete. Click to view the error and diagnostics."
            } else {
                "Startup did not complete. Click to view the error and diagnostics."
            },
        );
    }
}

fn local_browser_url(port: u16, path: &str) -> String {
    format!("http://localhost:{port}{path}")
}

#[tauri::command]
async fn open_setup_command(window: WebviewWindow, app: AppHandle) -> Result<(), String> {
    validate_control(&window)?;
    let snapshot = app.state::<Arc<Supervisor>>().snapshot().await;
    if !snapshot.local_server_enabled || snapshot.state != LifecycleState::Ready {
        return Err("the local Server must be ready before setup can open".into());
    }
    let mode = if fetch_setup_status(snapshot.port).await?.ready {
        SetupMode::NewDatabase
    } else {
        SetupMode::Onboarding
    };
    show_setup_window(&app, snapshot.port, mode).map_err(|error| error.to_string())
}

fn validate_control(window: &WebviewWindow) -> Result<(), String> {
    if window.label() != "control" {
        Err("command is restricted to the bundled control window".into())
    } else {
        Ok(())
    }
}

fn validate_relay_pairing_window(window: &WebviewWindow) -> Result<(), String> {
    if window.label() != "relay-pairing" {
        Err("command is restricted to the Relay pairing window".into())
    } else {
        Ok(())
    }
}

fn validate_relay_mapping_window(window: &WebviewWindow) -> Result<(), String> {
    if window.label() != "relay-mapping" {
        Err("command is restricted to the Relay mapping window".into())
    } else {
        Ok(())
    }
}

fn validate_setup_window(window: &WebviewWindow) -> Result<(), String> {
    if window.label() != "launch" {
        return Err("command is restricted to the setup window".into());
    }
    let url = window.url().map_err(|error| error.to_string())?;
    if url.scheme() != "http"
        || url.host_str() != Some("localhost")
        || url.path() != "/desktop/setup"
    {
        return Err("command is restricted to the local setup page".into());
    }
    Ok(())
}

#[tauri::command]
async fn choose_scan_folders(window: WebviewWindow) -> Result<Vec<String>, String> {
    validate_setup_window(&window)?;
    let (send, receive) = tokio::sync::oneshot::channel();
    window
        .app_handle()
        .dialog()
        .file()
        .set_parent(&window)
        .set_title("Choose folders for Panoptikon")
        .pick_folders(move |folders| {
            let _ = send.send(folders);
        });
    let folders = receive
        .await
        .map_err(|_| "the folder picker closed unexpectedly".to_string())?
        .unwrap_or_default();
    Ok(folders
        .into_iter()
        .filter_map(|folder| folder.into_path().ok())
        .map(|path| path.to_string_lossy().into_owned())
        .collect())
}

#[tauri::command]
async fn open_panoptikon_page(
    window: WebviewWindow,
    app: AppHandle,
    page: String,
    index_db: String,
) -> Result<(), String> {
    validate_setup_window(&window)?;
    let path = match page.as_str() {
        "search" => "/search",
        "scan" => "/scan",
        _ => return Err("only the Search and Scan pages can be opened from setup".into()),
    };
    let snapshot = app.state::<Arc<Supervisor>>().snapshot().await;
    if !snapshot.local_server_enabled || snapshot.state != LifecycleState::Ready {
        return Err("the local Server is not ready".into());
    }
    let mut url = url::Url::parse(&local_browser_url(snapshot.port, path))
        .map_err(|error| error.to_string())?;
    url.query_pairs_mut().append_pair("index_db", &index_db);
    host_open::open_url(&app, url.as_str()).map_err(|error| error.to_string())
}

#[tauri::command]
async fn get_status(window: WebviewWindow, app: AppHandle) -> Result<StatusSnapshot, String> {
    validate_control(&window)?;
    let mut snapshot = app.state::<Arc<Supervisor>>().snapshot().await;
    match app.autolaunch().is_enabled() {
        Ok(enabled) => snapshot.start_at_login = enabled,
        Err(error) => {
            tracing::debug!(%error, "could not refresh Start at Login status");
        }
    }
    if snapshot.local_server_enabled && snapshot.state == LifecycleState::Ready {
        match fetch_setup_status(snapshot.port).await {
            Ok(status) => snapshot.default_database_ready = Some(status.ready),
            Err(error) => {
                tracing::warn!(%error, "could not refresh default database readiness");
            }
        }
    }
    Ok(snapshot)
}

#[tauri::command]
fn get_startup_warnings(window: WebviewWindow, app: AppHandle) -> Result<Vec<String>, String> {
    validate_control(&window)?;
    Ok(app.state::<RuntimeState>().startup_warnings.clone())
}

#[tauri::command]
async fn open_action_command(window: WebviewWindow, app: AppHandle) -> Result<(), String> {
    validate_control(&window)?;
    open_action_inner(&app).await
}

#[tauri::command]
async fn restart_server(window: WebviewWindow, app: AppHandle) -> Result<(), String> {
    validate_control(&window)?;
    if let Err(error) = Supervisor::restart(app.clone()).await {
        let detail = error.to_string();
        app.state::<Arc<Supervisor>>()
            .set_state(&app, LifecycleState::Failed(detail.clone()))
            .await;
        notify_startup_result(&app, false).await;
        return Err(detail);
    }
    Ok(())
}

#[tauri::command]
async fn set_local_server_enabled(
    window: WebviewWindow,
    app: AppHandle,
    enabled: bool,
    confirmed: bool,
) -> Result<(), String> {
    validate_control(&window)?;
    set_local_enabled_inner(app, enabled, confirmed).await
}

async fn set_local_enabled_inner(
    app: AppHandle,
    enabled: bool,
    confirmed: bool,
) -> Result<(), String> {
    let supervisor = app.state::<Arc<Supervisor>>().inner().clone();
    let was_enabled = supervisor.settings.lock().await.typed.local_server.enabled;
    if was_enabled && !enabled && !confirmed {
        return Err("disabling the local Server requires confirmation".into());
    }
    {
        let mut settings = supervisor.settings.lock().await;
        settings.typed.local_server.enabled = enabled;
        settings.save().map_err(|e| e.to_string())?;
    }
    if let Some(tray) = app.state::<RuntimeState>().tray.lock().await.as_ref() {
        let _ = tray.local.set_checked(enabled);
    }
    if enabled && !was_enabled {
        if let Err(error) = Supervisor::start(app.clone()).await {
            let detail = error.to_string();
            app.state::<Arc<Supervisor>>()
                .set_state(&app, LifecycleState::Failed(detail.clone()))
                .await;
            notify_startup_result(&app, false).await;
            return Err(detail);
        }
        Ok(())
    } else if !enabled && was_enabled {
        Supervisor::stop(&app, false)
            .await
            .map_err(|e| e.to_string())?;
        supervisor
            .set_state(&app, LifecycleState::LocalServerDisabled)
            .await;
        Ok(())
    } else {
        Ok(())
    }
}

#[tauri::command]
async fn set_start_at_login(
    window: WebviewWindow,
    app: AppHandle,
    enabled: bool,
) -> Result<(), String> {
    validate_control(&window)?;
    set_autostart_inner(&app, enabled).await
}

async fn set_autostart_inner(app: &AppHandle, enabled: bool) -> Result<(), String> {
    if enabled {
        app.autolaunch().enable()
    } else {
        app.autolaunch().disable()
    }
    .map_err(|e| e.to_string())?;
    let supervisor = app.state::<Arc<Supervisor>>().inner().clone();
    {
        let mut settings = supervisor.settings.lock().await;
        settings.typed.startup.start_at_login = enabled;
        settings.save().map_err(|e| e.to_string())?;
    }
    if let Some(tray) = app.state::<RuntimeState>().tray.lock().await.as_ref() {
        let _ = tray.autostart.set_checked(enabled);
    }
    Ok(())
}

#[tauri::command]
fn open_known_folder(window: WebviewWindow, app: AppHandle, kind: String) -> Result<(), String> {
    validate_control(&window)?;
    open_folder(&app, &kind)
}

fn open_folder(app: &AppHandle, kind: &str) -> Result<(), String> {
    let paths = &app.state::<Arc<Supervisor>>().paths;
    let path = match kind {
        "server_root" => &paths.server_root,
        "config" => &paths.config_dir,
        "logs" => &paths.log_dir,
        _ => return Err("unknown folder kind".into()),
    };
    if !paths.path_is_within_shell_roots(path) {
        return Err("folder is outside Desktop-owned roots".into());
    }
    host_open::open_path(app, path).map_err(|e| e.to_string())
}

#[tauri::command]
async fn log_tail(
    window: WebviewWindow,
    app: AppHandle,
    lines: usize,
) -> Result<Vec<String>, String> {
    validate_control(&window)?;
    Ok(app.state::<Arc<Supervisor>>().tail(lines).await)
}

#[tauri::command]
async fn relay_status(
    window: WebviewWindow,
    app: AppHandle,
) -> Result<relay::RelayStatusView, String> {
    validate_control(&window)?;
    Ok(app.state::<Arc<RelayState>>().status().await)
}

#[tauri::command]
async fn set_relay_enabled(
    window: WebviewWindow,
    app: AppHandle,
    enabled: bool,
) -> Result<(), String> {
    validate_control(&window)?;
    let relay_state = app.state::<Arc<RelayState>>().inner().clone();
    relay_state
        .set_enabled(enabled)
        .await
        .map_err(|error| error.to_string())?;
    let runtime = app.state::<RuntimeState>();
    if enabled {
        let mut handle = runtime.relay_handle.lock().await;
        if handle.is_none() {
            *handle = Some(
                relay::start(relay_state)
                    .await
                    .map_err(|error| error.to_string())?,
            );
        }
    } else if let Some(handle) = runtime.relay_handle.lock().await.take() {
        handle.shutdown().await;
    }
    Ok(())
}
/// Smallest useful share-cache ceiling. Below this the cache would evict a
/// typical original before the clipboard could be pasted; 0 remains available
/// and means "disabled".
const MIN_SHARE_CACHE_MB: u64 = 64;
/// Matches the control UI's field maximum (1 TiB).
const MAX_SHARE_CACHE_MB: u64 = 1024 * 1024;

/// Sets the Relay share-cache ceiling. `size_mb` is megabytes (matching the
/// control UI field); it is converted to bytes for `share_cache_max_bytes`,
/// which governs both the eviction target and the action-time
/// `file_too_large` admission check. Lowering it reclaims disk immediately.
#[tauri::command]
async fn set_share_cache_max_bytes(
    window: WebviewWindow,
    app: AppHandle,
    size_mb: u64,
) -> Result<(), String> {
    validate_control(&window)?;
    if size_mb != 0 && !(MIN_SHARE_CACHE_MB..=MAX_SHARE_CACHE_MB).contains(&size_mb) {
        return Err(format!(
            "The share cache limit must be 0 (disabled) or between {MIN_SHARE_CACHE_MB} and {MAX_SHARE_CACHE_MB} MB."
        ));
    }
    let max_bytes = size_mb.saturating_mul(1024 * 1024);
    app.state::<Arc<RelayState>>()
        .set_share_cache_max_bytes(max_bytes)
        .await
        .map_err(|error| error.to_string())
}

/// Empties the Relay share cache on demand, the counterpart of the search
/// cache's Clear button. Paths that may be on the system clipboard right now,
/// and uploads still streaming, survive by design.
#[tauri::command]
async fn clear_share_cache(window: WebviewWindow, app: AppHandle) -> Result<String, String> {
    validate_control(&window)?;
    let remaining = app.state::<Arc<RelayState>>().clear_share_cache();
    Ok(if remaining == 0 {
        "Share cache cleared.".to_string()
    } else {
        format!(
            "Share cache cleared, except {:.1} MB still in use by a recent copy or an upload in progress.",
            remaining as f64 / (1024.0 * 1024.0)
        )
    })
}

#[tauri::command]
async fn relay_pending(
    window: WebviewWindow,
    app: AppHandle,
) -> Result<Vec<relay::PendingPairingView>, String> {
    validate_relay_pairing_window(&window)?;
    Ok(app.state::<Arc<RelayState>>().pending().await)
}

#[tauri::command]
async fn relay_pairing_progress(
    window: WebviewWindow,
    app: AppHandle,
    request_id: Uuid,
) -> Result<Option<relay::PairingProgressView>, String> {
    validate_relay_pairing_window(&window)?;
    Ok(app
        .state::<Arc<RelayState>>()
        .pairing_progress(request_id)
        .await)
}

#[tauri::command]
fn close_relay_pairing_window(window: WebviewWindow) -> Result<(), String> {
    validate_relay_pairing_window(&window)?;
    window.close().map_err(|error| error.to_string())
}
#[tauri::command]
async fn relay_approve(
    window: WebviewWindow,
    app: AppHandle,
    request_id: Uuid,
    mappings: Vec<PathMapping>,
) -> Result<(), String> {
    validate_relay_pairing_window(&window)?;
    app.state::<Arc<RelayState>>()
        .approve_with_mappings(request_id, mappings)
        .await
        .map_err(|e| e.to_string())
}

#[tauri::command]
async fn choose_relay_pairing_folder(window: WebviewWindow) -> Result<Option<String>, String> {
    validate_relay_pairing_window(&window)?;
    choose_relay_folder_inner(window).await
}

#[tauri::command]
async fn choose_relay_mapping_folder(window: WebviewWindow) -> Result<Option<String>, String> {
    validate_relay_mapping_window(&window)?;
    choose_relay_folder_inner(window).await
}

#[tauri::command]
fn close_relay_mapping_window(window: WebviewWindow) -> Result<(), String> {
    validate_relay_mapping_window(&window)?;
    window.close().map_err(|error| error.to_string())
}
#[tauri::command]
async fn relay_reject(
    window: WebviewWindow,
    app: AppHandle,
    request_id: Uuid,
) -> Result<(), String> {
    validate_relay_pairing_window(&window)?;
    app.state::<Arc<RelayState>>()
        .reject(request_id)
        .await
        .map_err(|e| e.to_string())
}
#[tauri::command]
async fn relay_revoke(
    window: WebviewWindow,
    app: AppHandle,
    instance_id: Uuid,
) -> Result<(), String> {
    validate_control(&window)?;
    app.state::<Arc<RelayState>>()
        .revoke(instance_id)
        .await
        .map_err(|e| e.to_string())
}
#[tauri::command]
async fn relay_set_mappings(
    window: WebviewWindow,
    app: AppHandle,
    instance_id: Uuid,
    mappings: Vec<PathMapping>,
) -> Result<(), String> {
    validate_control(&window)?;
    app.state::<Arc<RelayState>>()
        .replace_mappings(instance_id, mappings)
        .await
        .map_err(|e| e.to_string())
}

#[tauri::command]
async fn relay_mapping_pending(
    window: WebviewWindow,
    app: AppHandle,
) -> Result<Vec<relay::PendingActionView>, String> {
    validate_relay_mapping_window(&window)?;
    Ok(app.state::<Arc<RelayState>>().pending_actions().await)
}

#[tauri::command]
async fn relay_mapping_preview(
    window: WebviewWindow,
    app: AppHandle,
    action_id: Uuid,
    remote: String,
    local: String,
) -> Result<relay::MappingPreview, String> {
    validate_relay_mapping_window(&window)?;
    app.state::<Arc<RelayState>>()
        .mapping_preview(action_id, remote, local)
        .await
        .map_err(|error| error.to_string())
}

#[tauri::command]
async fn relay_resolve_mapping(
    window: WebviewWindow,
    app: AppHandle,
    action_id: Uuid,
    remote: String,
    local: String,
) -> Result<(), String> {
    validate_relay_mapping_window(&window)?;
    app.state::<Arc<RelayState>>()
        .resolve_mapping(action_id, remote, local)
        .await
        .map_err(|error| error.to_string())
}

async fn local_file_commands(
    window: WebviewWindow,
    app: AppHandle,
) -> Result<relay::FileActionCommands, String> {
    validate_control(&window)?;
    let path = app.state::<Arc<Supervisor>>().server_config_path();
    let text = std::fs::read_to_string(path).map_err(|e| e.to_string())?;
    let value: toml::Value = toml::from_str(&text).map_err(|e| e.to_string())?;
    let open = value.get("open");
    let parse = |prefix: &str| relay::CommandSpec {
        mode: if open
            .and_then(|v| v.get(format!("{prefix}_command")))
            .and_then(toml::Value::as_str)
            .is_some_and(|value| !value.trim().is_empty())
        {
            relay::CommandMode::CustomShell
        } else if open
            .and_then(|v| v.get(format!("{prefix}_program")))
            .and_then(toml::Value::as_str)
            .is_some_and(|value| !value.trim().is_empty())
        {
            relay::CommandMode::CustomDirect
        } else {
            relay::CommandMode::SystemDefault
        },
        program: open
            .and_then(|v| v.get(format!("{prefix}_program")))
            .and_then(toml::Value::as_str)
            .unwrap_or_default()
            .to_owned(),
        args: open
            .and_then(|v| v.get(format!("{prefix}_args")))
            .and_then(toml::Value::as_array)
            .map(|items| {
                items
                    .iter()
                    .filter_map(toml::Value::as_str)
                    .map(str::to_owned)
                    .collect()
            })
            .unwrap_or_default(),
        shell_command: open
            .and_then(|v| v.get(format!("{prefix}_command")))
            .and_then(toml::Value::as_str)
            .unwrap_or_default()
            .to_owned(),
    };
    Ok(relay::FileActionCommands {
        open_file: parse("file"),
        reveal_in_folder: parse("folder"),
        // The clipboard verb mirrors the server's `[open] clipboard_*` keys,
        // symmetrically with file/folder (Step 2's precedence: program+args =
        // direct, command = shell).
        copy_to_clipboard: parse("clipboard"),
    })
}

async fn set_local_file_commands(
    window: WebviewWindow,
    app: AppHandle,
    commands: relay::FileActionCommands,
) -> Result<(), String> {
    validate_control(&window)?;
    for command in [
        &commands.open_file,
        &commands.reveal_in_folder,
        &commands.copy_to_clipboard,
    ] {
        if !command.program.trim().is_empty() && !command.shell_command.trim().is_empty() {
            return Err("choose either a direct executable or shell mode, not both".into());
        }
    }
    let supervisor = app.state::<Arc<Supervisor>>();
    let _config_guard = supervisor.config_write.lock().await;
    let path = supervisor.server_config_path();
    let text = std::fs::read_to_string(&path).map_err(|e| e.to_string())?;
    let before: toml::Value = toml::from_str(&text).map_err(|e| e.to_string())?;
    let mut after = before.clone();
    let root = after
        .as_table_mut()
        .ok_or("server config is not a TOML table")?;
    let open = root
        .entry("open")
        .or_insert_with(|| toml::Value::Table(Default::default()))
        .as_table_mut()
        .ok_or("[open] is not a table")?;
    let mut write = |prefix: &str, command: &relay::CommandSpec| {
        let program_key = format!("{prefix}_program");
        let args_key = format!("{prefix}_args");
        let command_key = format!("{prefix}_command");
        if command.program.trim().is_empty() {
            open.remove(&program_key);
            open.remove(&args_key);
        } else {
            open.insert(program_key, toml::Value::String(command.program.clone()));
            open.insert(
                args_key,
                toml::Value::Array(
                    command
                        .args
                        .iter()
                        .cloned()
                        .map(toml::Value::String)
                        .collect(),
                ),
            );
        }
        if command.shell_command.trim().is_empty() {
            open.remove(&command_key);
        } else {
            open.insert(
                command_key,
                toml::Value::String(command.shell_command.clone()),
            );
        }
    };
    write("file", &commands.open_file);
    write("folder", &commands.reveal_in_folder);
    write("clipboard", &commands.copy_to_clipboard);
    let mut document = panoptikon_config::TomlDocument::parse(&text).map_err(|e| e.to_string())?;
    document
        .patch_values(&before, &after)
        .map_err(|e| e.to_string())?;
    document.write_atomic(&path).map_err(|e| e.to_string())?;
    drop(_config_guard);
    Supervisor::restart(app).await.map_err(|e| e.to_string())
}

#[tauri::command]
async fn get_server_configuration(
    window: WebviewWindow,
    app: AppHandle,
) -> Result<server_config::ServerConfigurationView, String> {
    validate_control(&window)?;
    let supervisor = app.state::<Arc<Supervisor>>();
    server_config::load(
        &supervisor.paths.server_root,
        &supervisor.server_config_path(),
    )
    .map_err(|error| error.to_string())
}

#[tauri::command]
async fn set_server_configuration(
    window: WebviewWindow,
    app: AppHandle,
    configuration: server_config::ServerConfigurationUpdate,
) -> Result<server_config::ServerConfigurationView, String> {
    validate_control(&window)?;
    let supervisor = app.state::<Arc<Supervisor>>();
    let _guard = supervisor.config_write.lock().await;
    let snapshot = supervisor.snapshot().await;
    let current_port = snapshot.sidecar_pid.map(|_| snapshot.port);
    let saved = server_config::save(
        &supervisor.paths.server_root,
        &supervisor.server_config_path(),
        current_port,
        &configuration,
    )
    .map_err(|error| error.to_string())?;
    drop(_guard);
    Supervisor::restart(app)
        .await
        .map_err(|error| error.to_string())?;
    Ok(saved)
}

/// Only the bundled control window may persist settings and request setup.
#[tauri::command]
async fn setup_accelerator(
    window: WebviewWindow,
    app: AppHandle,
    revision: String,
    accelerator: String,
    gfx_override: String,
) -> Result<server_config::ServerConfigurationView, String> {
    validate_control(&window)?;
    let supervisor = app.state::<Arc<Supervisor>>();
    let _guard = supervisor.config_write.lock().await;
    let snapshot = supervisor.snapshot().await;
    if !snapshot.local_server_enabled
        || !matches!(
            snapshot.state,
            LifecycleState::Ready
                | LifecycleState::Degraded(_)
                | LifecycleState::Failed(_)
                | LifecycleState::Exited
        )
    {
        return Err("Enable the local Server and wait for startup to finish before setup.".into());
    }
    let saved = server_config::save_accelerator(
        &supervisor.paths.server_root,
        &supervisor.server_config_path(),
        &revision,
        &accelerator,
        &gfx_override,
    )
    .map_err(|error| error.to_string())?;
    Supervisor::restart_for_setup(app.clone(), &saved.accelerator.value)
        .await
        .map_err(|error| {
            format!("Settings saved, but setup could not start. Reload settings and retry. {error}")
        })?;
    Ok(saved)
}

fn search_cache_http() -> Result<reqwest::Client, String> {
    reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(5))
        .build()
        .map_err(|error| error.to_string())
}

async fn running_server_port(supervisor: &Supervisor) -> Result<u16, String> {
    let snapshot = supervisor.snapshot().await;
    if snapshot.sidecar_pid.is_none() {
        return Err("The local Server is not running.".into());
    }
    Ok(snapshot.port)
}

#[tauri::command]
async fn get_search_cache_stats(
    window: WebviewWindow,
    app: AppHandle,
) -> Result<serde_json::Value, String> {
    validate_control(&window)?;
    let supervisor = app.state::<Arc<Supervisor>>();
    let port = running_server_port(&supervisor).await?;
    let response = search_cache_http()?
        .get(local_browser_url(port, "/api/search/cache"))
        .send()
        .await
        .map_err(|error| format!("failed to read search cache stats: {error}"))?;
    if !response.status().is_success() {
        return Err(format!(
            "failed to read search cache stats: HTTP {}",
            response.status()
        ));
    }
    response.json().await.map_err(|error| error.to_string())
}

#[tauri::command]
async fn clear_search_result_cache(
    window: WebviewWindow,
    app: AppHandle,
) -> Result<serde_json::Value, String> {
    validate_control(&window)?;
    let supervisor = app.state::<Arc<Supervisor>>();
    let port = running_server_port(&supervisor).await?;
    let response = search_cache_http()?
        .delete(local_browser_url(port, "/api/search/cache"))
        .send()
        .await
        .map_err(|error| format!("failed to clear the search cache: {error}"))?;
    if !response.status().is_success() {
        return Err(format!(
            "failed to clear the search cache: HTTP {}",
            response.status()
        ));
    }
    response.json().await.map_err(|error| error.to_string())
}

/// Result of `set_search_cache_size`. Once the size is persisted, the
/// command always succeeds — apply problems are reported here instead of as
/// a command error, so the frontend always receives the new configuration
/// revision (an `Err` would leave its revision stale and make the next full
/// save be refused as a concurrent edit).
#[derive(serde::Serialize)]
struct SearchCacheSizeOutcome {
    configuration: server_config::ServerConfigurationView,
    /// True when the running Server accepted the new size.
    applied: bool,
    /// Set when the Server was running but applying the size failed; `None`
    /// with `applied: false` means the Server simply is not running.
    apply_error: Option<String>,
}

async fn apply_search_cache_size(port: u16, size_mb: u64) -> Result<(), String> {
    let response = search_cache_http()?
        .put(local_browser_url(port, "/api/search/cache"))
        .json(&serde_json::json!({ "size_mb": size_mb }))
        .send()
        .await
        .map_err(|error| error.to_string())?;
    let status = response.status();
    if !status.is_success() {
        let detail = response
            .json::<serde_json::Value>()
            .await
            .ok()
            .and_then(|body| Some(body.get("detail")?.as_str()?.to_string()));
        return Err(match detail {
            Some(detail) => format!("HTTP {status}: {detail}"),
            None => format!("HTTP {status}"),
        });
    }
    Ok(())
}

#[tauri::command]
async fn set_search_cache_size(
    window: WebviewWindow,
    app: AppHandle,
    size_mb: u64,
) -> Result<SearchCacheSizeOutcome, String> {
    validate_control(&window)?;
    let supervisor = app.state::<Arc<Supervisor>>();
    // TOML first: persistence is the harder half to retry. The runtime
    // apply below can fail without losing the setting — it converges at
    // the next restart.
    let saved = {
        let _guard = supervisor.config_write.lock().await;
        server_config::save_search_cache_size(
            &supervisor.paths.server_root,
            &supervisor.server_config_path(),
            size_mb,
        )
        .map_err(|error| error.to_string())?
    };
    let Ok(port) = running_server_port(&supervisor).await else {
        return Ok(SearchCacheSizeOutcome {
            configuration: saved,
            applied: false,
            apply_error: None,
        });
    };
    let apply_error = apply_search_cache_size(port, size_mb).await.err();
    Ok(SearchCacheSizeOutcome {
        configuration: saved,
        applied: apply_error.is_none(),
        apply_error,
    })
}

fn command_configured(command: &relay::CommandSpec) -> bool {
    !command.program.trim().is_empty()
        || !command.shell_command.trim().is_empty()
        || !command.args.is_empty()
}

/// The Relay's spec for a verb when it has one, otherwise the Server's.
///
/// Merging per verb rather than all-or-nothing matters because the editor
/// round-trips whatever it renders: with a Relay `open_file` configured, an
/// all-or-nothing short circuit would render a hand-written server
/// `clipboard_program`/`clipboard_args` as "System default" and the next Save
/// would delete those documented keys.
fn preferred_command(relay: relay::CommandSpec, server: relay::CommandSpec) -> relay::CommandSpec {
    if command_configured(&relay) {
        relay
    } else {
        server
    }
}

#[tauri::command]
async fn file_action_commands(
    window: WebviewWindow,
    app: AppHandle,
) -> Result<relay::FileActionCommands, String> {
    validate_control(&window)?;
    let relay_commands = app.state::<Arc<RelayState>>().config().await.commands;
    let any_relay_command = command_configured(&relay_commands.open_file)
        || command_configured(&relay_commands.reveal_in_folder)
        || command_configured(&relay_commands.copy_to_clipboard);
    let server_commands = match local_file_commands(window.clone(), app.clone()).await {
        Ok(commands) => commands,
        // The Relay's own settings are still worth showing when the Server's
        // configuration cannot be read; only a wholly unconfigured editor has
        // nothing to fall back on and must report the failure.
        Err(error) if any_relay_command => {
            tracing::warn!(%error, "failed to read Server file-opening settings; showing Relay settings only");
            return Ok(relay_commands);
        }
        Err(error) => return Err(error),
    };
    Ok(relay::FileActionCommands {
        open_file: preferred_command(relay_commands.open_file, server_commands.open_file),
        reveal_in_folder: preferred_command(
            relay_commands.reveal_in_folder,
            server_commands.reveal_in_folder,
        ),
        copy_to_clipboard: preferred_command(
            relay_commands.copy_to_clipboard,
            server_commands.copy_to_clipboard,
        ),
    })
}

#[tauri::command]
async fn set_file_action_commands(
    window: WebviewWindow,
    app: AppHandle,
    commands: relay::FileActionCommands,
) -> Result<(), String> {
    validate_control(&window)?;
    let relay = app.state::<Arc<RelayState>>();
    let previous = relay.config().await.commands;
    relay
        .set_commands(commands.clone())
        .await
        .map_err(|error| error.to_string())?;
    if let Err(error) = set_local_file_commands(window, app.clone(), commands).await {
        if let Err(rollback_error) = relay.set_commands(previous).await {
            return Err(format!(
                "{error}; additionally failed to roll back Relay command settings: {rollback_error}"
            ));
        }
        return Err(error);
    }
    Ok(())
}

async fn choose_one_file(window: &WebviewWindow, title: &str) -> Result<Option<String>, String> {
    let (send, receive) = tokio::sync::oneshot::channel();
    window
        .app_handle()
        .dialog()
        .file()
        .set_parent(window)
        .set_title(title)
        .pick_file(move |file| {
            let _ = send.send(file);
        });
    Ok(receive
        .await
        .map_err(|_| "the file picker closed unexpectedly".to_string())?
        .and_then(|file| file.into_path().ok())
        .map(|path| path.to_string_lossy().into_owned()))
}

#[tauri::command]
async fn choose_file_action_application(window: WebviewWindow) -> Result<Option<String>, String> {
    validate_control(&window)?;
    choose_one_file(&window, "Choose an application or executable").await
}

#[tauri::command]
async fn choose_file_action_test_file(window: WebviewWindow) -> Result<Option<String>, String> {
    validate_control(&window)?;
    choose_one_file(&window, "Choose a file for testing").await
}

#[derive(Debug, Serialize)]
struct FileActionTestResult {
    status: &'static str,
    exit_code: Option<i32>,
    message: String,
    preview: String,
}

#[tauri::command]
async fn test_file_action(
    window: WebviewWindow,
    app: AppHandle,
    command: relay::CommandSpec,
    path: String,
    // Which verb's row is being tested. Absent from older callers of this
    // command, and the location verbs are the ones that existed then, so the
    // fallback substitutes raw exactly as they do.
    action: Option<RelayAction>,
) -> Result<FileActionTestResult, String> {
    validate_control(&window)?;
    let action = action.unwrap_or(RelayAction::OpenFile);
    let path = std::path::PathBuf::from(path);
    if !path.exists() {
        return Err("the selected test file does not exist".into());
    }
    if !command_configured(&command) {
        // Each verb's own default, so the test reports what the action would
        // actually do. Claiming "Opened with the system default application"
        // for a clipboard test would describe an open as a copy.
        return match action {
            RelayAction::CopyToClipboard => {
                copy_files_to_clipboard_on_host(&app, &path).map_err(|error| error.to_string())?;
                Ok(FileActionTestResult {
                    status: "exited",
                    exit_code: None,
                    message: "Copied the file to the clipboard".into(),
                    preview: "System default".into(),
                })
            }
            RelayAction::OpenFile | RelayAction::RevealInFolder => {
                host_open::open_path(&app, &path).map_err(|error| error.to_string())?;
                Ok(FileActionTestResult {
                    status: "started",
                    exit_code: None,
                    message: "Opened with the system default application".into(),
                    preview: "System default".into(),
                })
            }
        };
    }
    tauri::async_runtime::spawn_blocking(move || {
        let preview = expanded_file_action_preview(&command, &path, action);
        let mut child =
            spawn_file_action_command(&command, &path, action).map_err(|e| e.to_string())?;
        for _ in 0..10 {
            if let Some(status) = child.try_wait().map_err(|e| e.to_string())? {
                return Ok(FileActionTestResult {
                    status: "exited",
                    exit_code: status.code(),
                    message: match status.code() {
                        Some(code) => format!("Command exited with status {code}"),
                        None => "Command exited without a numeric status".into(),
                    },
                    preview,
                });
            }
            std::thread::sleep(std::time::Duration::from_millis(100));
        }
        Ok(FileActionTestResult {
            status: "started",
            exit_code: None,
            message: "Command started successfully and is still running".into(),
            preview,
        })
    })
    .await
    .map_err(|error| error.to_string())?
}

#[tauri::command]
async fn choose_relay_folder(window: WebviewWindow) -> Result<Option<String>, String> {
    validate_control(&window)?;
    choose_relay_folder_inner(window).await
}

async fn choose_relay_folder_inner(window: WebviewWindow) -> Result<Option<String>, String> {
    let (send, receive) = tokio::sync::oneshot::channel();
    window
        .app_handle()
        .dialog()
        .file()
        .set_parent(&window)
        .set_title("Choose the matching local folder")
        .pick_folder(move |folder| {
            let _ = send.send(folder);
        });
    Ok(receive
        .await
        .map_err(|_| "the folder picker closed unexpectedly".to_string())?
        .and_then(|folder| folder.into_path().ok())
        .map(|path| path.to_string_lossy().into_owned()))
}

/// How `{path}`/`{folder}`/`{filename}` are substituted into a **shell**
/// command string. Direct (non-shell) modes are unaffected either way: their
/// values become individual argv entries, so no shell ever re-reads them.
///
/// The distinction exists because the two verb families differ in *who
/// authored the value*. A location verb (`open_file`, `reveal_in_folder`) acts
/// on a file that already exists on this machine at a path the user's own
/// mapping produced; its documented configurations quote the placeholders
/// themselves, and quoting them for the user would rewrite every existing
/// command. The clipboard verb acts on bytes the browser pushed, and its
/// `{filename}` component is *remote-supplied* — it arrives with the upload —
/// which makes it the one placeholder value an attacker can author. It is
/// quoted, and its specs must therefore not add quotes of their own.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Substitution {
    Raw,
    Quoted,
}

fn shell_substitution(action: RelayAction) -> Substitution {
    match action {
        RelayAction::CopyToClipboard => Substitution::Quoted,
        RelayAction::OpenFile | RelayAction::RevealInFolder => Substitution::Raw,
    }
}

/// POSIX single-quoting: everything inside `'…'` is literal, and the only
/// character that cannot appear there is `'` itself, which is closed, escaped
/// and reopened.
fn quote_posix(value: &str) -> String {
    format!("'{}'", value.replace('\'', "'\\''"))
}

/// `cmd.exe` quoting.
///
/// Inside a double-quoted region cmd stops treating `& | < > ^ ( )` as syntax,
/// so wrapping is enough for all of them. Two characters need more:
///
/// * `"` would close the region and hand the rest of the value to the parser.
///   It cannot be escaped for cmd, so it is dropped — no Windows path may
///   contain one, and the share cache's filename sanitizer already removes it,
///   which makes this a backstop rather than a lossy transform.
/// * `%` still expands `%NAME%` inside quotes and cannot be escaped there
///   either, so it is left alone here. It does not need handling at this layer:
///   the only remote-authored value is the clipboard filename, and the share
///   cache's sanitizer already maps `%` to `_` in the name the relay stores, so
///   the cache copy this command re-reads can no longer contain a `%`. A local
///   path the user's own mapping produced is trusted as before.
fn quote_cmd(value: &str) -> String {
    format!("\"{}\"", value.replace('"', ""))
}

fn quote_shell_value(value: &str) -> String {
    if cfg!(windows) {
        quote_cmd(value)
    } else {
        quote_posix(value)
    }
}

/// Expands `{path}`/`{folder}`/`{filename}` in one left-to-right pass.
///
/// Single-pass is a security property, not a style choice. Substituting the
/// three placeholders in sequence — `replace().replace().replace()` — runs each
/// pass over text the previous one already emitted, so a *value* containing the
/// literal text `{filename}` is spliced in by the `{path}` pass and then
/// substituted again by the `{filename}` pass. `{`, `}` and `&` are all legal
/// filename characters, and the clipboard verb's filename is authored by
/// whoever uploaded it, so that second substitution would inject a fresh quote
/// pair into an already-quoted region and hand the rest of the name to the
/// shell as syntax. Emitting a replacement and continuing *after* the token
/// makes that unreachable: substituted text is never rescanned.
fn substitute_placeholders(
    template: &str,
    path: &std::path::Path,
    substitution: Substitution,
) -> String {
    let folder = path.parent().unwrap_or(path).to_string_lossy().into_owned();
    let filename = path
        .file_name()
        .unwrap_or_default()
        .to_string_lossy()
        .into_owned();
    let value = |raw: String| match substitution {
        Substitution::Raw => raw,
        Substitution::Quoted => quote_shell_value(&raw),
    };
    let replacements = [
        ("{path}", value(path.to_string_lossy().into_owned())),
        ("{folder}", value(folder)),
        ("{filename}", value(filename)),
    ];
    let mut output = String::with_capacity(template.len());
    let mut rest = template;
    while let Some(open) = rest.find('{') {
        output.push_str(&rest[..open]);
        rest = &rest[open..];
        match replacements.iter().find_map(|(token, replacement)| {
            rest.strip_prefix(token).map(|tail| (replacement, tail))
        }) {
            Some((replacement, tail)) => {
                output.push_str(replacement);
                rest = tail;
            }
            // Not a placeholder: emit the brace and resume after it, so a
            // literal `{` in the template cannot swallow the rest of the scan.
            None => {
                output.push('{');
                rest = &rest[1..];
            }
        }
    }
    output.push_str(rest);
    output
}

fn execute_file_action_command(
    command: &relay::CommandSpec,
    path: &std::path::Path,
    action: RelayAction,
) -> anyhow::Result<()> {
    spawn_file_action_command(command, path, action)?;
    Ok(())
}

/// Places OS-native file references on the clipboard for the default (no custom
/// command) `copy_to_clipboard` action.
///
/// On macOS the AppKit pasteboard is main-thread-hostile, and this runs on an
/// axum worker thread, so the write is dispatched to the main thread via
/// `run_on_main_thread` (§0.10). That call is fire-and-forget and only reports
/// whether the dispatch itself was accepted, so the clipboard write's own
/// `Result` is bridged back over a one-shot channel and returned to the relay
/// action handler, which turns any error into a `Failed` action. Other
/// platforms' clipboard backends are thread-agnostic and write directly.
#[cfg(target_os = "macos")]
fn copy_files_to_clipboard_on_host(app: &AppHandle, path: &std::path::Path) -> anyhow::Result<()> {
    let (tx, rx) = std::sync::mpsc::channel();
    let path = path.to_path_buf();
    // The write runs on the main thread, outside the relay handler's
    // `catch_unwind`, so the macOS clipboard backend must stay fault-free
    // (return `Err`, never panic). A Rust panic is not silently lost — `tx` is
    // moved into the closure, so unwinding drops it, `rx` reports a closed
    // channel and the action does become `Failed` — but it unwinds through
    // tao's main loop, which is a process-stability problem rather than a
    // handled error. objc2's generated bindings can panic on an unexpected nil
    // return, and an Objective-C exception is not a Rust panic at all: nothing
    // here would catch it.
    app.run_on_main_thread(move || {
        let _ = tx.send(panoptikon_clipboard::copy_files_to_clipboard(&[&path]));
    })
    .map_err(|error| {
        anyhow::anyhow!("failed to dispatch the clipboard write to the main thread: {error}")
    })?;
    // Bounded: `run_handler` is called straight from an async axum handler, so
    // an unbounded wait on a main thread that is inside a modal panel — or
    // otherwise wedged — would pin a tokio worker indefinitely.
    rx.recv_timeout(std::time::Duration::from_secs(30))
        .map_err(|error| match error {
            std::sync::mpsc::RecvTimeoutError::Timeout => {
                anyhow::anyhow!("the clipboard write did not complete within 30 seconds")
            }
            std::sync::mpsc::RecvTimeoutError::Disconnected => {
                anyhow::anyhow!("the clipboard write did not report a result")
            }
        })?
}

#[cfg(not(target_os = "macos"))]
fn copy_files_to_clipboard_on_host(_app: &AppHandle, path: &std::path::Path) -> anyhow::Result<()> {
    panoptikon_clipboard::copy_files_to_clipboard(&[path])
}

fn expanded_file_action_preview(
    command: &relay::CommandSpec,
    path: &std::path::Path,
    action: RelayAction,
) -> String {
    if !command.program.trim().is_empty() {
        let replace = |value: &str| substitute_placeholders(value, path, Substitution::Raw);
        let mut parts = vec![format!("\"{}\"", replace(&command.program))];
        parts.extend(
            command
                .args
                .iter()
                .map(|arg| format!("\"{}\"", replace(arg))),
        );
        return parts.join(" ");
    }
    substitute_placeholders(&command.shell_command, path, shell_substitution(action))
}

fn spawn_file_action_command(
    command: &relay::CommandSpec,
    path: &std::path::Path,
    action: RelayAction,
) -> anyhow::Result<std::process::Child> {
    if !command.program.trim().is_empty() {
        // Direct modes hand every value to the OS as its own argv entry, so
        // there is no shell to quote for.
        let replace = |value: &str| substitute_placeholders(value, path, Substitution::Raw);
        return Ok(host_env::command(replace(&command.program))
            .args(command.args.iter().map(|arg| replace(arg)))
            .spawn()?);
    }
    let substitution = shell_substitution(action);
    let shell = substitute_placeholders(&command.shell_command, path, substitution);
    spawn_shell(&shell)
}

/// `Command::args` escapes for `CommandLineToArgvW`, which cmd.exe does not
/// implement: it turns a template's `"` into `\"`, which cmd passes through to
/// the child as a literal quote character and then splits the value on its
/// spaces anyway — so a documented `mytool "{path}"` command breaks for any
/// path containing a space. `raw_arg` writes the command line verbatim
/// instead, and the extra outer pair is exactly what cmd's documented `/C`
/// rule strips back off — measured against `cmd.exe` on Windows 11 for quoted
/// and unquoted programs, values with spaces, and `& ^ | < > ( )`.
///
/// A template with no `"` of its own produced the same wire bytes under
/// `Command::args` (it wrapped the whole line in quotes for its spaces and had
/// nothing to escape, bar doubling a trailing backslash), so quote-free
/// configurations parse exactly as before.
#[cfg(windows)]
fn spawn_shell(shell: &str) -> anyhow::Result<std::process::Child> {
    use std::os::windows::process::CommandExt as _;

    let mut command = host_env::command("cmd");
    command.raw_arg("/C").raw_arg(format!("\"{shell}\""));
    Ok(command.spawn()?)
}

#[cfg(not(windows))]
fn spawn_shell(shell: &str) -> anyhow::Result<std::process::Child> {
    // `sh -c` receives the script as one argv entry, so nothing re-parses it
    // on the way.
    Ok(host_env::command("sh").args(["-c", shell]).spawn()?)
}

#[tauri::command]
async fn quit_desktop(window: WebviewWindow, app: AppHandle) -> Result<(), String> {
    validate_control(&window)?;
    quit_inner(app, "the control window").await;
    Ok(())
}

async fn quit_inner(app: AppHandle, origin: &'static str) {
    supervised_shutdown(&app, origin).await;
    app.exit(0);
}

/// Stops the Relay and the Server sidecar (with the sidecar's shutdown
/// deadline and kill fallback) once per process; see [`ShutdownGate`].
pub(crate) async fn supervised_shutdown(app: &AppHandle, origin: &'static str) {
    let runtime = app.state::<RuntimeState>();
    if !runtime.shutdown.begin() {
        return;
    }
    let supervisor = app.state::<Arc<Supervisor>>().inner().clone();
    supervisor
        .record(format!(
            "quit requested by {origin}; stopping Relay and Server sidecar"
        ))
        .await;
    if let Some(handle) = runtime.relay_handle.lock().await.take() {
        handle.shutdown().await;
    }
    if let Err(error) = Supervisor::stop(app, false).await {
        supervisor
            .record(format!("Server sidecar did not stop cleanly: {error}"))
            .await;
    }
}

#[cfg(test)]
mod tests {
    use super::{
        RelayAction, ShutdownGate, Substitution, disabled_text, expanded_file_action_preview,
        local_browser_url, pythonpath_without_appdir, shell_substitution,
        should_use_macos_accessory_policy, substitute_placeholders, update_menu_label,
        updates_disabled_text,
    };

    /// A tray Quit runs the shutdown and then reaches `RunEvent::Exit`; a
    /// host quit reaches `Exit` first. Either way the shutdown runs once.
    #[test]
    fn shutdown_runs_once_per_process() {
        let gate = ShutdownGate::new();
        assert!(gate.begin());
        assert!(!gate.begin());
        assert!(!gate.begin());
    }

    /// Tray and window updates wait on the main thread; once `Exit` has
    /// parked it they must be skipped or the shutdown never finishes.
    #[test]
    fn ui_is_unreachable_once_the_main_thread_is_parked() {
        let gate = ShutdownGate::new();
        assert!(gate.ui_reachable());
        gate.park_main_thread();
        assert!(!gate.ui_reachable());
        assert!(gate.begin(), "parking does not consume the shutdown");
    }

    /// The clipboard verb's filename is authored by whoever uploaded it, so a
    /// name that reads as shell syntax must survive substitution as a name.
    /// The location verbs keep their raw substitution: their commands are
    /// documented with the user's own quoting, and re-quoting would rewrite
    /// every configuration that already works.
    #[test]
    fn only_the_clipboard_verb_quotes_its_substituted_values() {
        let hostile = std::path::Path::new(if cfg!(windows) {
            "C:\\cache\\ab\\a$(id)&calc `whoami`.png"
        } else {
            "/cache/ab/a$(id)&calc `whoami`.png"
        });
        let spec = super::relay::CommandSpec {
            mode: super::relay::CommandMode::CustomShell,
            shell_command: "mytool {path}".into(),
            ..Default::default()
        };

        assert_eq!(
            shell_substitution(RelayAction::CopyToClipboard),
            Substitution::Quoted
        );
        let quoted = substitute_placeholders(&spec.shell_command, hostile, Substitution::Quoted);
        let value = quoted.strip_prefix("mytool ").unwrap();
        if cfg!(windows) {
            // Inside a cmd double-quoted region `& ^ | < > ( )` are inert, and
            // the value carries no `"` of its own to close the region with.
            assert!(value.starts_with('"') && value.ends_with('"'), "{quoted}");
            assert_eq!(value.matches('"').count(), 2, "{quoted}");
        } else {
            // Inside POSIX single quotes everything is literal, and the value
            // carries no unescaped `'` to close them with.
            assert!(value.starts_with('\'') && value.ends_with('\''), "{quoted}");
            assert_eq!(
                value[1..value.len() - 1].matches('\'').count(),
                0,
                "{quoted}"
            );
        }
        assert!(value.contains("a$(id)&calc"), "the name survives: {quoted}");

        // A quote in the value cannot terminate the quoting either.
        let sneaky = std::path::Path::new(if cfg!(windows) {
            "C:\\cache\\a\" && calc && rem \".png"
        } else {
            "/cache/a' ; id ; echo '.png"
        });
        let quoted = substitute_placeholders("mytool {path}", sneaky, Substitution::Quoted);
        let value = quoted.strip_prefix("mytool ").unwrap();
        if cfg!(windows) {
            assert_eq!(value.matches('"').count(), 2, "{quoted}");
        } else {
            assert!(value.starts_with('\'') && value.ends_with('\''), "{quoted}");
            assert!(value.contains("'\\''"), "{quoted}");
        }

        // Location verbs are untouched, through the same code path.
        assert_eq!(shell_substitution(RelayAction::OpenFile), Substitution::Raw);
        assert_eq!(
            shell_substitution(RelayAction::RevealInFolder),
            Substitution::Raw
        );
        assert_eq!(
            expanded_file_action_preview(&spec, hostile, RelayAction::OpenFile),
            format!("mytool {}", hostile.display())
        );
    }

    /// Substitution is a single left-to-right pass, so a placeholder *value*
    /// that itself reads as a placeholder is never expanded a second time.
    ///
    /// This is the clipboard verb's whole exposure: its filename arrives with
    /// the upload, and `{`, `}` and `&` are all legal filename characters that
    /// the share cache's sanitizer does not strip. Under a sequential
    /// `replace().replace().replace()` the `{filename}` spliced in by the
    /// `{path}` pass was expanded again by the `{filename}` pass, injecting a
    /// fresh quote pair that ended the quoted region and left the rest of the
    /// name — `&calc&` here — outside it as live `cmd` syntax.
    #[test]
    fn substitution_never_rescans_the_values_it_emitted() {
        let hostile = std::path::Path::new(if cfg!(windows) {
            "C:\\cache\\ab\\a{filename}&calc&b{folder}{path}.png"
        } else {
            "/cache/ab/a{filename};id;b{folder}{path}.png"
        });
        let quote = if cfg!(windows) { '"' } else { '\'' };

        for template in ["myclip {path}", "myclip {folder}", "myclip {filename}"] {
            let quoted = substitute_placeholders(template, hostile, Substitution::Quoted);
            let value = quoted.strip_prefix("myclip ").unwrap();
            // Exactly one region: the value cannot contribute a quote of its
            // own, and no second pass can splice one in either.
            assert_eq!(value.matches(quote).count(), 2, "{template}: {quoted}");
            assert!(
                value.starts_with(quote) && value.ends_with(quote),
                "{quoted}"
            );
        }
        assert_eq!(
            substitute_placeholders("myclip {path}", hostile, Substitution::Quoted),
            format!("myclip {quote}{}{quote}", hostile.display())
        );
        // The location verbs' raw substitution is likewise emitted once.
        assert_eq!(
            substitute_placeholders("mytool {path}", hostile, Substitution::Raw),
            format!("mytool {}", hostile.display())
        );
        // A brace that begins no placeholder is passed through and does not
        // swallow the rest of the scan.
        assert_eq!(
            substitute_placeholders("mytool {unknown} {path}", hostile, Substitution::Raw),
            format!("mytool {{unknown}} {}", hostile.display())
        );
    }

    /// The shipped control window must test and preview each row as its own
    /// verb. `test_file_action` falls back to `OpenFile` when no `action` is
    /// passed, so a Test button that omits it runs — and previews — the
    /// clipboard row with the location verbs' raw substitution, contradicting
    /// the contract the tests above assert.
    #[test]
    fn the_control_window_tests_and_previews_each_verb_as_itself() {
        let control_js = include_str!("../../dist/app.js");
        assert!(control_js.contains("action: box.dataset.command"));
        assert!(control_js.contains("box.dataset.command === 'copy_to_clipboard')"));
        // Single pass in the preview too, for the same reason as the Rust side.
        assert!(!control_js.contains("replaceAll('{path}'"));
        assert!(control_js.contains("function expandPlaceholders("));
    }

    /// End-to-end through a real `cmd.exe`: a location verb's raw substitution
    /// hands the template's own quoting to cmd verbatim, so a documented
    /// `mytool "{path}"` command must survive a path containing spaces — the
    /// `"` reaches cmd as a quote (not the `\"` that `Command::args` used to
    /// produce), the external program receives the path as one argument, and
    /// redirection outside the quotes stays live shell syntax.
    #[cfg(windows)]
    #[test]
    fn windows_shell_spawn_preserves_template_quoting_around_spacey_paths() {
        let dir =
            std::env::temp_dir().join(format!("panoptikon spawn test {}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let input = dir.join("a b.txt");
        std::fs::write(&input, "needle\r\n").unwrap();
        let output = dir.join("out file.txt");

        let shell = substitute_placeholders(
            "findstr needle \"{path}\" > \"{out}\"",
            &input,
            Substitution::Raw,
        )
        .replace("{out}", &output.to_string_lossy());
        let status = super::spawn_shell(&shell).unwrap().wait().unwrap();

        assert!(status.success(), "{shell}");
        let captured = std::fs::read_to_string(&output).unwrap();
        assert!(captured.contains("needle"), "{captured}");
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// The settings "test" for the clipboard verb must build the exact command
    /// line production runs: it threads the verb through so the preview (and the
    /// spawn beside it) substitutes `Quoted`, not the location verbs' `Raw`.
    #[test]
    fn the_clipboard_test_command_matches_the_production_quoted_line() {
        let path = std::path::Path::new(if cfg!(windows) {
            "C:\\cache\\ab\\a & b.png"
        } else {
            "/cache/ab/a & b.png"
        });
        let spec = super::relay::CommandSpec {
            mode: super::relay::CommandMode::CustomShell,
            shell_command: "myclip {path}".into(),
            ..Default::default()
        };

        // The test preview equals the production quoted substitution...
        let production = substitute_placeholders(&spec.shell_command, path, Substitution::Quoted);
        assert_eq!(
            expanded_file_action_preview(&spec, path, RelayAction::CopyToClipboard),
            production
        );
        // ...and is genuinely the quoted form, not the raw one a location verb
        // would have produced from the same template.
        assert_ne!(
            production,
            substitute_placeholders(&spec.shell_command, path, Substitution::Raw)
        );
    }

    #[test]
    fn macos_accessory_policy_requires_a_tray_and_no_visible_windows() {
        assert!(should_use_macos_accessory_policy(true, false));
        assert!(!should_use_macos_accessory_policy(true, true));
        assert!(!should_use_macos_accessory_policy(false, false));
        assert!(!should_use_macos_accessory_policy(false, true));
    }

    /// The AppImage scrub drops exactly the mount-rooted PYTHONPATH entries
    /// (plus launcher-introduced empty segments) and leaves clean values —
    /// including their empty segments — untouched.
    #[test]
    fn appimage_pythonpath_scrub() {
        let appdir = std::path::Path::new("/tmp/.mount_PanoptNPlAbN");
        // The exact value AppRun exports over an unset PYTHONPATH.
        assert_eq!(
            pythonpath_without_appdir("/tmp/.mount_PanoptNPlAbN/usr/share/pyshared/:", appdir),
            Some(None)
        );
        // A user entry behind the poison survives; the empty segment does not.
        assert_eq!(
            pythonpath_without_appdir(
                "/tmp/.mount_PanoptNPlAbN/usr/share/pyshared/::/home/u/lib",
                appdir
            ),
            Some(Some("/home/u/lib".to_string()))
        );
        // No mount entries: leave the value alone, empty segments included.
        assert_eq!(pythonpath_without_appdir("/home/u/lib:", appdir), None);
        assert_eq!(pythonpath_without_appdir("", appdir), None);
        // Similar-prefix paths are not mount entries.
        assert_eq!(
            pythonpath_without_appdir("/tmp/.mount_PanoptNPlAbN-other/lib", appdir),
            None
        );
    }

    /// Production and development manifests stay product-separated, updater
    /// signing metadata is present only in production, and the Server is an
    /// explicit sidecar rather than an arbitrary shell permission.
    #[test]
    fn manifests_separate_products_and_updates() {
        let production: serde_json::Value =
            serde_json::from_str(include_str!("../tauri.conf.json")).unwrap();
        let development: serde_json::Value =
            serde_json::from_str(include_str!("../tauri.dev.conf.json")).unwrap();
        assert_eq!(production["identifier"], "app.panoptikon.desktop");
        assert_eq!(development["identifier"], "app.panoptikon.desktop.dev");
        assert_eq!(
            development["bundle"]["macOS"]["entitlements"],
            "Entitlements.dev.plist"
        );
        assert_eq!(
            production["bundle"]["externalBin"][0],
            "binaries/panoptikon"
        );
        assert_eq!(
            production["bundle"]["resources"]["resources/pdfium/"],
            "pdfium/"
        );
        assert_eq!(
            production["bundle"]["macOS"]["frameworks"][0],
            "./resources/pdfium/libpdfium.dylib"
        );
        assert!(
            production["bundle"]["createUpdaterArtifacts"]
                .as_bool()
                .unwrap()
        );
        assert!(
            production["plugins"]["updater"]["pubkey"]
                .as_str()
                .is_some_and(|key| key.len() > 100)
        );
        assert!(
            development["plugins"]["updater"]["endpoints"]
                .as_array()
                .unwrap()
                .is_empty()
        );
    }

    /// The bundled control and external setup windows receive separate,
    /// explicitly enumerated application commands.
    #[test]
    fn desktop_capabilities_are_window_scoped_and_command_limited() {
        let capability: serde_json::Value =
            serde_json::from_str(include_str!("../capabilities/control.json")).unwrap();
        assert_eq!(capability["windows"], serde_json::json!(["control"]));
        assert_eq!(
            capability["permissions"],
            serde_json::json!(["core:default", "allow-control-commands"])
        );
        let control_permission: toml::Value =
            toml::from_str(include_str!("../permissions/control_commands.toml")).unwrap();
        let allowed_commands = control_permission["permission"][0]["commands"]["allow"]
            .as_array()
            .unwrap()
            .iter()
            .map(|command| command.as_str().unwrap())
            .collect::<std::collections::BTreeSet<_>>();
        let expected_commands = [
            "get_status",
            "get_startup_warnings",
            "open_action_command",
            "open_setup_command",
            "restart_server",
            "set_local_server_enabled",
            "set_start_at_login",
            "open_known_folder",
            "log_tail",
            "relay_status",
            "relay_revoke",
            "relay_set_mappings",
            "choose_relay_folder",
            "file_action_commands",
            "set_file_action_commands",
            "choose_file_action_application",
            "choose_file_action_test_file",
            "test_file_action",
            "get_server_configuration",
            "set_server_configuration",
            "setup_accelerator",
            "get_search_cache_stats",
            "clear_search_result_cache",
            "set_search_cache_size",
            "set_relay_enabled",
            "set_share_cache_max_bytes",
            "clear_share_cache",
            "get_update_state",
            "check_for_updates",
            "open_update_window",
            "set_automatic_update_checks",
            "quit_desktop",
        ]
        .into_iter()
        .collect::<std::collections::BTreeSet<_>>();
        assert_eq!(allowed_commands, expected_commands);
        let control_js = include_str!("../../dist/app.js");
        let invoked_commands = control_js
            .split("invoke('")
            .skip(1)
            .filter_map(|suffix| suffix.split('\'').next())
            .collect::<std::collections::BTreeSet<_>>();
        assert!(
            invoked_commands.is_subset(&allowed_commands),
            "control frontend invokes commands absent from its capability: {:?}",
            invoked_commands
                .difference(&allowed_commands)
                .collect::<Vec<_>>()
        );

        let update: serde_json::Value =
            serde_json::from_str(include_str!("../capabilities/update.json")).unwrap();
        assert_eq!(update["windows"], serde_json::json!(["update"]));
        assert_eq!(
            update["permissions"],
            serde_json::json!(["core:default", "allow-update-window-commands"])
        );
        let update_permission: toml::Value =
            toml::from_str(include_str!("../permissions/update_commands.toml")).unwrap();
        let update_allowed = update_permission["permission"][0]["commands"]["allow"]
            .as_array()
            .unwrap()
            .iter()
            .map(|command| command.as_str().unwrap())
            .collect::<std::collections::BTreeSet<_>>();
        let update_js = include_str!("../../dist/update.js");
        let update_invoked = update_js
            .split("invoke('")
            .skip(1)
            .filter_map(|suffix| suffix.split('\'').next())
            .collect::<std::collections::BTreeSet<_>>();
        assert!(
            update_invoked.is_subset(&update_allowed),
            "update frontend invokes commands absent from its capability: {:?}",
            update_invoked
                .difference(&update_allowed)
                .collect::<Vec<_>>()
        );

        for (capability_source, permission_source, window, permission, frontend) in [
            (
                include_str!("../capabilities/relay_pairing.json"),
                include_str!("../permissions/relay_pairing_commands.toml"),
                "relay-pairing",
                "allow-relay-pairing-commands",
                include_str!("../../dist/pairing.js"),
            ),
            (
                include_str!("../capabilities/relay_mapping.json"),
                include_str!("../permissions/relay_mapping_commands.toml"),
                "relay-mapping",
                "allow-relay-mapping-commands",
                include_str!("../../dist/mapping.js"),
            ),
        ] {
            let capability: serde_json::Value = serde_json::from_str(capability_source).unwrap();
            assert_eq!(capability["windows"], serde_json::json!([window]));
            assert_eq!(
                capability["permissions"],
                serde_json::json!(["core:default", permission])
            );
            let commands: toml::Value = toml::from_str(permission_source).unwrap();
            let allowed = commands["permission"][0]["commands"]["allow"]
                .as_array()
                .unwrap()
                .iter()
                .map(|command| command.as_str().unwrap())
                .collect::<std::collections::BTreeSet<_>>();
            let invoked = frontend
                .split("invoke('")
                .skip(1)
                .filter_map(|suffix| suffix.split('\'').next())
                .collect::<std::collections::BTreeSet<_>>();
            assert!(
                invoked.is_subset(&allowed),
                "{window} frontend invokes commands absent from its capability: {:?}",
                invoked.difference(&allowed).collect::<Vec<_>>()
            );
        }

        let launch_html = include_str!("../../dist/launch.html");
        let launch_js = include_str!("../../dist/launch.js");
        let launch_logo = include_str!("../../dist/spinner_text.svg");
        assert!(launch_html.contains("spinner_text.svg"));
        assert!(launch_logo.contains("lines-dark text-light wheel-border-thick"));
        assert!(!launch_js.contains("__TAURI__"));
        assert!(!launch_js.contains("invoke("));

        let setup: serde_json::Value =
            serde_json::from_str(include_str!("../capabilities/setup.json")).unwrap();
        assert_eq!(setup["windows"], serde_json::json!(["launch"]));
        assert_eq!(
            setup["remote"]["urls"],
            serde_json::json!(["http://localhost:*"])
        );
        assert_eq!(
            setup["permissions"],
            serde_json::json!([
                "core:default",
                "allow-choose-scan-folders",
                "allow-open-panoptikon-page"
            ])
        );
        assert_eq!(setup["local"], false);
        let picker_permission = include_str!("../permissions/choose_scan_folders.toml");
        assert!(picker_permission.contains("commands.allow = [\"choose_scan_folders\"]"));
        let browser_permission = include_str!("../permissions/open_panoptikon_page.toml");
        assert!(browser_permission.contains("commands.allow = [\"open_panoptikon_page\"]"));
    }

    #[test]
    fn browser_facing_desktop_urls_use_localhost() {
        assert_eq!(
            local_browser_url(16342, "/desktop/setup"),
            "http://localhost:16342/desktop/setup"
        );
    }

    #[test]
    fn update_tray_label_reflects_persisted_availability() {
        assert_eq!(update_menu_label(None, false), "Check for Updates…");
        assert_eq!(update_menu_label(Some("0.3.0"), false), "Update to 0.3.0…");
        assert_eq!(
            update_menu_label(Some("0.3.0"), true),
            updates_disabled_text().0
        );
        assert_eq!(
            disabled_text(false).0,
            "Updates disabled (development build)"
        );
        assert_eq!(disabled_text(true).0, "Updates managed by package manager");
    }

    #[test]
    fn update_window_preserves_link_targets_and_requires_explicit_confirmation() {
        let update_js = include_str!("../../dist/update.js");
        assert!(update_js.contains("const url = match[3]"));
        assert!(update_js.contains("invoke?.('open_update_link', { url })"));
        assert!(!update_js.contains("url: match[3]"));
        assert!(update_js.contains("confirmedWorkState: byId('confirm-active-work').checked"));
        assert!(!update_js.contains("!state.active_work ||"));
        assert!(update_js.contains("next.active_work || next.active_work_unknown"));
        assert!(update_js.contains("previousWorkState !== nextWorkState"));
        assert!(update_js.contains("ACTIVE_WORK_UNKNOWN"));
        assert!(
            update_js
                .contains("next.available && (!next.fresh || !next.can_install) && !next.checking")
        );
    }

    #[test]
    fn update_frontends_use_authoritative_presentation_state() {
        let control_js = include_str!("../../dist/app.js");
        assert!(control_js.contains("messages[update.presentation_state]"));
        assert!(control_js.contains("update.presentation_state === 'current'"));
        assert!(control_js.contains("byId('check-updates').disabled = update.updates_disabled"));

        let update_js = include_str!("../../dist/update.js");
        assert!(update_js.contains("const presentation = next.presentation_state"));
        assert!(update_js.contains("presentation === 'failed'"));
        assert!(update_js.contains("formatPublishedAt(next.published_at)"));
        assert!(include_str!("../../dist/update.html").contains("id=\"published\""));
    }

    #[test]
    fn overview_exposes_start_at_login_setting() {
        let control_html = include_str!("../../dist/index.html");
        let control_js = include_str!("../../dist/app.js");
        assert!(control_html.contains("id=\"start-at-login\""));
        assert!(control_html.contains(">Startup and updates</h3>"));
        assert!(control_html.contains("Start Panoptikon automatically"));
        assert!(control_html.contains("Run in the background when you sign in</small>"));
        assert!(!control_html.contains("Desktop startup"));
        assert!(control_js.contains("byId('start-at-login').checked = status.start_at_login"));
        assert!(control_js.contains("invoke('set_start_at_login', { enabled })"));
    }
}
