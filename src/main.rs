// SPDX-License-Identifier: GPL-3.0-only
#[macro_use]
extern crate tracing;

mod a11y;
mod comp;
mod notifications;
mod service;
#[cfg(feature = "systemd")]
mod systemd;

use color_eyre::Result;
use color_eyre::eyre::WrapErr;
use launch_pad::process::Process;
use launch_pad::{ProcessKey, ProcessManager};
use service::SessionRequest;
use std::env;
use std::os::fd::AsRawFd;
use std::pin::Pin;
use std::sync::Arc;
#[cfg(any(feature = "autostart", feature = "systemd"))]
use std::{path::Path, sync::OnceLock};
#[cfg(feature = "systemd")]
use systemd::{get_systemd_env, spawn_scope};
use tokio::signal::unix::{SignalKind, signal};
use tokio::sync::mpsc::{Receiver, Sender};
use tokio::sync::{Mutex, Notify, oneshot};
use tokio::time::{Duration, Instant};
use tokio_util::sync::CancellationToken;
use tracing::Instrument;
use tracing::metadata::LevelFilter;
use tracing_subscriber::prelude::*;
use tracing_subscriber::{EnvFilter, fmt};
#[cfg(feature = "autostart")]
use {
	std::collections::HashSet,
	std::path::PathBuf,
	std::process::{Command, Stdio},
};

use crate::notifications::{
	DAEMON_NOTIFICATIONS_FD, PANEL_NOTIFICATIONS_FD, notifications_process,
};
#[cfg(feature = "autostart")]
const AUTOSTART_DIR: &str = "autostart";
#[cfg(feature = "autostart")]
const ENVIRONMENT_NAME: &str = "COSMIC";

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
	if let Some(arg) = env::args().nth(1)
		&& (arg == "--version" || arg == "-V")
	{
		println!("cosmic-session {}", env!("CARGO_PKG_VERSION"));
		return Ok(());
	}

	color_eyre::install().wrap_err("failed to install color_eyre error handler")?;

	let trace = tracing_subscriber::registry();
	let env_filter = EnvFilter::builder()
		.with_default_directive(LevelFilter::INFO.into())
		.from_env_lossy();

	#[cfg(feature = "systemd")]
	if let Ok(journald) = tracing_journald::layer() {
		trace
			.with(journald)
			.with(env_filter)
			.try_init()
			.wrap_err("failed to initialize logger")?;
	} else {
		trace
			.with(fmt::layer())
			.with(env_filter)
			.try_init()
			.wrap_err("failed to initialize logger")?;
		warn!("failed to connect to journald")
	}

	#[cfg(not(feature = "systemd"))]
	trace
		.with(fmt::layer())
		.with(env_filter)
		.try_init()
		.wrap_err("failed to initialize logger")?;

	log_panics::init();

	let (session_tx, mut session_rx) = tokio::sync::mpsc::channel(10);
	let session_tx_clone = session_tx.clone();
	let _conn = zbus::connection::Builder::session()
		.name("com.system76.CosmicSession")
		.serve_at(
			"/com/system76/CosmicSession",
			service::SessionService { session_tx },
		)
		.build()
		.await?;

	loop {
		match start(session_tx_clone.clone(), &mut session_rx).await {
			Ok(Status::Exited) => {
				info!("Exited cleanly");
				break;
			}
			Ok(Status::Restarted) => {
				info!("Restarting");
			}
			Err(error) => {
				error!("Restarting after error: {:?}", error);
			}
		};
		// Drain the session channel.
		while session_rx.try_recv().is_ok() {}
	}
	Ok(())
}

#[derive(Debug)]
pub enum Status {
	Restarted,
	Exited,
}

async fn start(
	session_tx: Sender<SessionRequest>,
	session_rx: &mut Receiver<SessionRequest>,
) -> Result<Status> {
	info!("Starting cosmic-session");

	let mut args = env::args().skip(1);
	let (executable, args) = (
		args.next().unwrap_or_else(|| String::from("cosmic-comp")),
		args.collect::<Vec<_>>(),
	);

	let process_manager = ProcessManager::new().await;
	_ = process_manager.set_max_restarts(usize::MAX).await;
	_ = process_manager
		.set_restart_mode(launch_pad::RestartMode::ExponentialBackoff(
			Duration::from_millis(10),
		))
		.await;
	let token = CancellationToken::new();
	let (env_tx, env_rx) = oneshot::channel();

	#[cfg(feature = "systemd")]
	let systemd_env = if *is_systemd_used() {
		get_systemd_env().await
	} else {
		Vec::new()
	};
	#[cfg(not(feature = "systemd"))]
	let systemd_env = Vec::new();
	let compositor_handle = comp::run_compositor(
		&process_manager,
		executable.clone(),
		args,
		systemd_env.clone(),
		token.child_token(),
		env_tx,
		session_tx,
	)
	.wrap_err("failed to start compositor")?;

	let mut env_vars = env_rx
		.await
		.expect("failed to receive environmental variables")
		.into_iter()
		.collect::<Vec<_>>();
	info!(
		"got environmental variables from cosmic-comp: {:?}",
		env_vars
	);

	// now that cosmic-comp is ready, set XDG_SESSION_TYPE=wayland for new
	// processes
	env_vars.extend(
		systemd_env
			.into_iter()
			.chain([("XDG_SESSION_TYPE".to_string(), "wayland".to_string())]),
	);
	#[cfg(feature = "systemd")]
	systemd::set_systemd_environment("XDG_SESSION_TYPE", "wayland").await;

	// expose the session version
	env_vars.push((
		"COSMIC_VERSION".to_string(),
		env!("CARGO_PKG_VERSION").to_string(),
	));
	#[cfg(feature = "systemd")]
	systemd::set_systemd_environment("COSMIC_VERSION", env!("CARGO_PKG_VERSION")).await;

	#[cfg(feature = "logind")]
	let _inhibit_fd = match zbus::Connection::system().await {
		Ok(connection) => match cosmic_login1_zbus::manager::ManagerProxy::new(&connection).await {
			Ok(proxy) => match proxy
				.inhibit(
					cosmic_login1_zbus::manager::InhibitType::HandlePowerKey,
					"Cosmic Session",
					"Show confirmation dialog.",
					"block",
				)
				.await
			{
				Ok(fd) => Some(fd),
				Err(err) => {
					error!("Failed to inhibit power key {err:?}");
					None
				}
			},
			Err(err) => {
				error!("Failed to connect to logind manager {err:?}");
				None
			}
		},
		Err(err) => {
			error!("Failed to connect to system dbus {err:?}");
			None
		}
	};

	let settings_daemon = Component::new(
		"cosmic-settings-daemon",
		&process_manager,
		&env_vars,
		token.child_token(),
	)
	.without_scope();
	settings_daemon
		.start(0)
		.await
		.expect("failed to start settings daemon");

	// notifying the user service manager that we've reached the
	// graphical-session.target, which should only happen after:
	// - cosmic-comp is ready
	// - we've set any related variables
	// - cosmic-settings-daemon is ready
	#[cfg(feature = "systemd")]
	systemd::start_systemd_target().await;
	// Always stop the target when the process exits or panics.
	#[cfg(feature = "systemd")]
	scopeguard::defer! {
		systemd::stop_systemd_target();
	}

	// start a11y if configured
	tokio::spawn(a11y::start_a11y(env_vars.clone(), process_manager.clone()));

	let (panel_notifications_fd, daemon_notifications_fd) =
		notifications::create_socket().expect("Failed to create notification socket");

	let mut daemon_env_vars = env_vars.clone();
	daemon_env_vars.push((
		DAEMON_NOTIFICATIONS_FD.to_string(),
		daemon_notifications_fd.as_raw_fd().to_string(),
	));
	let mut panel_env_vars = env_vars.clone();
	panel_env_vars.push((
		PANEL_NOTIFICATIONS_FD.to_string(),
		panel_notifications_fd.as_raw_fd().to_string(),
	));

	let panel_key = Arc::new(Mutex::new(None));
	let notif_key = Arc::new(Mutex::new(None));

	let notifications_span = info_span!(parent: None, "cosmic-notifications");
	let panel_span = info_span!(parent: None, "cosmic-panel");

	let mut guard = notif_key.lock().await;
	*guard = Some(
		process_manager
			.start(notifications_process(
				notifications_span.clone(),
				"cosmic-notifications",
				notif_key.clone(),
				daemon_env_vars.clone(),
				daemon_notifications_fd,
				panel_span.clone(),
				"cosmic-panel",
				panel_key.clone(),
				panel_env_vars.clone(),
			))
			.await
			.expect("failed to start notifications daemon"),
	);
	drop(guard);

	let mut guard = panel_key.lock().await;
	*guard = Some(
		process_manager
			.start(notifications_process(
				panel_span,
				"cosmic-panel",
				panel_key.clone(),
				panel_env_vars,
				panel_notifications_fd,
				notifications_span,
				"cosmic-notifications",
				notif_key,
				daemon_env_vars,
			))
			.await
			.expect("failed to start panel"),
	);
	drop(guard);

	start_component("cosmic-app-library", &process_manager, &env_vars, &token).await;

	start_component("cosmic-launcher", &process_manager, &env_vars, &token).await;

	start_component("cosmic-workspaces", &process_manager, &env_vars, &token).await;

	start_component("cosmic-osd", &process_manager, &env_vars, &token).await;

	start_component("cosmic-osk", &process_manager, &env_vars, &token).await;

	start_component("cosmic-bg", &process_manager, &env_vars, &token).await;

	start_component("cosmic-greeter", &process_manager, &env_vars, &token).await;

	start_component("cosmic-files-applet", &process_manager, &env_vars, &token).await;

	start_component("cosmic-idle", &process_manager, &env_vars, &token).await;

	#[cfg(feature = "autostart")]
	if !*is_systemd_used() {
		info!("looking for autostart folders");
		let mut directories_to_scan = Vec::new();

		// we start by taking user specific directories, so that we can
		// deduplicate and ensure user overrides are respected

		// user specific directories
		if let Some(user_config_dir) = dirs::config_dir() {
			directories_to_scan.push(user_config_dir.join(AUTOSTART_DIR));
		}

		// system-wide directories
		if let Some(xdg_config_dirs) = env::var_os("XDG_CONFIG_DIRS") {
			let xdg_config_dirs = xdg_config_dirs
				.into_string()
				.expect("Invalid XDG_CONFIG_DIRS");
			let dir_list = xdg_config_dirs.split(":");

			for dir in dir_list {
				directories_to_scan.push(PathBuf::from(dir).join(AUTOSTART_DIR));
			}
		} else {
			directories_to_scan.push(PathBuf::from("/etc/xdg/").join(AUTOSTART_DIR));
		}

		info!("found autostart folders: {:?}", directories_to_scan);

		let mut dedupe = HashSet::new();

		let iter = freedesktop_desktop_entry::Iter::new(directories_to_scan.into_iter());
		let autostart_env = env_vars.clone();
		for entry in iter.entries::<&str>(None) {
			// we've already tried to execute this!
			if dedupe.contains(&entry.appid) {
				continue;
			}

			// skip if we have an OnlyShowIn entry that doesn't include COSMIC
			if let Some(only_show_in) = entry.only_show_in()
				&& !only_show_in.contains(&ENVIRONMENT_NAME)
			{
				continue;
			}

			// ... OR we have a NotShowIn entry that includes COSMIC
			if let Some(not_show_in) = entry.not_show_in()
				&& not_show_in.contains(&ENVIRONMENT_NAME)
			{
				continue;
			}

			info!(
				"trying to start appid {} ({})",
				entry.appid,
				entry.path.display()
			);

			if let Some(exec_raw) = entry.exec() {
				let mut exec_words = exec_raw.split(" ");

				if let Some(program_name) = exec_words.next() {
					// filter out any placeholder args, since we might not be
					// able to deal with them
					let filtered_args = exec_words
						.filter(|s| !s.starts_with("%"))
						.collect::<Vec<_>>();

					// escape them
					let escaped_args = shell_words::split(&filtered_args.join(" "));
					if let Ok(args) = escaped_args {
						info!("trying to start {} {}", program_name, args.join(" "));

						let mut command = Command::new(program_name);
						command.args(args);

						// add relevant envs
						for (k, v) in &autostart_env {
							command.env(k, v);
						}

						// detach stdin/out/err (should we?)
						let child = command
							.stdin(Stdio::null())
							.stdout(Stdio::null())
							.stderr(Stdio::null())
							.spawn();

						if let Ok(child) = child {
							info!(
								"successfully started program {} {}",
								entry.appid,
								child.id()
							);
							dedupe.insert(entry.appid);
						} else {
							info!("could not start program {}", entry.appid);
						}
					} else {
						let why = escaped_args.unwrap_err();
						error!(?why, "could not parse arguments");
					}
				}
			}
		}
		info!("started {} programs", dedupe.len());
	}

	let mut sigterm = signal(SignalKind::terminate()).expect("Failed to bind SIGTERM handler");
	let mut sigint = signal(SignalKind::interrupt()).expect("Failed to bind SIGINT handler");
	let mut status = Status::Exited;
	let session_dbus_rx_next = session_rx.recv();
	tokio::select! {
		res = session_dbus_rx_next => {
			match res {
				Some(service::SessionRequest::Exit) => {
					info!("EXITING: session exited by request");
				}
				Some(service::SessionRequest::Restart) => {
					info!("RESTARTING: session restarted by request");
					status = Status::Restarted;
				}
				None => {
					warn!("exit channel dropped session");
				}
			}
		},
		_ = sigterm.recv() => {
			info!("EXITING: received SIGTERM request to terminate");
		},
		_ = sigint.recv() => {
			info!("EXITING: received SIGINT request to terminate");
		}
	}

	compositor_handle.abort();
	token.cancel();
	settings_daemon.stop().await;

	tokio::time::sleep(std::time::Duration::from_secs(2)).await;
	Ok(status)
}

async fn start_component(
	cmd: &'static str,
	process_manager: &ProcessManager,
	env_vars: &[(String, String)],
	token: &CancellationToken,
) {
	let component = Component::new(cmd, process_manager, env_vars, token.child_token());
	if let Err(err) = component.start(0).await {
		let _enter = component.span.enter();
		error!("failed to start {}: {}", cmd, err);
	}
}

/// How long a component has to run before earlier exits no longer count.
const STABLE_AFTER: Duration = Duration::from_secs(60);

/// Delay before a component is started again after `attempt` short runs in a row.
fn restart_delay(attempt: u32) -> Duration {
	Duration::from_millis(250 << attempt.min(8)).min(Duration::from_secs(60))
}

/// A part of the session that has to be running for as long as the session does.
///
/// launch-pad starts a process again when it fails or is killed by a signal, but not when it
/// exits with status 0. Several components catch SIGTERM and do just that, which left the session
/// without them until the next login. Those are started again here.
#[derive(Clone)]
struct Component {
	cmd: &'static str,
	span: tracing::Span,
	process_manager: ProcessManager,
	env_vars: Arc<Vec<(String, String)>>,
	/// Cancelled when the session ends
	token: CancellationToken,
	scope: bool,
	key: Arc<std::sync::Mutex<Option<ProcessKey>>>,
	exited: Arc<Notify>,
}

impl Component {
	fn new(
		cmd: &'static str,
		process_manager: &ProcessManager,
		env_vars: &[(String, String)],
		token: CancellationToken,
	) -> Self {
		Self {
			cmd,
			span: info_span!(parent: None, "component", name = cmd),
			process_manager: process_manager.clone(),
			env_vars: Arc::new(env_vars.to_vec()),
			token,
			scope: true,
			key: Arc::default(),
			exited: Arc::default(),
		}
	}

	/// Leave the process in the scope of the session.
	fn without_scope(mut self) -> Self {
		self.scope = false;
		self
	}

	/// Boxed, because the exit callback calls it again.
	fn start(&self, attempt: u32) -> Pin<Box<dyn Future<Output = Result<()>> + Send>> {
		let this = self.clone();
		Box::pin(async move {
			let started = Instant::now();
			let (stdout_span, stderr_span) = (this.span.clone(), this.span.clone());
			let on_exit = this.clone();
			let scope = this.scope;
			let process = Process::new()
				.with_executable(this.cmd)
				.with_env(this.env_vars.iter().cloned())
				.with_on_stdout(move |_, _, line| {
					let stdout_span = stdout_span.clone();
					async move {
						info!("{}", line);
					}
					.instrument(stdout_span)
				})
				.with_on_stderr(move |_, _, line| {
					let stderr_span = stderr_span.clone();
					async move {
						warn!("{}", line);
					}
					.instrument(stderr_span)
				})
				.with_on_start(move |pman, pkey, _will_restart| async move {
					#[cfg(feature = "systemd")]
					if scope
						&& *is_systemd_used()
						&& let Ok((innr_cmd, Some(pid))) = pman.get_exe_and_pid(pkey).await
						&& let Err(err) = spawn_scope(innr_cmd.clone(), vec![pid]).await
					{
						warn!(
							"Failed to spawn scope for {}. Creating transient unit failed with {}",
							innr_cmd, err
						);
					};
				})
				.with_on_exit(move |_, _, code, will_restart| {
					on_exit.exited(code, will_restart, attempt, started);
					async {}
				});
			let key = this.process_manager.start(process).await?;
			*this.key.lock().unwrap() = Some(key);
			Ok(())
		})
	}

	fn exited(&self, code: Option<i32>, will_restart: bool, attempt: u32, started: Instant) {
		if self.token.is_cancelled() || self.process_manager.is_stopped() {
			self.exited.notify_one();
			return;
		}
		match code {
			Some(code) => error!("{} exited with status {code}", self.cmd),
			None => error!("{} was ended by a signal", self.cmd),
		}
		if will_restart {
			return;
		}

		let this = self.clone();
		let mut attempt = if started.elapsed() >= STABLE_AFTER {
			0
		} else {
			attempt + 1
		};
		tokio::spawn(async move {
			loop {
				let delay = restart_delay(attempt);
				info!("starting {} again in {} ms", this.cmd, delay.as_millis());
				tokio::select! {
					() = this.token.cancelled() => return,
					() = tokio::time::sleep(delay) => {}
				}
				if this.process_manager.is_stopped() {
					return;
				}
				match this.start(attempt).await {
					Ok(()) => return,
					Err(err) => {
						error!("failed to start {} again: {err}", this.cmd);
						attempt += 1;
					}
				}
			}
		});
	}

	/// Stop the process at the end of the session, and wait for it a moment.
	async fn stop(&self) {
		self.token.cancel();
		let Some(key) = self.key.lock().unwrap().take() else {
			return;
		};
		if let Err(err) = self.process_manager.stop_process(key).await {
			error!(?err, "Failed to gracefully stop {}.", self.cmd);
		} else if tokio::time::timeout(Duration::from_secs(1), self.exited.notified())
			.await
			.is_err()
		{
			error!("{} did not respond to the request to stop.", self.cmd);
		}
	}
}

/// Determine if systemd is used as the init system. This should work on all
/// linux distributions.
#[cfg(any(feature = "autostart", feature = "systemd"))]
fn is_systemd_used() -> &'static bool {
	static IS_SYSTEMD_USED: OnceLock<bool> = OnceLock::new();
	IS_SYSTEMD_USED.get_or_init(|| Path::new("/run/systemd/system").exists())
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn delay_grows_up_to_a_minute() {
		assert_eq!(restart_delay(0), Duration::from_millis(250));
		assert_eq!(restart_delay(3), Duration::from_secs(2));
		assert_eq!(restart_delay(100), Duration::from_secs(60));
	}
}
