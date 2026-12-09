//! Warn about low free space on the cache volume during a scan.
//! Disk queries run on a worker, not on the Slint event loop.
use std::io;
use std::path::Path;
use std::sync::mpsc::{self, Receiver, TryRecvError};
use std::time::{Duration, Instant};

use czkawka_core::common::config_cache_path::get_config_cache_path;
use slint::{ComponentHandle, Timer, TimerMode};

use crate::MainWindow;

const LOW_SPACE: u64 = 1024 * 1024 * 1024;
const CHECK_INTERVAL: Duration = Duration::from_secs(60);

#[derive(Default)]
struct WarningState {
    warned: bool,
}

impl WarningState {
    fn should_warn(&mut self, bytes: u64) -> bool {
        if bytes >= LOW_SPACE {
            self.warned = false;
            return false;
        }
        if self.warned {
            return false;
        }
        self.warned = true;
        true
    }
}

#[cfg(windows)]
fn available_space(path: &Path) -> io::Result<u64> {
    use std::os::windows::ffi::OsStrExt;
    use windows_sys::Win32::Storage::FileSystem::GetDiskFreeSpaceExW;
    let wide: Vec<u16> = path.as_os_str().encode_wide().chain(std::iter::once(0)).collect();
    let mut available = 0_u64;
    // SAFETY: wide is a NUL-terminated path; available points to a writable u64.
    // The two unused output pointers are explicitly nullable in this API.
    let ok = unsafe { GetDiskFreeSpaceExW(wide.as_ptr(), &mut available, std::ptr::null_mut(), std::ptr::null_mut()) };
    if ok == 0 { Err(io::Error::last_os_error()) } else { Ok(available) }
}

#[cfg(unix)]
fn available_space(path: &Path) -> io::Result<u64> {
    use std::os::unix::ffi::OsStrExt;
    let path = std::ffi::CString::new(path.as_os_str().as_bytes())
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))?;
    let mut stats = std::mem::MaybeUninit::<libc::statvfs>::uninit();
    // SAFETY: path is a valid C string and stats has writable storage for statvfs.
    if unsafe { libc::statvfs(path.as_ptr(), stats.as_mut_ptr()) } != 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: statvfs returned success, so the output struct is initialized.
    let stats = unsafe { stats.assume_init() };
    let bytes = u128::from(stats.f_bavail) * u128::from(stats.f_frsize);
    Ok(u64::try_from(bytes).unwrap_or(u64::MAX))
}

#[cfg(not(any(windows, unix)))]
fn available_space(_path: &Path) -> io::Result<u64> {
    Err(io::Error::new(io::ErrorKind::Unsupported, "Disk-space query unavailable"))
}

pub(crate) fn start(app: &MainWindow) -> Timer {
    let weak = app.as_weak();
    let timer = Timer::default();
    let mut generation = None;
    let mut last_check: Option<Instant> = None;
    let mut warning = WarningState::default();
    let mut pending: Option<(i32, Receiver<(std::path::PathBuf, io::Result<u64>)>)> = None;
    timer.start(TimerMode::Repeated, Duration::from_secs(1), move || {
        let Some(app) = weak.upgrade() else { return; };
        let active = app.get_scanning().then(|| app.get_scan_generation());
        if active != generation {
            generation = active;
            last_check = None;
            warning = WarningState::default();
        }
        // Drain a result even after a scan ends. Never show a late warning for
        // a previous scan. Keep at most one query in flight.
        if let Some((request_generation, receiver)) = &pending {
            match receiver.try_recv() {
                Ok((path, result)) => {
                    let current = active == Some(*request_generation);
                    pending = None;
                    if current {
                        match result {
                            Ok(bytes) if warning.should_warn(bytes) => {
                                let message = format!(
                                    "Less than 1 GiB of free space on the cache volume.\n\nCache folder: {}\nAvailable: {}\n\nFree up disk space to avoid cache write failures. The scan will continue unless you stop it.",
                                    path.display(), humansize::format_size(bytes, humansize::BINARY)
                                );
                                log::warn!("{message}");
                                app.invoke_show_low_disk_popup(message.into());
                            }
                            Ok(_) => {}
                            Err(error) => log::warn!("Cannot check cache disk free space: {error}"),
                        }
                    }
                }
                Err(TryRecvError::Disconnected) => { pending = None; }
                Err(TryRecvError::Empty) => {}
            }
        }
        let Some(current) = active else { return; };
        if pending.is_some() || last_check.is_some_and(|last| last.elapsed() < CHECK_INTERVAL) {
            return;
        }
        last_check = Some(Instant::now());
        let Some(config) = get_config_cache_path() else { return; };
        let path = config.cache_folder;
        let (sender, receiver) = mpsc::channel();
        match std::thread::Builder::new().name("cache-free-space".to_string()).spawn(move || {
            let result = available_space(&path);
            let _ = sender.send((path, result));
        }) {
            Ok(_) => pending = Some((current, receiver)),
            Err(error) => log::warn!("Cannot start disk-space check: {error}"),
        }
    });
    timer
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn warning_is_once_per_low_space_episode() {
        let mut state = WarningState::default();
        assert!(!state.should_warn(LOW_SPACE));
        assert!(state.should_warn(LOW_SPACE - 1));
        assert!(!state.should_warn(0));
        assert!(!state.should_warn(LOW_SPACE));
        assert!(state.should_warn(LOW_SPACE - 1));
    }

    #[test]
    fn queries_real_filesystem() {
        let path = std::env::temp_dir();
        assert!(available_space(&path).is_ok());
    }
}
