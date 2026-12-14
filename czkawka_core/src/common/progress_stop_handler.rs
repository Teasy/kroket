use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize};
use std::sync::{Arc, Condvar, Mutex, Weak, atomic};
use std::thread;
use std::thread::{JoinHandle, sleep};
use std::time::{Duration, Instant};

use crossbeam_channel::Sender;
use fun_time::fun_time;

use crate::common::progress_data::{ProgressData, ToolStage};
pub const LOOP_DURATION: u32 = 20;
pub const SEND_PROGRESS_DATA_TIME_BETWEEN: u32 = 200;

pub(crate) struct ProgressThreadHandler {
    progress_thread_handle: JoinHandle<()>,
    progress_thread_running: Arc<AtomicBool>,
    progress_status: ProgressStatus,
}
impl ProgressThreadHandler {
    pub fn new(progress_thread_handle: JoinHandle<()>, progress_thread_running: Arc<AtomicBool>, progress_status: ProgressStatus) -> Self {
        Self {
            progress_thread_handle,
            progress_thread_running,
            progress_status,
        }
    }
    pub fn join_thread(self) {
        self.progress_thread_running.store(false, atomic::Ordering::Relaxed);
        self.progress_thread_handle
            .join()
            .expect("Cannot join progress thread - quite fatal error, but I hope, that it will never happen :)");
    }
    pub fn increase_items(&self, count: usize) {
        self.progress_status.items_counter.fetch_add(count, atomic::Ordering::Relaxed);
    }
    pub fn increase_size(&self, size: u64) {
        self.progress_status.size_counter.fetch_add(size, atomic::Ordering::Relaxed);
    }
    pub fn items_counter(&self) -> &Arc<AtomicUsize> {
        &self.progress_status.items_counter
    }
    pub fn size_counter(&self) -> &Arc<AtomicU64> {
        &self.progress_status.size_counter
    }
}

#[derive(Clone)]
pub(crate) struct ProgressStatus {
    items_counter: Arc<AtomicUsize>,
    size_counter: Arc<AtomicU64>,
}
impl ProgressStatus {
    pub fn new() -> Self {
        Self {
            items_counter: Arc::new(AtomicUsize::new(0)),
            size_counter: Arc::new(AtomicU64::new(0)),
        }
    }
}

pub(crate) fn prepare_thread_handler_common(progress_sender: Option<&Sender<ProgressData>>, stage: ToolStage, max_items: usize, max_size: u64) -> ProgressThreadHandler {
    let progress_status = ProgressStatus::new();
    let progress_thread_running = Arc::new(AtomicBool::new(true));

    let progress_thread_sender = if let Some(progress_sender) = progress_sender.cloned() {
        let progress_status = progress_status.clone();
        let progress_thread_running = progress_thread_running.clone();
        thread::spawn(move || {
            // Use earlier time, to send immediately first message
            let mut time_since_last_send = Instant::now().checked_sub(Duration::from_secs(10u64)).unwrap_or_else(Instant::now);

            loop {
                if time_since_last_send.elapsed().as_millis() > SEND_PROGRESS_DATA_TIME_BETWEEN as u128 {
                    let progress_data = ProgressData {
                        stage,
                        entries_checked: progress_status.items_counter.load(atomic::Ordering::Relaxed),
                        entries_to_check: max_items,
                        bytes_checked: progress_status.size_counter.load(atomic::Ordering::Relaxed),
                        bytes_to_check: max_size,
                    };

                    progress_sender.send(progress_data).expect("Cannot send progress data");
                    time_since_last_send = Instant::now();
                }
                if !progress_thread_running.load(atomic::Ordering::Relaxed) {
                    break;
                }
                sleep(Duration::from_millis(LOOP_DURATION as u64));
            }
        })
    } else {
        thread::spawn(|| {})
    };
    ProgressThreadHandler::new(progress_thread_sender, progress_thread_running, progress_status)
}

// Pauses belong to the scan's existing stop token. Independent core users
// and other operations are never paused merely because the GUI scan is.
static PAUSED_SCANS: Mutex<Vec<Weak<AtomicBool>>> = Mutex::new(Vec::new());
static PAUSE_CHANGED: Condvar = Condvar::new();
static ANY_PAUSED: AtomicBool = AtomicBool::new(false);

/// Request or release a cooperative pause. Workers keep their current stack,
/// hashing state and completed results. This does not signal cancellation.
pub fn set_scan_paused(stop_flag: &Arc<AtomicBool>, paused: bool) {
    let mut scans = PAUSED_SCANS.lock().expect("Pause state poisoned");
    scans.retain(|token| token.strong_count() != 0 && !token.ptr_eq(&Arc::downgrade(stop_flag)));
    if paused && !stop_flag.load(atomic::Ordering::Acquire) {
        scans.push(Arc::downgrade(stop_flag));
    }
    ANY_PAUSED.store(!scans.is_empty(), atomic::Ordering::Release);
    PAUSE_CHANGED.notify_all();
}

/// Stop must wake sleepers, not wait for Resume.
pub fn request_scan_stop(stop_flag: &Arc<AtomicBool>) {
    stop_flag.store(true, atomic::Ordering::Release);
    set_scan_paused(stop_flag, false);
}

#[inline]
pub(crate) fn check_if_stop_received(stop_flag: &Arc<AtomicBool>) -> bool {
    if stop_flag.load(atomic::Ordering::Acquire) { return true; }
    if ANY_PAUSED.load(atomic::Ordering::Acquire) {
        let token = Arc::downgrade(stop_flag);
        let mut scans = PAUSED_SCANS.lock().expect("Pause state poisoned");
        while scans.iter().any(|candidate| candidate.ptr_eq(&token))
            && !stop_flag.load(atomic::Ordering::Acquire)
        {
            // Usually awakened immediately by Resume or Stop. A bounded sleep
            // also respects existing clients that set the atomic flag directly.
            (scans, _) = PAUSE_CHANGED.wait_timeout(scans, Duration::from_millis(100))
                .expect("Pause state poisoned");
        }
    }
    stop_flag.load(atomic::Ordering::Acquire)
}

#[fun_time(message = "send_info_and_wait_for_ending_all_threads", level = "debug")]
pub(crate) fn send_info_and_wait_for_ending_all_threads(progress_thread_run: &Arc<AtomicBool>, progress_thread_handle: JoinHandle<()>) {
    progress_thread_run.store(false, atomic::Ordering::Relaxed);
    progress_thread_handle.join().expect("Cannot join progress thread - quite fatal error, but happens rarely");
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::common::progress_data::DuplicateStage;

    #[test]
    fn test_progress_status_and_stop_flag() {
        let status = ProgressStatus::new();
        assert_eq!(status.items_counter.load(atomic::Ordering::Relaxed), 0);
        assert_eq!(status.size_counter.load(atomic::Ordering::Relaxed), 0);

        status.items_counter.fetch_add(10, atomic::Ordering::Relaxed);
        status.size_counter.fetch_add(1024, atomic::Ordering::Relaxed);

        assert_eq!(status.items_counter.load(atomic::Ordering::Relaxed), 10);
        assert_eq!(status.size_counter.load(atomic::Ordering::Relaxed), 1024);

        let stop_flag = Arc::new(AtomicBool::new(false));
        assert!(!check_if_stop_received(&stop_flag));
        stop_flag.store(true, atomic::Ordering::Relaxed);
        assert!(check_if_stop_received(&stop_flag));
    }

    #[test]
    fn test_progress_thread_handler_with_sender() {
        let (sender, _receiver) = crossbeam_channel::unbounded();
        let handler = prepare_thread_handler_common(Some(&sender), ToolStage::Duplicate(DuplicateStage::FullHashing), 100, 10000);

        assert_eq!(handler.items_counter().load(atomic::Ordering::Relaxed), 0);
        assert_eq!(handler.size_counter().load(atomic::Ordering::Relaxed), 0);

        handler.increase_items(5);
        handler.increase_size(512);
        handler.increase_items(3);
        handler.increase_size(256);

        assert_eq!(handler.items_counter().load(atomic::Ordering::Relaxed), 8);
        assert_eq!(handler.size_counter().load(atomic::Ordering::Relaxed), 768);

        handler.join_thread();
    }

    #[test]
    fn test_progress_thread_handler_without_sender() {
        let handler = prepare_thread_handler_common(None, ToolStage::CollectingFiles(crate::common::model::CheckingMethod::None), 50, 5000);

        handler.increase_items(10);
        handler.increase_size(1000);

        assert_eq!(handler.items_counter().load(atomic::Ordering::Relaxed), 10);
        assert_eq!(handler.size_counter().load(atomic::Ordering::Relaxed), 1000);

        handler.join_thread();
    }

    #[test]
    fn pause_resume_keeps_worker_position_and_isolates_other_scans() {
        let stop = Arc::new(AtomicBool::new(false));
        let other = Arc::new(AtomicBool::new(false));
        set_scan_paused(&stop, true);
        let (sender, receiver) = std::sync::mpsc::channel();
        let worker_token = stop.clone();
        let worker = std::thread::spawn(move || {
            sender.send(1).unwrap();
            let stopped = check_if_stop_received(&worker_token);
            sender.send(if stopped { 3 } else { 2 }).unwrap();
        });
        assert_eq!(receiver.recv_timeout(Duration::from_secs(2)).unwrap(), 1);
        let blocked = receiver.recv_timeout(Duration::from_millis(150));
        let independent = !check_if_stop_received(&other);
        set_scan_paused(&stop, false);
        assert!(matches!(blocked, Err(std::sync::mpsc::RecvTimeoutError::Timeout)));
        assert!(independent);
        assert_eq!(receiver.recv_timeout(Duration::from_secs(2)).unwrap(), 2);
        worker.join().unwrap();
    }

    #[test]
    fn stop_releases_all_paused_workers() {
        let stop = Arc::new(AtomicBool::new(false));
        set_scan_paused(&stop, true);
        let (sender, receiver) = std::sync::mpsc::channel();
        let workers: Vec<_> = (0..4).map(|_| {
            let token = stop.clone();
            let sender = sender.clone();
            std::thread::spawn(move || sender.send(check_if_stop_received(&token)).unwrap())
        }).collect();
        drop(sender);
        let blocked = receiver.recv_timeout(Duration::from_millis(150));
        request_scan_stop(&stop);
        assert!(matches!(blocked, Err(std::sync::mpsc::RecvTimeoutError::Timeout)));
        for _ in 0..4 { assert!(receiver.recv_timeout(Duration::from_secs(2)).unwrap()); }
        for worker in workers { worker.join().unwrap(); }
    }
}
