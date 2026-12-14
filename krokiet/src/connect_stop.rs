use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use czkawka_core::common::progress_stop_handler::{request_scan_stop, set_scan_paused};
use slint::ComponentHandle;

use crate::MainWindow;

pub(crate) fn connect_stop_button(app: &MainWindow, stop_sender: Arc<AtomicBool>) {
    let stop = stop_sender.clone();
    app.on_scan_stopping(move || {
        request_scan_stop(&stop);
    });
    app.on_scan_pause_changed(move |paused| {
        set_scan_paused(&stop_sender, paused);
    });
}
