use tauri::{Manager, RunEvent};
use tauri_plugin_shell::ShellExt;
use std::sync::Mutex;

struct SidecarProcess(Mutex<Option<tauri_plugin_shell::process::CommandChild>>);

#[cfg_attr(mobile, tauri::mobile_entry_point)]
pub fn run() {
    tauri::Builder::default()
        .plugin(tauri_plugin_shell::init())
        .manage(SidecarProcess(Mutex::new(None)))
        .setup(|app| {
            let sidecar_command = app.shell().sidecar("media-server").unwrap();
            let (_rx, child) = sidecar_command.spawn().expect("failed to spawn media-server");

            let state = app.state::<SidecarProcess>();
            *state.0.lock().unwrap() = Some(child);

            Ok(())
        })
        .build(tauri::generate_context!())
        .expect("error while building tauri application")
        .run(|app_handle, event| {
            if let RunEvent::Exit = event {
                let state = app_handle.state::<SidecarProcess>();
                if let Some(child) = state.0.lock().unwrap().take() {
                    let _ = child.kill();
                }
            }
        });
}