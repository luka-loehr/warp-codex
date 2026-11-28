// On Windows, we don't want to display a console window when the application is running in release
// builds. See https://doc.rust-lang.org/reference/runtime.html#the-windows_subsystem-attribute.
#![cfg_attr(feature = "release_bundle", windows_subsystem = "windows")]

use std::path::Path;

use anyhow::Result;
use warp_core::AppId;
use warp_core::channel::{Channel, ChannelConfig, ChannelState, OzConfig, WarpServerConfig};

/// One-time migration from WarpCodex v0.1.0–v0.1.2's `~/.warp-oss` folder to `~/.warp-codex`.
/// Never reads, symlinks, or modifies `~/.warp` (real Warp's directory).
fn migrate_legacy_warpcodex_dir() {
    let Some(home) = dirs::home_dir() else {
        return;
    };
    let legacy = home.join(".warp-oss");
    let target = home.join(".warp-codex");
    if !target.exists() && legacy.is_dir() {
        let _ = copy_dir_recursive(&legacy, &target);
    }
}

fn copy_dir_recursive(src: &Path, dst: &Path) -> std::io::Result<()> {
    std::fs::create_dir_all(dst)?;
    for entry in std::fs::read_dir(src)? {
        let entry = entry?;
        let file_type = entry.file_type()?;
        let dst_path = dst.join(entry.file_name());
        if file_type.is_dir() {
            copy_dir_recursive(&entry.path(), &dst_path)?;
        } else if file_type.is_file() {
            let _ = std::fs::copy(entry.path(), dst_path);
        }
    }
    Ok(())
}

// Simple wrapper around warp::run() for WarpCodex local builds.
fn main() -> Result<()> {
    migrate_legacy_warpcodex_dir();

    let mut state = ChannelState::new(
        Channel::Oss,
        ChannelConfig {
            app_id: AppId::new("com", "lukaloehr", "WarpCodex"),
            logfile_name: "warp-codex.log".into(),
            server_config: WarpServerConfig {
                server_root_url: "http://127.0.0.1:9".into(),
                rtc_server_url: "ws://127.0.0.1:9/graphql/v2".into(),
                session_sharing_server_url: None,
                prewarmed_sandbox_control_url: None,
                firebase_auth_api_key: "".into(),
                iap_config: None,
            },
            oz_config: OzConfig {
                oz_root_url: "http://127.0.0.1:9".into(),
                workload_audience_url: None,
            },
            telemetry_config: None,
            crash_reporting_config: None,
            autoupdate_config: None,
            mcp_static_config: None,
        },
    );
    if cfg!(debug_assertions) {
        state = state.with_additional_features(warp_core::features::DEBUG_FLAGS);
    }
    ChannelState::set(state);

    warp::run()
}

// If we're not using an external plist, embed the following as the Info.plist.
#[cfg(all(not(feature = "extern_plist"), target_os = "macos"))]
embed_plist::embed_info_plist_bytes!(r#"
    <?xml version="1.0" encoding="UTF-8"?>
    <!DOCTYPE plist PUBLIC "-//Apple Computer//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
    <plist version="1.0">
    <dict>
    <key>CFBundleDevelopmentRegion</key>
    <string>English</string>
    <key>CFBundleDisplayName</key>
    <string>WarpCodex</string>
    <key>CFBundleExecutable</key>
    <string>warp-oss</string>
    <key>CFBundleIdentifier</key>
    <string>com.lukaloehr.warp-codex</string>
    <key>CFBundleInfoDictionaryVersion</key>
    <string>6.0</string>
    <key>CFBundleName</key>
    <string>WarpCodex</string>
    <key>CFBundlePackageType</key>
    <string>APPL</string>
    <key>CFBundleShortVersionString</key>
    <string>0.1.3</string>
    <key>LSApplicationCategoryType</key>
    <string>public.app-category.developer-tools</string>
    <key>NSHighResolutionCapable</key>
    <true/>
    <key>UIDesignRequiresCompatibility</key>
    <true/>
    <key>CFBundleURLTypes</key>
    <array><dict><key>CFBundleURLName</key><string>Custom App</string><key>CFBundleURLSchemes</key><array><string>warpcodex</string></array></dict></array>
    <key>NSHumanReadableCopyright</key>
    <string>© 2026, WarpCodex Contributors (AGPL-3.0 / MIT)</string>
    </dict>
    </plist>
"#.as_bytes());
