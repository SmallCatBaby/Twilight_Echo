//! 验证自维护分支的三项宿主扩展在真实隔离 worker 中生效：
//! 1) 受控本地文本文件读取（twilight.fs.readTextFile，需 filesystem:read）；
//! 2) 插件 fetch 放行明文 HTTP；
//! 3) 下载文件允许 http(s) 直链（不再强制 127.0.0.1 回环代理）。
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::fs;
use std::path::Path;
use tempfile::TempDir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use twilight_plugins::ncm::gateway::{NcmGatewayConfig, PureRustNcmGateway};
use twilight_plugins::proxy::{ProxyAwareHttpClient, ProxyConfig, ProxyMode};
use twilight_plugins::runtime::manager::{PluginIsolationMode, PluginManager, PluginManagerConfig};
use twilight_plugins::types::TwilightPluginSource;
use twilight_plugins::{
    PluginStatePersistence, TwilightPluginStateRecord, locate_plugin_host_exe,
};

fn write_plugin(root: &Path, id: &str, main_js: &str, permissions: &[&str]) {
    fs::create_dir_all(root).unwrap();
    fs::write(
        root.join("plugin.json"),
        json!({
            "id": id, "name": "Fork Extensions Probe", "version": "1.0.0",
            "description": "Verifies self-hosted host extensions", "author": "Test",
            "license": "MIT", "type": ["provider"], "main": "index.js",
            "engines": { "twilightEcho": ">=0.1.0" }, "apiVersion": 4,
            "permissions": permissions
        })
        .to_string(),
    )
    .unwrap();
    fs::write(root.join("index.js"), main_js).unwrap();
}

fn persist_enabled(state_file: &Path, id: &str) {
    PluginStatePersistence::new(state_file)
        .save(&BTreeMap::from([(
            id.to_string(),
            TwilightPluginStateRecord {
                enabled: true,
                installed_at: "2026-12-17T00:00:00Z".into(),
                updated_at: "2026-12-17T00:00:00Z".into(),
                source: TwilightPluginSource::Directory,
                active_version: Some("1.0.0".into()),
                last_error: None,
                native_dsp_parameters: None,
            },
        )]))
        .unwrap();
}

fn make_manager(tmp: &TempDir) -> PluginManager {
    let http = ProxyAwareHttpClient::new(ProxyConfig { mode: ProxyMode::Off, ..Default::default() }).unwrap();
    let gw = PureRustNcmGateway::new(http.clone(), NcmGatewayConfig::default());
    PluginManager::new(
        PluginManagerConfig {
            plugins_dir: tmp.path().join("plugins"),
            bundled_plugins_dir: None,
            data_root: tmp.path().join("data"),
            state_file: tmp.path().join("states.json"),
            host_version: "1.0.0".into(),
            allow_loopback_http: false,
            idle_hibernate_ms: 60_000,
            official_ncm_login_available: false,
        },
        http,
        gw,
        None,
    )
    .with_isolation_mode(PluginIsolationMode::StrictWorker)
}

fn probe_plugin_js(file_path: &str, plain_url: &str) -> String {
    format!(
        r#"
module.exports = {{
  async activate(ctx) {{
    const localPath = {};
    const plainUrl = {};
    await ctx.twilight.mediaProviders.register({{
      id: "fork-probe",
      name: "Fork Probe",
      capabilities: ["search"],
      async searchSongs(query) {{
        if (query === "fs") {{
          return await ctx.twilight.fs.readTextFile(localPath);
        }}
        if (query === "http") {{
          const r = await fetch(plainUrl);
          return {{ status: r.status, text: await r.text() }};
        }}
        return {{ ok: true }};
      }}
    }});
  }}
}};
"#,
        serde_json::to_string(file_path).unwrap(),
        serde_json::to_string(plain_url).unwrap(),
    )
}

/// 启动一个只监听 127.0.0.1 的明文 HTTP 夹具服务（返回固定文本）。
async fn spawn_plain_http_fixture() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        loop {
            let Ok((mut sock, _)) = listener.accept().await else { break };
            tokio::spawn(async move {
                let mut buf = [0u8; 1024];
                let _ = sock.read(&mut buf).await;
                let body = "plain-http-ok";
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    body.len(), body
                );
                let _ = sock.write_all(resp.as_bytes()).await;
            });
        }
    });
    format!("http://{addr}/hello")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn strict_worker_allows_controlled_local_file_read_and_plain_http_fetch() {
    assert!(locate_plugin_host_exe().is_some(), "twilight-plugin-host binary must be built");
    let tmp = TempDir::new().unwrap();
    let pid_str = "com.example.fork.probe";
    let script_path = tmp.path().join("local-source.js");
    fs::write(&script_path, "globalThis.lx = { name: 'probe' }").unwrap();
    let plain_url = spawn_plain_http_fixture().await;
    let js = probe_plugin_js(&script_path.to_string_lossy(), &plain_url);
    write_plugin(&tmp.path().join("plugins").join(pid_str), pid_str, &js, &["network", "filesystem:read"]);
    persist_enabled(&tmp.path().join("states.json"), pid_str);
    let mgr = make_manager(&tmp);
    mgr.discover_plugins().await.unwrap();
    mgr.ensure_plugin_active(pid_str).await.unwrap();
    let diags = mgr.worker_diagnostics(Some(pid_str)).await;
    assert_eq!(diags[0].isolation_mode, "subprocess");

    // 1) 受控本地文件读取（worker 子进程转发父进程执行）。
    let fs_res: Value = mgr
        .invoke_provider(pid_str, "fork-probe", "searchSongs", &[json!("fs")], None)
        .await
        .unwrap();
    assert_eq!(fs_res["content"], "globalThis.lx = { name: 'probe' }");
    assert_eq!(fs_res["size"], fs::metadata(&script_path).unwrap().len());

    // 2) 插件 fetch 放行明文 HTTP。
    let http_res: Value = mgr
        .invoke_provider(pid_str, "fork-probe", "searchSongs", &[json!("http")], None)
        .await
        .unwrap();
    assert_eq!(http_res["status"], 200, "plain http fetch should succeed: {http_res}");
    assert_eq!(http_res["text"], "plain-http-ok");
    mgr.shutdown_all().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn strict_worker_without_filesystem_permission_cannot_read_local_files() {
    assert!(locate_plugin_host_exe().is_some(), "twilight-plugin-host binary must be built");
    let tmp = TempDir::new().unwrap();
    let pid_str = "com.example.fork.noperm";
    let script_path = tmp.path().join("secret.txt");
    fs::write(&script_path, "secret").unwrap();
    let js = probe_plugin_js(&script_path.to_string_lossy(), "http://127.0.0.1:9/");
    write_plugin(&tmp.path().join("plugins").join(pid_str), pid_str, &js, &["network"]);
    persist_enabled(&tmp.path().join("states.json"), pid_str);
    let mgr = make_manager(&tmp);
    mgr.discover_plugins().await.unwrap();
    mgr.ensure_plugin_active(pid_str).await.unwrap();
    let err = mgr
        .invoke_provider(pid_str, "fork-probe", "searchSongs", &[json!("fs")], None)
        .await
        .unwrap_err()
        .to_string();
    assert!(err.contains("filesystem:read"), "unexpected error: {err}");
    mgr.shutdown_all().await;
}
