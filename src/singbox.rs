use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use serde_json::{json, Value};
use tokio::fs::{self, OpenOptions};
use tokio::io::AsyncWriteExt;
use tokio::process::Command;
use tokio::sync::Mutex;

pub const COMMAND_EXPIRED: &str = "command expired before execution";

const UNSUPPORTED_INIT: &str =
    "UNSUPPORTED_INIT_SYSTEM: unsupported init system: only systemd and OpenRC are supported";

const MAX_CONFIG: usize = 1024 * 1024;
const MAX_OUTPUT: usize = 4096;
static NEXT_FILE: AtomicU64 = AtomicU64::new(0);

#[derive(Clone)]
pub struct Manager {
    binary: PathBuf,
    config: PathBuf,
    api_port: u16,
    service: ServiceManager,
    write_lock: Arc<Mutex<()>>,
    deadline: Option<tokio::time::Instant>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum InitSystem {
    Systemd,
    OpenRc,
    Unsupported,
}

#[derive(Clone)]
struct ServiceManager {
    init: InitSystem,
    program: PathBuf,
}

impl ServiceManager {
    fn detect() -> Self {
        let systemd_marker = Path::new("/run/systemd/system").exists();
        let openrc_marker = Path::new("/run/openrc/softlevel").exists();
        let systemctl = executable("systemctl");
        let rc_service = executable("rc-service");
        let init =
            detect_init_system(systemd_marker, systemctl.is_some(), openrc_marker, rc_service.is_some());
        let program = match init {
            InitSystem::Systemd => systemctl,
            InitSystem::OpenRc => rc_service,
            InitSystem::Unsupported => None,
        }
        .unwrap_or_default();
        Self { init, program }
    }

    async fn restart(&self) -> Result<(), String> {
        let args = match self.init {
            InitSystem::Systemd => ["restart", "sb.service"],
            InitSystem::OpenRc => ["sb", "restart"],
            InitSystem::Unsupported => {
                return Err(UNSUPPORTED_INIT.into());
            }
        };
        let output =
            run_command(&self.program, &args).await.map_err(|e| format!("SINGBOX_RESTART_FAILED: {e}"))?;
        if !output.status.success() {
            return Err(format!(
                "SINGBOX_RESTART_FAILED: service restart failed: {}",
                limited(&output.stderr)
            ));
        }
        if self.is_running().await? {
            Ok(())
        } else {
            Err("SINGBOX_RESTART_FAILED: sing-box is not running after restart".into())
        }
    }

    async fn is_running(&self) -> Result<bool, String> {
        let args = match self.init {
            InitSystem::Systemd => ["is-active", "--quiet", "sb.service"],
            InitSystem::OpenRc => ["sb", "status", ""],
            InitSystem::Unsupported => {
                return Err(UNSUPPORTED_INIT.into());
            }
        };
        let args: &[&str] = if self.init == InitSystem::OpenRc { &args[..2] } else { &args };
        run_command(&self.program, args)
            .await
            .and_then(|output| match output.status.code() {
                Some(0) => Ok(true),
                Some(3 | 4) => Ok(false),
                Some(1) if self.init == InitSystem::OpenRc => Ok(false),
                _ => Err("service status could not be determined".into()),
            })
            .map_err(|e| format!("SINGBOX_STATUS_FAILED: {e}"))
    }
}

fn detect_init_system(
    systemd_marker: bool,
    systemctl: bool,
    openrc_marker: bool,
    rc_service: bool,
) -> InitSystem {
    if systemd_marker && systemctl {
        InitSystem::Systemd
    } else if openrc_marker && rc_service {
        InitSystem::OpenRc
    } else {
        InitSystem::Unsupported
    }
}

fn executable(name: &str) -> Option<PathBuf> {
    std::env::split_paths(&std::env::var_os("PATH")?).map(|dir| dir.join(name)).find(|path| {
        std::fs::metadata(path).is_ok_and(|m| {
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                m.is_file() && m.permissions().mode() & 0o111 != 0
            }
            #[cfg(not(unix))]
            {
                m.is_file()
            }
        })
    })
}

struct Output {
    status: std::process::ExitStatus,
    stdout: Vec<u8>,
    stderr: Vec<u8>,
}

impl Default for Manager {
    fn default() -> Self {
        Self::new(
            "/opt/monitor/sing-box",
            "/opt/monitor/config/sb.json",
            ServiceManager::detect(),
            crate::api_config::DEFAULT_API_PORT,
        )
    }
}

impl Manager {
    pub fn api_port(&self) -> u16 {
        self.api_port
    }

    pub fn with_api_port(api_port: u16) -> Self {
        Self::new("/opt/monitor/sing-box", "/opt/monitor/config/sb.json", ServiceManager::detect(), api_port)
    }

    fn new(
        binary: impl Into<PathBuf>,
        config: impl Into<PathBuf>,
        service: ServiceManager,
        api_port: u16,
    ) -> Self {
        Self {
            binary: binary.into(),
            config: config.into(),
            api_port,
            service,
            write_lock: Arc::new(Mutex::new(())),
            deadline: None,
        }
    }

    pub fn with_deadline(mut self, deadline: tokio::time::Instant) -> Self {
        self.deadline = Some(deadline);
        self
    }

    fn ensure_current(&self) -> Result<(), String> {
        if self.deadline.is_some_and(|deadline| tokio::time::Instant::now() >= deadline) {
            return Err(COMMAND_EXPIRED.into());
        }
        Ok(())
    }

    async fn lock_for_write(&self) -> Result<tokio::sync::MutexGuard<'_, ()>, String> {
        match self.deadline {
            Some(deadline) => tokio::time::timeout_at(deadline, self.write_lock.lock())
                .await
                .map_err(|_| COMMAND_EXPIRED.into()),
            None => Ok(self.write_lock.lock().await),
        }
    }

    pub async fn execute(&self, action: &str, params: &Value) -> Result<Value, String> {
        self.ensure_current()?;
        match action {
            "singbox.status" => self.status().await,
            "singbox.config.get" => self.read_config().await.map(|content| json!({"content": content})),
            "singbox.config.check" => {
                let content = content(params)?;
                self.check_config(content).await?;
                Ok(json!({"valid": true}))
            }
            "singbox.config.apply" => {
                let content = content(params)?;
                self.apply_config(content).await?;
                Ok(json!({"applied": true}))
            }
            "singbox.restart" => {
                self.restart().await?;
                Ok(json!({"running": true}))
            }
            _ => Err(format!("unknown action: {action}")),
        }
    }

    async fn status(&self) -> Result<Value, String> {
        if self.service.init == InitSystem::Unsupported {
            return Err(UNSUPPORTED_INIT.into());
        }
        Ok(self.observation().await)
    }

    pub async fn observation(&self) -> Value {
        use std::os::unix::fs::PermissionsExt;

        let installed = match fs::metadata(&self.binary).await {
            Ok(metadata) => metadata.is_file() && metadata.permissions().mode() & 0o111 != 0,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => false,
            Err(_) => return json!({"error": "cannot inspect component binary"}),
        };
        let mut observation = json!({"installed": installed});
        let mut errors = Vec::new();
        match self.service_owned().await {
            Ok(owned) => observation["managed"] = json!(installed && owned),
            Err(error) => errors.push(error),
        }
        if installed {
            match tokio::time::timeout(
                std::time::Duration::from_secs(3),
                self.output(&self.binary, &["version"]),
            )
            .await
            {
                Ok(Ok(output)) if output.status.success() => {
                    let text = String::from_utf8_lossy(&output.stdout);
                    let version = text.lines().next().unwrap_or_default();
                    let mut length = version.len().min(256);
                    while !version.is_char_boundary(length) {
                        length -= 1;
                    }
                    if length == 0 {
                        errors.push("component version check returned no version");
                    } else {
                        observation["version"] = json!(&version[..length]);
                    }
                }
                _ => errors.push("component version check failed"),
            }
        } else {
            observation["version"] = json!("");
        }
        match tokio::time::timeout(std::time::Duration::from_secs(3), self.service.is_running()).await {
            Ok(Ok(running)) => observation["running"] = json!(running),
            _ => errors.push("component service check failed"),
        }
        if !errors.is_empty() {
            observation["error"] = json!(errors.join("; "));
        }
        observation
    }

    async fn service_owned(&self) -> Result<bool, &'static str> {
        let (file, directive) = match self.service.init {
            InitSystem::Systemd => {
                ("/etc/systemd/system/sb.service", format!("ExecStart={} run ", self.binary.display()))
            }
            InitSystem::OpenRc => ("/etc/init.d/sb", format!("command=\"{}\"", self.binary.display())),
            InitSystem::Unsupported => return Err("unsupported init system"),
        };
        match fs::symlink_metadata(file).await {
            Ok(metadata) if !metadata.is_file() => return Ok(false),
            Ok(_) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(false),
            Err(_) => return Err("cannot inspect component service definition"),
        }
        let contents =
            fs::read_to_string(file).await.map_err(|_| "cannot read component service definition")?;
        Ok(contents.lines().any(|line| match self.service.init {
            InitSystem::Systemd => line.trim_start().starts_with(&directive),
            _ => line.trim() == directive,
        }))
    }

    async fn read_config(&self) -> Result<String, String> {
        let file = fs::File::open(&self.config).await.map_err(|e| format!("open config: {e}"))?;
        let mut bytes = Vec::new();
        use tokio::io::AsyncReadExt;
        file.take((MAX_CONFIG + 1) as u64)
            .read_to_end(&mut bytes)
            .await
            .map_err(|e| format!("read config: {e}"))?;
        if bytes.len() > MAX_CONFIG {
            return Err("config exceeds 1 MiB".into());
        }
        String::from_utf8(bytes).map_err(|e| format!("config is not UTF-8: {e}"))
    }

    async fn check_config(&self, content: &str) -> Result<(), String> {
        size(content)?;
        let content = crate::api_config::set_config_port(content, self.api_port)?;
        size(&content)?;
        let temp = self.write_temp(&content).await?;
        let result = self.check_file(&temp).await;
        let _ = fs::remove_file(temp).await;
        result
    }

    async fn apply_config(&self, content: &str) -> Result<(), String> {
        size(content)?;
        let _guard = self.lock_for_write().await?;
        self.ensure_current()?;
        let content = crate::api_config::set_config_port(content, self.api_port)?;
        size(&content)?;
        let temp = self.write_temp(&content).await?;
        let result = self.apply_temp(&temp).await;
        let _ = fs::remove_file(temp).await;
        result
    }

    async fn apply_temp(&self, temp: &Path) -> Result<(), String> {
        self.check_file(temp).await?;
        let permissions =
            fs::metadata(&self.config).await.map_err(|e| format!("stat config: {e}"))?.permissions();
        fs::set_permissions(temp, permissions).await.map_err(|e| format!("set config permissions: {e}"))?;
        let backup = unique_path(&self.config, "bak");
        if let Err(e) = fs::copy(&self.config, &backup).await {
            let _ = fs::remove_file(&backup).await;
            return Err(format!("backup config: {e}"));
        }
        if let Err(error) = self.ensure_current() {
            let _ = fs::remove_file(&backup).await;
            return Err(error);
        }
        // The candidate was created beside the target, so rename is atomic.
        if let Err(e) = fs::rename(temp, &self.config).await {
            let _ = fs::remove_file(&backup).await;
            return Err(format!("replace config: {e}"));
        }
        match self.restart_service().await {
            Ok(()) => {
                let _ = fs::remove_file(backup).await;
                Ok(())
            }
            Err(apply_error) => {
                let restore =
                    fs::rename(&backup, &self.config).await.map_err(|e| format!("restore config: {e}"));
                let rollback = match restore {
                    Ok(()) => self.restart_service().await.map(|_| "succeeded".to_owned()),
                    Err(e) => Err(e),
                };
                Err(format!(
                    "apply failed: {apply_error}; rollback: {}",
                    rollback.unwrap_or_else(|e| format!("failed: {e}"))
                ))
            }
        }
    }

    async fn write_temp(&self, content: &str) -> Result<PathBuf, String> {
        let path = unique_path(&self.config, "tmp");
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&path)
            .await
            .map_err(|e| format!("create temp config: {e}"))?;
        let result = async {
            file.write_all(content.as_bytes()).await.map_err(|e| e.to_string())?;
            file.sync_all().await.map_err(|e| e.to_string())?;
            Ok::<(), String>(())
        }
        .await;
        if let Err(e) = result {
            let _ = fs::remove_file(&path).await;
            return Err(format!("write temp config: {e}"));
        }
        Ok(path)
    }

    async fn check_file(&self, path: &Path) -> Result<(), String> {
        let output = self
            .output(&self.binary, &["check", "-c", path.to_str().ok_or("non-UTF-8 config path")?])
            .await?;
        if output.status.success() {
            Ok(())
        } else {
            Err(format!("sing-box check failed: {}", limited(&output.stderr)))
        }
    }

    async fn restart(&self) -> Result<(), String> {
        let _guard = self.lock_for_write().await?;
        self.ensure_current()?;
        self.restart_service().await
    }

    async fn restart_service(&self) -> Result<(), String> {
        self.service.restart().await
    }

    async fn output(&self, program: &Path, args: &[&str]) -> Result<Output, String> {
        run_command(program, args).await
    }
}

async fn run_command(program: &Path, args: &[&str]) -> Result<Output, String> {
    use tokio::io::AsyncReadExt;
    let mut child = Command::new(program)
        .args(args)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .map_err(|e| format!("{}: {e}", program.display()))?;
    let stdout = child.stdout.take().ok_or("missing stdout")?;
    let stderr = child.stderr.take().ok_or("missing stderr")?;
    let run = async {
        let mut out = Vec::new();
        let mut err = Vec::new();
        let mut stdout = stdout.take((MAX_OUTPUT + 1) as u64);
        let mut stderr = stderr.take((MAX_OUTPUT + 1) as u64);
        let (a, b) = tokio::join!(stdout.read_to_end(&mut out), stderr.read_to_end(&mut err));
        a.map_err(|e| e.to_string())?;
        b.map_err(|e| e.to_string())?;
        if out.len() > MAX_OUTPUT || err.len() > MAX_OUTPUT {
            child.kill().await.map_err(|e| e.to_string())?;
            return Err(format!("{} output exceeds 4 KiB", program.display()));
        }
        let status = child.wait().await.map_err(|e| e.to_string())?;
        Ok(Output { status, stdout: out, stderr: err })
    };
    tokio::time::timeout(std::time::Duration::from_secs(30), run)
        .await
        .map_err(|_| format!("{} timed out", program.display()))?
}

fn content(params: &Value) -> Result<&str, String> {
    params.get("content").and_then(Value::as_str).ok_or_else(|| "params.content must be a string".into())
}

fn size(content: &str) -> Result<(), String> {
    if content.len() > MAX_CONFIG {
        Err("config exceeds 1 MiB".into())
    } else {
        Ok(())
    }
}

fn limited(bytes: &[u8]) -> String {
    String::from_utf8_lossy(&bytes[..bytes.len().min(MAX_OUTPUT)]).into_owned()
}

fn unique_path(config: &Path, suffix: &str) -> PathBuf {
    let n = NEXT_FILE.fetch_add(1, Ordering::Relaxed);
    config.with_extension(format!("json.{suffix}.{}.{}", std::process::id(), n))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;

    struct Fixture {
        dir: PathBuf,
        manager: Manager,
    }
    impl Fixture {
        fn new() -> Self {
            Self::with_init(InitSystem::Systemd)
        }

        fn with_init(init: InitSystem) -> Self {
            let dir = std::env::temp_dir().join(format!(
                "singbox-agent-test-{}-{}",
                std::process::id(),
                NEXT_FILE.fetch_add(1, Ordering::Relaxed)
            ));
            std::fs::create_dir(&dir).unwrap();
            let binary = dir.join("sing-box");
            let (service, script) = match init {
                InitSystem::Systemd => (dir.join("systemctl"), format!("#!/bin/sh\necho \"$*\" >> '{0}/service.log'\ncase \"$1\" in restart) if test -e '{0}/fail-once'; then rm '{0}/fail-once'; exit 1; fi; test ! -e '{0}/fail';; is-active) if test -e '{0}/inactive'; then exit 3; fi;; esac\n", dir.display())),
                InitSystem::OpenRc => (dir.join("rc-service"), format!("#!/bin/sh\necho \"$*\" >> '{0}/service.log'\ncase \"$2\" in restart) if test -e '{0}/fail-once'; then rm '{0}/fail-once'; exit 1; fi; test ! -e '{0}/fail';; status) test ! -e '{0}/inactive';; esac\n", dir.display())),
                InitSystem::Unsupported => unreachable!(),
            };
            std::fs::write(&binary, format!("#!/bin/sh\ncase \"$1\" in version) echo 'sing-box version 1.0';; check) cat \"$3\" >> '{0}/checked.log'; case \"$(cat \"$3\")\" in *invalid*) echo 'invalid config' >&2; exit 1;; esac;; esac\n", dir.display())).unwrap();
            std::fs::write(&service, script).unwrap();
            for path in [&binary, &service] {
                std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o755)).unwrap();
            }
            let config = dir.join("config.json");
            std::fs::write(&config, "old").unwrap();
            Self {
                manager: Manager::new(binary, config, ServiceManager { init, program: service }, 9002),
                dir,
            }
        }
        fn config(&self) -> String {
            std::fs::read_to_string(&self.manager.config).unwrap()
        }

        fn candidate(marker: &str) -> String {
            json!({
                "experimental": {"v2ray_api": {"listen": "127.0.0.1:9001", "stats": {"enabled": true}}},
                "marker": marker
            })
            .to_string()
        }
    }
    impl Drop for Fixture {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.dir);
        }
    }

    #[tokio::test]
    async fn get_check_apply_and_rollback() {
        let f = Fixture::new();
        assert_eq!(f.manager.read_config().await.unwrap(), "old");
        assert!(f.manager.check_config(&Fixture::candidate("new")).await.is_ok());
        assert!(f.manager.check_config(&Fixture::candidate("invalid")).await.is_err());
        assert_eq!(f.config(), "old");
        assert!(f.manager.apply_config(&Fixture::candidate("invalid")).await.is_err());
        assert_eq!(f.config(), "old");
        f.manager.apply_config(&Fixture::candidate("new")).await.unwrap();
        let applied: Value = serde_json::from_str(&f.config()).unwrap();
        assert_eq!(applied["experimental"]["v2ray_api"]["listen"], "127.0.0.1:9002");
        assert_eq!(applied["marker"], "new");
        let checked = std::fs::read_to_string(f.dir.join("checked.log")).unwrap();
        assert!(checked.contains("127.0.0.1:9002"), "check must validate the node-local port");
        std::fs::write(f.dir.join("fail-once"), "").unwrap();
        let err = f.manager.apply_config(&Fixture::candidate("next")).await.unwrap_err();
        assert!(err.contains("rollback: succeeded"));
        let restored: Value = serde_json::from_str(&f.config()).unwrap();
        assert_eq!(restored["marker"], "new");
        std::fs::write(f.dir.join("fail"), "").unwrap();
        let err = f.manager.apply_config(&Fixture::candidate("next")).await.unwrap_err();
        assert!(err.contains("rollback: failed"));
        let restored: Value = serde_json::from_str(&f.config()).unwrap();
        assert_eq!(restored["marker"], "new");
        std::fs::remove_file(f.dir.join("fail")).unwrap();
        assert!(f.manager.apply_config(&"x".repeat(MAX_CONFIG + 1)).await.is_err());
        let restored: Value = serde_json::from_str(&f.config()).unwrap();
        assert_eq!(restored["marker"], "new");
    }

    #[tokio::test]
    async fn disconnect_finishes_started_apply_or_rollback_but_discards_waiting_commands() {
        use crate::commands::{CommandQueue, MAX_RUNNING};
        use tokio::sync::{mpsc, Semaphore};
        for fail_restart in [false, true] {
            let f = Fixture::new();
            let script = format!(
                "#!/bin/sh\ntouch '{0}/checking'\nwhile test -e '{0}/hold'; do sleep 0.01; done\n",
                f.dir.display()
            );
            std::fs::write(&f.manager.binary, script).unwrap();
            std::fs::write(f.dir.join("hold"), "").unwrap();
            if fail_restart {
                std::fs::write(f.dir.join("fail-once"), "").unwrap();
            }
            let slots = Arc::new(Semaphore::new(MAX_RUNNING));
            let _held = slots.clone().acquire_many_owned((MAX_RUNNING - 1) as u32).await.unwrap();
            let (tx, rx) = mpsc::channel(1);
            let mut queue = CommandQueue::new(slots.clone(), f.manager.clone(), tx);
            queue
                .submit(
                    json!({"id": "1", "action": "singbox.config.apply",
                "params": {"content": Fixture::candidate("started")}}),
                    65536,
                )
                .unwrap();
            queue
                .submit(
                    json!({"id": "2", "action": "singbox.config.apply",
                "params": {"content": Fixture::candidate("must-not-run")}}),
                    65536,
                )
                .unwrap();
            tokio::time::timeout(std::time::Duration::from_secs(5), async {
                while !f.dir.join("checking").exists() {
                    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
                }
            })
            .await
            .unwrap();
            drop(queue);
            drop(rx);
            std::fs::remove_file(f.dir.join("hold")).unwrap();
            let _done = tokio::time::timeout(std::time::Duration::from_secs(5), slots.acquire())
                .await
                .unwrap()
                .unwrap();
            if fail_restart {
                assert_eq!(f.config(), "old", "started rollback must finish after disconnect");
            } else {
                assert_eq!(serde_json::from_str::<Value>(&f.config()).unwrap()["marker"], "started");
            }
            let calls = std::fs::read_to_string(f.dir.join("service.log")).unwrap();
            assert_eq!(calls.matches("restart").count(), if fail_restart { 2 } else { 1 });
        }
    }

    #[tokio::test]
    async fn transformed_config_must_fit_the_read_limit_before_check_or_apply() {
        let f = Fixture::new();
        let overhead = json!({"padding": ""}).to_string().len();
        let input = json!({"padding": "x".repeat(MAX_CONFIG - overhead)}).to_string();
        assert_eq!(input.len(), MAX_CONFIG, "input itself meets the limit");
        assert!(crate::api_config::set_config_port(&input, 9002).unwrap().len() > MAX_CONFIG);
        assert!(f.manager.check_config(&input).await.unwrap_err().contains("exceeds 1 MiB"));
        assert!(f.manager.apply_config(&input).await.unwrap_err().contains("exceeds 1 MiB"));
        assert_eq!(f.config(), "old");
        assert!(!f.dir.join("checked.log").exists(), "oversized output must not reach the subprocess");
        assert!(!f.dir.join("service.log").exists(), "oversized output must not restart the service");

        let input = Fixture::candidate("readable");
        f.manager.apply_config(&input).await.unwrap();
        let readback = f.manager.read_config().await.unwrap();
        assert_eq!(readback, crate::api_config::set_config_port(&input, 9002).unwrap());
        assert!(!std::fs::read_dir(&f.dir).unwrap().any(|e| {
            let name = e.unwrap().file_name();
            let name = name.to_string_lossy();
            name.contains(".tmp.") || name.contains(".bak.")
        }));
    }

    #[tokio::test]
    async fn config_reply_respects_negotiated_message_size_without_losing_the_session() {
        use crate::commands::CommandQueue;
        use tokio::sync::{mpsc, Semaphore};
        use tokio_tungstenite::tungstenite::Message;

        let fixture = Fixture::new();
        let content = "\u{0001}".repeat(MAX_CONFIG);
        std::fs::write(&fixture.manager.config, &content).unwrap();
        let (tx, mut rx) = mpsc::channel(1);
        let mut queue = CommandQueue::new(Arc::new(Semaphore::new(1)), fixture.manager.clone(), tx);
        for (id, limit) in [("legacy", 64 * 1024), ("negotiated", 6 * MAX_CONFIG + 16 * 1024)] {
            queue.submit(json!({"id": id, "action": "singbox.config.get"}), limit).unwrap();
            if queue.has_pending() {
                queue.start_next().await;
            }
            let Message::Text(text) = rx.recv().await.unwrap() else { panic!("expected command result") };
            let response: Value = serde_json::from_str(&text).unwrap();
            assert_eq!(response["id"], id);
            assert!(text.len() <= limit);
            if id == "legacy" {
                assert_eq!(response["error"]["code"], "RESPONSE_TOO_LARGE");
            } else {
                assert_eq!(response["result"]["content"], content);
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn expired_write_lock_wait_never_applies_config() {
        let fixture = Fixture::new();
        let _guard = fixture.manager.write_lock.lock().await;
        let manager = fixture
            .manager
            .clone()
            .with_deadline(tokio::time::Instant::now() + std::time::Duration::from_secs(1));
        let error = manager.apply_config(&Fixture::candidate("expired")).await.unwrap_err();
        assert_eq!(error, COMMAND_EXPIRED);
        assert_eq!(fixture.config(), "old");
        assert!(!fixture.dir.join("service.log").exists());
    }

    #[tokio::test]
    async fn failed_version_probe_omits_version_but_keeps_service_status() {
        let fixture = Fixture::new();
        std::fs::write(&fixture.manager.binary, "#!/bin/sh\nexit 1\n").unwrap();
        let observation = fixture.manager.observation().await;
        assert_eq!(observation["installed"], true);
        assert_eq!(observation["running"], true);
        assert!(observation.get("version").is_none());
        assert_eq!(observation["error"], "component version check failed");
    }

    #[tokio::test]
    async fn routes_all_actions() {
        let f = Fixture::new();
        for action in [
            "singbox.status",
            "singbox.config.get",
            "singbox.config.check",
            "singbox.config.apply",
            "singbox.restart",
        ] {
            let params = json!({"content":Fixture::candidate("new")});
            let result = f.manager.execute(action, &params).await;
            assert!(result.is_ok(), "{action}: {result:?}");
        }
        assert!(f.manager.execute("singbox.stop", &json!({})).await.unwrap_err().contains("unknown action"));
    }

    #[tokio::test]
    async fn status_and_restart_require_active_service() {
        let f = Fixture::new();
        let status = f.manager.status().await.unwrap();
        assert_eq!(status["installed"], true);
        assert_eq!(status["running"], true);
        assert_eq!(status["version"], "sing-box version 1.0");
        std::fs::write(f.dir.join("inactive"), "").unwrap();
        assert_eq!(f.manager.status().await.unwrap()["running"], false);
        assert!(f.manager.restart().await.is_err());
    }

    #[test]
    fn detects_supported_init_systems_in_order() {
        assert_eq!(detect_init_system(true, true, true, true), InitSystem::Systemd);
        assert_eq!(detect_init_system(false, false, true, true), InitSystem::OpenRc);
        assert_eq!(detect_init_system(false, true, false, true), InitSystem::Unsupported);
        assert_eq!(detect_init_system(true, false, true, false), InitSystem::Unsupported);
    }

    #[tokio::test]
    async fn openrc_uses_native_restart_and_status_commands_for_apply_and_rollback() {
        let f = Fixture::with_init(InitSystem::OpenRc);
        f.manager.service.restart().await.unwrap();
        assert_eq!(f.manager.status().await.unwrap()["running"], true);
        let calls = std::fs::read_to_string(f.dir.join("service.log")).unwrap();
        assert_eq!(calls, "sb restart\nsb status\nsb status\n");

        std::fs::write(f.dir.join("fail-once"), "").unwrap();
        let err = f.manager.apply_config(&Fixture::candidate("new")).await.unwrap_err();
        assert!(err.contains("rollback: succeeded"));
        assert_eq!(f.config(), "old");
        let calls = std::fs::read_to_string(f.dir.join("service.log")).unwrap();
        assert!(calls.ends_with("sb restart\nsb restart\nsb status\n"));
    }

    #[tokio::test]
    async fn systemd_uses_expected_service_commands() {
        let f = Fixture::new();
        f.manager.service.restart().await.unwrap();
        assert_eq!(f.manager.status().await.unwrap()["running"], true);
        let calls = std::fs::read_to_string(f.dir.join("service.log")).unwrap();
        assert_eq!(calls, "restart sb.service\nis-active --quiet sb.service\nis-active --quiet sb.service\n");
    }

    #[tokio::test]
    async fn unsupported_init_keeps_config_readable_but_rejects_service_actions() {
        let f = Fixture::new();
        let manager = Manager::new(
            f.manager.binary.clone(),
            f.manager.config.clone(),
            ServiceManager { init: InitSystem::Unsupported, program: PathBuf::new() },
            9002,
        );
        assert_eq!(manager.read_config().await.unwrap(), "old");
        assert!(manager.restart().await.unwrap_err().contains("UNSUPPORTED_INIT_SYSTEM"));
        assert!(manager.status().await.unwrap_err().contains("UNSUPPORTED_INIT_SYSTEM"));
    }
}
