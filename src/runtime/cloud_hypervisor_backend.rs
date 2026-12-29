/*
Copyright 2026 KylinSoft  Co., Ltd.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

use std::collections::HashMap;
use std::fs::{self, File, OpenOptions};
use std::io::{self, BufWriter, Read, Seek, SeekFrom, Write};
use std::os::unix::fs::{FileTypeExt, MetadataExt, PermissionsExt};
use std::os::unix::net::{UnixListener, UnixStream};
use std::os::unix::process::{CommandExt, ExitStatusExt};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use anyhow::{bail, Context, Result};
use serde::{Deserialize, Serialize};

use crate::attach::{encode_attach_output_frame, ATTACH_PIPE_STDOUT};
use crate::config::CgroupDriverConfig;
use crate::network::microvm::{MicrovmNetworkConfig, MicrovmNetworkManager};
use crate::oci::spec::Spec;
use crate::proto::runtime::v1::LinuxContainerResources;

use super::backend::{
    ExecCaptureResult, RuntimeBackend, RuntimeContextKind, RuntimeContextManager, TaskController,
};
use super::{
    ContainerConfig, ContainerStatus, MountSemanticsError, RuntimeFeatureProbe,
};

const DEFAULT_CMDLINE: &str = "console=hvc0";
const BASE_INITRAMFS_CMDLINE: &str =
    "console=ttyS0 rdinit=/crius-init panic=1 loglevel=3";
const BASE_BOOTSTRAP_CMDLINE: &str =
    "console=ttyS0 rdinit=/crius-bootstrap panic=1 loglevel=3";
const GUEST_BOOTSTRAP_PORT: u32 = 1025;
const GUEST_BOOTSTRAP_WAIT: Duration = Duration::from_secs(15);
const BASE_DISK_CMDLINE: &str =
    "console=ttyS0 root=/dev/vda rw rootfstype=ext4 rootflags=sync init=/crius-init panic=1 loglevel=3";
const DEFAULT_VCPUS: u8 = 1;
const DEFAULT_MEMORY_MB: u64 = 1024;
const DEFAULT_DISK_MB: u64 = 1024;
const DEFAULT_CPU_PERIOD_US: i64 = 100_000;
const MIN_MEMORY_MB: u64 = 64;
const MAX_VCPUS: u8 = 64;
const DEFAULT_STATE_DIR_NAME: &str = "cloud-hypervisor";
const DEFAULT_LOG_FILE_NAME: &str = "cloud-hypervisor.log";
const DEFAULT_SERIAL_FILE_NAME: &str = "serial.log";
const STARTUP_GRACE_PERIOD: Duration = Duration::from_millis(10);
const KILL_WAIT_TIMEOUT: Duration = Duration::from_secs(2);
const PROCESS_POLL_INTERVAL: Duration = Duration::from_millis(10);
const MONITOR_POLL_INTERVAL: Duration = Duration::from_millis(10);
const OUTPUT_MARKER: &str = "CRIUS_OUT:";
const EXIT_MARKER: &str = "CRIUS_EXIT:";
const GUEST_AGENT_PORT: u32 = 1024;
const GUEST_AGENT_PATH: &str = "crius-agent.py";
const MAX_EXEC_OUTPUT_BYTES: usize = 80 * 1024 * 1024;
const GUEST_AGENT_SCRIPT: &str = r##"#!/usr/bin/env python3
import os
import socket
import struct
import subprocess
import sys
import time

PORT = 1024


def recv_exact(conn, count):
    chunks = []
    remaining = count
    while remaining > 0:
        data = conn.recv(remaining)
        if not data:
            raise EOFError("unexpected EOF")
        chunks.append(data)
        remaining -= len(data)
    return b"".join(chunks)


def recv_u32(conn):
    return struct.unpack(">I", recv_exact(conn, 4))[0]


def recv_bytes(conn):
    length = recv_u32(conn)
    return recv_exact(conn, length) if length else b""


def send_response(conn, exit_code, stdout, stderr):
    conn.sendall(struct.pack(">iII", int(exit_code), len(stdout), len(stderr)))
    if stdout:
        conn.sendall(stdout)
    if stderr:
        conn.sendall(stderr)


def handle(conn):
    argc = recv_u32(conn)
    argv = [recv_bytes(conn).decode("utf-8", "surrogateescape") for _ in range(argc)]
    envc = recv_u32(conn)
    env = {}
    for _ in range(envc):
        key = recv_bytes(conn).decode("utf-8", "surrogateescape")
        value = recv_bytes(conn).decode("utf-8", "surrogateescape")
        env[key] = value
    cwd = recv_bytes(conn).decode("utf-8", "surrogateescape")
    timeout = recv_u32(conn)
    if not argv:
        send_response(conn, 127, b"", b"empty command\n")
        return
    proc_env = os.environ.copy()
    proc_env.update(env)
    try:
        proc = subprocess.Popen(
            argv,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            cwd=(cwd or None),
            env=proc_env,
        )
    except Exception as exc:
        send_response(conn, 127, b"", ("exec failed: %s\n" % exc).encode())
        return
    try:
        if timeout > 0:
            stdout, stderr = proc.communicate(timeout=timeout)
        else:
            stdout, stderr = proc.communicate()
        exit_code = proc.returncode
    except subprocess.TimeoutExpired:
        proc.kill()
        stdout, stderr = proc.communicate()
        stdout = stdout or b""
        stderr = (stderr or b"") + b"exec command timed out\n"
        exit_code = 124
    send_response(conn, exit_code, stdout or b"", stderr or b"")


def main():
    sock = None
    for _ in range(200):
        candidate = None
        try:
            candidate = socket.socket(socket.AF_VSOCK, socket.SOCK_STREAM)
            candidate.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            candidate.bind((socket.VMADDR_CID_ANY, PORT))
            candidate.listen(8)
            sock = candidate
            break
        except OSError:
            if candidate is not None:
                try:
                    candidate.close()
                except Exception:
                    pass
            time.sleep(0.05)
    if sock is None:
        return 1
    while True:
        conn = None
        try:
            conn, _ = sock.accept()
            handle(conn)
        except Exception as exc:
            if conn is not None:
                try:
                    send_response(conn, 127, b"", ("agent error: %s\n" % exc).encode())
                except Exception:
                    pass
        finally:
            if conn is not None:
                try:
                    conn.close()
                except Exception:
                    pass


if __name__ == "__main__":
    sys.exit(main())
"##;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CloudHypervisorBackendOptions {
    pub kernel: PathBuf,
    pub initramfs: Option<PathBuf>,
    pub base_initramfs: Option<PathBuf>,
    pub cmdline: String,
    pub disk: Option<String>,
    pub default_vcpus: u8,
    pub default_memory_mb: u64,
    pub default_disk_mb: u64,
    pub state_dir: Option<PathBuf>,
    pub log_file: Option<PathBuf>,
}

impl Default for CloudHypervisorBackendOptions {
    fn default() -> Self {
        Self {
            kernel: PathBuf::new(),
            initramfs: None,
            base_initramfs: None,
            cmdline: DEFAULT_CMDLINE.to_string(),
            disk: None,
            default_vcpus: DEFAULT_VCPUS,
            default_memory_mb: DEFAULT_MEMORY_MB,
            default_disk_mb: DEFAULT_DISK_MB,
            state_dir: None,
            log_file: None,
        }
    }
}

impl CloudHypervisorBackendOptions {
    pub fn from_backend_options(options: &HashMap<String, String>) -> Result<Self> {
        let mut resolved = Self::default();
        for (key, value) in options {
            match key.as_str() {
                "kernel" => {
                    resolved.kernel = PathBuf::from(non_empty_option("kernel", value)?);
                }
                "initramfs" => {
                    resolved.initramfs = Some(PathBuf::from(non_empty_option("initramfs", value)?));
                }
                "base_initramfs" => {
                    resolved.base_initramfs = Some(PathBuf::from(non_empty_option(
                        "base_initramfs",
                        value,
                    )?));
                }
                "cmdline" => {
                    resolved.cmdline = value.trim().to_string();
                }
                "disk" => {
                    resolved.disk = Some(non_empty_option("disk", value)?);
                }
                "default_vcpus" => {
                    resolved.default_vcpus = parse_positive_option("default_vcpus", value)?;
                }
                "default_memory_mb" => {
                    resolved.default_memory_mb = parse_positive_option("default_memory_mb", value)?;
                }
                "default_disk_mb" => {
                    resolved.default_disk_mb = parse_positive_option("default_disk_mb", value)?;
                }
                "state_dir" => {
                    resolved.state_dir = Some(PathBuf::from(non_empty_option("state_dir", value)?));
                }
                "log_file" => {
                    resolved.log_file = Some(PathBuf::from(non_empty_option("log_file", value)?));
                }
                other => bail!("unsupported cloud-hypervisor backend option {other}"),
            }
        }
        if resolved.kernel.as_os_str().is_empty() {
            bail!("cloud-hypervisor backend option kernel is required");
        }
        if !resolved.kernel.is_absolute() {
            bail!("cloud-hypervisor backend option kernel must be an absolute path");
        }
        Ok(resolved)
    }
}

#[derive(Debug, Default)]
struct SharedRuntimeState {
    tasks: Mutex<HashMap<String, Child>>,
    exit_codes: Mutex<HashMap<String, i32>>,
    attach_clients: Mutex<HashMap<String, Vec<UnixStream>>>,
    virtiofs_children: Mutex<HashMap<String, Vec<Child>>>,
    exec_lock: Mutex<()>,
}

#[derive(Debug)]
pub struct CloudHypervisorBackend {
    runtime_root: PathBuf,
    runtime_path: PathBuf,
    runtime_config_path: PathBuf,
    options: CloudHypervisorBackendOptions,
    image_storage_root: PathBuf,
    state_db_path: Option<PathBuf>,
    shim_work_dir: PathBuf,
    attach_socket_dir: PathBuf,
    rootfs_snapshotter: String,
    network: Arc<MicrovmNetworkManager>,
    shared: Arc<SharedRuntimeState>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct CloudHypervisorTaskState {
    id: String,
    kernel: PathBuf,
    state_dir: PathBuf,
    state_file: PathBuf,
    rootfs_image: Option<PathBuf>,
    initramfs: PathBuf,
    #[serde(default)]
    rootfs_dir: Option<PathBuf>,
    serial_file: PathBuf,
    log_path: Option<PathBuf>,
    api_socket: PathBuf,
    status: CloudHypervisorTaskStatus,
    pid: Option<u32>,
    exit_code: Option<i32>,
    created_at_unix_ms: u64,
    started_at_unix_ms: Option<u64>,
    stopped_at_unix_ms: Option<u64>,
    #[serde(default)]
    vcpus: Option<u8>,
    #[serde(default)]
    memory_mb: Option<u64>,
    #[serde(default)]
    cpuset_cpus: Option<String>,
    #[serde(default)]
    hostname: Option<String>,
    #[serde(default)]
    env: Vec<(String, String)>,
    #[serde(default)]
    working_dir: Option<PathBuf>,
    #[serde(default)]
    mounts: Vec<CloudHypervisorMount>,
    #[serde(default)]
    network: Option<MicrovmNetworkConfig>,
    #[serde(default)]
    cpu_shares: Option<i64>,
    #[serde(default)]
    cpu_quota: Option<i64>,
    #[serde(default)]
    cpu_period: Option<i64>,
    #[serde(default)]
    cpu_cgroup_path: Option<PathBuf>,
    #[serde(default)]
    bootstrap_payload: Option<PathBuf>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct CloudHypervisorMount {
    source: PathBuf,
    destination: PathBuf,
    read_only: bool,
}



#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
enum CloudHypervisorTaskStatus {
    Created,
    Running,
    Paused,
    Stopped,
}

impl CloudHypervisorBackend {
    pub fn new(
        runtime_path: impl Into<PathBuf>,
        runtime_root: impl Into<PathBuf>,
        runtime_config_path: impl Into<PathBuf>,
        options: CloudHypervisorBackendOptions,
    ) -> Self {
        let runtime_root = runtime_root.into();
        let state_root = options
            .state_dir
            .clone()
            .unwrap_or_else(|| runtime_root.join(DEFAULT_STATE_DIR_NAME));
        Self {
            runtime_root,
            runtime_path: runtime_path.into(),
            runtime_config_path: runtime_config_path.into(),
            options,
            image_storage_root: PathBuf::new(),
            state_db_path: None,
            shim_work_dir: PathBuf::new(),
            attach_socket_dir: PathBuf::new(),
            rootfs_snapshotter: "internal-overlay-untar".to_string(),
            network: Arc::new(MicrovmNetworkManager::new(state_root)),
            shared: Arc::new(SharedRuntimeState::default()),
        }
    }

    pub fn initialize_network_manager(&self) {
        self.network.initialize_host_network_best_effort();
    }

    pub fn with_container_runtime(
        mut self,
        image_storage_root: impl Into<PathBuf>,
        state_db_path: Option<PathBuf>,
        shim_work_dir: impl Into<PathBuf>,
        attach_socket_dir: impl Into<PathBuf>,
    ) -> Self {
        self.image_storage_root = image_storage_root.into();
        self.state_db_path = state_db_path;
        self.shim_work_dir = shim_work_dir.into();
        let attach_socket_dir = attach_socket_dir.into();
        self.attach_socket_dir = if attach_socket_dir.as_os_str().is_empty() {
            PathBuf::from("/run/crius/attach")
        } else {
            attach_socket_dir
        };
        self
    }

    pub fn with_snapshotter(mut self, snapshotter: impl Into<String>) -> Self {
        let snapshotter = snapshotter.into();
        let trimmed = snapshotter.trim();
        if !trimmed.is_empty() {
            self.rootfs_snapshotter = trimmed.to_string();
        }
        self
    }

    pub fn options(&self) -> &CloudHypervisorBackendOptions {
        &self.options
    }

    fn state_root(&self) -> PathBuf {
        self.options
            .state_dir
            .clone()
            .unwrap_or_else(|| self.runtime_root.join(DEFAULT_STATE_DIR_NAME))
    }

    fn task_dir(&self, container_id: &str) -> PathBuf {
        self.state_root().join(container_id)
    }

    fn state_path(&self, container_id: &str) -> PathBuf {
        self.task_dir(container_id).join("state.json")
    }

    fn attach_socket_path(&self, container_id: &str) -> PathBuf {
        self.attach_socket_dir
            .join(container_id)
            .join("attach.sock")
    }

    fn task_socket_path(&self, container_id: &str) -> PathBuf {
        self.shim_work_dir.join(container_id).join("task.sock")
    }

    fn lock_tasks(&self) -> Result<MutexGuard<'_, HashMap<String, Child>>> {
        self.shared
            .tasks
            .lock()
            .map_err(|_| anyhow::anyhow!("cloud-hypervisor task map lock poisoned"))
    }

    fn read_state(&self, container_id: &str) -> Result<Option<CloudHypervisorTaskState>> {
        let path = self.state_path(container_id);
        if !path.exists() {
            return Ok(None);
        }
        let data = fs::read(&path).with_context(|| {
            format!(
                "failed to read cloud-hypervisor task state {}",
                path.display()
            )
        })?;
        let state = serde_json::from_slice(&data).with_context(|| {
            format!(
                "failed to parse cloud-hypervisor task state {}",
                path.display()
            )
        })?;
        Ok(Some(state))
    }

    fn write_state(&self, state: &CloudHypervisorTaskState) -> Result<()> {
        fs::create_dir_all(&state.state_dir).with_context(|| {
            format!(
                "failed to create cloud-hypervisor task directory {}",
                state.state_dir.display()
            )
        })?;
        let data = serde_json::to_vec_pretty(state)
            .context("failed to encode cloud-hypervisor task state")?;
        let temp_file = state.state_file.with_extension("json.tmp");
        fs::write(&temp_file, data).with_context(|| {
            format!(
                "failed to write cloud-hypervisor task state {}",
                temp_file.display()
            )
        })?;
        fs::rename(&temp_file, &state.state_file).with_context(|| {
            format!(
                "failed to replace cloud-hypervisor task state {}",
                state.state_file.display()
            )
        })?;
        Ok(())
    }

    fn ch_remote_binary(&self) -> PathBuf {
        if let Some(parent) = self.runtime_path.parent() {
            let candidate = parent.join("ch-remote");
            if candidate.exists() {
                return candidate;
            }
        }
        PathBuf::from("ch-remote")
    }

    fn run_ch_remote(&self, state: &CloudHypervisorTaskState, action: &str) -> Result<()> {
        let output = Command::new(self.ch_remote_binary())
            .arg("--api-socket")
            .arg(&state.api_socket)
            .arg(action)
            .output()
            .with_context(|| {
                format!(
                    "failed to execute ch-remote {action} for task {}",
                    state.id
                )
            })?;
        if !output.status.success() {
            let stdout = String::from_utf8_lossy(&output.stdout);
            let stderr = String::from_utf8_lossy(&output.stderr);
            bail!(
                "ch-remote {action} failed for task {}: {}{}",
                state.id,
                stdout.trim(),
                stderr.trim()
            );
        }
        Ok(())
    }

    fn cleanup_state_network(&self, state: &CloudHypervisorTaskState) {
        if let Some(network) = state.network.as_ref() {
            self.network.cleanup(network);
        }
    }

    fn apply_cpu_cgroup(
        &self,
        container_id: &str,
        pid: u32,
        state: &mut CloudHypervisorTaskState,
    ) -> Result<()> {
        if state.cpu_shares.is_none() && state.cpu_quota.is_none() && state.cpu_period.is_none() {
            return Ok(());
        }
        let base = current_cpu_cgroup_dir()?;
        let path = base.join(format!("crius-{container_id}"));
        if path.exists() {
            let _ = fs::remove_dir(&path);
        }
        fs::create_dir(&path).with_context(|| {
            format!(
                "failed to create container cpu cgroup {}",
                path.display()
            )
        })?;
        let result = (|| -> Result<()> {
            if let Some(shares) = state.cpu_shares {
                fs::write(path.join("cpu.shares"), format!("{shares}\n"))
                    .with_context(|| "failed to write cpu.shares")?;
            }
            if let Some(period) = state.cpu_period {
                fs::write(path.join("cpu.cfs_period_us"), format!("{period}\n"))
                    .with_context(|| "failed to write cpu.cfs_period_us")?;
            }
            if let Some(quota) = state.cpu_quota {
                fs::write(path.join("cpu.cfs_quota_us"), format!("{quota}\n"))
                    .with_context(|| "failed to write cpu.cfs_quota_us")?;
            }
            fs::write(path.join("cgroup.procs"), format!("{pid}\n"))
                .with_context(|| format!("failed to move clh pid {pid} into cpu cgroup"))?;
            Ok(())
        })();
        match result {
            Ok(()) => {
                state.cpu_cgroup_path = Some(path);
                Ok(())
            }
            Err(err) => {
                let _ = fs::remove_dir(&path);
                Err(err)
            }
        }
    }

    fn cleanup_cpu_cgroup(&self, state: &CloudHypervisorTaskState) {
        if let Some(path) = state.cpu_cgroup_path.as_ref() {
            if let Err(err) = fs::remove_dir(path) {
                if err.kind() != io::ErrorKind::NotFound {
                    log::debug!(
                        "failed to remove container cpu cgroup {}: {}",
                        path.display(),
                        err
                    );
                }
            }
        }
    }

    fn virtiofsd_binary(&self) -> PathBuf {
        for candidate in [
            PathBuf::from("/usr/libexec/virtiofsd"),
            PathBuf::from("/usr/bin/virtiofsd"),
        ] {
            if candidate.is_file() {
                return candidate;
            }
        }
        PathBuf::from("virtiofsd")
    }

    fn start_virtiofsd(&self, state: &CloudHypervisorTaskState) -> Result<()> {
        self.stop_virtiofsd(&state.id);
        if state.mounts.is_empty() {
            return Ok(());
        }
        let binary = self.virtiofsd_binary();
        let mut children = Vec::new();
        let result = (|| -> Result<()> {
            for (index, mount) in state.mounts.iter().enumerate() {
                let socket = state.state_dir.join(format!("virtiofs-{index}.sock"));
                let _ = fs::remove_file(&socket);
                let log_path = state.state_dir.join(format!("virtiofs-{index}.log"));
                let log = OpenOptions::new()
                    .create(true)
                    .write(true)
                    .truncate(true)
                    .open(&log_path)
                    .with_context(|| {
                        format!("failed to open virtiofsd log {}", log_path.display())
                    })?;
                let stdout = log.try_clone()?;
                let stderr = log;
                let mut child = Command::new(&binary)
                    .arg("--socket-path")
                    .arg(&socket)
                    .arg("--shared-dir")
                    .arg(&mount.source)
                    .arg("--sandbox=none")
                    .arg("--seccomp=none")
                    .arg("--log-level=error")
                    .stdin(Stdio::null())
                    .stdout(Stdio::from(stdout))
                    .stderr(Stdio::from(stderr))
                    .spawn()
                    .with_context(|| {
                        format!(
                            "failed to start virtiofsd for mount {} -> {}",
                            mount.source.display(),
                            mount.destination.display()
                        )
                    })?;
                let deadline = Instant::now() + Duration::from_secs(3);
                loop {
                    if socket.exists() {
                        break;
                    }
                    if let Ok(Some(status)) = child.try_wait() {
                        let log_text = fs::read_to_string(&log_path).unwrap_or_default();
                        let _ = fs::remove_file(&socket);
                        bail!(
                            "virtiofsd exited early for mount {} with status {}: {}",
                            mount.source.display(),
                            status,
                            log_text.trim()
                        );
                    }
                    if Instant::now() >= deadline {
                        let _ = child.kill();
                        let _ = child.wait();
                        let _ = fs::remove_file(&socket);
                        bail!(
                            "virtiofsd did not create socket {} within timeout",
                            socket.display()
                        );
                    }
                    std::thread::sleep(Duration::from_millis(10));
                }
                children.push(child);
            }
            Ok(())
        })();
        match result {
            Ok(()) => {
                if let Ok(mut map) = self.shared.virtiofs_children.lock() {
                    map.insert(state.id.clone(), children);
                    Ok(())
                } else {
                    for mut child in children {
                        let _ = child.kill();
                        let _ = child.wait();
                    }
                    bail!("cloud-hypervisor virtiofs state lock poisoned")
                }
            }
            Err(err) => {
                for mut child in children {
                    let _ = child.kill();
                    let _ = child.wait();
                }
                self.stop_virtiofsd(&state.id);
                Err(err)
            }
        }
    }

    fn stop_virtiofsd(&self, container_id: &str) {
        let children = self
            .shared
            .virtiofs_children
            .lock()
            .ok()
            .and_then(|mut map| map.remove(container_id));
        if let Some(children) = children {
            for mut child in children {
                let _ = child.kill();
                let _ = child.wait();
            }
        }
        let state_dir = self.task_dir(container_id);
        if let Ok(entries) = fs::read_dir(&state_dir) {
            for entry in entries.flatten() {
                let path = entry.path();
                if path
                    .file_name()
                    .and_then(|name| name.to_str())
                    .is_some_and(|name| {
                        name.starts_with("virtiofs-") && name.ends_with(".sock")
                    })
                {
                    let _ = fs::remove_file(path);
                }
            }
        }
    }

    fn kernel_cmdline(&self, disk_backed: bool, bootstrap: bool) -> String {
        let mut cmdline = if disk_backed {
            BASE_DISK_CMDLINE.to_string()
        } else if bootstrap {
            BASE_BOOTSTRAP_CMDLINE.to_string()
        } else {
            BASE_INITRAMFS_CMDLINE.to_string()
        };
        let extra = self.options.cmdline.trim();
        if !extra.is_empty() && extra != DEFAULT_CMDLINE && extra != "console=ttyS0" {
            cmdline.push(' ');
            cmdline.push_str(extra);
        }
        cmdline
    }

    fn hypervisor_command(&self, state: &CloudHypervisorTaskState) -> Command {
        let disk_backed = state.rootfs_image.is_some();
        let vcpus = state.vcpus.unwrap_or(self.options.default_vcpus);
        let memory_mb = state.memory_mb.unwrap_or(self.options.default_memory_mb);
        let mut command = Command::new(&self.runtime_path);
        command
            .arg("--api-socket")
            .arg(format!("path={}", state.api_socket.display()))
            .arg("--kernel")
            .arg(&state.kernel);
        if !state.initramfs.as_os_str().is_empty() {
            command.arg("--initramfs").arg(&state.initramfs);
        }
        if let Some(rootfs_image) = state.rootfs_image.as_ref() {
            command.arg("--disk").arg(format!(
                "path={},readonly=off,image_type=raw",
                rootfs_image.display()
            ));
        }
        if let Some(disk) = self.options.disk.as_ref() {
            command.arg("--disk").arg(disk);
        }
        if state.rootfs_dir.is_some() {
            let vsock_socket = state.state_dir.join("vsock.sock");
            command
                .arg("--vsock")
                .arg(format!("cid=3,socket={}", vsock_socket.display()));
        }
        for index in 0..state.mounts.len() {
            let socket = state.state_dir.join(format!("virtiofs-{index}.sock"));
            command
                .arg("--fs")
                .arg(format!("tag=criusfs{index},socket={}", socket.display()));
        }
        if let Some(network) = state.network.as_ref() {
            command.arg("--net").arg(format!(
                "tap={},mac={},num_queues={},queue_size=256,offload_tso=on,offload_csum=on",
                network.tap_name,
                network.mac,
                (vcpus.max(1) as u16) * 2
            ));
        }
        command
            .arg("--cmdline")
            .arg(self.kernel_cmdline(disk_backed, state.bootstrap_payload.is_some()))
            .arg("--cpus")
            .arg(format!("boot={vcpus}"))
            .arg("--memory")
            .arg(if state.mounts.is_empty() {
                format!("size={memory_mb}M")
            } else {
                format!("size={memory_mb}M,shared=on")
            })
            .arg("--serial")
            .arg(format!("file={}", state.serial_file.display()))
            .arg("--console")
            .arg("off");
        command
    }

    fn spawn_hypervisor(&self, state: &CloudHypervisorTaskState) -> Result<Child> {
        let mut command = self.hypervisor_command(state);
        apply_state_cpuset(&mut command, state)?;
        command.stdin(Stdio::null());
        let log_file = self
            .options
            .log_file
            .clone()
            .unwrap_or_else(|| state.state_dir.join(DEFAULT_LOG_FILE_NAME));
        if let Some(parent) = log_file
            .parent()
            .filter(|path| !path.as_os_str().is_empty())
        {
            fs::create_dir_all(parent).with_context(|| {
                format!(
                    "failed to create cloud-hypervisor log directory {}",
                    parent.display()
                )
            })?;
        }
        let stdout = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&log_file)
            .with_context(|| {
                format!(
                    "failed to open cloud-hypervisor log file {}",
                    log_file.display()
                )
            })?;
        let stderr = stdout.try_clone().with_context(|| {
            format!(
                "failed to clone cloud-hypervisor log file {}",
                log_file.display()
            )
        })?;
        command
            .stdout(Stdio::from(stdout))
            .stderr(Stdio::from(stderr));
        command.spawn().with_context(|| {
            format!(
                "failed to start cloud-hypervisor {} for task {}",
                self.runtime_path.display(),
                state.id
            )
        })
    }

    fn process_matches(state: &CloudHypervisorTaskState, pid: u32) -> Result<bool> {
        let path = PathBuf::from(format!("/proc/{pid}/cmdline"));
        let cmdline = match fs::read(&path) {
            Ok(cmdline) => cmdline,
            Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(false),
            Err(err) => {
                return Err(err).with_context(|| {
                    format!("failed to inspect cloud-hypervisor pid {pid} identity")
                })
            }
        };
        Ok(Self::cmdline_matches_api_socket(
            &cmdline,
            &state.api_socket,
        ))
    }

    fn cmdline_matches_api_socket(cmdline: &[u8], api_socket: &Path) -> bool {
        let mut args = cmdline.split(|byte| *byte == 0);
        let api_socket_bytes = api_socket.as_os_str().as_encoded_bytes();
        while let Some(arg) = args.next() {
            if arg == b"--api-socket" {
                let value = args.next().unwrap_or_default();
                if value == api_socket_bytes || value.strip_prefix(b"path=") == Some(api_socket_bytes) {
                    return true;
                }
            }
        }
        false
    }

    fn exit_status_code(status: ExitStatus) -> i32 {
        status
            .code()
            .unwrap_or_else(|| status.signal().map(|signal| 128 + signal).unwrap_or(-1))
    }

    fn inspect_process(
        &self,
        state: &CloudHypervisorTaskState,
        pid: u32,
    ) -> Result<ProcessObservation> {
        let mut tasks = self.lock_tasks()?;
        if let Some(child) = tasks.get_mut(&state.id) {
            if let Some(status) = child
                .try_wait()
                .with_context(|| format!("failed to inspect cloud-hypervisor task {}", state.id))?
            {
                return Ok(ProcessObservation::Exited(Some(Self::exit_status_code(status))));
            }
        }
        drop(tasks);
        if Self::process_matches(state, pid)? {
            Ok(ProcessObservation::Running)
        } else {
            Ok(ProcessObservation::Exited(None))
        }
    }

    fn reap_task(&self, container_id: &str) {
        if let Ok(mut tasks) = self.shared.tasks.lock() {
            if let Some(mut child) = tasks.remove(container_id) {
                let _ = child.kill();
                let _ = child.wait();
            }
        }
    }

    fn mark_stopped_locked(
        &self,
        state: &mut CloudHypervisorTaskState,
        exit_code: Option<i32>,
        tasks: &mut HashMap<String, Child>,
    ) -> Result<()> {
        state.status = CloudHypervisorTaskStatus::Stopped;
        state.exit_code = Some(exit_code.unwrap_or(-1));
        state.pid = None;
        state.stopped_at_unix_ms = Some(now_unix_ms());
        if let Some(child) = tasks.get_mut(&state.id) {
            let _ = child.kill();
            let _ = child.wait();
        }
        tasks.remove(&state.id);
        self.clear_attach_clients(&state.id);
        self.write_state(state)
    }

    fn mark_stopped(
        &self,
        state: &mut CloudHypervisorTaskState,
        exit_code: Option<i32>,
    ) -> Result<()> {
        let mut tasks = self.lock_tasks()?;
        self.mark_stopped_locked(state, exit_code, &mut tasks)
    }

    fn clear_attach_clients(&self, container_id: &str) {
        if let Ok(mut clients) = self.shared.attach_clients.lock() {
            clients.remove(container_id);
        }
    }

    fn recorded_exit_code(&self, container_id: &str) -> Option<i32> {
        self.shared
            .exit_codes
            .lock()
            .ok()
            .and_then(|exits| exits.get(container_id).copied())
    }

    fn reconcile_running_state(
        &self,
        mut state: CloudHypervisorTaskState,
    ) -> Result<CloudHypervisorTaskState> {
        if !matches!(
            state.status,
            CloudHypervisorTaskStatus::Running | CloudHypervisorTaskStatus::Paused
        ) {
            return Ok(state);
        }
        if let Some(exit_code) = self.recorded_exit_code(&state.id) {
            self.mark_stopped(&mut state, Some(exit_code))?;
            return Ok(state);
        }
        let Some(pid) = state.pid else {
            self.mark_stopped(&mut state, None)?;
            return Ok(state);
        };
        match self.inspect_process(&state, pid)? {
            ProcessObservation::Running => Ok(state),
            ProcessObservation::Exited(exit_code) => {
                let exit_code = exit_code.or_else(|| self.recorded_exit_code(&state.id));
                self.mark_stopped(&mut state, exit_code)?;
                Ok(state)
            }
        }
    }

    fn signal_if_matches(
        state: &CloudHypervisorTaskState,
        pid: u32,
        signal: nix::sys::signal::Signal,
    ) -> Result<bool> {
        if !Self::process_matches(state, pid)? {
            return Ok(false);
        }
        match nix::sys::signal::kill(nix::unistd::Pid::from_raw(pid as i32), signal) {
            Ok(()) => Ok(true),
            Err(nix::errno::Errno::ESRCH) => Ok(false),
            Err(err) => Err(err).with_context(|| {
                format!("failed to send {signal:?} to cloud-hypervisor pid {pid}")
            }),
        }
    }

    fn wait_for_exit(
        &self,
        state: &CloudHypervisorTaskState,
        pid: u32,
        timeout: Duration,
    ) -> Result<Option<i32>> {
        let deadline = Instant::now() + timeout;
        loop {
            if let Some(exit_code) = self.recorded_exit_code(&state.id) {
                return Ok(Some(exit_code));
            }
            match self.inspect_process(state, pid)? {
                ProcessObservation::Exited(exit_code) => return Ok(Some(exit_code.unwrap_or(-1))),
                ProcessObservation::Running => {}
            }
            if Instant::now() >= deadline {
                return Ok(None);
            }
            std::thread::sleep(PROCESS_POLL_INTERVAL);
        }
    }

    fn spawn_monitor(&self, state: CloudHypervisorTaskState, pid: u32) {
        let shared = self.shared.clone();
        std::thread::spawn(move || {
            let mut offset: u64 = 0;
            let mut pending = String::new();
            loop {
                let mut saw_exit = false;
                if let Ok(mut file) = File::open(&state.serial_file) {
                    if file.seek(SeekFrom::Start(offset)).is_ok() {
                        let mut buffer = Vec::new();
                        if file.read_to_end(&mut buffer).is_ok() {
                            offset += buffer.len() as u64;
                            pending.push_str(&String::from_utf8_lossy(&buffer));
                            while let Some(pos) = pending.find('\n') {
                                let line = pending[..pos].trim_end_matches('\r').to_string();
                                pending.drain(..=pos);
                                if let Some(idx) = line.find(OUTPUT_MARKER) {
                                    let payload = &line[idx + OUTPUT_MARKER.len()..];
                                    append_cri_log(&state.log_path, payload);
                                    broadcast_attach_output(&shared, &state.id, payload.as_bytes());
                                } else if let Some(idx) = line.find(EXIT_MARKER) {
                                    let code = line[idx + EXIT_MARKER.len()..]
                                        .trim()
                                        .parse::<i32>()
                                        .unwrap_or(-1);
                                    if let Ok(mut exits) = shared.exit_codes.lock() {
                                        exits.insert(state.id.clone(), code);
                                    }
                                    let _ = nix::sys::signal::kill(
                                        nix::unistd::Pid::from_raw(pid as i32),
                                        nix::sys::signal::Signal::SIGTERM,
                                    );
                                    if let Ok(mut clients) = shared.attach_clients.lock() {
                                        clients.remove(&state.id);
                                    }
                                    saw_exit = true;
                                    break;
                                }
                            }
                        }
                    }
                }
                if saw_exit || !Path::new(&format!("/proc/{pid}")).exists() {
                    break;
                }
                std::thread::sleep(MONITOR_POLL_INTERVAL);
            }
        });
    }

    fn spawn_bootstrap_sender(&self, state: &CloudHypervisorTaskState) {
        let Some(payload_path) = state.bootstrap_payload.clone() else {
            return;
        };
        let socket_path = state.state_dir.join("vsock.sock");
        let container_id = state.id.clone();
        std::thread::spawn(move || {
            let payload = match fs::read(&payload_path) {
                Ok(payload) => payload,
                Err(err) => {
                    log::warn!(
                        "failed to read microvm bootstrap payload {} for {}: {}",
                        payload_path.display(),
                        container_id,
                        err
                    );
                    return;
                }
            };
            match connect_guest_vsock(&socket_path, GUEST_BOOTSTRAP_PORT, GUEST_BOOTSTRAP_WAIT) {
                Ok(mut stream) => {
                    if let Err(err) = stream.write_all(&payload).and_then(|_| stream.flush()) {
                        log::warn!(
                            "failed to send microvm bootstrap payload for {}: {}",
                            container_id,
                            err
                        );
                    }
                }
                Err(err) => {
                    log::warn!(
                        "failed to connect microvm bootstrap vsock for {}: {}",
                        container_id,
                        err
                    );
                }
            }
        });
    }

    fn create_placeholder_socket_file(path: &Path) -> Result<()> {
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent).with_context(|| {
                format!("failed to create directory {}", parent.display())
            })?;
        }
        File::create(path)
            .with_context(|| format!("failed to create placeholder {}", path.display()))?;
        Ok(())
    }
}

enum ProcessObservation {
    Running,
    Exited(Option<i32>),
}

struct CreateCleanupGuard {
    task_dir: PathBuf,
    rootfs_dir: PathBuf,
    attach_socket: PathBuf,
    task_socket: PathBuf,
    log_path: Option<PathBuf>,
    network_manager: Option<Arc<MicrovmNetworkManager>>,
    network_container_id: Option<String>,
    armed: bool,
}

impl Drop for CreateCleanupGuard {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        let _ = fs::remove_dir_all(&self.task_dir);
        let _ = fs::remove_dir_all(&self.rootfs_dir);
        let _ = fs::remove_file(persistent_rootfs_disk_path(&self.rootfs_dir));
        if let Some(parent) = self.rootfs_dir.parent() {
            let _ = fs::remove_dir(parent);
        }
        let _ = fs::remove_file(&self.attach_socket);
        if let Some(parent) = self.attach_socket.parent() {
            let _ = fs::remove_dir(parent);
        }
        let _ = fs::remove_file(&self.task_socket);
        if let Some(parent) = self.task_socket.parent() {
            let _ = fs::remove_dir(parent);
        }
        if let Some(log_path) = &self.log_path {
            let _ = fs::remove_file(log_path);
        }
        if let (Some(manager), Some(container_id)) = (
            self.network_manager.as_ref(),
            self.network_container_id.as_deref(),
        ) {
            manager.release(container_id);
        }
    }
}

impl TaskController for CloudHypervisorBackend {
    fn create_container(&self, container_id: &str, config: &ContainerConfig) -> Result<String> {
        if self.options.kernel.as_os_str().is_empty() {
            bail!("cloud-hypervisor backend option kernel is required");
        }
        if self.image_storage_root.as_os_str().is_empty() {
            bail!("cloud-hypervisor backend is missing image storage configuration");
        }
        if self.read_state(container_id)?.is_some() {
            bail!("cloud-hypervisor task {container_id} already exists");
        }
        let resolved_vm_resources =
            resolve_vm_resources(config.linux_resources.as_ref(), &self.options)?;
        let normalized_host = normalized_hostname(config.hostname.as_deref());
        if let Some(hostname) = normalized_host.as_deref() {
            validate_hostname(hostname)?;
        }
        validate_microvm_device_requests(config)?;

        let state_dir = self.task_dir(container_id);
        fs::create_dir_all(&state_dir).with_context(|| {
            format!(
                "failed to create cloud-hypervisor task directory {}",
                state_dir.display()
            )
        })?;
        let log_path = config
            .log_path
            .clone()
            .or_else(|| Some(state_dir.join("container.log")));
        let mut create_cleanup = CreateCleanupGuard {
            task_dir: state_dir.clone(),
            rootfs_dir: config.rootfs.clone(),
            attach_socket: self.attach_socket_path(container_id),
            task_socket: self.task_socket_path(container_id),
            log_path: log_path.clone(),
            network_manager: None,
            network_container_id: None,
            armed: true,
        };

        let has_run_rm = config.annotations.iter().any(|(key, value)| {
            key.as_str() == crate::defaults::CRS_RUN_RM_ANNOTATION
                && value.trim().eq_ignore_ascii_case("true")
        });
        let disk_size_override = requested_rootfs_disk_size(config)?;
        let use_fast_initramfs =
            has_run_rm && disk_size_override.is_none() && self.options.initramfs.is_none();
        let configured_base_initramfs = self.options.base_initramfs.clone();
        let use_configured_base_initramfs =
            use_fast_initramfs && configured_base_initramfs.is_some();
        let use_cached_fast_initramfs = use_fast_initramfs
            && !use_configured_base_initramfs
            && self.rootfs_snapshotter.trim() == "internal-cached-rootfs";
        let mut bootstrap_payload = None;
        let cached_fast_rootfs = if use_configured_base_initramfs {
            let base = configured_base_initramfs.as_ref().ok_or_else(|| {
                anyhow::anyhow!("configured microvm base initramfs is missing")
            })?;
            if !base.is_file() {
                bail!(
                    "configured microvm base initramfs {} does not exist",
                    base.display()
                );
            }
            fs::create_dir_all(&config.rootfs).with_context(|| {
                format!(
                    "failed to create microvm rootfs directory {}",
                    config.rootfs.display()
                )
            })?;
            None
        } else if use_cached_fast_initramfs {
            let cached_rootfs = super::ensure_microvm_cached_rootfs(
                &self.image_storage_root,
                self.state_db_path.as_deref(),
                &config.image,
                &self.rootfs_snapshotter,
            )?;
            fs::create_dir_all(&config.rootfs).with_context(|| {
                format!(
                    "failed to create microvm rootfs directory {}",
                    config.rootfs.display()
                )
            })?;
            Some(cached_rootfs)
        } else {
            super::prepare_microvm_rootfs(
                &self.image_storage_root,
                self.state_db_path.as_deref(),
                &config.image,
                &config.rootfs,
                container_id,
                &self.rootfs_snapshotter,
            )?;
            None
        };
        let prepared_mounts = prepare_microvm_mounts(&config.rootfs, &config.mounts)?;
        let network = self.network.prepare(container_id, &config.annotations)?;
        create_cleanup.network_manager = Some(self.network.clone());
        create_cleanup.network_container_id = Some(container_id.to_string());
        if !use_configured_base_initramfs && cached_fast_rootfs.is_none() {
            self.network
                .write_guest_config(&config.rootfs, network.as_ref())?;
            write_mount_script(&config.rootfs, &prepared_mounts)?;
            write_guest_power_commands(&config.rootfs)?;
            write_init_script(&config.rootfs, &config.rootfs, config)?;
        }

        let disk_size_bytes = disk_size_override.unwrap_or_else(|| {
            self.options
                .default_disk_mb
                .saturating_mul(1024 * 1024)
        });
        let (rootfs_image, initramfs) = if use_configured_base_initramfs {
            let base_initramfs = configured_base_initramfs
                .as_ref()
                .ok_or_else(|| anyhow::anyhow!("configured microvm base initramfs is missing"))?
                .clone();
            let runtime_config = build_bootstrap_config_json(
                config,
                normalized_host.as_deref(),
                network.as_ref(),
                &prepared_mounts,
            )?;
            let payload_path = state_dir.join("runtime-files.bin");
            write_bootstrap_config_payload(&runtime_config, &payload_path)?;
            bootstrap_payload = Some(payload_path);
            log::info!(
                "Using configured microvm base initramfs for container {} ({})",
                container_id,
                base_initramfs.display()
            );
            (None, base_initramfs)
        } else if let Some(cached_rootfs) = cached_fast_rootfs.as_ref() {
            if !cached_rootfs.join("bin/sh").exists()
                && !cached_rootfs.join("usr/bin/sh").exists()
            {
                bail!(
                    "microvm container rootfs has no /bin/sh; image {} is not supported by the simple cloud-hypervisor backend",
                    config.image
                );
            }
            let base_initramfs = ensure_microvm_bootstrap_base_initramfs(cached_rootfs)?;
            let runtime_config = build_bootstrap_config_json(
                config,
                normalized_host.as_deref(),
                network.as_ref(),
                &prepared_mounts,
            )?;
            let payload_path = state_dir.join("runtime-files.bin");
            write_bootstrap_config_payload(&runtime_config, &payload_path)?;
            bootstrap_payload = Some(payload_path);
            log::info!(
                "Prepared cached microvm initramfs for container {} from image {} ({})",
                container_id,
                config.image,
                base_initramfs.display()
            );
            (None, base_initramfs)
        } else if use_fast_initramfs {
            let initramfs = state_dir.join("rootfs.cpio");
            build_initramfs_archive(&config.rootfs, &initramfs)?;
            (None, initramfs)
        } else {
            let rootfs_image = persistent_rootfs_disk_path(&config.rootfs);
            let initramfs = match self.options.initramfs.as_ref() {
                Some(configured_initramfs) => {
                    if !configured_initramfs.is_file() {
                        bail!(
                            "configured cloud-hypervisor initramfs {} does not exist",
                            configured_initramfs.display()
                        );
                    }
                    configured_initramfs.clone()
                }
                None => PathBuf::new(),
            };
            build_ext4_image(&config.rootfs, &rootfs_image, disk_size_bytes)?;
            (Some(rootfs_image), initramfs)
        };

        if let Some(path) = &log_path {
            if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
                fs::create_dir_all(parent).with_context(|| {
                    format!("failed to create container log directory {}", parent.display())
                })?;
            }
            File::create(path).with_context(|| {
                format!("failed to create container log file {}", path.display())
            })?;
        }

        Self::create_placeholder_socket_file(&self.attach_socket_path(container_id))?;
        Self::create_placeholder_socket_file(&self.task_socket_path(container_id))?;

        let state = CloudHypervisorTaskState {
            id: container_id.to_string(),
            kernel: self.options.kernel.clone(),
            state_file: state_dir.join("state.json"),
            rootfs_image,
            initramfs,
            rootfs_dir: Some(config.rootfs.clone()),
            serial_file: state_dir.join(DEFAULT_SERIAL_FILE_NAME),
            log_path,
            api_socket: state_dir.join("api.sock"),
            state_dir,
            status: CloudHypervisorTaskStatus::Created,
            pid: None,
            exit_code: None,
            created_at_unix_ms: now_unix_ms(),
            started_at_unix_ms: None,
            stopped_at_unix_ms: None,
            vcpus: Some(resolved_vm_resources.vcpus),
            memory_mb: Some(resolved_vm_resources.memory_mb),
            cpuset_cpus: resolved_vm_resources.cpuset_cpus,
            hostname: normalized_host,
            env: config.env.clone(),
            working_dir: config.working_dir.clone(),
            mounts: prepared_mounts,
            network,
            cpu_shares: resolved_vm_resources.cpu_shares,
            cpu_quota: resolved_vm_resources.cpu_quota,
            cpu_period: resolved_vm_resources.cpu_period,
            cpu_cgroup_path: None,
            bootstrap_payload,
        };
        self.write_state(&state)?;
        create_cleanup.armed = false;
        Ok(state.state_dir.to_string_lossy().into_owned())
    }

    fn start_container(&self, container_id: &str) -> Result<()> {
        let state = self.read_state(container_id)?.ok_or_else(|| {
            anyhow::anyhow!("cloud-hypervisor task {container_id} does not exist")
        })?;
        let state = self.reconcile_running_state(state)?;
        match state.status {
            CloudHypervisorTaskStatus::Running | CloudHypervisorTaskStatus::Paused => {
                return Ok(())
            }
            CloudHypervisorTaskStatus::Created | CloudHypervisorTaskStatus::Stopped => {}
        }

        let mut tasks = self.lock_tasks()?;
        let mut state = self.read_state(container_id)?.ok_or_else(|| {
            anyhow::anyhow!("cloud-hypervisor task {container_id} does not exist")
        })?;
        match state.status {
            CloudHypervisorTaskStatus::Running | CloudHypervisorTaskStatus::Paused => {
                return Ok(())
            }
            CloudHypervisorTaskStatus::Created | CloudHypervisorTaskStatus::Stopped => {}
        }
        if tasks.contains_key(container_id) {
            bail!("cloud-hypervisor task {container_id} already has a spawned process");
        }
        if let Ok(mut exits) = self.shared.exit_codes.lock() {
            exits.remove(container_id);
        }
        let _ = fs::remove_file(&state.serial_file);
        if state.rootfs_dir.is_some() {
            let _ = fs::remove_file(state.state_dir.join("vsock.sock"));
        }
        self.start_virtiofsd(&state)?;
        if let Some(network) = state.network.as_ref() {
            let multi_queue = state.vcpus.unwrap_or(1) > 1;
            if let Err(err) = self.network.setup(network, multi_queue) {
                self.stop_virtiofsd(container_id);
                return Err(err);
            }
        }
        let child = match self.spawn_hypervisor(&state) {
            Ok(child) => child,
            Err(err) => {
                self.cleanup_state_network(&state);
                self.stop_virtiofsd(container_id);
                return Err(err);
            }
        };
        let pid = child.id();
        tasks.insert(container_id.to_string(), child);

        state.status = CloudHypervisorTaskStatus::Running;
        state.pid = Some(pid);
        state.exit_code = None;
        state.started_at_unix_ms = Some(now_unix_ms());
        state.stopped_at_unix_ms = None;
        state.cpu_cgroup_path = None;
        if let Err(err) = self.apply_cpu_cgroup(container_id, pid, &mut state) {
            if let Some(child) = tasks.get_mut(container_id) {
                let _ = child.kill();
                let _ = child.wait();
            }
            tasks.remove(container_id);
            self.cleanup_state_network(&state);
            self.stop_virtiofsd(container_id);
            return Err(err);
        }
        if let Err(err) = self.write_state(&state) {
            if let Some(child) = tasks.get_mut(container_id) {
                let _ = child.kill();
                let _ = child.wait();
            }
            tasks.remove(container_id);
            self.cleanup_cpu_cgroup(&state);
            self.cleanup_state_network(&state);
            self.stop_virtiofsd(container_id);
            return Err(err);
        }
        drop(tasks);
        self.spawn_bootstrap_sender(&state);

        std::thread::sleep(STARTUP_GRACE_PERIOD);
        let mut tasks = self.lock_tasks()?;
        let Some(child) = tasks.get_mut(container_id) else {
            self.cleanup_cpu_cgroup(&state);
            self.cleanup_state_network(&state);
            self.stop_virtiofsd(container_id);
            return Ok(());
        };
        match child.try_wait() {
            Ok(Some(status)) => {
                self.mark_stopped_locked(
                    &mut state,
                    Some(Self::exit_status_code(status)),
                    &mut tasks,
                )?;
                self.cleanup_cpu_cgroup(&state);
                self.cleanup_state_network(&state);
                self.stop_virtiofsd(container_id);
                bail!(
                    "cloud-hypervisor process for task {container_id} exited during startup: {status}"
                );
            }
            Ok(None) => {}
            Err(err) => {
                self.mark_stopped_locked(&mut state, None, &mut tasks)?;
                self.cleanup_cpu_cgroup(&state);
                self.cleanup_state_network(&state);
                self.stop_virtiofsd(container_id);
                return Err(err).with_context(|| {
                    format!("failed to inspect cloud-hypervisor task {container_id} after start")
                });
            }
        }
        drop(tasks);
        self.spawn_monitor(state, pid);
        Ok(())
    }

    fn stop_container(&self, container_id: &str, timeout: Option<u32>) -> Result<()> {
        let state = self.read_state(container_id)?.ok_or_else(|| {
            anyhow::anyhow!("cloud-hypervisor task {container_id} does not exist")
        })?;
        let mut state = self.reconcile_running_state(state)?;
        if state.status == CloudHypervisorTaskStatus::Stopped {
            self.cleanup_cpu_cgroup(&state);
            self.cleanup_state_network(&state);
            self.stop_virtiofsd(container_id);
            return Ok(());
        }

        let mut exit_code = self.recorded_exit_code(container_id);
        if let Some(pid) = state.pid {
            if Self::signal_if_matches(&state, pid, nix::sys::signal::Signal::SIGTERM)? {
                let graceful_timeout = Duration::from_secs(timeout.unwrap_or(5).into());
                if let Some(code) = self.wait_for_exit(&state, pid, graceful_timeout)? {
                    exit_code = exit_code.or(Some(code));
                }
                if !Self::process_matches(&state, pid)? {
                    exit_code = exit_code.or(Some(0));
                } else if Self::signal_if_matches(&state, pid, nix::sys::signal::Signal::SIGKILL)? {
                    if let Some(code) = self.wait_for_exit(&state, pid, KILL_WAIT_TIMEOUT)? {
                        exit_code = exit_code.or(Some(code));
                    }
                }
            }
        }
        let result = self.mark_stopped(&mut state, exit_code);
        self.cleanup_cpu_cgroup(&state);
        self.cleanup_state_network(&state);
        self.stop_virtiofsd(container_id);
        result
    }

    fn remove_container(&self, container_id: &str) -> Result<()> {
        let state = self.read_state(container_id)?;
        let rootfs_dir = state.as_ref().and_then(|state| state.rootfs_dir.clone());
        let rootfs_image = state.as_ref().and_then(|state| state.rootfs_image.clone());
        let log_path = state.as_ref().and_then(|state| state.log_path.clone());
        if state.is_some() {
            self.stop_container(container_id, None)?;
            if matches!(
                self.container_status(container_id)?,
                ContainerStatus::Running
            ) {
                bail!("cloud-hypervisor task {container_id} is still running");
            }
        }
        self.reap_task(container_id);
        if let Some(state) = state.as_ref() {
            self.cleanup_cpu_cgroup(state);
            self.cleanup_state_network(state);
        }
        self.stop_virtiofsd(container_id);
        self.clear_attach_clients(container_id);
        if let Ok(mut exits) = self.shared.exit_codes.lock() {
            exits.remove(container_id);
        }
        let attach_socket = self.attach_socket_path(container_id);
        let task_socket = self.task_socket_path(container_id);
        for path in [
            attach_socket.clone(),
            task_socket.clone(),
            self.task_dir(container_id).join("attach-io.sock"),
        ] {
            if path.exists() {
                let _ = fs::remove_file(&path);
            }
        }
        if let Some(parent) = attach_socket.parent() {
            let _ = fs::remove_dir(parent);
        }
        if let Some(parent) = task_socket.parent() {
            let _ = fs::remove_dir(parent);
        }
        let task_dir = self.task_dir(container_id);
        if task_dir.exists() {
            fs::remove_dir_all(&task_dir).with_context(|| {
                format!(
                    "failed to remove cloud-hypervisor task directory {}",
                    task_dir.display()
                )
            })?;
        }
        let rootfs_parent = rootfs_dir
            .as_ref()
            .and_then(|path| path.parent().map(Path::to_path_buf));
        if let Some(rootfs_dir) = rootfs_dir.as_ref() {
            if rootfs_dir.exists() {
                let _ = fs::remove_dir_all(rootfs_dir);
            }
        }
        if let Some(rootfs_image) = rootfs_image.as_ref() {
            if rootfs_image.exists() {
                let _ = fs::remove_file(rootfs_image);
            }
        }
        if let Some(parent) = rootfs_parent {
            let _ = fs::remove_dir(parent);
        }
        if let Some(log_path) = log_path {
            if log_path.exists() {
                let _ = fs::remove_file(&log_path);
            }
        }
        self.network.release(container_id);
        Ok(())
    }

    fn container_status(&self, container_id: &str) -> Result<ContainerStatus> {
        let Some(state) = self.read_state(container_id)? else {
            return Ok(ContainerStatus::Unknown);
        };
        let state = self.reconcile_running_state(state)?;
        Ok(match state.status {
            CloudHypervisorTaskStatus::Created => ContainerStatus::Created,
            CloudHypervisorTaskStatus::Running => ContainerStatus::Running,
            CloudHypervisorTaskStatus::Paused => ContainerStatus::Paused,
            CloudHypervisorTaskStatus::Stopped => {
                ContainerStatus::Stopped(state.exit_code.unwrap_or(-1))
            }
        })
    }

    fn reopen_container_log(&self, _container_id: &str) -> Result<()> {
        Ok(())
    }

    fn exec_in_container(
        &self,
        container_id: &str,
        command: &[String],
        _tty: bool,
    ) -> Result<i32> {
        Ok(self
            .exec_capture(container_id, command, None)?
            .exit_code)
    }

    fn exec_capture(
        &self,
        container_id: &str,
        command: &[String],
        timeout: Option<u32>,
    ) -> Result<ExecCaptureResult> {
        if command.is_empty() {
            bail!("exec command must not be empty");
        }
        let _guard = self
            .shared
            .exec_lock
            .lock()
            .map_err(|_| anyhow::anyhow!("cloud-hypervisor exec lock poisoned"))?;
        let state = self.read_state(container_id)?.ok_or_else(|| {
            anyhow::anyhow!("cloud-hypervisor task {container_id} does not exist")
        })?;
        let state = self.reconcile_running_state(state)?;
        if state.status != CloudHypervisorTaskStatus::Running {
            bail!(
                "cloud-hypervisor task {container_id} is not running (state: {:?})",
                state.status
            );
        }
        let vsock_socket = state.state_dir.join("vsock.sock");
        let mut stream =
            connect_guest_vsock(&vsock_socket, GUEST_AGENT_PORT, Duration::from_secs(5))?;
        let write_timeout = timeout
            .filter(|secs| *secs > 0)
            .map(|secs| Duration::from_secs(secs as u64 + 5))
            .unwrap_or_else(|| Duration::from_secs(30));
        stream.set_write_timeout(Some(write_timeout))?;

        write_u32_be(&mut stream, command.len() as u32)?;
        for arg in command {
            write_bytes_frame(&mut stream, arg.as_bytes())?;
        }
        write_u32_be(&mut stream, state.env.len() as u32)?;
        for (key, value) in &state.env {
            write_bytes_frame(&mut stream, key.as_bytes())?;
            write_bytes_frame(&mut stream, value.as_bytes())?;
        }
        let cwd = state
            .working_dir
            .as_ref()
            .map(|path| path.to_string_lossy().into_owned())
            .unwrap_or_default();
        write_bytes_frame(&mut stream, cwd.as_bytes())?;
        write_u32_be(&mut stream, timeout.unwrap_or(0))?;
        stream.flush()?;
        stream.set_read_timeout(
            timeout
                .filter(|secs| *secs > 0)
                .map(|secs| Duration::from_secs(secs as u64 + 5)),
        )?;

        let mut exit_bytes = [0u8; 4];
        stream
            .read_exact(&mut exit_bytes)
            .map_err(|err| map_exec_read_error(err, timeout))?;
        let exit_code = i32::from_be_bytes(exit_bytes);
        let stdout_len = read_u32_be(&mut stream)
            .map_err(|err| map_exec_read_error(err, timeout))? as usize;
        let stderr_len = read_u32_be(&mut stream)
            .map_err(|err| map_exec_read_error(err, timeout))? as usize;
        if stdout_len > MAX_EXEC_OUTPUT_BYTES || stderr_len > MAX_EXEC_OUTPUT_BYTES {
            bail!("cloud-hypervisor exec output exceeds maximum supported size");
        }
        let mut stdout = vec![0u8; stdout_len];
        if stdout_len > 0 {
            stream
                .read_exact(&mut stdout)
                .map_err(|err| map_exec_read_error(err, timeout))?;
        }
        let mut stderr = vec![0u8; stderr_len];
        if stderr_len > 0 {
            stream
                .read_exact(&mut stderr)
                .map_err(|err| map_exec_read_error(err, timeout))?;
        }
        Ok(ExecCaptureResult {
            stdout,
            stderr,
            exit_code,
        })
    }

    fn update_container_resources(
        &self,
        _container_id: &str,
        _resources: &LinuxContainerResources,
    ) -> Result<()> {
        bail!("cloud-hypervisor backend does not support update_container_resources")
    }

    fn is_container_paused(&self, container_id: &str) -> Result<bool> {
        let Some(state) = self.read_state(container_id)? else {
            return Ok(false);
        };
        let state = self.reconcile_running_state(state)?;
        Ok(state.status == CloudHypervisorTaskStatus::Paused)
    }

    fn restore_attach_shim(&self, _container_id: &str) -> Result<()> {
        bail!("cloud-hypervisor backend does not support restore_attach_shim")
    }

    fn open_attach_stream(
        &self,
        container_id: &str,
        _stdin: bool,
        _stdout: bool,
        _stderr: bool,
        _tty: bool,
    ) -> Result<crate::shim_rpc::OpenAttachStreamResponse> {
        let io_socket_path = self.task_dir(container_id).join("attach-io.sock");
        if io_socket_path.exists() {
            let _ = fs::remove_file(&io_socket_path);
        }
        let listener = UnixListener::bind(&io_socket_path).with_context(|| {
            format!(
                "failed to bind attach stream socket {}",
                io_socket_path.display()
            )
        })?;
        let shared = self.shared.clone();
        let container_id = container_id.to_string();
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                match stream {
                    Ok(stream) => {
                        if let Ok(mut clients) = shared.attach_clients.lock() {
                            clients
                                .entry(container_id.clone())
                                .or_default()
                                .push(stream);
                        }
                    }
                    Err(_) => break,
                }
            }
        });
        Ok(crate::shim_rpc::OpenAttachStreamResponse {
            stream_id: "cloud-hypervisor-attach".to_string(),
            io_socket_path,
            resize_socket_path: None,
        })
    }

    fn close_attach_stream(&self, _container_id: &str, _stream_id: &str) -> Result<()> {
        Ok(())
    }

    fn resize_attach_pty(
        &self,
        _container_id: &str,
        _stream_id: Option<&str>,
        _width: u16,
        _height: u16,
    ) -> Result<()> {
        Ok(())
    }

    fn shim_status(&self, _container_id: &str) -> Result<Option<crate::shim_rpc::StatusResponse>> {
        Ok(None)
    }

    fn restore_container_from_checkpoint(
        &self,
        _container_id: &str,
        _checkpoint_path: &Path,
        _work_path: &Path,
    ) -> Result<()> {
        bail!("cloud-hypervisor backend does not support checkpoint restore")
    }

    fn pause_container(&self, container_id: &str) -> Result<()> {
        let state = self.read_state(container_id)?.ok_or_else(|| {
            anyhow::anyhow!("cloud-hypervisor task {container_id} does not exist")
        })?;
        let mut state = self.reconcile_running_state(state)?;
        match state.status {
            CloudHypervisorTaskStatus::Paused => return Ok(()),
            CloudHypervisorTaskStatus::Running => {}
            CloudHypervisorTaskStatus::Created => {
                bail!("cloud-hypervisor task {container_id} is not running and cannot be paused")
            }
            CloudHypervisorTaskStatus::Stopped => {
                bail!("cloud-hypervisor task {container_id} is stopped and cannot be paused")
            }
        }
        self.run_ch_remote(&state, "pause")?;
        state.status = CloudHypervisorTaskStatus::Paused;
        self.write_state(&state)?;
        Ok(())
    }

    fn checkpoint_container(
        &self,
        _container_id: &str,
        _location: &Path,
        _work_path: &Path,
    ) -> Result<()> {
        bail!("cloud-hypervisor backend does not support checkpoint_container")
    }

    fn resume_container(&self, container_id: &str) -> Result<()> {
        let state = self.read_state(container_id)?.ok_or_else(|| {
            anyhow::anyhow!("cloud-hypervisor task {container_id} does not exist")
        })?;
        let mut state = self.reconcile_running_state(state)?;
        match state.status {
            CloudHypervisorTaskStatus::Running => return Ok(()),
            CloudHypervisorTaskStatus::Paused => {}
            CloudHypervisorTaskStatus::Created => {
                bail!("cloud-hypervisor task {container_id} is not running and cannot be resumed")
            }
            CloudHypervisorTaskStatus::Stopped => {
                bail!("cloud-hypervisor task {container_id} is stopped and cannot be resumed")
            }
        }
        self.run_ch_remote(&state, "resume")?;
        state.status = CloudHypervisorTaskStatus::Running;
        self.write_state(&state)?;
        Ok(())
    }

    fn container_pid(&self, container_id: &str) -> Result<Option<i32>> {
        let Some(state) = self.read_state(container_id)? else {
            return Ok(None);
        };
        let state = self.reconcile_running_state(state)?;
        Ok(state
            .pid
            .filter(|_| {
                matches!(
                    state.status,
                    CloudHypervisorTaskStatus::Running | CloudHypervisorTaskStatus::Paused
                )
            })
            .map(|pid| pid as i32))
    }
}

impl RuntimeContextManager for CloudHypervisorBackend {
    fn bundle_path_for(&self, container_id: &str) -> PathBuf {
        self.task_dir(container_id)
    }

    fn enforce_oom_score_adj_policy(&self, _spec: &mut Spec) -> Result<()> {
        Ok(())
    }

    fn prepare_rootfs(
        &self,
        _container_id: &str,
        _config: &ContainerConfig,
    ) -> Result<super::PreparedRootfsMount> {
        bail!("cloud-hypervisor backend does not use OCI bundle rootfs preparation")
    }

    fn build_spec(&self, _container_id: &str, _config: &ContainerConfig) -> Result<Spec> {
        bail!("cloud-hypervisor backend does not use OCI spec building")
    }

    fn write_bundle(&self, _container_id: &str, _rootfs: &Path, _spec: &Spec) -> Result<()> {
        bail!("cloud-hypervisor backend does not use OCI bundles")
    }

    fn create_task_from_prepared_bundle(
        &self,
        _container_id: &str,
        _rootfs: super::PreparedRootfsMount,
    ) -> Result<()> {
        bail!("cloud-hypervisor backend does not use prepared OCI bundles")
    }

    fn load_spec(&self, _container_id: &str) -> Result<Spec> {
        bail!("cloud-hypervisor backend does not use OCI specs")
    }

    fn validate_mount_requests(
        &self,
        _config: &ContainerConfig,
    ) -> std::result::Result<(), MountSemanticsError> {
        Ok(())
    }
}

impl RuntimeBackend for CloudHypervisorBackend {
    fn backend_name(&self) -> &str {
        "cloud-hypervisor"
    }

    fn context_kind(&self) -> RuntimeContextKind {
        RuntimeContextKind::DirectTask
    }

    fn runtime_root(&self) -> &Path {
        &self.runtime_root
    }

    fn runtime_path(&self) -> &Path {
        &self.runtime_path
    }

    fn runtime_config_path(&self) -> &Path {
        &self.runtime_config_path
    }

    fn task_controller(&self) -> &dyn TaskController {
        self
    }

    fn runtime_context(&self) -> &dyn RuntimeContextManager {
        self
    }

    fn probe_runtime_features(&self) -> RuntimeFeatureProbe {
        let mut probe = RuntimeFeatureProbe::default();
        match Command::new(&self.runtime_path).arg("--version").output() {
            Ok(output) if output.status.success() => {
                probe.available = true;
            }
            Ok(output) => {
                let stderr = String::from_utf8_lossy(output.stderr.as_slice())
                    .trim()
                    .to_string();
                probe.error = Some(if stderr.is_empty() {
                    format!("cloud-hypervisor --version failed with {}", output.status)
                } else {
                    format!("cloud-hypervisor --version failed: {stderr}")
                });
            }
            Err(err) => {
                probe.error = Some(format!(
                    "failed to execute cloud-hypervisor {}: {err}",
                    self.runtime_path.display()
                ));
            }
        }
        probe
    }

    fn cgroup_driver(&self) -> CgroupDriverConfig {
        CgroupDriverConfig::Cgroupfs
    }
}

fn write_init_script(
    script_rootfs: &Path,
    image_rootfs: &Path,
    config: &ContainerConfig,
) -> Result<()> {
    if !image_rootfs.join("bin/sh").exists() && !image_rootfs.join("usr/bin/sh").exists() {
        bail!(
            "microvm container rootfs has no /bin/sh; image {} is not supported by the simple cloud-hypervisor backend",
            config.image
        );
    }
    let mut argv = config.command.clone();
    argv.extend(config.args.iter().cloned());
    if argv.is_empty() {
        argv.push("/bin/sh".to_string());
    }
    let hostname = normalized_hostname(config.hostname.as_deref());
    write_hostname_file(script_rootfs, hostname.as_deref())?;
    write_guest_agent_script(script_rootfs)?;
    let script = render_init_script(
        &argv,
        &config.env,
        config.working_dir.as_deref(),
        hostname.as_deref(),
    );
    let init_path = script_rootfs.join("crius-init");
    let _ = fs::remove_file(&init_path);
    fs::write(&init_path, script).with_context(|| {
        format!("failed to write microvm init script {}", init_path.display())
    })?;
    let mut permissions = fs::metadata(&init_path)?.permissions();
    permissions.set_mode(0o755);
    fs::set_permissions(&init_path, permissions)?;
    Ok(())
}

fn normalized_hostname(value: Option<&str>) -> Option<String> {
    value
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_string)
}

fn validate_hostname(hostname: &str) -> Result<()> {
    if hostname.len() > 64 {
        bail!(
            "container hostname {:?} is too long for Linux UTS hostname (max 64 bytes)",
            hostname
        );
    }
    Ok(())
}

const GUEST_MOUNT_SCRIPT_HEADER: &str = r##"#!/usr/bin/env python3
import ctypes
import os
import sys

MOUNTS = [
"##;
const GUEST_MOUNT_SCRIPT_FOOTER: &str = r##"]

def log(message):
    try:
        with open("/dev/kmsg", "w") as f:
            f.write("<2>%s\n" % message)
    except Exception:
        pass

def main():
    libc = ctypes.CDLL(None, use_errno=True)
    failed = False
    for tag, destination, read_only in MOUNTS:
        try:
            os.makedirs(destination, exist_ok=True)
        except Exception as exc:
            log("CRIUS_MOUNT_FAIL:%s:%s:mkdir:%s" % (tag, destination, exc))
            failed = True
            continue
        flags = 1 if read_only else 0
        ret = libc.mount(tag.encode(), destination.encode(), b"virtiofs", flags, None)
        if ret != 0:
            errno = ctypes.get_errno()
            log("CRIUS_MOUNT_FAIL:%s:%s:errno=%d" % (tag, destination, errno))
            failed = True
        else:
            log("CRIUS_MOUNT_OK:%s:%s" % (tag, destination))
    return 1 if failed else 0

if __name__ == "__main__":
    sys.exit(main())
"##;

fn python_string_literal(value: &str) -> String {
    let mut out = String::from("\"");
    for ch in value.chars() {
        match ch {
            '\\' => out.push_str("\\\\"),
            '"' => out.push_str("\\\""),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            other => out.push(other),
        }
    }
    out.push('"');
    out
}

fn prepare_microvm_mounts(
    rootfs_dir: &Path,
    mounts: &[crate::runtime::MountConfig],
) -> Result<Vec<CloudHypervisorMount>> {
    let mut prepared = Vec::new();
    for mount in mounts {
        if mount.requested_image.is_some() || mount.image_sub_path.is_some() {
            bail!("cloud-hypervisor backend does not support image volume mounts yet");
        }
        if !mount.source.is_absolute() {
            bail!(
                "bind mount source must be an absolute path: {}",
                mount.source.display()
            );
        }
        if !mount.destination.is_absolute() {
            bail!(
                "bind mount destination must be an absolute path: {}",
                mount.destination.display()
            );
        }
        if mount.destination == Path::new("/") {
            bail!("bind mount destination cannot be /");
        }
        let relative = mount.destination.strip_prefix("/").with_context(|| {
            format!(
                "invalid bind mount destination {}",
                mount.destination.display()
            )
        })?;
        for component in relative.components() {
            match component {
                std::path::Component::Normal(_) | std::path::Component::CurDir => {}
                _ => bail!(
                    "invalid bind mount destination {}",
                    mount.destination.display()
                ),
            }
        }
        let destination_dir = rootfs_dir.join(relative);
        if destination_dir.exists() && !destination_dir.is_dir() {
            bail!(
                "bind mount destination {} in rootfs is not a directory",
                mount.destination.display()
            );
        }
        fs::create_dir_all(&destination_dir).with_context(|| {
            format!(
                "failed to create mount destination {} in rootfs",
                destination_dir.display()
            )
        })?;
        if !mount.source.exists() {
            match &mount.missing_source_policy {
                crate::runtime::MissingMountSourcePolicy::CreateDirectory => {
                    fs::create_dir_all(&mount.source).with_context(|| {
                        format!(
                            "failed to create bind mount source {}",
                            mount.source.display()
                        )
                    })?;
                }
                _ => bail!(
                    "bind mount source {} does not exist",
                    mount.source.display()
                ),
            }
        }
        if !mount.source.is_dir() {
            bail!(
                "bind mount source must be a directory: {}",
                mount.source.display()
            );
        }
        prepared.push(CloudHypervisorMount {
            source: mount.source.clone(),
            destination: mount.destination.clone(),
            read_only: mount.read_only,
        });
    }
    Ok(prepared)
}

fn write_mount_script(rootfs_dir: &Path, mounts: &[CloudHypervisorMount]) -> Result<()> {
    let script_path = rootfs_dir.join("crius-mounts.py");
    if mounts.is_empty() {
        let _ = fs::remove_file(&script_path);
        return Ok(());
    }
    let mut script = String::from(GUEST_MOUNT_SCRIPT_HEADER);
    for (index, mount) in mounts.iter().enumerate() {
        let tag = format!("criusfs{index}");
        let destination = mount.destination.to_string_lossy();
        script.push_str(&format!(
            "    ({}, {}, {}),\n",
            python_string_literal(&tag),
            python_string_literal(&destination),
            if mount.read_only { "True" } else { "False" }
        ));
    }
    script.push_str(GUEST_MOUNT_SCRIPT_FOOTER);
    let _ = fs::remove_file(&script_path);
    fs::write(&script_path, script).with_context(|| {
        format!(
            "failed to write microvm mount script {}",
            script_path.display()
        )
    })?;
    let mut permissions = fs::metadata(&script_path)?.permissions();
    permissions.set_mode(0o755);
    fs::set_permissions(&script_path, permissions)?;
    Ok(())
}

fn current_cpu_cgroup_dir() -> Result<PathBuf> {
    let content = fs::read_to_string("/proc/self/cgroup")
        .with_context(|| "failed to read /proc/self/cgroup")?;
    for line in content.lines() {
        let mut parts = line.splitn(3, ':');
        let _hierarchy = parts.next();
        let controllers = parts.next().unwrap_or_default();
        let relative = parts.next().unwrap_or_default();
        if controllers
            .split(',')
            .any(|controller| controller == "cpu" || controller == "cpuacct")
        {
            let relative = relative.trim().trim_start_matches('/');
            return Ok(PathBuf::from("/sys/fs/cgroup/cpu,cpuacct").join(relative));
        }
    }
    bail!("host CPU cgroup v1 controller not found in /proc/self/cgroup")
}

fn validate_microvm_device_requests(config: &ContainerConfig) -> Result<()> {
    if let Some(cdi_device) = config
        .cdi_devices
        .iter()
        .map(|device| device.trim())
        .find(|device| !device.is_empty())
    {
        bail!(
            "CDI device passthrough is not supported by cloud-hypervisor microvm backend yet (requested CDI device: {cdi_device})"
        );
    }
    if config.devices.is_empty() {
        return Ok(());
    }

    let mut summaries = Vec::new();
    for device in &config.devices {
        let source = &device.source;
        if source.as_os_str().is_empty() || !source.is_absolute() {
            bail!(
                "invalid device mapping: host device path must be absolute (got {:?})",
                source
            );
        }
        if device.permissions.is_empty()
            || !device
                .permissions
                .chars()
                .all(|permission| matches!(permission, 'r' | 'w' | 'm'))
        {
            bail!(
                "invalid device mapping {:?}: permissions must contain only r, w, and/or m (got {:?})",
                source,
                device.permissions
            );
        }
        if !device.destination.as_os_str().is_empty() && !device.destination.is_absolute() {
            bail!(
                "invalid device mapping {:?}: container path must be absolute (got {})",
                source,
                device.destination.display()
            );
        }
        let metadata = fs::symlink_metadata(source).with_context(|| {
            format!(
                "device path {} does not exist or cannot be inspected",
                source.display()
            )
        })?;
        let kind = if metadata.file_type().is_dir() {
            let gpu_nodes = fs::read_dir(source)
                .map(|entries| {
                    entries
                        .flatten()
                        .filter_map(|entry| {
                            let name = entry.file_name();
                            let name = name.to_string_lossy();
                            (name == "card0"
                                || name.starts_with("card")
                                || name.starts_with("renderD"))
                                .then(|| name.into_owned())
                        })
                        .collect::<Vec<_>>()
                })
                .unwrap_or_default();
            if source == Path::new("/dev/dri") && gpu_nodes.is_empty() {
                bail!("device path /dev/dri contains no GPU device nodes");
            }
            format!("directory[{}]", gpu_nodes.join(","))
        } else if metadata.file_type().is_char_device() {
            "char".to_string()
        } else if metadata.file_type().is_block_device() {
            "block".to_string()
        } else {
            bail!(
                "device path {} is not a device node or GPU device directory",
                source.display()
            );
        };
        summaries.push(format!(
            "{} -> {} ({}, perms={})",
            source.display(),
            device.destination.display(),
            kind,
            device.permissions
        ));
    }

    let vfio_device = Path::new("/dev/vfio/vfio").is_file();
    let iommu_groups = fs::read_dir("/sys/kernel/iommu_groups")
        .map(|entries| entries.flatten().count())
        .unwrap_or(0);
    let physical_gpus = detect_physical_gpu_pci_devices();
    if !vfio_device || iommu_groups == 0 || physical_gpus.is_empty() {
        bail!(
            "GPU/device passthrough is not supported by cloud-hypervisor microvm backend in this environment: validated {} device request(s) [{}]; host has vfio_device={}, iommu_groups={}, physical_gpus={}; requires a physical GPU with IOMMU/VFIO enabled",
            config.devices.len(),
            summaries.join("; "),
            vfio_device,
            iommu_groups,
            if physical_gpus.is_empty() {
                "none".to_string()
            } else {
                physical_gpus.join(",")
            }
        );
    }
    bail!(
        "GPU/device passthrough is not implemented for cloud-hypervisor microvm backend yet: validated {} device request(s) [{}]; host VFIO/IOMMU/physical GPU detected ({}) but clh --device/vfio passthrough still requires hardware validation",
        config.devices.len(),
        summaries.join("; "),
        physical_gpus.join(",")
    );
}

fn detect_physical_gpu_pci_devices() -> Vec<String> {
    let mut gpus = Vec::new();
    let Ok(entries) = fs::read_dir("/sys/bus/pci/devices") else {
        return gpus;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        let Ok(class) = fs::read_to_string(path.join("class")) else {
            continue;
        };
        let class = class.trim().to_ascii_lowercase();
        if !class.starts_with("0x03") {
            continue;
        }
        let vendor = fs::read_to_string(path.join("vendor"))
            .map(|value| value.trim().to_ascii_lowercase())
            .unwrap_or_default();
        let device = fs::read_to_string(path.join("device"))
            .map(|value| value.trim().to_ascii_lowercase())
            .unwrap_or_default();
        // 0x1af4 is virtio-pci and not a host physical GPU usable for VFIO passthrough.
        if vendor == "0x1af4" {
            continue;
        }
        let address = entry.file_name().to_string_lossy().into_owned();
        gpus.push(format!("{address}({vendor}:{device})"));
    }
    gpus.sort();
    gpus
}

const GUEST_BOOTSTRAP_WRAPPER: &str = r#"#!/bin/sh
exec /usr/bin/python3 /crius-bootstrap.py
"#;

const GUEST_BOOTSTRAP_SCRIPT: &str = r##"#!/usr/bin/env python3
import os
import socket
import struct
import sys
import time
import traceback

PORT = 1025


def recv_exact(conn, count):
    chunks = []
    remaining = count
    while remaining > 0:
        data = conn.recv(remaining)
        if not data:
            raise EOFError("unexpected EOF")
        chunks.append(data)
        remaining -= len(data)
    return b"".join(chunks)


def log(message):
    try:
        with open("/dev/kmsg", "w") as f:
            f.write("<2>%s\n" % message)
    except Exception:
        pass


def main():
    sock = None
    for _ in range(400):
        candidate = None
        try:
            candidate = socket.socket(socket.AF_VSOCK, socket.SOCK_STREAM)
            candidate.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            candidate.bind((socket.VMADDR_CID_ANY, PORT))
            candidate.listen(4)
            sock = candidate
            break
        except OSError:
            if candidate is not None:
                try:
                    candidate.close()
                except Exception:
                    pass
            time.sleep(0.025)
    if sock is None:
        log("CRIUS_OUT:microvm bootstrap failed to bind vsock port")
        log("CRIUS_EXIT:127")
        return 1
    sock.settimeout(15.0)
    conn = None
    try:
        conn, _ = sock.accept()
        conn.settimeout(15.0)
        count = struct.unpack(">I", recv_exact(conn, 4))[0]
        for _ in range(count):
            path_len = struct.unpack(">I", recv_exact(conn, 4))[0]
            rel = recv_exact(conn, path_len).decode("utf-8")
            mode = struct.unpack(">I", recv_exact(conn, 4))[0]
            data_len = struct.unpack(">I", recv_exact(conn, 4))[0]
            data = recv_exact(conn, data_len) if data_len else b""
            rel = rel.lstrip("/")
            parts = rel.split("/")
            if not rel or any(part in ("", ".", "..") for part in parts):
                raise ValueError("invalid bootstrap path: %s" % rel)
            target = os.path.join("/", rel)
            parent = os.path.dirname(target)
            if parent:
                os.makedirs(parent, exist_ok=True)
            with open(target, "wb") as f:
                f.write(data)
            try:
                os.chmod(target, mode & 0o777)
            except Exception:
                pass
        conn.close()
        conn = None
        sock.close()
        sock = None
    except Exception as exc:
        detail = traceback.format_exc().replace("\n", " | ")
        try:
            st = os.statvfs("/")
            log(
                "CRIUS_OUT:microvm bootstrap failed: %s | %s | statvfs bsize=%d blocks=%d bfree=%d bavail=%d files=%d ffree=%d"
                % (
                    exc,
                    detail,
                    st.f_bsize,
                    st.f_blocks,
                    st.f_bfree,
                    st.f_bavail,
                    st.f_files,
                    st.f_ffree,
                )
            )
        except Exception:
            log("CRIUS_OUT:microvm bootstrap failed: %s | %s" % (exc, detail))
        log("CRIUS_EXIT:127")
        while True:
            time.sleep(60)
    try:
        os.execv("/bin/sh", ["/bin/sh", "/crius-init"])
    except Exception as exc:
        log("CRIUS_OUT:microvm bootstrap exec failed: %s" % exc)
        log("CRIUS_EXIT:127")
        while True:
            time.sleep(60)


if __name__ == "__main__":
    sys.exit(main())
"##;

const GUEST_IN_MEMORY_BOOTSTRAP_SCRIPT: &str = r##"#!/usr/bin/env python3
import ctypes
import json
import os
import shutil
import socket
import struct
import subprocess
import sys
import time
import traceback

PORT = 1025


def recv_exact(conn, count):
    chunks = []
    remaining = count
    while remaining > 0:
        data = conn.recv(remaining)
        if not data:
            raise EOFError("unexpected EOF")
        chunks.append(data)
        remaining -= len(data)
    return b"".join(chunks)


def write_kmsg(level, message):
    try:
        fd = os.open("/dev/kmsg", os.O_WRONLY)
        try:
            os.write(fd, ("<%d>%s\n" % (level, message)).encode("utf-8", "replace"))
        finally:
            os.close(fd)
    except Exception:
        pass


def log(message):
    write_kmsg(2, message)


def main():
    sock = None
    for _ in range(400):
        candidate = None
        try:
            candidate = socket.socket(socket.AF_VSOCK, socket.SOCK_STREAM)
            candidate.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            candidate.bind((socket.VMADDR_CID_ANY, PORT))
            candidate.listen(4)
            sock = candidate
            break
        except OSError:
            if candidate is not None:
                try:
                    candidate.close()
                except Exception:
                    pass
            time.sleep(0.025)
    if sock is None:
        log("CRIUS_OUT:microvm bootstrap failed to bind vsock port")
        log("CRIUS_EXIT:127")
        return 1
    sock.settimeout(15.0)
    conn = None
    files = {}
    try:
        conn, _ = sock.accept()
        conn.settimeout(15.0)
        count = struct.unpack(">I", recv_exact(conn, 4))[0]
        for _ in range(count):
            path_len = struct.unpack(">I", recv_exact(conn, 4))[0]
            rel = recv_exact(conn, path_len).decode("utf-8")
            _mode = struct.unpack(">I", recv_exact(conn, 4))[0]
            data_len = struct.unpack(">I", recv_exact(conn, 4))[0]
            data = recv_exact(conn, data_len) if data_len else b""
            files[rel.lstrip("/")] = data
        conn.close()
        conn = None
        sock.close()
        sock = None
    except Exception as exc:
        detail = traceback.format_exc().replace("\n", " | ")
        log("CRIUS_OUT:microvm bootstrap failed: %s | %s" % (exc, detail))
        log("CRIUS_EXIT:127")
        while True:
            time.sleep(60)
    try:
        raw = files.get("crius-runtime.json")
        if raw is None:
            raise RuntimeError("missing crius-runtime.json payload")
        cfg = json.loads(raw.decode("utf-8"))
        env = dict(os.environ)
        env["PATH"] = "/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"
        env["HOME"] = "/root"
        for pair in cfg.get("env") or []:
            if isinstance(pair, list) and len(pair) == 2:
                key = str(pair[0])
                value = str(pair[1])
                if key and all(ch.isalnum() or ch == "_" for ch in key):
                    env[key] = value
        hostname = cfg.get("hostname")
        if hostname:
            try:
                libc = ctypes.CDLL(None, use_errno=True)
                raw_host = str(hostname).encode()
                libc.sethostname(raw_host, len(raw_host))
            except Exception:
                pass
            try:
                os.makedirs("/etc", exist_ok=True)
                with open("/etc/hostname", "w") as f:
                    f.write("%s\n" % hostname)
            except Exception:
                pass
        net = cfg.get("network")
        if net:
            ip_bin = shutil.which("ip", path=env["PATH"]) or "/usr/sbin/ip"
            script = "link set lo up\nlink set eth0 up\naddr add %s/%s dev eth0\nroute add default via %s\n" % (
                net.get("ip", ""),
                net.get("prefix", ""),
                net.get("gateway", ""),
            )
            try:
                subprocess.run(
                    [ip_bin, "-batch", "-"],
                    input=script.encode(),
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.DEVNULL,
                    timeout=5,
                )
            except Exception:
                pass
        resolv = cfg.get("resolv_conf")
        if resolv:
            try:
                os.makedirs("/etc", exist_ok=True)
                with open("/etc/resolv.conf", "w") as f:
                    f.write(resolv)
            except Exception:
                pass
        mounts = cfg.get("mounts") or []
        if mounts:
            libc = ctypes.CDLL(None, use_errno=True)
            for mount in mounts:
                tag = str(mount.get("tag", ""))
                dest = str(mount.get("destination", ""))
                read_only = bool(mount.get("read_only"))
                try:
                    os.makedirs(dest, exist_ok=True)
                except Exception as exc:
                    log("CRIUS_MOUNT_FAIL:%s:%s:mkdir:%s" % (tag, dest, exc))
                    continue
                flags = 1 if read_only else 0
                ret = libc.mount(tag.encode(), dest.encode(), b"virtiofs", flags, None)
                if ret != 0:
                    log("CRIUS_MOUNT_FAIL:%s:%s:errno=%d" % (tag, dest, ctypes.get_errno()))
                else:
                    log("CRIUS_MOUNT_OK:%s:%s" % (tag, dest))
        wd = cfg.get("working_dir")
        if not isinstance(wd, str) or not wd or not os.path.isdir(wd):
            wd = "/"
        agent = "/crius-agent.py"
        python_bin = shutil.which("python3", path=env["PATH"]) or "/usr/bin/python3"
        if os.path.isfile(agent) and os.path.exists(python_bin):
            try:
                subprocess.Popen(
                    [python_bin, agent],
                    stdin=subprocess.DEVNULL,
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.DEVNULL,
                    cwd=wd,
                    env=env,
                )
            except Exception:
                pass
        argv = cfg.get("argv") or ["/bin/sh"]
        if not isinstance(argv, list) or not argv:
            argv = ["/bin/sh"]
        argv = [str(item) for item in argv]
        rc = 127
        try:
            proc = subprocess.Popen(
                argv,
                stdin=subprocess.DEVNULL,
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                cwd=wd,
                env=env,
            )
            fd = os.open("/dev/kmsg", os.O_WRONLY)
            try:
                for raw_line in iter(proc.stdout.readline, b""):
                    line = raw_line.rstrip(b"\r\n")
                    try:
                        os.write(fd, b"<2>CRIUS_OUT:" + line + b"\n")
                    except Exception:
                        pass
            finally:
                os.close(fd)
            rc = proc.wait()
        except Exception as exc:
            log("CRIUS_OUT:microvm init failed: %s" % exc)
            rc = 127
        log("CRIUS_EXIT:%d" % rc)
        while True:
            time.sleep(60)
    except Exception as exc:
        detail = traceback.format_exc().replace("\n", " | ")
        log("CRIUS_OUT:microvm bootstrap failed: %s | %s" % (exc, detail))
        log("CRIUS_EXIT:127")
        while True:
            time.sleep(60)


if __name__ == "__main__":
    sys.exit(main())
"##;

const GUEST_POWER_COMMAND_SCRIPT: &str = r#"#!/bin/sh
# Minimal power command helper for the crius microvm init environment.
printf '<2>CRIUS_EXIT:0\n' > /dev/kmsg 2>/dev/null || true
exit 0
"#;

/// 从本地镜像构建通用基础 cpio initramfs（供 bench/网络 fast path 共享）。
pub fn build_microvm_base_initramfs(
    image_ref: &str,
    image_storage_root: &Path,
    state_db_path: Option<&Path>,
    snapshotter_name: &str,
    output_path: &Path,
) -> Result<()> {
    if image_ref.trim().is_empty() {
        bail!("image reference must not be empty");
    }
    if output_path.as_os_str().is_empty() {
        bail!("output path must not be empty");
    }
    let cached_rootfs = crate::runtime::ensure_microvm_cached_rootfs(
        image_storage_root,
        state_db_path,
        image_ref,
        snapshotter_name,
    )?;
    write_guest_bootstrap_files(&cached_rootfs)?;
    let parent = output_path
        .parent()
        .filter(|path| !path.as_os_str().is_empty())
        .map(Path::to_path_buf)
        .unwrap_or_else(|| PathBuf::from("."));
    fs::create_dir_all(&parent).with_context(|| {
        format!(
            "failed to create microvm base initramfs directory {}",
            parent.display()
        )
    })?;
    let file_name = output_path
        .file_name()
        .ok_or_else(|| anyhow::anyhow!("invalid microvm base initramfs output path {}", output_path.display()))?
        .to_string_lossy()
        .into_owned();
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    let temp_path = parent.join(format!(
        ".{file_name}.tmp-{}-{}",
        std::process::id(),
        nanos
    ));
    let result = (|| -> Result<()> {
        build_initramfs_archive(&cached_rootfs, &temp_path)?;
        let mut permissions = fs::metadata(&temp_path)?.permissions();
        permissions.set_mode(0o644);
        fs::set_permissions(&temp_path, permissions)?;
        fs::rename(&temp_path, output_path).with_context(|| {
            format!(
                "failed to publish microvm base initramfs {}",
                output_path.display()
            )
        })?;
        Ok(())
    })();
    if let Err(err) = result {
        let _ = fs::remove_file(&temp_path);
        return Err(err);
    }
    log::info!(
        "Built microvm base initramfs {} from image {} (rootfs {})",
        output_path.display(),
        image_ref,
        cached_rootfs.display()
    );
    Ok(())
}

fn write_guest_bootstrap_files(rootfs_dir: &Path) -> Result<()> {
    for (name, content) in [
        ("crius-bootstrap", GUEST_BOOTSTRAP_WRAPPER),
        ("crius-bootstrap.py", GUEST_IN_MEMORY_BOOTSTRAP_SCRIPT),
    ] {
        let path = rootfs_dir.join(name);
        let _ = fs::remove_file(&path);
        fs::write(&path, content)
            .with_context(|| format!("failed to write guest bootstrap file {}", path.display()))?;
        let mut permissions = fs::metadata(&path)?.permissions();
        permissions.set_mode(0o755);
        fs::set_permissions(&path, permissions)?;
    }
    write_guest_agent_script(rootfs_dir)?;
    write_guest_power_commands(rootfs_dir)?;
    Ok(())
}

fn bootstrap_initramfs_cache_tag() -> String {
    let mut hash: u64 = 0xcbf29ce484222325;
    for byte in b"v2:"
        .iter()
        .copied()
        .chain(GUEST_BOOTSTRAP_WRAPPER.bytes())
        .chain(GUEST_IN_MEMORY_BOOTSTRAP_SCRIPT.bytes())
        .chain(GUEST_AGENT_SCRIPT.bytes())
        .chain(GUEST_POWER_COMMAND_SCRIPT.bytes())
    {
        hash ^= byte as u64;
        hash = hash.wrapping_mul(0x100000001b3);
    }
    format!("{hash:016x}")
}

fn ensure_microvm_bootstrap_base_initramfs(cached_rootfs: &Path) -> Result<PathBuf> {
    write_guest_bootstrap_files(cached_rootfs)?;
    let parent = cached_rootfs.parent().ok_or_else(|| {
        anyhow::anyhow!(
            "cached microvm rootfs {} has no parent directory",
            cached_rootfs.display()
        )
    })?;
    let cache_tag = bootstrap_initramfs_cache_tag();
    let cache_path = parent.join(format!("rootfs-initramfs-{cache_tag}.cpio"));
    if cache_path.is_file() {
        return Ok(cache_path);
    }
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    let temp_path = parent.join(format!(
        "rootfs-initramfs.tmp-{}-{}",
        std::process::id(),
        nanos
    ));
    let result = (|| -> Result<()> {
        build_initramfs_archive(cached_rootfs, &temp_path)?;
        match fs::rename(&temp_path, &cache_path) {
            Ok(()) => Ok(()),
            Err(err) => {
                let _ = fs::remove_file(&temp_path);
                if cache_path.is_file() {
                    Ok(())
                } else {
                    Err(err).with_context(|| {
                        format!(
                            "failed to publish cached microvm base initramfs {}",
                            cache_path.display()
                        )
                    })
                }
            }
        }
    })();
    if let Err(err) = result {
        let _ = fs::remove_file(&temp_path);
        return Err(err);
    }
    log::info!(
        "Prepared cached microvm base initramfs {}",
        cache_path.display()
    );
    Ok(cache_path)
}

fn build_bootstrap_config_json(
    config: &ContainerConfig,
    hostname: Option<&str>,
    network: Option<&crate::network::microvm::MicrovmNetworkConfig>,
    mounts: &[CloudHypervisorMount],
) -> Result<serde_json::Value> {
    let mut argv = config.command.clone();
    argv.extend(config.args.iter().cloned());
    if argv.is_empty() {
        argv.push("/bin/sh".to_string());
    }
    let mounts_json: Vec<serde_json::Value> = mounts
        .iter()
        .enumerate()
        .map(|(index, mount)| {
            serde_json::json!({
                "tag": format!("criusfs{index}"),
                "destination": mount.destination.display().to_string(),
                "read_only": mount.read_only,
            })
        })
        .collect();
    let network_json = network.map(|network| {
        serde_json::json!({
            "ip": network.ip,
            "prefix": network.prefix,
            "gateway": network.gateway,
        })
    });
    let resolv_conf = if network.is_some() {
        fs::read_to_string("/etc/resolv.conf")
            .ok()
            .filter(|content| !content.trim().is_empty())
    } else {
        None
    };
    Ok(serde_json::json!({
        "argv": argv,
        "env": config.env.iter().map(|(key, value)| vec![key.clone(), value.clone()]).collect::<Vec<_>>(),
        "working_dir": config.working_dir.as_ref().map(|path| path.display().to_string()),
        "hostname": hostname,
        "network": network_json,
        "mounts": mounts_json,
        "resolv_conf": resolv_conf,
    }))
}

fn write_bootstrap_config_payload(
    config_json: &serde_json::Value,
    payload_path: &Path,
) -> Result<()> {
    let data = serde_json::to_vec(config_json).with_context(|| {
        "failed to encode microvm bootstrap runtime config"
    })?;
    let path = b"crius-runtime.json";
    let mut payload = Vec::new();
    payload.extend_from_slice(&1u32.to_be_bytes());
    payload.extend_from_slice(&(path.len() as u32).to_be_bytes());
    payload.extend_from_slice(path);
    payload.extend_from_slice(&0o644u32.to_be_bytes());
    payload.extend_from_slice(&(data.len() as u32).to_be_bytes());
    payload.extend_from_slice(&data);
    fs::write(payload_path, payload).with_context(|| {
        format!(
            "failed to write microvm bootstrap payload {}",
            payload_path.display()
        )
    })?;
    Ok(())
}

fn write_guest_power_commands(rootfs_dir: &Path) -> Result<()> {
    for (directory, required) in [
        ("usr/local/sbin", true),
        ("usr/sbin", false),
        ("usr/bin", false),
    ] {
        let dir = rootfs_dir.join(directory);
        if !dir.is_dir() {
            if required {
                fs::create_dir_all(&dir).with_context(|| {
                    format!("failed to create guest power command directory {}", dir.display())
                })?;
            } else {
                continue;
            }
        }
        for name in ["poweroff", "shutdown", "reboot", "halt"] {
            let path = dir.join(name);
            if path.exists() {
                continue;
            }
            let write_result = (|| -> Result<()> {
                fs::write(&path, GUEST_POWER_COMMAND_SCRIPT).with_context(|| {
                    format!("failed to write guest power command {}", path.display())
                })?;
                let mut permissions = fs::metadata(&path)?.permissions();
                permissions.set_mode(0o755);
                fs::set_permissions(&path, permissions)?;
                Ok(())
            })();
            if let Err(err) = write_result {
                if required {
                    return Err(err);
                }
                log::debug!("skipping optional guest power command {}: {err}", path.display());
            }
        }
    }
    Ok(())
}

fn write_guest_agent_script(rootfs_dir: &Path) -> Result<()> {
    let agent_path = rootfs_dir.join(GUEST_AGENT_PATH);
    let _ = fs::remove_file(&agent_path);
    fs::write(&agent_path, GUEST_AGENT_SCRIPT).with_context(|| {
        format!("failed to write microvm exec agent {}", agent_path.display())
    })?;
    let mut permissions = fs::metadata(&agent_path)?.permissions();
    permissions.set_mode(0o755);
    fs::set_permissions(&agent_path, permissions)?;
    Ok(())
}

fn write_hostname_file(rootfs_dir: &Path, hostname: Option<&str>) -> Result<()> {
    let Some(hostname) = normalized_hostname(hostname) else {
        return Ok(());
    };
    validate_hostname(&hostname)?;
    let etc_dir = rootfs_dir.join("etc");
    fs::create_dir_all(&etc_dir)
        .with_context(|| format!("failed to create {}", etc_dir.display()))?;
    let hostname_path = etc_dir.join("hostname");
    let _ = fs::remove_file(&hostname_path);
    fs::write(&hostname_path, format!("{hostname}\n"))
        .with_context(|| format!("failed to write {}", hostname_path.display()))?;
    let mut permissions = fs::metadata(&hostname_path)?.permissions();
    permissions.set_mode(0o644);
    fs::set_permissions(&hostname_path, permissions)?;
    Ok(())
}

fn render_init_script(
    argv: &[String],
    env: &[(String, String)],
    working_dir: Option<&Path>,
    hostname: Option<&str>,
) -> String {
    let mut script = String::from("#!/bin/sh\n");
    script.push_str("export PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin\n");
    script.push_str("export HOME=/root\n");
    for (key, value) in env {
        if key.is_empty()
            || !key
                .chars()
                .all(|ch| ch.is_ascii_alphanumeric() || ch == '_')
        {
            continue;
        }
        script.push_str(&format!("export {}={}\n", key, shell_quote(value)));
    }
    script.push_str("if [ -f /crius-net.sh ]; then /bin/sh /crius-net.sh || true; fi\n");
    script.push_str("if [ -f /crius-mounts.py ] && command -v python3 >/dev/null 2>&1; then\n");
    script.push_str("  python3 /crius-mounts.py || true\n");
    script.push_str("fi\n");
    match working_dir {
        Some(dir) if !dir.as_os_str().is_empty() => {
            script.push_str(&format!(
                "cd {} 2>/dev/null || cd /\n",
                shell_quote(&dir.display().to_string())
            ));
        }
        _ => script.push_str("cd /\n"),
    }
    if let Some(hostname) = normalized_hostname(hostname) {
        script.push_str(&format!("__crius_hostname={}\n", shell_quote(&hostname)));
        script.push_str("if command -v hostname >/dev/null 2>&1; then\n");
        script.push_str("  hostname \"$__crius_hostname\" 2>/dev/null || true\n");
        script.push_str("elif command -v python3 >/dev/null 2>&1; then\n");
        script.push_str("  python3 -c 'import ctypes,sys; n=sys.argv[1].encode(); libc=ctypes.CDLL(None); libc.sethostname(n,len(n))' \"$__crius_hostname\" 2>/dev/null || true\n");
        script.push_str("elif command -v busybox >/dev/null 2>&1; then\n");
        script.push_str("  busybox hostname \"$__crius_hostname\" 2>/dev/null || true\n");
        script.push_str("fi\n");
    }
    script.push_str("if [ -f /crius-agent.py ] && command -v python3 >/dev/null 2>&1; then\n");
    script.push_str("  python3 /crius-agent.py </dev/null >/dev/null 2>&1 &\n");
    script.push_str("fi\n");
    let command_line = argv
        .iter()
        .map(|arg| shell_quote(arg))
        .collect::<Vec<_>>()
        .join(" ");
    script.push_str("set -o pipefail 2>/dev/null || :\n");
    script.push_str("(\n");
    script.push_str(&format!("  {}\n", command_line));
    script.push_str(") 2>&1 | while IFS= read -r __line || [ -n \"$__line\" ]; do\n");
    script.push_str("  printf '<2>CRIUS_OUT:%s\\n' \"$__line\" > /dev/kmsg\n");
    script.push_str("done\n");
    script.push_str("__crius_rc=$?\n");
    script.push_str("printf '<2>CRIUS_EXIT:%s\\n' \"$__crius_rc\" > /dev/kmsg\n");
    script.push_str("while :; do sleep 60; done\n");
    script
}

fn shell_quote(value: &str) -> String {
    format!("'{}'", value.replace('\'', "'\\''"))
}

fn connect_guest_vsock(socket_path: &Path, port: u32, wait: Duration) -> Result<UnixStream> {
    let deadline = Instant::now() + wait;
    let mut last_error = String::from("not attempted");
    loop {
        match UnixStream::connect(socket_path) {
            Ok(mut stream) => {
                stream.set_read_timeout(Some(Duration::from_millis(500)))?;
                stream.set_write_timeout(Some(Duration::from_millis(500)))?;
                let handshake = (|| -> Result<()> {
                    stream.write_all(format!("CONNECT {port}\n").as_bytes())?;
                    stream.flush()?;
                    let mut response = Vec::new();
                    let mut byte = [0u8; 1];
                    loop {
                        let read = stream.read(&mut byte)?;
                        if read == 0 {
                            bail!("cloud-hypervisor vsock closed during handshake");
                        }
                        response.push(byte[0]);
                        if byte[0] == b'\n' {
                            break;
                        }
                        if response.len() > 128 {
                            bail!("cloud-hypervisor vsock handshake response too long");
                        }
                    }
                    let text = String::from_utf8_lossy(&response);
                    if !text.trim_start().starts_with("OK") {
                        bail!("cloud-hypervisor vsock handshake failed: {}", text.trim());
                    }
                    Ok(())
                })();
                match handshake {
                    Ok(()) => {
                        stream.set_read_timeout(None)?;
                        stream.set_write_timeout(Some(Duration::from_secs(5)))?;
                        return Ok(stream);
                    }
                    Err(err) => last_error = err.to_string(),
                }
            }
            Err(err) => last_error = err.to_string(),
        }
        if Instant::now() >= deadline {
            bail!(
                "cloud-hypervisor exec agent at {} is unavailable: {}",
                socket_path.display(),
                last_error
            );
        }
        std::thread::sleep(Duration::from_millis(25));
    }
}

fn map_exec_read_error(err: io::Error, timeout: Option<u32>) -> anyhow::Error {
    if matches!(
        err.kind(),
        io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut
    ) {
        anyhow::anyhow!("exec sync timed out after {}s", timeout.unwrap_or(0))
    } else {
        anyhow::Error::new(err).context("failed to read cloud-hypervisor exec response")
    }
}

fn write_u32_be(stream: &mut UnixStream, value: u32) -> io::Result<()> {
    stream.write_all(&value.to_be_bytes())
}

fn write_bytes_frame(stream: &mut UnixStream, bytes: &[u8]) -> io::Result<()> {
    write_u32_be(stream, bytes.len() as u32)?;
    stream.write_all(bytes)
}

fn read_u32_be(stream: &mut UnixStream) -> io::Result<u32> {
    let mut bytes = [0u8; 4];
    stream.read_exact(&mut bytes)?;
    Ok(u32::from_be_bytes(bytes))
}

fn build_initramfs_archive(rootfs_dir: &Path, archive_path: &Path) -> Result<()> {
    use std::os::unix::ffi::OsStrExt;

    let file = OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(true)
        .open(archive_path)
        .with_context(|| {
            format!(
                "failed to create cloud-hypervisor initramfs {}",
                archive_path.display()
            )
        })?;
    let mut writer = BufWriter::new(file);
    let mut ino = 1u32;
    write_cpio_entry_tree(rootfs_dir, rootfs_dir, &mut writer, &mut ino)?;

    let trailer_name = b"TRAILER!!!";
    write_cpio_header(&mut writer, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, trailer_name.len() as u32 + 1)?;
    writer.write_all(trailer_name)?;
    writer.write_all(&[0])?;
    write_cpio_padding(&mut writer, 110 + trailer_name.len() + 1)?;
    writer.flush()?;
    Ok(())
}

fn write_cpio_entry_tree(
    root: &Path,
    path: &Path,
    writer: &mut BufWriter<File>,
    ino: &mut u32,
) -> Result<()> {
    use std::os::unix::ffi::OsStrExt;

    let metadata = fs::symlink_metadata(path)
        .with_context(|| format!("failed to stat microvm rootfs entry {}", path.display()))?;
    let relative = path
        .strip_prefix(root)
        .with_context(|| format!("path {} is not under microvm rootfs", path.display()))?;
    let name = if relative.as_os_str().is_empty() {
        b".".to_vec()
    } else {
        let mut value = b"./".to_vec();
        value.extend_from_slice(relative.as_os_str().as_bytes());
        value
    };
    let file_type = metadata.file_type();
    if file_type.is_socket() {
        return Ok(());
    }

    let data: Vec<u8>;
    let payload_len: u64;
    if file_type.is_symlink() {
        let target = fs::read_link(path)
            .with_context(|| format!("failed to read symlink {}", path.display()))?;
        data = target.as_os_str().as_bytes().to_vec();
        payload_len = data.len() as u64;
    } else if file_type.is_file() {
        data = Vec::new();
        payload_len = metadata.len();
    } else {
        data = Vec::new();
        payload_len = 0;
    }

    let rdev = metadata.rdev();
    let (rdev_major, rdev_minor) = if file_type.is_char_device() || file_type.is_block_device() {
        unsafe { (libc::major(rdev) as u32, libc::minor(rdev) as u32) }
    } else {
        (0, 0)
    };
    let mtime = metadata.mtime().max(0) as u32;
    write_cpio_header(
        writer,
        *ino,
        metadata.mode(),
        metadata.uid(),
        metadata.gid(),
        1,
        mtime,
        payload_len as u32,
        0,
        0,
        rdev_major,
        rdev_minor,
        name.len() as u32 + 1,
    )?;
    *ino = ino.saturating_add(1);
    writer.write_all(&name)?;
    writer.write_all(&[0])?;
    write_cpio_padding(writer, 110 + name.len() + 1)?;

    if file_type.is_symlink() {
        writer.write_all(&data)?;
    } else if file_type.is_file() {
        let mut source = File::open(path)
            .with_context(|| format!("failed to open microvm rootfs file {}", path.display()))?;
        let copied = io::copy(&mut source, writer)
            .with_context(|| format!("failed to archive microvm rootfs file {}", path.display()))?;
        if copied != payload_len {
            bail!(
                "microvm rootfs file {} changed while archiving (expected {}, copied {})",
                path.display(),
                payload_len,
                copied
            );
        }
    }
    write_cpio_padding(writer, payload_len as usize)?;

    if file_type.is_dir() {
        let mut children: Vec<_> = fs::read_dir(path)
            .with_context(|| format!("failed to read microvm rootfs directory {}", path.display()))?
            .collect::<std::result::Result<Vec<_>, _>>()?;
        children.sort_by_key(|entry| entry.file_name());
        for child in children {
            write_cpio_entry_tree(root, &child.path(), writer, ino)?;
        }
    }
    Ok(())
}

fn write_cpio_header<W: Write>(
    writer: &mut W,
    ino: u32,
    mode: u32,
    uid: u32,
    gid: u32,
    nlink: u32,
    mtime: u32,
    filesize: u32,
    devmajor: u32,
    devminor: u32,
    rdevmajor: u32,
    rdevminor: u32,
    namesize: u32,
) -> Result<()> {
    let header = format!(
        "070701{:08x}{:08x}{:08x}{:08x}{:08x}{:08x}{:08x}{:08x}{:08x}{:08x}{:08x}{:08x}{:08x}",
        ino,
        mode,
        uid,
        gid,
        nlink,
        mtime,
        filesize,
        devmajor,
        devminor,
        rdevmajor,
        rdevminor,
        namesize,
        0u32
    );
    writer.write_all(header.as_bytes())?;
    Ok(())
}

fn write_cpio_padding<W: Write>(writer: &mut W, length: usize) -> Result<()> {
    let padding = (4 - (length % 4)) % 4;
    if padding > 0 {
        writer.write_all(&[0u8; 4][..padding])?;
    }
    Ok(())
}

fn persistent_rootfs_disk_path(rootfs_dir: &Path) -> PathBuf {
    rootfs_dir.with_file_name("rootfs.img")
}

fn requested_rootfs_disk_size(config: &ContainerConfig) -> Result<Option<u64>> {
    let Some(raw) = config
        .annotations
        .iter()
        .find(|(key, _)| key.as_str() == crate::defaults::CRS_ROOTFS_SIZE_ANNOTATION)
        .map(|(_, value)| value)
    else {
        return Ok(None);
    };
    let bytes = raw.trim().parse::<u64>().map_err(|_| {
        anyhow::anyhow!(
            "invalid rootfs disk size annotation {:?}: expected bytes",
            raw
        )
    })?;
    if bytes == 0 {
        bail!("rootfs disk size must be greater than zero");
    }
    Ok(Some(bytes))
}

fn build_ext4_image(rootfs_dir: &Path, image_path: &Path, requested_size: u64) -> Result<()> {
    let content_bytes = directory_size(rootfs_dir)?;
    let minimum_required = content_bytes
        .saturating_add(32 * 1024 * 1024)
        .max(64 * 1024 * 1024);
    if requested_size < minimum_required {
        bail!(
            "requested rootfs disk size {} bytes is too small for rootfs content {} bytes (minimum {} bytes)",
            requested_size,
            content_bytes,
            minimum_required
        );
    }
    let file = OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(true)
        .open(image_path)
        .with_context(|| format!("failed to create microvm disk {}", image_path.display()))?;
    file.set_len(requested_size)
        .with_context(|| format!("failed to size microvm disk {}", image_path.display()))?;
    drop(file);
    let status = Command::new("mkfs.ext4")
        .arg("-q")
        .arg("-F")
        .arg("-d")
        .arg(rootfs_dir)
        .arg(image_path)
        .status()
        .with_context(|| "failed to execute mkfs.ext4 for microvm rootfs")?;
    if !status.success() {
        bail!(
            "mkfs.ext4 failed for microvm rootfs {} with status {}",
            image_path.display(),
            status
        );
    }
    Ok(())
}

fn directory_size(path: &Path) -> Result<u64> {
    let mut total = 0u64;
    let mut stack = vec![path.to_path_buf()];
    while let Some(dir) = stack.pop() {
        for entry in fs::read_dir(&dir)
            .with_context(|| format!("failed to read rootfs directory {}", dir.display()))?
        {
            let entry = entry?;
            let metadata = fs::symlink_metadata(entry.path())?;
            if metadata.file_type().is_dir() {
                total = total.saturating_add(4096);
                stack.push(entry.path());
            } else {
                total = total.saturating_add(metadata.len());
            }
        }
    }
    Ok(total)
}

fn append_cri_log(log_path: &Option<PathBuf>, payload: &str) {
    let Some(path) = log_path else {
        return;
    };
    let timestamp = chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Nanos, true);
    let line = format!("{timestamp} stdout F {payload}\n");
    if let Ok(mut file) = OpenOptions::new().create(true).append(true).open(path) {
        let _ = file.write_all(line.as_bytes());
    }
}

fn broadcast_attach_output(shared: &SharedRuntimeState, container_id: &str, payload: &[u8]) {
    let Ok(mut clients) = shared.attach_clients.lock() else {
        return;
    };
    let Some(streams) = clients.get_mut(container_id) else {
        return;
    };
    let mut data = payload.to_vec();
    if !data.ends_with(b"\n") {
        data.push(b'\n');
    }
    let frame = encode_attach_output_frame(ATTACH_PIPE_STDOUT, &data);
    streams.retain_mut(|stream| stream.write_all(&frame).is_ok());
}

#[derive(Debug, Clone)]
struct ResolvedVmResources {
    vcpus: u8,
    memory_mb: u64,
    cpuset_cpus: Option<String>,
    cpu_shares: Option<i64>,
    cpu_quota: Option<i64>,
    cpu_period: Option<i64>,
}

fn resolve_vm_resources(
    resources: Option<&LinuxContainerResources>,
    options: &CloudHypervisorBackendOptions,
) -> Result<ResolvedVmResources> {
    let mut resolved = ResolvedVmResources {
        vcpus: options.default_vcpus,
        memory_mb: options.default_memory_mb,
        cpuset_cpus: None,
        cpu_shares: None,
        cpu_quota: None,
        cpu_period: None,
    };
    let Some(resources) = resources else {
        return Ok(resolved);
    };
    if resources.memory_limit_in_bytes > 0 {
        const MIB: u64 = 1024 * 1024;
        let bytes = u64::try_from(resources.memory_limit_in_bytes)
            .map_err(|_| anyhow::anyhow!("invalid container memory limit"))?;
        let memory_mb = (bytes + MIB - 1) / MIB;
        if memory_mb < MIN_MEMORY_MB {
            bail!(
                "container memory limit {} bytes is too small for microvm (minimum {} MiB)",
                resources.memory_limit_in_bytes,
                MIN_MEMORY_MB
            );
        }
        resolved.memory_mb = memory_mb;
    }
    if resources.cpu_quota > 0 {
        let period = if resources.cpu_period > 0 {
            resources.cpu_period
        } else {
            DEFAULT_CPU_PERIOD_US
        };
        let quota = resources.cpu_quota as i128;
        let period = period as i128;
        let vcpus = (quota + period - 1) / period;
        if vcpus > MAX_VCPUS as i128 {
            bail!(
                "cpu quota/period requests {} vCPUs, exceeds microvm maximum {}",
                vcpus,
                MAX_VCPUS
            );
        }
        resolved.vcpus = u8::try_from(vcpus.max(1)).context("invalid derived vCPU count")?;
        resolved.cpu_quota = Some(resources.cpu_quota);
        resolved.cpu_period = Some(period as i64);
    } else if resources.cpu_period > 0 {
        resolved.cpu_period = Some(resources.cpu_period);
    }
    let cpuset = resources.cpuset_cpus.trim();
    if !cpuset.is_empty() {
        parse_cpuset_cpu_list(cpuset)?;
        resolved.cpuset_cpus = Some(cpuset.to_string());
    }
    if resources.cpu_shares > 0 {
        resolved.cpu_shares = Some(resources.cpu_shares.clamp(2, 262144));
    }
    Ok(resolved)
}

fn parse_cpuset_cpu_list(input: &str) -> Result<Vec<usize>> {
    let mut cpus = Vec::new();
    for part in input.split(',') {
        let part = part.trim();
        if part.is_empty() {
            continue;
        }
        if let Some((start, end)) = part.split_once('-') {
            let start: usize = start.trim().parse().map_err(|_| {
                anyhow::anyhow!("invalid cpuset_cpus {input:?}: invalid CPU index {:?}", start)
            })?;
            let end: usize = end.trim().parse().map_err(|_| {
                anyhow::anyhow!("invalid cpuset_cpus {input:?}: invalid CPU index {:?}", end)
            })?;
            if start > end {
                bail!("invalid cpuset_cpus {input:?}: range start {start} > end {end}");
            }
            if end - start > 1024 {
                bail!("invalid cpuset_cpus {input:?}: CPU range too large");
            }
            cpus.extend(start..=end);
        } else {
            let cpu: usize = part.parse().map_err(|_| {
                anyhow::anyhow!("invalid cpuset_cpus {input:?}: invalid CPU index {part:?}")
            })?;
            cpus.push(cpu);
        }
    }
    cpus.sort_unstable();
    cpus.dedup();
    if cpus.is_empty() {
        bail!("invalid cpuset_cpus {input:?}: no CPUs specified");
    }
    Ok(cpus)
}

fn apply_state_cpuset(command: &mut Command, state: &CloudHypervisorTaskState) -> Result<()> {
    let Some(cpuset) = state
        .cpuset_cpus
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
    else {
        return Ok(());
    };
    let cpus = parse_cpuset_cpu_list(cpuset)?;
    unsafe {
        command.pre_exec(move || {
            let mut set = nix::sched::CpuSet::new();
            for cpu in &cpus {
                set.set(*cpu).map_err(|err| {
                    std::io::Error::new(
                        std::io::ErrorKind::InvalidInput,
                        format!("invalid cpuset CPU {cpu}: {err}"),
                    )
                })?;
            }
            nix::sched::sched_setaffinity(nix::unistd::Pid::from_raw(0), &set).map_err(|err| {
                std::io::Error::other(format!("sched_setaffinity failed: {err}"))
            })?;
            Ok(())
        });
    }
    Ok(())
}

fn non_empty_option(name: &str, value: &str) -> Result<String> {
    let trimmed = value.trim();
    if trimmed.is_empty() {
        bail!("cloud-hypervisor backend option {name} must not be empty");
    }
    Ok(trimmed.to_string())
}

fn parse_positive_option<T>(name: &str, value: &str) -> Result<T>
where
    T: std::str::FromStr + PartialOrd + From<u8>,
{
    let parsed = value.trim().parse::<T>().map_err(|_| {
        anyhow::anyhow!("cloud-hypervisor backend option {name} has invalid numeric value {value}")
    })?;
    if parsed <= T::from(0) {
        bail!("cloud-hypervisor backend option {name} must be greater than zero");
    }
    Ok(parsed)
}

fn now_unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .try_into()
        .unwrap_or(u64::MAX)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cloud_hypervisor_options_parse_defaults_and_required_kernel() {
        let parsed = CloudHypervisorBackendOptions::from_backend_options(&HashMap::from([(
            "kernel".to_string(),
            "/boot/vmlinuz".to_string(),
        )]))
        .unwrap();
        assert_eq!(parsed.kernel, PathBuf::from("/boot/vmlinuz"));
        assert_eq!(parsed.default_vcpus, DEFAULT_VCPUS);
        assert_eq!(parsed.default_memory_mb, DEFAULT_MEMORY_MB);

        let err = CloudHypervisorBackendOptions::from_backend_options(&HashMap::new())
            .expect_err("kernel is required");
        assert!(err.to_string().contains("kernel is required"));
    }

    #[test]
    fn shell_quote_escapes_single_quotes() {
        assert_eq!(shell_quote("uname -r"), "'uname -r'");
        assert_eq!(shell_quote("it's"), "'it'\\''s'");
    }
}
