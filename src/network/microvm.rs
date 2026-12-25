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
use std::fs::{self, OpenOptions};
use std::io::{self, Write};
use std::os::unix::fs::PermissionsExt;
use std::os::unix::io::AsRawFd;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::Mutex;

use anyhow::{anyhow, bail, Context, Result};
use serde::{Deserialize, Serialize};

use crate::defaults::{CRS_HOST_NETWORK_ANNOTATION, CRS_PORT_MAPPINGS_ANNOTATION};

pub(crate) const DEFAULT_NETWORK_BRIDGE: &str = "crius0";
const DEFAULT_NETWORK_SUBNET_PREFIX: &str = "10.200.0";
const DEFAULT_NETWORK_GATEWAY: &str = "10.200.0.1";
const DEFAULT_NETWORK_PREFIX_LEN: u8 = 24;

const TUNSETIFF: libc::c_ulong = 0x400454ca;
const TUNSETPERSIST: libc::c_ulong = 0x400454cb;
const IFF_TAP: libc::c_short = 0x0002;
const IFF_NO_PI: libc::c_short = 0x1000;
const IFF_MULTI_QUEUE: libc::c_short = 0x0100;

#[repr(C)]
struct IfReq {
    name: [u8; 16],
    flags: libc::c_short,
    _pad: [u8; 22],
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct MicrovmPortMapping {
    #[serde(default)]
    pub(crate) host_ip: String,
    pub(crate) host_port: u16,
    pub(crate) container_port: u16,
    #[serde(default = "default_port_protocol")]
    pub(crate) protocol: String,
}

fn default_port_protocol() -> String {
    "tcp".to_string()
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct MicrovmNetworkConfig {
    pub(crate) ip: String,
    pub(crate) prefix: u8,
    pub(crate) gateway: String,
    pub(crate) tap_name: String,
    pub(crate) mac: String,
    #[serde(default)]
    pub(crate) port_mappings: Vec<MicrovmPortMapping>,
}

#[derive(Debug, Default)]
struct IpamState {
    loaded: bool,
    allocations: HashMap<String, String>,
}

#[derive(Debug, Default)]
struct HostNetworkState {
    ready: bool,
    bridge_index: u32,
}

#[derive(Debug)]
pub(crate) struct MicrovmNetworkManager {
    state_root: PathBuf,
    ipam: Mutex<IpamState>,
    host_network: Mutex<HostNetworkState>,
}

impl MicrovmNetworkManager {
    pub(crate) fn new(state_root: PathBuf) -> Self {
        Self {
            state_root,
            ipam: Mutex::new(IpamState::default()),
            host_network: Mutex::new(HostNetworkState::default()),
        }
    }

    pub(crate) fn initialize_host_network_best_effort(&self) {
        if let Err(err) = self.ensure_host_network() {
            log::warn!("failed to initialize microvm host network: {err}");
        }
    }

    pub(crate) fn prepare(
        &self,
        container_id: &str,
        annotations: &[(String, String)],
    ) -> Result<Option<MicrovmNetworkConfig>> {
        let host_network = annotations.iter().any(|(key, value)| {
            key.as_str() == CRS_HOST_NETWORK_ANNOTATION
                && value.trim().eq_ignore_ascii_case("true")
        });
        if host_network {
            bail!("cloud-hypervisor backend does not support --host-network yet");
        }
        let port_mappings = parse_port_mappings(annotations)?;
        let mut ipam = self
            .ipam
            .lock()
            .map_err(|_| anyhow!("microvm network IPAM lock poisoned"))?;
        self.load_allocations(&mut ipam)?;
        let used_ips: Vec<String> = ipam.allocations.values().cloned().collect();
        let Some(octet) = (2u8..=254u8).find(|octet| {
            let candidate = format!("{DEFAULT_NETWORK_SUBNET_PREFIX}.{octet}");
            !used_ips.iter().any(|existing| existing == &candidate)
        }) else {
            bail!("no free microvm IP addresses in 10.200.0.0/24");
        };
        let ip = format!("{DEFAULT_NETWORK_SUBNET_PREFIX}.{octet}");
        ipam.allocations
            .insert(container_id.to_string(), ip.clone());
        let tap_name = format!("tap-{}", &container_id[..container_id.len().min(8)]);
        let mac = format!("52:54:00:10:20:{octet:02x}");
        Ok(Some(MicrovmNetworkConfig {
            ip,
            prefix: DEFAULT_NETWORK_PREFIX_LEN,
            gateway: DEFAULT_NETWORK_GATEWAY.to_string(),
            tap_name,
            mac,
            port_mappings,
        }))
    }

    pub(crate) fn release(&self, container_id: &str) {
        if let Ok(mut ipam) = self.ipam.lock() {
            if ipam.loaded {
                ipam.allocations.remove(container_id);
            }
        }
    }

    pub(crate) fn write_guest_config(
        &self,
        rootfs_dir: &Path,
        network: Option<&MicrovmNetworkConfig>,
    ) -> Result<()> {
        write_network_script(rootfs_dir, network)?;
        if network.is_some() {
            write_guest_resolv_conf(rootfs_dir)?;
        }
        Ok(())
    }

    pub(crate) fn setup(&self, network: &MicrovmNetworkConfig, multi_queue: bool) -> Result<()> {
        self.ensure_host_network()?;
        let bridge_index = self
            .host_network
            .lock()
            .map_err(|_| anyhow!("microvm host network lock poisoned"))?
            .bridge_index;
        create_tap_device(&network.tap_name, multi_queue)?;
        if let Err(err) = configure_tap_link(&network.tap_name, bridge_index) {
            let _ = delete_tap_link(&network.tap_name);
            return Err(err);
        }
        for mapping in &network.port_mappings {
            if let Err(err) = add_dnat_rules(network, mapping) {
                self.cleanup(network);
                return Err(err);
            }
        }
        Ok(())
    }

    pub(crate) fn cleanup(&self, network: &MicrovmNetworkConfig) {
        for mapping in &network.port_mappings {
            let _ = remove_dnat_rules(network, mapping);
        }
        let _ = delete_tap_link(&network.tap_name);
    }

    fn load_allocations(&self, state: &mut IpamState) -> Result<()> {
        if state.loaded {
            return Ok(());
        }
        let mut allocations = HashMap::new();
        if let Ok(entries) = fs::read_dir(&self.state_root) {
            for entry in entries.flatten() {
                let state_path = entry.path().join("state.json");
                let Ok(raw) = fs::read_to_string(state_path) else {
                    continue;
                };
                let Ok(value) = serde_json::from_str::<serde_json::Value>(&raw) else {
                    continue;
                };
                let Some(ip) = value
                    .get("network")
                    .and_then(|network| network.get("ip"))
                    .and_then(|ip| ip.as_str())
                else {
                    continue;
                };
                let id = value
                    .get("id")
                    .and_then(|id| id.as_str())
                    .map(ToString::to_string)
                    .unwrap_or_else(|| entry.file_name().to_string_lossy().into_owned());
                allocations.insert(id, ip.to_string());
            }
        }
        state.allocations = allocations;
        state.loaded = true;
        Ok(())
    }

    fn ensure_host_network(&self) -> Result<()> {
        let mut host_network = self
            .host_network
            .lock()
            .map_err(|_| anyhow!("microvm host network lock poisoned"))?;
        if host_network.ready {
            return Ok(());
        }
        if !net_link_exists(DEFAULT_NETWORK_BRIDGE)? {
            run_ip_command(&["link", "add", DEFAULT_NETWORK_BRIDGE, "type", "bridge"])?;
        }
        let addr_output = run_ip_command(&["addr", "show", "dev", DEFAULT_NETWORK_BRIDGE])?;
        if !addr_output.contains("10.200.0.1/") {
            run_ip_command(&[
                "addr",
                "add",
                "10.200.0.1/24",
                "dev",
                DEFAULT_NETWORK_BRIDGE,
            ])?;
        }
        run_ip_command(&["link", "set", DEFAULT_NETWORK_BRIDGE, "up"])?;
        let _ = fs::write("/proc/sys/net/ipv4/ip_forward", "1");
        let _ = fs::write("/proc/sys/net/ipv4/conf/all/route_localnet", "1");
        let _ = fs::write(
            format!("/proc/sys/net/ipv4/conf/{DEFAULT_NETWORK_BRIDGE}/route_localnet"),
            "1",
        );
        ensure_iptables_rule(
            &[
                "-t",
                "nat",
                "-C",
                "POSTROUTING",
                "-s",
                "10.200.0.0/24",
                "!",
                "-o",
                DEFAULT_NETWORK_BRIDGE,
                "-j",
                "MASQUERADE",
            ],
            &[
                "-t",
                "nat",
                "-A",
                "POSTROUTING",
                "-s",
                "10.200.0.0/24",
                "!",
                "-o",
                DEFAULT_NETWORK_BRIDGE,
                "-j",
                "MASQUERADE",
            ],
        )?;
        ensure_iptables_rule(
            &[
                "-t",
                "nat",
                "-C",
                "POSTROUTING",
                "-s",
                "127.0.0.1",
                "-o",
                DEFAULT_NETWORK_BRIDGE,
                "-j",
                "MASQUERADE",
            ],
            &[
                "-t",
                "nat",
                "-A",
                "POSTROUTING",
                "-s",
                "127.0.0.1",
                "-o",
                DEFAULT_NETWORK_BRIDGE,
                "-j",
                "MASQUERADE",
            ],
        )?;
        ensure_iptables_rule(
            &["-C", "FORWARD", "-i", DEFAULT_NETWORK_BRIDGE, "-j", "ACCEPT"],
            &[
                "-I",
                "FORWARD",
                "1",
                "-i",
                DEFAULT_NETWORK_BRIDGE,
                "-j",
                "ACCEPT",
            ],
        )?;
        ensure_iptables_rule(
            &["-C", "FORWARD", "-o", DEFAULT_NETWORK_BRIDGE, "-j", "ACCEPT"],
            &[
                "-I",
                "FORWARD",
                "1",
                "-o",
                DEFAULT_NETWORK_BRIDGE,
                "-j",
                "ACCEPT",
            ],
        )?;
        host_network.bridge_index = interface_index(DEFAULT_NETWORK_BRIDGE)?;
        host_network.ready = true;
        Ok(())
    }
}

fn parse_port_mappings(annotations: &[(String, String)]) -> Result<Vec<MicrovmPortMapping>> {
    let Some(raw) = annotations
        .iter()
        .find(|(key, _)| key.as_str() == CRS_PORT_MAPPINGS_ANNOTATION)
        .map(|(_, value)| value)
    else {
        return Ok(Vec::new());
    };
    let mappings: Vec<MicrovmPortMapping> = serde_json::from_str(raw.trim())
        .map_err(|error| anyhow!("invalid port mappings annotation: {error}"))?;
    for mapping in &mappings {
        if mapping.host_port == 0 || mapping.container_port == 0 {
            bail!("port mapping ports must be between 1 and 65535");
        }
        let protocol = mapping.protocol.to_ascii_lowercase();
        if protocol != "tcp" && protocol != "udp" {
            bail!(
                "port mapping protocol {} is not supported by microvm backend (use tcp or udp)",
                mapping.protocol
            );
        }
    }
    Ok(mappings)
}

fn write_network_script(
    rootfs_dir: &Path,
    network: Option<&MicrovmNetworkConfig>,
) -> Result<()> {
    let script_path = rootfs_dir.join("crius-net.sh");
    if let Some(network) = network {
        let script = format!(
            "#!/bin/sh\n\
IP_BIN=\"$(command -v ip 2>/dev/null || echo /usr/sbin/ip)\"\n\
\"$IP_BIN\" -batch - <<'CRIUS_NET_EOF' 2>/dev/null || true\n\
link set lo up\n\
link set eth0 up\n\
addr add {}/{} dev eth0\n\
route add default via {}\n\
CRIUS_NET_EOF\n",
            network.ip, network.prefix, network.gateway
        );
        let _ = fs::remove_file(&script_path);
        fs::write(&script_path, script).with_context(|| {
            format!(
                "failed to write microvm network script {}",
                script_path.display()
            )
        })?;
        let mut permissions = fs::metadata(&script_path)?.permissions();
        permissions.set_mode(0o755);
        fs::set_permissions(&script_path, permissions)?;
    } else {
        let _ = fs::remove_file(&script_path);
    }
    Ok(())
}

fn write_guest_resolv_conf(rootfs_dir: &Path) -> Result<()> {
    let Ok(content) = fs::read_to_string("/etc/resolv.conf") else {
        return Ok(());
    };
    if content.trim().is_empty() {
        return Ok(());
    }
    let etc_dir = rootfs_dir.join("etc");
    fs::create_dir_all(&etc_dir)
        .with_context(|| format!("failed to create guest {}", etc_dir.display()))?;
    let path = etc_dir.join("resolv.conf");
    let _ = fs::remove_file(&path);
    fs::write(&path, content)
        .with_context(|| format!("failed to write guest resolv.conf {}", path.display()))?;
    let mut permissions = fs::metadata(&path)?.permissions();
    permissions.set_mode(0o644);
    fs::set_permissions(&path, permissions)?;
    Ok(())
}

fn create_tap_device(name: &str, multi_queue: bool) -> Result<()> {
    let bytes = name.as_bytes();
    if bytes.is_empty() || bytes.len() > 15 {
        bail!("invalid tap interface name {:?}", name);
    }
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .open("/dev/net/tun")
        .context("failed to open /dev/net/tun")?;
    let mut flags = IFF_TAP | IFF_NO_PI;
    if multi_queue {
        flags |= IFF_MULTI_QUEUE;
    }
    let mut request = IfReq {
        name: [0u8; 16],
        flags,
        _pad: [0u8; 22],
    };
    request.name[..bytes.len()].copy_from_slice(bytes);
    let fd = file.as_raw_fd();
    let result = unsafe { libc::ioctl(fd, TUNSETIFF as _, &mut request) };
    if result < 0 {
        bail!(
            "TUNSETIFF for {} failed: {}",
            name,
            io::Error::last_os_error()
        );
    }
    let persist: libc::c_int = 1;
    let result = unsafe { libc::ioctl(fd, TUNSETPERSIST as _, persist) };
    if result < 0 {
        let err = io::Error::last_os_error();
        drop(file);
        bail!("TUNSETPERSIST(1) for {} failed: {}", name, err);
    }
    drop(file);
    Ok(())
}

fn interface_index(name: &str) -> Result<u32> {
    let c_name = std::ffi::CString::new(name)
        .map_err(|_| anyhow!("invalid network interface name {:?}", name))?;
    let index = unsafe { libc::if_nametoindex(c_name.as_ptr()) };
    if index == 0 {
        bail!(
            "network interface {} not found: {}",
            name,
            io::Error::last_os_error()
        );
    }
    Ok(index)
}

#[repr(C)]
struct NlMsgHdr {
    nlmsg_len: u32,
    nlmsg_type: u16,
    nlmsg_flags: u16,
    nlmsg_seq: u32,
    nlmsg_pid: u32,
}

#[repr(C)]
struct IfInfoMsg {
    ifi_family: u8,
    __ifi_pad: u8,
    ifi_type: u16,
    ifi_index: i32,
    ifi_flags: u32,
    ifi_change: u32,
}

#[repr(C)]
struct RtAttr {
    rta_len: u16,
    rta_type: u16,
}

#[repr(C)]
struct SockAddrNl {
    nl_family: u16,
    nl_pad: u16,
    nl_pid: u32,
    nl_groups: u32,
}

fn send_netlink_link_request(
    msg_type: u16,
    ifindex: u32,
    bridge_index: Option<u32>,
    flags: u32,
    change: u32,
    context: &str,
) -> Result<()> {
    use std::os::unix::io::FromRawFd;
    const NLM_F_REQUEST: u16 = 1;
    const NLM_F_ACK: u16 = 4;
    const NLMSG_ERROR: u16 = 2;
    const IFLA_MASTER: u16 = 10;

    let fd = unsafe {
        libc::socket(
            libc::AF_NETLINK,
            libc::SOCK_RAW | libc::SOCK_CLOEXEC,
            libc::NETLINK_ROUTE,
        )
    };
    if fd < 0 {
        bail!("failed to open netlink socket: {}", io::Error::last_os_error());
    }
    let socket = unsafe { std::fs::File::from_raw_fd(fd) };
    let sockaddr = SockAddrNl {
        nl_family: libc::AF_NETLINK as u16,
        nl_pad: 0,
        nl_pid: 0,
        nl_groups: 0,
    };
    let bind_result = unsafe {
        libc::bind(
            socket.as_raw_fd(),
            &sockaddr as *const _ as *const libc::sockaddr,
            std::mem::size_of::<SockAddrNl>() as libc::socklen_t,
        )
    };
    if bind_result < 0 {
        bail!("failed to bind netlink socket: {}", io::Error::last_os_error());
    }

    let attr_len = bridge_index
        .map(|_| std::mem::size_of::<RtAttr>() + std::mem::size_of::<u32>())
        .unwrap_or(0);
    let total_len =
        std::mem::size_of::<NlMsgHdr>() + std::mem::size_of::<IfInfoMsg>() + attr_len;
    let seq = 1u32;
    let header = NlMsgHdr {
        nlmsg_len: total_len as u32,
        nlmsg_type: msg_type,
        nlmsg_flags: NLM_F_REQUEST | NLM_F_ACK,
        nlmsg_seq: seq,
        nlmsg_pid: 0,
    };
    let ifinfo = IfInfoMsg {
        ifi_family: libc::AF_UNSPEC as u8,
        __ifi_pad: 0,
        ifi_type: 0,
        ifi_index: ifindex as i32,
        ifi_flags: flags,
        ifi_change: change,
    };
    let mut message = Vec::with_capacity(total_len);
    message.extend_from_slice(&header.nlmsg_len.to_ne_bytes());
    message.extend_from_slice(&header.nlmsg_type.to_ne_bytes());
    message.extend_from_slice(&header.nlmsg_flags.to_ne_bytes());
    message.extend_from_slice(&header.nlmsg_seq.to_ne_bytes());
    message.extend_from_slice(&header.nlmsg_pid.to_ne_bytes());
    message.push(ifinfo.ifi_family);
    message.push(ifinfo.__ifi_pad);
    message.extend_from_slice(&ifinfo.ifi_type.to_ne_bytes());
    message.extend_from_slice(&ifinfo.ifi_index.to_ne_bytes());
    message.extend_from_slice(&ifinfo.ifi_flags.to_ne_bytes());
    message.extend_from_slice(&ifinfo.ifi_change.to_ne_bytes());
    if let Some(bridge_index) = bridge_index {
        let attr = RtAttr {
            rta_len: attr_len as u16,
            rta_type: IFLA_MASTER,
        };
        message.extend_from_slice(&attr.rta_len.to_ne_bytes());
        message.extend_from_slice(&attr.rta_type.to_ne_bytes());
        message.extend_from_slice(&bridge_index.to_ne_bytes());
    }

    let kernel_addr = SockAddrNl {
        nl_family: libc::AF_NETLINK as u16,
        nl_pad: 0,
        nl_pid: 0,
        nl_groups: 0,
    };
    let sent = unsafe {
        libc::sendto(
            socket.as_raw_fd(),
            message.as_ptr() as *const libc::c_void,
            message.len(),
            0,
            &kernel_addr as *const _ as *const libc::sockaddr,
            std::mem::size_of::<SockAddrNl>() as libc::socklen_t,
        )
    };
    if sent < 0 {
        bail!(
            "failed to send netlink {} request: {}",
            context,
            io::Error::last_os_error()
        );
    }
    let mut response = [0u8; 4096];
    let received = unsafe {
        libc::recv(
            socket.as_raw_fd(),
            response.as_mut_ptr() as *mut libc::c_void,
            response.len(),
            0,
        )
    };
    if received < 0 {
        bail!(
            "failed to receive netlink {} response: {}",
            context,
            io::Error::last_os_error()
        );
    }
    let received = received as usize;
    if received < std::mem::size_of::<NlMsgHdr>() {
        bail!("short netlink {} response", context);
    }
    let response_type = u16::from_ne_bytes([response[4], response[5]]);
    if response_type == NLMSG_ERROR {
        let payload = &response[std::mem::size_of::<NlMsgHdr>()..];
        if payload.len() < 4 {
            bail!("short netlink {} error response", context);
        }
        let error_code = i32::from_ne_bytes([payload[0], payload[1], payload[2], payload[3]]);
        if error_code != 0 {
            bail!(
                "netlink {} failed: {}",
                context,
                io::Error::from_raw_os_error(-error_code)
            );
        }
    }
    Ok(())
}

fn configure_tap_link(tap_name: &str, bridge_index: u32) -> Result<()> {
    const RTM_NEWLINK: u16 = 16;
    const IFF_UP: u32 = 0x1;
    let tap_index = interface_index(tap_name)?;
    send_netlink_link_request(
        RTM_NEWLINK,
        tap_index,
        Some(bridge_index),
        IFF_UP,
        IFF_UP,
        &format!("attach {} to bridge", tap_name),
    )
}

fn delete_tap_link(tap_name: &str) -> Result<()> {
    const RTM_DELLINK: u16 = 17;
    let tap_index = interface_index(tap_name)?;
    send_netlink_link_request(
        RTM_DELLINK,
        tap_index,
        None,
        0,
        0,
        &format!("delete tap {}", tap_name),
    )
}

fn add_dnat_rules(
    network: &MicrovmNetworkConfig,
    mapping: &MicrovmPortMapping,
) -> Result<()> {
    let protocol = mapping.protocol.to_ascii_lowercase();
    if protocol != "tcp" && protocol != "udp" {
        bail!(
            "port mapping protocol {} is not supported by microvm backend (use tcp or udp)",
            mapping.protocol
        );
    }
    let host_port = mapping.host_port.to_string();
    let destination = format!("{}:{}", network.ip, mapping.container_port);
    for chain in ["PREROUTING", "OUTPUT"] {
        let check_args = vec![
            "-t",
            "nat",
            "-C",
            chain,
            "-p",
            protocol.as_str(),
            "-m",
            "addrtype",
            "--dst-type",
            "LOCAL",
            "--dport",
            host_port.as_str(),
            "-j",
            "DNAT",
            "--to-destination",
            destination.as_str(),
        ];
        let add_args = vec![
            "-t",
            "nat",
            "-A",
            chain,
            "-p",
            protocol.as_str(),
            "-m",
            "addrtype",
            "--dst-type",
            "LOCAL",
            "--dport",
            host_port.as_str(),
            "-j",
            "DNAT",
            "--to-destination",
            destination.as_str(),
        ];
        ensure_iptables_rule(&check_args, &add_args)?;
    }
    Ok(())
}

fn remove_dnat_rules(
    network: &MicrovmNetworkConfig,
    mapping: &MicrovmPortMapping,
) -> Result<()> {
    let protocol = mapping.protocol.to_ascii_lowercase();
    let host_port = mapping.host_port.to_string();
    let destination = format!("{}:{}", network.ip, mapping.container_port);
    for chain in ["PREROUTING", "OUTPUT"] {
        let args = vec![
            "-t",
            "nat",
            "-D",
            chain,
            "-p",
            protocol.as_str(),
            "-m",
            "addrtype",
            "--dst-type",
            "LOCAL",
            "--dport",
            host_port.as_str(),
            "-j",
            "DNAT",
            "--to-destination",
            destination.as_str(),
        ];
        let _ = run_iptables_command(&args);
    }
    Ok(())
}

fn ip_binary() -> PathBuf {
    for candidate in [
        PathBuf::from("/usr/sbin/ip"),
        PathBuf::from("/sbin/ip"),
        PathBuf::from("/usr/bin/ip"),
    ] {
        if candidate.is_file() {
            return candidate;
        }
    }
    PathBuf::from("ip")
}

fn iptables_binary() -> PathBuf {
    for candidate in [
        PathBuf::from("/usr/sbin/iptables"),
        PathBuf::from("/sbin/iptables"),
        PathBuf::from("/usr/bin/iptables"),
    ] {
        if candidate.is_file() {
            return candidate;
        }
    }
    PathBuf::from("iptables")
}

fn run_net_command(binary: &Path, args: &[&str], stdin_data: Option<&str>) -> Result<String> {
    let mut command = Command::new(binary);
    command
        .args(args)
        .stdin(if stdin_data.is_some() {
            Stdio::piped()
        } else {
            Stdio::null()
        })
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let mut child = command
        .spawn()
        .with_context(|| format!("failed to execute {}", binary.display()))?;
    if let Some(data) = stdin_data {
        if let Some(mut stdin) = child.stdin.take() {
            stdin
                .write_all(data.as_bytes())
                .with_context(|| format!("failed to write stdin for {}", binary.display()))?;
        }
    }
    let output = child
        .wait_with_output()
        .with_context(|| format!("failed to wait for {}", binary.display()))?;
    if !output.status.success() {
        bail!(
            "{} {} failed: {}",
            binary.display(),
            args.join(" "),
            String::from_utf8_lossy(&output.stderr).trim()
        );
    }
    Ok(String::from_utf8_lossy(&output.stdout).into_owned())
}

fn run_ip_command(args: &[&str]) -> Result<String> {
    run_net_command(&ip_binary(), args, None)
}

fn run_iptables_command(args: &[&str]) -> Result<String> {
    run_net_command(&iptables_binary(), args, None)
}

fn net_link_exists(name: &str) -> Result<bool> {
    let output = Command::new(ip_binary())
        .args(["link", "show", "dev", name])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .with_context(|| "failed to execute ip link show")?;
    Ok(output.success())
}

fn ensure_iptables_rule(check_args: &[&str], add_args: &[&str]) -> Result<()> {
    let exists = Command::new(iptables_binary())
        .args(check_args)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .map(|status| status.success())
        .unwrap_or(false);
    if exists {
        return Ok(());
    }
    run_iptables_command(add_args).map(|_| ())
}
