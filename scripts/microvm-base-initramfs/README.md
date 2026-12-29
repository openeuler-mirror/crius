# 通用微虚拟机基础 initramfs（base_initramfs）

本目录提供通用基础 cpio 的构建脚本与说明。`run --rm --runtime microvm` 快速路径使用
配置好的共享基础 cpio，不再为每个容器克隆 rootfs 或重新打包 cpio。

## 示例镜像

默认以本地缓存镜像 `cr.kylinos.cn/kylin/kylin-server-platform:v11-2503` 为例：

- 基础 cpio 内包含该镜像的 rootfs、`/dev` 基础节点，以及通用的
  `/crius-bootstrap`、`/crius-bootstrap.py`、`/crius-agent.py`、
  `/usr/local/sbin/{poweroff,shutdown,reboot,halt}`；
- 每容器差异配置（命令、环境变量、hostname、workdir、网络、挂载）通过 vsock 以 JSON
  下发，由 guest bootstrap 在内存中完成初始化，不再向 guest rootfs 写动态文件；
- 因此基础 cpio 应与实际使用的 guest rootfs 镜像匹配；切换镜像时请重新执行构建脚本。

## 前置条件

- 已安装/构建包含 `--build-microvm-base-initramfs` 的 `crius`；
- 镜像已存在于本地 image storage（`image_root` 默认 `/var/lib/containers/storage`），
  且配置 `snapshotter = "internal-cached-rootfs"`；
- 需要 root 权限访问镜像 storage 与输出目录。

## 构建

```bash
# 从仓库根目录执行；默认输出 /var/lib/crius/microvm-base-initramfs.cpio
sudo scripts/microvm-base-initramfs/build.sh

# 或指定镜像/输出路径/Binary
sudo CRIUS_BIN=/usr/bin/crius \
  scripts/microvm-base-initramfs/build.sh \
  cr.kylinos.cn/kylin/kylin-server-platform:v11-2503 \
  /var/lib/crius/microvm-base-initramfs.cpio
```

可选环境变量：
- `CRIUS_BIN`：crius 二进制路径（默认依次查找 `target/release/crius`、`target/debug/crius`、`/usr/bin/crius`）
- `CRIUS_CONFIG`：crius 配置文件路径（默认 `/etc/crius/crius.conf`）
- `IMAGE_STORAGE_ROOT`：镜像存储根目录（默认 `/var/lib/containers/storage`）
- `STATE_DB`：crius 状态数据库（默认 `/var/lib/crius/crius.db`，不存在时忽略）
- `SNAPSHOTTER`：snapshotter 名称（默认 `internal-cached-rootfs`）

脚本内部执行：

```bash
/usr/bin/crius --config /etc/crius/crius.conf \
  --build-microvm-base-initramfs /var/lib/crius/microvm-base-initramfs.cpio \
  --base-image cr.kylinos.cn/kylin/kylin-server-platform:v11-2503 \
  --base-image-storage-root /var/lib/containers/storage \
  --base-snapshotter internal-cached-rootfs \
  --base-state-db /var/lib/crius/crius.db
```

## 配置

在 `/etc/crius/crius.conf` 的 microvm runtime `backend_options` 中配置
`base_initramfs`：

```toml
[runtime.runtimes.microvm]
backend = "cloud-hypervisor"
backend_options = { kernel = "/var/lib/kata/kernel", default_vcpus = "1", default_memory_mb = "1024", base_initramfs = "/var/lib/crius/microvm-base-initramfs.cpio" }
runtime_path = "/usr/bin/cloud-hypervisor"
runtime_root = "/run/crius/microvm"
snapshotter = "internal-cached-rootfs"
```

修改配置后重启服务：

```bash
sudo systemctl restart crius.service
```

## 验证

```bash
sudo crs -H unix:///run/crius/crius.sock run --rm --runtime microvm \
  cr.kylinos.cn/kylin/kylin-server-platform:v11-2503 uname -r
```

日志中应出现 `Using configured microvm base initramfs for container ...`。若配置的
`base_initramfs` 文件不存在，创建容器会返回明确错误。

说明：
- 配置了 `base_initramfs` 时，`run --rm` fast path 直接共享该只读 cpio，不自动构建
  每镜像缓存 cpio；
- 持久盘（无 `--rm`）、`--storage-opt size=` 或显式配置 legacy `initramfs` 的路径
  保持原有逻辑；
- 更新 guest bootstrap/agent 静态脚本或更换 rootfs 镜像后，需要重新运行构建脚本并
  重启/重新加载容器（建议重启 `crius.service`）。
