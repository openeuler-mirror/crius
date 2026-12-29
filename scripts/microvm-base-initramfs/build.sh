#!/bin/sh
# Build the generic microvm base initramfs (cpio) from a cached local image.
# Example image: cr.kylinos.cn/kylin/kylin-server-platform:v11-2503
set -eu

SCRIPT_DIR=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
REPO_ROOT=$(CDPATH= cd -- "$SCRIPT_DIR/../.." && pwd)

IMAGE=${1:-cr.kylinos.cn/kylin/kylin-server-platform:v11-2503}
OUTPUT=${2:-/var/lib/crius/microvm-base-initramfs.cpio}
CONFIG=${CRIUS_CONFIG:-/etc/crius/crius.conf}
IMAGE_STORAGE_ROOT=${IMAGE_STORAGE_ROOT:-/var/lib/containers/storage}
SNAPSHOTTER=${SNAPSHOTTER:-internal-cached-rootfs}
STATE_DB=${STATE_DB:-/var/lib/crius/crius.db}

if [ -n "${CRIUS_BIN:-}" ]; then
    BIN=$CRIUS_BIN
elif [ -x "$REPO_ROOT/target/release/crius" ]; then
    BIN="$REPO_ROOT/target/release/crius"
elif [ -x "$REPO_ROOT/target/debug/crius" ]; then
    BIN="$REPO_ROOT/target/debug/crius"
else
    BIN=/usr/bin/crius
fi

if [ ! -x "$BIN" ]; then
    echo "error: crius binary not found: $BIN (set CRIUS_BIN or build crius first)" >&2
    exit 1
fi

set -- \
    --config "$CONFIG" \
    --build-microvm-base-initramfs "$OUTPUT" \
    --base-image "$IMAGE" \
    --base-image-storage-root "$IMAGE_STORAGE_ROOT" \
    --base-snapshotter "$SNAPSHOTTER"
if [ -n "$STATE_DB" ] && [ -e "$STATE_DB" ]; then
    set -- "$@" --base-state-db "$STATE_DB"
fi

echo "building generic microvm base initramfs:"
echo "  image: $IMAGE"
echo "  output: $OUTPUT"
echo "  image root: $IMAGE_STORAGE_ROOT"
echo "  snapshotter: $SNAPSHOTTER"
"$BIN" "$@"
ls -lh "$OUTPUT"
echo "configure backend_options.base_initramfs = \"$OUTPUT\" in $CONFIG"
