#!/usr/bin/env bash
# Atomic-symlink T3-Mesh Linux node deployer & upgrader.
# Replaces stacked systemd drop-in files (90-*.conf..99-*.conf) with a single
# clean unit pointing to $INSTALL_ROOT/current, health-checks after restart,
# rolls back the symlink automatically on failure, and prunes old releases.
set -euo pipefail

usage() {
  cat <<'EOF'
Usage: deploy-mesh-node.sh --version <ver> --archive <server.tgz> [options]

Options:
  --version <ver>         Release version tag (e.g. 0.1.10-mesh.12)
  --archive <path>        Path to server tarball containing bin.mjs
  --host <ip>             Bind host (default: 0.0.0.0)
  --port <port>           Bind port (default: 3773)
  --base-dir <dir>        T3-Mesh state directory (default: $HOME/.t3-mesh)
  --install-root <dir>    Release root (default: $HOME/.local/share/t3-mesh)
  --service-name <name>   Systemd user service name (default: t3-mesh.service)
  --profile <mode>        full | hub-lite (default: full)
  --keep <n>              Number of historical releases to retain (default: 2)
  --dry-run               Validate & stage without restarting systemd
EOF
}

VERSION=""
ARCHIVE=""
HOST="0.0.0.0"
PORT="3773"
BASE_DIR="${HOME}/.t3-mesh"
INSTALL_ROOT="${HOME}/.local/share/t3-mesh"
SERVICE_NAME="t3-mesh.service"
PROFILE="full"
KEEP_RELEASES=2
DRY_RUN=0

while [[ $# -gt 0 ]]; do
  case "$1" in
    --version) VERSION="$2"; shift 2 ;;
    --archive) ARCHIVE="$2"; shift 2 ;;
    --host) HOST="$2"; shift 2 ;;
    --port) PORT="$2"; shift 2 ;;
    --base-dir) BASE_DIR="$2"; shift 2 ;;
    --install-root) INSTALL_ROOT="$2"; shift 2 ;;
    --service-name) SERVICE_NAME="$2"; shift 2 ;;
    --profile) PROFILE="$2"; shift 2 ;;
    --keep) KEEP_RELEASES="$2"; shift 2 ;;
    --dry-run) DRY_RUN=1; shift ;;
    -h|--help) usage; exit 0 ;;
    *) echo "Unknown argument: $1" >&2; usage; exit 1 ;;
  esac
done

[[ -n "$VERSION" && -n "$ARCHIVE" && -f "$ARCHIVE" ]] || { usage; exit 1; }

RELEASES_DIR="${INSTALL_ROOT}/releases"
TARGET_DIR="${RELEASES_DIR}/t3-${VERSION}-linux-x64"
CURRENT_LINK="${INSTALL_ROOT}/current"
UNIT_DIR="${HOME}/.config/systemd/user"
UNIT_FILE="${UNIT_DIR}/${SERVICE_NAME}"
DROPIN_DIR="${UNIT_FILE}.d"

STAGE_DIR="$(mktemp -d)"
BACKUP_DIR="$(mktemp -d)"
cleanup() {
  rm -rf "${STAGE_DIR}" "${BACKUP_DIR}"
}
trap cleanup EXIT

mkdir -p "${STAGE_DIR}/server" "${STAGE_DIR}/runtime/bin"
tar -xzf "${ARCHIVE}" -C "${STAGE_DIR}/server"
test -f "${STAGE_DIR}/server/bin.mjs"

# Locate Node >= 24 runtime cleanly without duplicating tarballs.
NODE_BIN=""
for candidate in \
  "${INSTALL_ROOT}/runtime/node" \
  "${CURRENT_LINK}/runtime/bin/node" \
  "${HOME}"/.local/share/t3-mesh/releases/*/runtime/bin/node \
  "${HOME}"/.nvm/versions/node/*/bin/node \
  /usr/local/bin/node \
  /usr/bin/node; do
  if [[ -x "$candidate" ]] && timeout 3 "$candidate" -e 'process.exit(Number(process.versions.node.split(".")[0]) >= 24 ? 0 : 1)' 2>/dev/null; then
    NODE_BIN="$(readlink -f "$candidate")"
    break
  fi
done
[[ -n "$NODE_BIN" ]] || { echo "No Node >= 24 runtime found." >&2; exit 1; }

"$NODE_BIN" "${STAGE_DIR}/server/bin.mjs" --version >/dev/null

PREV_TARGET=""
if [[ -L "$CURRENT_LINK" ]]; then
  PREV_TARGET="$(readlink -f "$CURRENT_LINK" || true)"
fi

EXTRA_ENV=""
if [[ "$PROFILE" == "hub-lite" ]]; then
  EXTRA_ENV="Environment=T3CODE_PROFILE=hub-lite"
fi

if [[ "$DRY_RUN" -eq 1 ]]; then
  echo "[dry-run] Validated ${VERSION} in isolated staging dir (node: ${NODE_BIN}, profile: ${PROFILE})"
  exit 0
fi

# Store a stable copy outside versioned release directories so pruning old
# releases never breaks current/runtime/bin/node or creates symlink loops.
mkdir -p "${RELEASES_DIR}" "${UNIT_DIR}"
SHARED_NODE="${INSTALL_ROOT}/runtime/node"
mkdir -p "$(dirname "$SHARED_NODE")"
if [[ "$NODE_BIN" != "$(readlink -f "$SHARED_NODE" 2>/dev/null || true)" ]]; then
  cp -f "$NODE_BIN" "${SHARED_NODE}.tmp"
  chmod +x "${SHARED_NODE}.tmp"
  mv -f "${SHARED_NODE}.tmp" "$SHARED_NODE"
fi

# Atomically move validated staging tree into TARGET_DIR.
HAD_SAME_TARGET=0
if [[ -d "${TARGET_DIR}" ]]; then
  cp -a "${TARGET_DIR}" "${BACKUP_DIR}/target.bak"
  HAD_SAME_TARGET=1
fi
rm -rf "${TARGET_DIR}.staging"
mv "${STAGE_DIR}" "${TARGET_DIR}.staging"
ln -sfn "$SHARED_NODE" "${TARGET_DIR}.staging/runtime/bin/node"
rm -rf "${TARGET_DIR}"
mv "${TARGET_DIR}.staging" "${TARGET_DIR}"

# Snapshot existing systemd unit + drop-ins for full rollback on failure.
HAD_UNIT=0
if [[ -e "${UNIT_FILE}" || -L "${UNIT_FILE}" ]]; then
  cp -a "${UNIT_FILE}" "${BACKUP_DIR}/unit.bak"
  HAD_UNIT=1
fi
HAD_DROPINS=0
if [[ -d "${DROPIN_DIR}" ]]; then
  cp -a "${DROPIN_DIR}" "${BACKUP_DIR}/dropins.bak"
  HAD_DROPINS=1
fi

# Atomically switch current symlink.
ln -sfn "${TARGET_DIR}" "${CURRENT_LINK}.next"
mv -Tf "${CURRENT_LINK}.next" "${CURRENT_LINK}"

# Write a single clean systemd unit and purge legacy stacked 90..99 drop-ins.
cat > "${UNIT_FILE}.tmp" <<EOF
[Unit]
Description=T3 Mesh Node (${PROFILE})
After=network-online.target

[Service]
Environment=T3CODE_EASYTIER_INTERFACE=tun0
${EXTRA_ENV}
ExecStart=${CURRENT_LINK}/runtime/bin/node ${CURRENT_LINK}/server/bin.mjs serve --host ${HOST} --port ${PORT} --base-dir ${BASE_DIR} --no-browser
Restart=on-failure
RestartSec=3s

[Install]
WantedBy=default.target
EOF
mv -f "${UNIT_FILE}.tmp" "${UNIT_FILE}"

if [[ -d "${DROPIN_DIR}" ]]; then
  rm -f "${DROPIN_DIR}"/9*-mesh*.conf
fi

HEALTH_URL="http://127.0.0.1:${PORT}/.well-known/t3/environment"
HEALTHY=0
if systemctl --user daemon-reload && systemctl --user restart "${SERVICE_NAME}"; then
  for _ in $(seq 1 20); do
    if curl --noproxy '*' -fsS --max-time 2 "${HEALTH_URL}" >/dev/null 2>&1; then
      HEALTHY=1
      break
    fi
    sleep 1
  done
fi

if [[ "$HEALTHY" -ne 1 ]]; then
  echo "Health check failed for ${VERSION}; rolling back." >&2
  if [[ "$HAD_SAME_TARGET" -eq 1 ]]; then
    rm -rf "${TARGET_DIR}"
    cp -a "${BACKUP_DIR}/target.bak" "${TARGET_DIR}"
  fi
  if [[ -n "$PREV_TARGET" && -d "$PREV_TARGET" ]]; then
    ln -sfn "$PREV_TARGET" "${CURRENT_LINK}.rollback"
    mv -Tf "${CURRENT_LINK}.rollback" "${CURRENT_LINK}"
  else
    rm -f "${CURRENT_LINK}"
  fi
  if [[ "$HAD_UNIT" -eq 1 ]]; then
    rm -f "${UNIT_FILE}"
    cp -a "${BACKUP_DIR}/unit.bak" "${UNIT_FILE}"
  else
    rm -f "${UNIT_FILE}"
  fi
  if [[ "$HAD_DROPINS" -eq 1 ]]; then
    rm -rf "${DROPIN_DIR}"
    cp -a "${BACKUP_DIR}/dropins.bak" "${DROPIN_DIR}"
  fi
  systemctl --user daemon-reload || true
  systemctl --user restart "${SERVICE_NAME}" || true
  exit 1
fi

# Prune stale releases beyond KEEP_RELEASES (never delete active target).
ACTIVE_REAL="$(readlink -f "${CURRENT_LINK}")"
mapfile -t ALL_RELEASES < <(ls -1dt "${RELEASES_DIR}"/t3-*-linux-x64 2>/dev/null || true)
KEPT=0
for dir in "${ALL_RELEASES[@]}"; do
  real="$(readlink -f "$dir" || true)"
  if [[ "$real" == "$ACTIVE_REAL" ]]; then
    KEPT=$((KEPT + 1))
    continue
  fi
  if [[ "$KEPT" -lt "$KEEP_RELEASES" ]]; then
    KEPT=$((KEPT + 1))
    continue
  fi
  rm -rf "$dir"
done

echo "Deployed T3-Mesh ${VERSION} (${PROFILE}) -> ${CURRENT_LINK}"
