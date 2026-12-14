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
  --archive <path>        Standalone Linux archive or legacy server tarball containing bin.mjs
  --host <ip>             Bind host (default: 0.0.0.0)
  --port <port>           Bind port (default: 3773)
  --base-dir <dir>        T3-Mesh state directory (default: $HOME/.t3-mesh)
  --install-root <dir>    Release root (default: $HOME/.local/share/t3-mesh)
  --service-name <name>   Systemd user service name (default: t3-mesh.service)
  --system                Manage system-level /etc/systemd/system unit instead of --user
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
SYSTEM_SCOPE=0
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
    --system) SYSTEM_SCOPE=1; shift ;;
    --profile) PROFILE="$2"; shift 2 ;;
    --keep) KEEP_RELEASES="$2"; shift 2 ;;
    --dry-run) DRY_RUN=1; shift ;;
    -h|--help) usage; exit 0 ;;
    *) echo "Unknown argument: $1" >&2; usage; exit 1 ;;
  esac
done

[[ -n "$VERSION" && -n "$ARCHIVE" && -f "$ARCHIVE" ]] || { usage; exit 1; }

RELEASES_DIR="${INSTALL_ROOT}/releases"
case "$(uname -m)" in
  x86_64) ARCH=x64 ;;
  aarch64|arm64) ARCH=arm64 ;;
  *) echo "Unsupported architecture" >&2; exit 1 ;;
esac
[[ "$VERSION" =~ ^[a-zA-Z0-9._+-]+$ ]] || { echo "Invalid version" >&2; exit 1; }
TARGET_DIR="${RELEASES_DIR}/t3-${VERSION}-linux-${ARCH}"
CURRENT_LINK="${INSTALL_ROOT}/current"
if [[ "$SYSTEM_SCOPE" -eq 1 ]]; then
  UNIT_DIR="/etc/systemd/system"
  SYSTEMCTL=(systemctl)
  WANTED_BY="multi-user.target"
else
  UNIT_DIR="${HOME}/.config/systemd/user"
  SYSTEMCTL=(systemctl --user)
  WANTED_BY="default.target"
fi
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
PREV_TARGET=""
if [[ -L "$CURRENT_LINK" ]]; then
  PREV_TARGET="$(readlink -f "$CURRENT_LINK" || true)"
fi

EXTRA_ENV=""
if [[ "$PROFILE" == "hub-lite" ]]; then
  EXTRA_ENV="Environment=T3CODE_PROFILE=hub-lite"
fi

STANDALONE="${STAGE_DIR}/server/t3-${VERSION}-linux-${ARCH}"
if [[ -x "${STANDALONE}/t3" ]]; then
  test -f "${STANDALONE}/client/index.html"
  test -d "${STANDALONE}/node_modules"
  for binary in t3 easytier/easytier-cli easytier/easytier-core; do
    "${STANDALONE}/${binary}" --version >/dev/null
  done
  if [[ "$DRY_RUN" -eq 1 ]]; then
    echo "[dry-run] Validated standalone ${VERSION} (${ARCH}, ${PROFILE})"
    exit 0
  fi
  mv "${STANDALONE}" "${STAGE_DIR}/app"
  EXECUTABLE="${CURRENT_LINK}/app/t3"
  SHARED_LIB=""
  mkdir -p "${RELEASES_DIR}" "${UNIT_DIR}"
else
  test -f "${STAGE_DIR}/server/bin.mjs" || { echo "Expected t3-${VERSION}-linux-${ARCH}/t3 or bin.mjs" >&2; exit 1; }

  # Locate Node >= 24 runtime cleanly without duplicating tarballs.
  NODE_BIN=""
  SHARED_LIB_SOURCE=""
  for candidate in \
    "${INSTALL_ROOT}/runtime/node" \
    "${CURRENT_LINK}/runtime/bin/node" \
    "${HOME}"/.local/share/t3-mesh/releases/*/runtime/bin/node \
    "${HOME}"/.local/share/t3-mesh/releases/*/bin/node \
    "${HOME}"/.nvm/versions/node/*/bin/node \
    /usr/local/bin/node \
    /usr/bin/node; do
    cand_dir="$(dirname "$candidate")"
    cand_root="$(dirname "$cand_dir")"
    cand_ld=""
    if [[ -d "${cand_root}/lib" ]]; then
      cand_ld="${cand_root}/lib"
    elif [[ -d "${INSTALL_ROOT}/runtime/lib" ]]; then
      cand_ld="${INSTALL_ROOT}/runtime/lib"
    fi
    if [[ -x "$candidate" ]] && LD_LIBRARY_PATH="${cand_ld}${LD_LIBRARY_PATH:+:${LD_LIBRARY_PATH}}" timeout 3 "$candidate" -e 'process.exit(Number(process.versions.node.split(".")[0]) >= 24 ? 0 : 1)' 2>/dev/null; then
      NODE_BIN="$(readlink -f "$candidate")"
      SHARED_LIB_SOURCE="$cand_ld"
      break
    fi
  done
  [[ -n "$NODE_BIN" ]] || { echo "No Node >= 24 runtime found." >&2; exit 1; }

  SHARED_NODE_MODULES=""
  for nm_candidate in \
    "${INSTALL_ROOT}/shared/node_modules" \
    "${CURRENT_LINK}/server/node_modules" \
    "${CURRENT_LINK}/node_modules" \
    "${RELEASES_DIR}"/*/server/node_modules \
    "${RELEASES_DIR}"/*/node_modules; do
    if [[ -d "$nm_candidate" ]]; then
      SHARED_NODE_MODULES="$(readlink -f "$nm_candidate")"
      break
    fi
  done
  if [[ -n "$SHARED_NODE_MODULES" && ! -e "${STAGE_DIR}/server/node_modules" ]]; then
    ln -s "$SHARED_NODE_MODULES" "${STAGE_DIR}/server/node_modules"
  fi

  LD_LIBRARY_PATH="${SHARED_LIB_SOURCE}${LD_LIBRARY_PATH:+:${LD_LIBRARY_PATH}}" "$NODE_BIN" "${STAGE_DIR}/server/bin.mjs" --version >/dev/null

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
  SHARED_LIB="${INSTALL_ROOT}/runtime/lib"
  if [[ -n "$SHARED_LIB_SOURCE" && -d "$SHARED_LIB_SOURCE" && "$SHARED_LIB_SOURCE" != "$(readlink -f "$SHARED_LIB" 2>/dev/null || true)" ]]; then
    rm -rf "${SHARED_LIB}.tmp"
    cp -a "$SHARED_LIB_SOURCE" "${SHARED_LIB}.tmp"
    rm -rf "$SHARED_LIB"
    mv -f "${SHARED_LIB}.tmp" "$SHARED_LIB"
  fi
  if [[ -n "$SHARED_NODE_MODULES" && "$SHARED_NODE_MODULES" != "$(readlink -f "${INSTALL_ROOT}/shared/node_modules" 2>/dev/null || true)" ]]; then
    mkdir -p "${INSTALL_ROOT}/shared"
    if [[ ! -d "${INSTALL_ROOT}/shared/node_modules" ]]; then
      cp -a "$SHARED_NODE_MODULES" "${INSTALL_ROOT}/shared/node_modules"
    fi
  fi
  if [[ -d "${INSTALL_ROOT}/shared/node_modules" ]]; then
    ln -sfn "${INSTALL_ROOT}/shared/node_modules" "${STAGE_DIR}/server/node_modules"
  fi

  ln -sfn "$SHARED_NODE" "${STAGE_DIR}/runtime/bin/node"
  EXECUTABLE="${CURRENT_LINK}/runtime/bin/node ${CURRENT_LINK}/server/bin.mjs"
fi

# Atomically move validated staging tree into TARGET_DIR.
HAD_SAME_TARGET=0
if [[ -d "${TARGET_DIR}" ]]; then
  cp -a "${TARGET_DIR}" "${BACKUP_DIR}/target.bak"
  HAD_SAME_TARGET=1
fi
rm -rf "${TARGET_DIR}.staging"
mv "${STAGE_DIR}" "${TARGET_DIR}.staging"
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
LD_ENV=""
if [[ -d "$SHARED_LIB" ]]; then
  LD_ENV="Environment=LD_LIBRARY_PATH=${SHARED_LIB}"
fi
cat > "${UNIT_FILE}.tmp" <<EOF
[Unit]
Description=T3 Mesh Node (${PROFILE})
After=network-online.target
StartLimitIntervalSec=0

[Service]
Environment=T3CODE_EASYTIER_INTERFACE=tun0
${LD_ENV}
${EXTRA_ENV}
ExecStart=${EXECUTABLE} serve --host ${HOST} --port ${PORT} --base-dir ${BASE_DIR} --no-browser
Restart=on-failure
RestartSec=3s

[Install]
WantedBy=${WANTED_BY}
EOF
mv -f "${UNIT_FILE}.tmp" "${UNIT_FILE}"

if [[ -d "${DROPIN_DIR}" ]]; then
  rm -f "${DROPIN_DIR}"/9*-mesh*.conf "${DROPIN_DIR}"/99-current.conf "${DROPIN_DIR}"/99-z-current.conf
fi

PROBE_HOST="${HOST}"
if [[ "${PROBE_HOST}" == "0.0.0.0" || "${PROBE_HOST}" == "::" ]]; then
  PROBE_HOST="127.0.0.1"
fi
HEALTH_URL="http://${PROBE_HOST}:${PORT}/.well-known/t3/environment"
HEALTHY=0
if "${SYSTEMCTL[@]}" daemon-reload && "${SYSTEMCTL[@]}" restart "${SERVICE_NAME}"; then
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
  "${SYSTEMCTL[@]}" daemon-reload || true
  "${SYSTEMCTL[@]}" restart "${SERVICE_NAME}" || true
  exit 1
fi

# Prune stale releases beyond KEEP_RELEASES (never delete active target).
ACTIVE_REAL="$(readlink -f "${CURRENT_LINK}")"
mapfile -t ALL_RELEASES < <(ls -1dt "${RELEASES_DIR}"/t3-*-linux-"${ARCH}" 2>/dev/null || true)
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
