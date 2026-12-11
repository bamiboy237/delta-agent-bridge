#!/bin/sh
set -eu
export PYTHONDONTWRITEBYTECODE=1

REPO_URL="${DELTA_AGENT_BRIDGE_REPO:-https://github.com/bamiboy237/delta-agent-bridge.git}"
INSTALL_DIR="${DELTA_AGENT_BRIDGE_HOME:-$HOME/.local/share/delta-agent-bridge}"

if ! command -v git >/dev/null 2>&1; then
  printf 'error: git is required.\n' >&2
  exit 1
fi

if ! command -v python3 >/dev/null 2>&1; then
  printf 'error: python3 (>= 3.9) is required.\n' >&2
  exit 1
fi

if ! python3 -c 'import sys; raise SystemExit(0 if sys.version_info >= (3, 9) else 1)'; then
  printf 'error: python3 >= 3.9 is required.\n' >&2
  exit 1
fi

SCRIPT_DIR="$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)"
if [ -x "$SCRIPT_DIR/bin/delta-agent" ]; then
  TARGET_DIR="$SCRIPT_DIR"
else
  if [ -d "$INSTALL_DIR/.git" ]; then
    if ! git -C "$INSTALL_DIR" pull --ff-only --quiet; then
      printf 'Could not update Delta Agent Bridge; using the existing checkout.\n' >&2
    fi
  else
    mkdir -p "$(dirname -- "$INSTALL_DIR")"
    git clone --quiet --depth 1 "$REPO_URL" "$INSTALL_DIR"
  fi
  TARGET_DIR="$INSTALL_DIR"
fi

if [ ! -t 0 ] && [ -t 1 ] && ( : </dev/tty ) 2>/dev/null; then
  exec "$TARGET_DIR/bin/delta-agent" install "$@" </dev/tty
fi

exec "$TARGET_DIR/bin/delta-agent" install "$@"
