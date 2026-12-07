#!/bin/sh
set -eu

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
    git -C "$INSTALL_DIR" pull --ff-only >/dev/null 2>&1 || true
  else
    mkdir -p "$(dirname -- "$INSTALL_DIR")"
    git clone --depth 1 "$REPO_URL" "$INSTALL_DIR"
  fi
  TARGET_DIR="$INSTALL_DIR"
fi

USE_TTY=0
if [ ! -t 0 ] && [ "$#" -eq 0 ] && [ -r /dev/tty ]; then
  USE_TTY=1
fi

if [ "$USE_TTY" -eq 1 ]; then
  "$TARGET_DIR/bin/delta-agent" install "$@" </dev/tty
else
  "$TARGET_DIR/bin/delta-agent" install "$@"
fi

case ":${PATH:-}:" in
  *":$HOME/.local/bin:"*) ;;
  *)
    printf '\nAdd ~/.local/bin to your PATH:\n  export PATH="$HOME/.local/bin:$PATH"\n'
    ;;
esac
