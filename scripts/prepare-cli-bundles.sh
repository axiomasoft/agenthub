#!/usr/bin/env bash
# Собирает RO-комплекты локально установленных CLI (agy, codex, grok, claude, gemini)
# в каталог ./cli-bundles/<provider> для монтирования в Docker (/opt/cli-bundles).
set -euo pipefail

DEST="${1:-./cli-bundles}"
mkdir -p "$DEST"

copy_single_binary() {
  local provider="$1"
  local bin_name="$2"
  local found
  found="$(command -v "$bin_name" 2>/dev/null || true)"
  if [[ -z "$found" ]]; then
    echo "[$provider] '$bin_name' not found in PATH, skipping"
    return 0
  fi
  local resolved
  resolved="$(readlink -f "$found")"
  local target_dir="$DEST/$provider/bin"
  rm -rf "${DEST:?}/$provider"
  mkdir -p "$target_dir"
  cp -L "$resolved" "$target_dir/$bin_name"
  chmod 0755 "$target_dir/$bin_name"
  echo "[$provider] packaged $resolved -> $target_dir/$bin_name"
}

copy_codex_package() {
  local found
  found="$(command -v codex 2>/dev/null || true)"
  if [[ -z "$found" ]]; then
    echo "[codex] 'codex' not found in PATH, skipping"
    return 0
  fi
  local resolved
  resolved="$(readlink -f "$found")"
  local bin_dir
  bin_dir="$(dirname "$resolved")"
  local pkg_root
  pkg_root="$(dirname "$bin_dir")"

  rm -rf "${DEST:?}/codex"
  mkdir -p "$DEST/codex"
  if [[ "$(basename "$bin_dir")" == "bin" && ( -f "$pkg_root/codex-package.json" || -d "$pkg_root/codex-resources" ) ]]; then
    cp -a "$pkg_root/." "$DEST/codex/"
    chmod -R a+rX "$DEST/codex"
    echo "[codex] packaged full standalone bundle $pkg_root -> $DEST/codex"
  else
    mkdir -p "$DEST/codex/bin"
    cp -L "$resolved" "$DEST/codex/bin/codex"
    chmod 0755 "$DEST/codex/bin/codex"
    echo "[codex] packaged binary $resolved -> $DEST/codex/bin/codex"
  fi
}

copy_single_binary "agy" "agy"
copy_codex_package
copy_single_binary "grok" "grok"
copy_single_binary "claude" "claude"
copy_single_binary "gemini" "gemini"

echo "Done. CLI bundles ready in: $DEST"
