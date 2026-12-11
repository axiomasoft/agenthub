#!/usr/bin/env bash
set -euo pipefail

PREFIX="${1:-/opt/capability-packs}"
PACK_DIR="${PREFIX}/document-analysis"
ETC_PACK_DIR="/etc/agenthub/packs/document-analysis"

cargo build --locked --release -p agenthub-server -p agenthub-doc-kit

install -D -o root -g root -m 0755 target/release/agenthub-doc-kit "${PACK_DIR}/bin/agenthub-doc-kit"
install -d -o root -g root -m 0755 "${ETC_PACK_DIR}"
cp -r packs/document-analysis/pack.toml packs/document-analysis/skills "${ETC_PACK_DIR}/"
chown -R root:root "${PACK_DIR}" "${ETC_PACK_DIR}"
chmod -R a+rX,go-w "${PACK_DIR}" "${ETC_PACK_DIR}"

echo "Installed document-analysis pack to ${PACK_DIR} and ${ETC_PACK_DIR}."
echo "Ensure bubblewrap, python3, jq, poppler-utils are installed and /etc/agenthub/agenthub.toml declares [capability_packs.document-analysis]."
