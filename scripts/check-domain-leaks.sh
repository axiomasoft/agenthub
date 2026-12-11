#!/usr/bin/env bash
set -euo pipefail
export LC_ALL=C.UTF-8
cd "$(git rev-parse --show-toplevel)"

# Substring patterns (without \b) catch snake_case and CamelCase identifiers;
# gge/eis are matched in bounded forms so unrelated words ("logger", "their") do not trigger.
PATTERN='smeta|grandsmeta|gsfx|xml_?gge|gge_?xml|gge_?tree|\.gge\b|agelto|zakupki|44fz|44-фз|421пр|normative_421pr|limited_charges|discrepancy_delta|минстро|сметн|\beis\b'

mapfile -d '' FILES < <(git ls-files -z -- crates config packs deploy scripts assets \
  Cargo.toml README.md ARCHITECTURE.md docker-compose.yml ':!:scripts/check-domain-leaks.sh')

HITS=$(printf '%s\0' "${FILES[@]}" | xargs -0 grep -nIiE "$PATTERN" | grep -v 'domain-leak-allow:' || true)
if [ -n "$HITS" ]; then
  echo "Domain leak detected:"
  echo "$HITS"
  exit 1
fi

ALLOW=$(printf '%s\0' "${FILES[@]}" | xargs -0 grep -c 'domain-leak-allow:' | awk -F: '{s+=$2} END {print s+0}')
[ "$ALLOW" -le 3 ] || { echo "Too many domain-leak-allow markers: $ALLOW (max 3)"; exit 1; }
echo "Domain leak check passed (allow markers: $ALLOW/3)."
