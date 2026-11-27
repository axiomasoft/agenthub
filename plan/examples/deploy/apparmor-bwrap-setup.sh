#!/usr/bin/env bash
# Однократная активация штатного профиля AppArmor для /usr/bin/bwrap на Ubuntu 24.04 LTS.
# НЕ отключает глобальную защиту kernel.apparmor_restrict_unprivileged_userns!

set -euo pipefail

if [[ $EUID -ne 0 ]]; then
  echo "Запустите скрипт с правами root (sudo)." >&2
  exit 1
fi

apt-get update
apt-get install -y --no-install-recommends bubblewrap apparmor-profiles apparmor-utils

SRC_PROFILE="/usr/share/apparmor/extra-profiles/bwrap-userns-restrict"
DST_PROFILE="/etc/apparmor.d/bwrap-userns-restrict"

if [[ ! -f "$SRC_PROFILE" ]]; then
  echo "Профиль $SRC_PROFILE не найден в пакете apparmor-profiles." >&2
  exit 1
fi

install -m 0644 "$SRC_PROFILE" "$DST_PROFILE"
apparmor_parser -r "$DST_PROFILE"

echo "Профиль AppArmor для bwrap активирован. Проверка от непривилегированного пользователя:"
echo "  sudo -u agenthub /usr/local/bin/agenthub-server preflight --config /etc/agenthub/agenthub.toml"
