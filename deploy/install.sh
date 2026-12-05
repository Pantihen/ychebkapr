#!/usr/bin/env bash
set -euo pipefail

if [[ $# != 3 || ( "$1" != agent && "$1" != controller ) || $EUID != 0 ]]; then
    echo "Usage: sudo bash deploy/install.sh agent|controller BIN_DIR CONFIG_DIR" >&2
    exit 2
fi
role=$1
bin=$2
config=$3
deploy=$(cd "$(dirname "$0")" && pwd)
service="ychebka-${role}.service"

files=("$bin/ychebka-$role" "$config/$role.env" "$config/$role.crt" "$config/$role.key")
if [[ $role == controller ]]; then
    files+=("$config/ca.crt" "$config/cluster.json")
else
    files+=("$bin/ychebka-workload")
fi
for file in "${files[@]}"; do
    [[ -s $file ]] || { echo "Missing required file $file" >&2; exit 1; }
done

if ! id ychebka >/dev/null 2>&1; then
    useradd --system --user-group --no-create-home --shell /usr/sbin/nologin ychebka
fi
install -d -m 0750 -o root -g ychebka /etc/ychebka
install -m 0755 "$bin/ychebka-$role" "/usr/local/bin/ychebka-$role"
install -m 0600 "$config/$role.env" "/etc/ychebka/$role.env"
install -m 0640 -o root -g ychebka "$config/$role.crt" "$config/$role.key" /etc/ychebka/
if [[ $role == controller ]]; then
    install -m 0640 -o root -g ychebka "$config/ca.crt" "$config/cluster.json" /etc/ychebka/
else
    install -m 0755 "$bin/ychebka-workload" /usr/local/bin/ychebka-workload
fi
install -m 0644 "$deploy/systemd/$service" "/etc/systemd/system/$service"
systemctl daemon-reload
systemctl enable "$service"
systemctl restart "$service"
systemctl is-active "$service"
