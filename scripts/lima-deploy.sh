#!/usr/bin/env bash
set -euo pipefail
umask 077

root=$(cd "$(dirname "$0")/.." && pwd)
lima=${LIMACTL:-limactl}
demo=${DEMO_DIR:-$root/.deploy}
prefix=${VM_PREFIX:-yc}
port=${DEMO_PORT:-18443}
lima_home=${LIMA_HOME:-$HOME/.lima}
controller=$prefix-ctl
first=$prefix-01
second=$prefix-02

for command in "$lima" jq openssl make ssh; do
    command -v "$command" >/dev/null
done
mkdir -p "$demo"
demo=$(cd "$demo" && pwd)
for vm in "$controller" "$first" "$second"; do
    if "$lima" list --format '{{.Name}}' "$vm" | grep -Fxq "$vm"; then
        if [[ $("$lima" list --format '{{.Status}}' "$vm") != Running ]]; then
            "$lima" start --tty=false "$vm"
        fi
    else
        "$lima" start --tty=false --name="$vm" --cpus=1 --memory=1 --disk=8 \
            --plain --vm-type=vz --network=lima:user-v2 template:ubuntu-24.04
    fi
done

private_ip() {
    "$lima" shell "$1" -- ip -j -4 route get 192.0.2.1 |
        jq -er '.[0].prefsrc'
}
controller_ip=$(private_ip "$controller")
first_ip=$(private_ip "$first")
second_ip=$(private_ip "$second")

case $("$lima" shell "$controller" -- uname -m) in
    aarch64) arch=arm64 ;;
    x86_64) arch=amd64 ;;
    *) echo "Unsupported guest architecture" >&2; exit 1 ;;
esac
make -C "$root" build GOOS=linux GOARCH="$arch"

pki=$demo/pki
"$root/deploy/pki.sh" "$pki" controller "$controller_ip" 127.0.0.1
"$root/deploy/pki.sh" "$pki" worker-1 "$first_ip"
"$root/deploy/pki.sh" "$pki" worker-2 "$second_ip"
for token in admin cluster; do
    if [[ ! -s $demo/$token.token ]]; then
        openssl rand -hex 32 > "$demo/$token.token"
    fi
done
admin_token=$(<"$demo/admin.token")
cluster_token=$(<"$demo/cluster.token")
printf 'Authorization: Bearer %s\n' "$admin_token" > "$demo/admin.header"

stage=$(mktemp -d "$demo/.stage.XXXXXX")
trap 'rm -r "$stage"' EXIT

install_on() {
    local vm=$1 role=$2 config=$3 remote
    remote=$("$lima" shell "$vm" -- mktemp -d /tmp/ychebka.XXXXXX)
    if ! COPYFILE_DISABLE=1 tar --no-xattrs -cf - -C "$config" . | "$lima" shell "$vm" -- tar -xmf - -C "$remote" ||
       ! "$lima" shell "$vm" -- sudo bash "$remote/install.sh" "$role" "$remote" "$remote"; then
        "$lima" shell "$vm" -- rm -r -- "$remote"
        return 1
    fi
    "$lima" shell "$vm" -- rm -r -- "$remote"
}

prepare() {
    local role=$1 identity=$2
    mkdir -p "$stage/$identity/systemd"
    cp "$root/deploy/install.sh" "$stage/$identity/"
    cp "$root/deploy/systemd/ychebka-$role.service" "$stage/$identity/systemd/"
    cp "$root/bin/ychebka-$role" "$stage/$identity/"
    cp "$pki/$identity.crt" "$stage/$identity/$role.crt"
    cp "$pki/$identity.key" "$stage/$identity/$role.key"
}

install_agent() {
    local vm=$1 node=$2 ip=$3
    prepare agent "$node"
    local config=$stage/$node
    cp "$root/bin/ychebka-workload" "$config/"
    printf 'CLUSTER_TOKEN=%s\nAGENT_ID=%s\nAGENT_BIND=%s:9443\nCONTROLLER_IP=%s\nAGENT_CAPACITY=16\n' \
        "$cluster_token" "$node" "$ip" "$controller_ip" > "$config/agent.env"
    install_on "$vm" agent "$config"
}

install_agent "$first" worker-1 "$first_ip"
install_agent "$second" worker-2 "$second_ip"

prepare controller controller
config=$stage/controller
cp "$pki/ca.crt" "$config/"
printf 'CLUSTER_TOKEN=%s\nADMIN_TOKEN=%s\nCONTROLLER_BIND=%s:8443\nPOLL_INTERVAL=1s\nSAMPLE_WINDOW=2s\n' \
    "$cluster_token" "$admin_token" "$controller_ip" > "$config/controller.env"
jq -n --arg endpoint "https://$first_ip:9443" '{
    minimum: 2, maximum: 8, autoscale: true, target_rps_per_replica: 6,
    launch: {work_ms: 100}, nodes: {"worker-1": $endpoint}
}' > "$config/cluster.json"
install_on "$controller" controller "$config"

ssh_args=(-F "$lima_home/$controller/ssh.config" -S "$demo/ssh-control")
if ssh "${ssh_args[@]}" -O check "lima-$controller" >/dev/null 2>&1; then
    ssh "${ssh_args[@]}" -O exit "lima-$controller"
fi
ssh "${ssh_args[@]}" -fNT -o ControlMaster=yes -o ExitOnForwardFailure=yes \
    -L "127.0.0.1:$port:$controller_ip:8443" "lima-$controller"

jq -n --arg controller "https://127.0.0.1:$port" --arg controller_ip "$controller_ip" --arg first "https://$first_ip:9443" \
    --arg second "https://$second_ip:9443" --arg vm_controller "$controller" \
    --arg vm_first "$first" --arg vm_second "$second" \
    '{controller:$controller, controller_ip:$controller_ip, first:$first, second:$second,
      vm_controller:$vm_controller, vm_first:$vm_first, vm_second:$vm_second}' > "$demo/cluster.json"
printf 'Controller %s\n' "https://127.0.0.1:$port"
printf 'Local connection settings and demo credentials: %s\n' "$demo"
