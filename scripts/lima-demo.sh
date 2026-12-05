#!/usr/bin/env bash
set -euo pipefail

root=$(cd "$(dirname "$0")/.." && pwd)
demo=${DEMO_DIR:-$root/.deploy}
lima=${LIMACTL:-limactl}
evidence=${EVIDENCE_DIR:-$demo/evidence}
mkdir -p "$evidence"
controller=$(jq -er .controller "$demo/cluster.json")
second=$(jq -er .second "$demo/cluster.json")
first_vm=$(jq -er .vm_first "$demo/cluster.json")
controller_vm=$(jq -er .vm_controller "$demo/cluster.json")
curl_tls=(curl --noproxy '*' --cacert "$demo/pki/ca.crt" --silent --show-error --max-time 8)
admin=("${curl_tls[@]}" --fail --header "@$demo/admin.header")
restart_first=false
trap 'if [[ $restart_first == true ]]; then "$lima" start --tty=false "$first_vm"; fi' EXIT

status() { "${admin[@]}" "$controller/status"; }

wait_for() {
    local name=$1 expression=$2 deadline=$((SECONDS + 45)) snapshot=
    while (( SECONDS < deadline )); do
        if snapshot=$(status) && jq -e "$expression" >/dev/null <<<"$snapshot"; then
            jq . <<<"$snapshot" > "$evidence/$name.json"
            printf 'PASS %s    ' "$name"
            jq -c '{desired, healthy, rps, nodes: [.nodes[] | {id, online, healthy}]}' <<<"$snapshot"
            return
        fi
        sleep 1
    done
    printf 'FAIL %s\n%s\n' "$name" "$snapshot" >&2
    return 1
}

scale() {
    "${admin[@]}" -X PUT -H 'Content-Type: application/json' --data "{\"replicas\":$1}" "$controller/scale" >/dev/null
}

wait_for 01-default '.minimum == 2 and .desired == 2 and .healthy == 2 and (.nodes | length == 1)'
scale 5
wait_for 02-scale-up '.minimum == 5 and .desired == 5 and .healthy == 5'
scale 2
wait_for 03-scale-down '.minimum == 2 and .desired == 2 and .healthy == 2 and any(.replicas[]; .state == "stopped")'

victim=$(jq -er '[.replicas[] | select(.state == "running")][0].id' "$evidence/03-scale-down.json")
pid=$("$lima" shell "$first_vm" -- pgrep -f "^/usr/local/bin/ychebka-workload --id $victim ")
[[ $pid =~ ^[0-9]+$ ]]
"$lima" shell "$first_vm" -- sudo kill -KILL "$pid"
wait_for 04-replica-exited ".replicas | any(.id == \"$victim\" and .state == \"exited\")"
wait_for 05-replica-recovered ".healthy == 2 and
    ([.replicas[] | select(.state == \"running\" and .id == \"$victim\")] | length == 0)"
jq -en --slurpfile before "$evidence/03-scale-down.json" --slurpfile after "$evidence/05-replica-recovered.json" '
    ([$after[0].replicas[] | select(.state == "running") | .id] -
     [$before[0].replicas[] | select(.state == "running") | .id]) | length == 1' >/dev/null

"${admin[@]}" -X PUT -H 'Content-Type: application/json' --data "$(jq -nc --arg endpoint "$second" '{endpoint:$endpoint}')" \
    "$controller/nodes/worker-2" >/dev/null
scale 4
wait_for 06-node-added '.desired == 4 and .healthy == 4 and (.nodes | length == 2) and
    all(.nodes[]; .online and .healthy == 2)'
for _ in 1 2 3 4; do
    "${curl_tls[@]}" --fail "$controller/work"
done | jq -s . > "$evidence/07-round-robin.json"
jq -e 'length == 4 and (map(.replica_id) | unique | length) == 4 and (map(.node) | unique | length) == 2' \
    "$evidence/07-round-robin.json" >/dev/null
echo 'PASS 07-round-robin'

restart_first=true
"$lima" stop "$first_vm"
wait_for 08-node-offline '.desired == 4 and any(.nodes[]; .id == "worker-1" and .online == false) and
    any(.replicas[]; .node == "worker-1" and .state == "lost")'
wait_for 09-node-failover '.healthy == 4 and any(.nodes[]; .id == "worker-2" and .online and .healthy == 4)'
"${curl_tls[@]}" --fail "$controller/work" | jq -e '.node == "worker-2"' >/dev/null
"$lima" start --tty=false "$first_vm"
restart_first=false
wait_for 10-node-rebalanced '.healthy == 4 and all(.nodes[]; .online and .healthy == 2)'

scale 2
wait_for 11-floor '.minimum == 2 and .healthy == 2 and all(.nodes[]; .healthy == 1)'
python3 - "$controller" "$demo/pki/ca.crt" "$evidence/12-load.json" <<'PY' &
import concurrent.futures
import json
import ssl
import sys
import time
import urllib.error
import urllib.request

base, ca, output = sys.argv[1:]
context = ssl.create_default_context(cafile=ca)

def request():
    opener = urllib.request.build_opener(
        urllib.request.ProxyHandler({}), urllib.request.HTTPSHandler(context=context)
    )
    try:
        with opener.open(base + "/work", timeout=5) as response:
            response.read()
            return response.status
    except urllib.error.HTTPError as error:
        return error.code
    except OSError:
        return 0

with concurrent.futures.ThreadPoolExecutor(max_workers=24) as pool:
    start = time.monotonic()
    futures = []
    for index in range(24 * 12):
        time.sleep(max(0, start + index / 24 - time.monotonic()))
        futures.append(pool.submit(request))
    codes = [item.result() for item in futures]

ok = codes.count(200)
with open(output, "w", encoding="utf-8") as file:
    json.dump({"sent": len(codes), "http_200": ok, "errors": len(codes) - ok}, file, indent=2)
    file.write("\n")
if ok < len(codes) * 0.99:
    raise SystemExit(f"Only {ok} out of {len(codes)} workload requests succeeded")
PY
load=$!
wait_for 13-autoscale-up '.minimum == 2 and .desired > 2 and .healthy == .desired and .rps > 12'
wait "$load"
wait_for 14-autoscale-down '.minimum == 2 and .desired == 2 and .healthy == 2 and .rps == 0'

status_code=$("${curl_tls[@]}" -o /dev/null -w '%{http_code}' "$controller/status")
agent_code=$("$lima" shell "$first_vm" -- curl --noproxy '*' --cacert /dev/stdin \
    --silent --show-error --max-time 8 -o /dev/null -w '%{http_code}' "$second/v1/replicas" < "$demo/pki/ca.crt")
[[ $status_code == 401 && $agent_code == 403 ]]
loopback=$("$lima" shell "$first_vm" -- sudo ss -Hltpn |
    awk '/ychebka-workloa/ {print $4}')
[[ -n $loopback && -z $(printf '%s\n' "$loopback" | grep -v '^127\.0\.0\.1:') ]]
jq -n --arg status "$status_code" --arg agent "$agent_code" --arg loopback "$loopback" \
    '{unauthorized_status:($status|tonumber), direct_agent:($agent|tonumber), workload_listeners:($loopback|split("\n"))}' \
    > "$evidence/15-isolation.json"
echo 'PASS 15-isolation'

"$lima" shell "$controller_vm" -- sudo systemctl restart ychebka-controller.service
wait_for 16-controller-restart '.minimum == 2 and .healthy == 2 and (.nodes | length == 2) and
    all(.nodes[]; .online and .healthy == 1)'
jq -en --slurpfile before "$evidence/14-autoscale-down.json" --slurpfile after "$evidence/16-controller-restart.json" '
    def running: [.replicas[] | select(.state == "running") | .id] | sort;
    ($before[0] | running) == ($after[0] | running)' >/dev/null
echo 'PASS existing replicas rediscovered after controller restart'
