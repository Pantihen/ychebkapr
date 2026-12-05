#!/usr/bin/env bash
set -euo pipefail
umask 077

if [[ $# != 1 && $# != 3 && $# != 4 ]]; then
    echo "Usage: deploy/pki.sh PKI_DIR [NAME IP [ALTERNATE_IP]]" >&2
    exit 2
fi
dir=$1
mkdir -p "$dir"
if [[ ! -s $dir/ca.crt && ! -e $dir/ca.key ]]; then
    openssl req -new -x509 -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes \
        -days 365 -subj /CN=ychebkapr-demo-ca -addext 'basicConstraints=critical,CA:TRUE' \
        -addext 'keyUsage=critical,keyCertSign,cRLSign' -keyout "$dir/ca.key" -out "$dir/ca.crt"
fi
[[ -s $dir/ca.crt && -s $dir/ca.key ]]
if [[ $# == 1 ]]; then
    exit
fi
name=$2
ip=$3
alternate=${4:-$ip}
if [[ ! $name =~ ^[a-z0-9][a-z0-9-]*$ || ! $ip =~ ^[0-9a-fA-F:.]+$ || ! $alternate =~ ^[0-9a-fA-F:.]+$ ]]; then
    echo "Expected a role name and an IP address" >&2
    exit 2
fi
if [[ -s $dir/$name.crt && -s $dir/$name.key ]] &&
   openssl verify -verify_ip "$ip" -CAfile "$dir/ca.crt" "$dir/$name.crt" >/dev/null 2>&1 &&
   openssl verify -verify_ip "$alternate" -CAfile "$dir/ca.crt" "$dir/$name.crt" >/dev/null 2>&1; then
    exit
fi
tmp=$(mktemp -d "$dir/.sign.XXXXXX")
trap 'rm -r "$tmp"' EXIT
printf 'subjectAltName=IP:%s,IP:%s\nextendedKeyUsage=serverAuth\nbasicConstraints=critical,CA:FALSE\n' "$ip" "$alternate" > "$tmp/ext"
openssl req -new -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes \
    -subj "/CN=$name" -keyout "$tmp/key" -out "$tmp/req"
openssl x509 -req -in "$tmp/req" -CA "$dir/ca.crt" -CAkey "$dir/ca.key" \
    -set_serial "0x$(openssl rand -hex 16)" -days 90 -extfile "$tmp/ext" -out "$tmp/crt"
mv "$tmp/key" "$dir/$name.key"
mv "$tmp/crt" "$dir/$name.crt"
