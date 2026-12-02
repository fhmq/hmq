#!/bin/sh
set -eu
umask 077

root=$(CDPATH='' cd -- "$(dirname -- "$0")/../.." && pwd)
cd "$root"
work=$(mktemp -d)
trap 'rm -rf -- "$work"' EXIT
go run ./deploy/compose/setup "$work" --kubernetes >&2

for node in a b c; do
  printf '%s\n' '---'
  kubectl create secret generic "hmq-$node-identity" \
    --from-file="hmq.json=$work/$node.json" \
    --from-file="$work/ca.pem" \
    --from-file="$work/$node.pem" \
    --from-file="$work/$node.key" \
    --dry-run=client -o yaml
done
