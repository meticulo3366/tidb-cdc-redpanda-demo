#!/usr/bin/env bash
# Creates every topic listed in config/generated/topics.txt (written by the
# factory). Idempotent. Topics are explicit: TiCDC cannot create topics on
# Redpanda (it looks for the broker setting message.max.bytes), and explicit
# partition counts and RF are how production clusters are run anyway.
set -euo pipefail
FILE=/generated/topics.txt
[[ -s "$FILE" ]] || { echo "no topics file at $FILE; run make factory" >&2; exit 1; }

if [[ -z "${RPK_USER:-}" ]]; then
  rpk cluster config set topic_partitions_per_shard 20000 >/dev/null
  rpk cluster config set auto_create_topics_enabled false >/dev/null
fi # A Redpanda Cloud cluster (RPK_USER set) manages its own cluster config.

existing=$(rpk topic list --format json | grep -o '"name":"[^"]*"' | cut -d'"' -f4 | sort -u || true)
created=0; total=0
declare -A by_parts=()
while read -r topic parts; do
  [[ -z "${topic:-}" ]] && continue
  total=$((total + 1))
  if ! grep -qxF "$topic" <<<"$existing"; then
    by_parts[$parts]+="$topic "
  fi
done < "$FILE"
for parts in "${!by_parts[@]}"; do
  # shellcheck disable=SC2086
  set -- ${by_parts[$parts]}
  while (( $# )); do
    chunk=("${@:1:100}"); shift $(( $# < 100 ? $# : 100 ))
    rpk topic create "${chunk[@]}" -p "$parts" -r 3 \
      -c max.message.bytes=4194304 -c cleanup.policy=delete -c retention.ms=86400000 >/dev/null
    created=$((created + ${#chunk[@]}))
  done
done
echo "topics ready: $total listed, $created created"
