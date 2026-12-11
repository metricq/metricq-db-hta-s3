#!/bin/bash
set -u
export TMPDIR=$HOME/.cache/claude-tmp
R=$HOME/repos/metricq/metricq-db-hta-s3; M=$R/measurements/history-concurrency-2026-11-25; S=$(cd "$(dirname "$0")" && pwd)
cd $HOME/repos/metricq/metricq
go -C $R build -o $TMPDIR/pika-blocklist measurements/pika-blocklist-2026-11-25/pika-blocklist.go || exit 1
go -C $R build -o $TMPDIR/raw-burst measurements/raw-burst-2026-11-23/raw-burst.go || exit 1
docker compose -f docker-compose-development.yml build db-hta-s3-dummy >$M/build.log 2>&1 || { echo build failed; exit 1; }
cap(){ systemd-run --user --scope -q -p MemoryMax=2G -p MemorySwapMax=0 "$@"; }
for cfg in "8 0s" "32 0s" "64 0s" "8 20ms" "32 20ms" "64 20ms"; do
  set -- $cfg; export HC=$1 GD=$2; tag=c$1-d$2
  echo "== $tag $(date -u +%T)"
  docker compose -f docker-compose-development.yml -f $S/override.yml up -d --no-deps db-hta-s3-dummy >>$M/build.log 2>&1
  for i in $(seq 300); do curl -sf 127.0.0.1:9092/readyz >/dev/null && break; sleep 2; done
  curl -s 127.0.0.1:9092/metrics | grep -E 'parameter="(history_concurrency|s3_get_delay_seconds)"'
  for i in $(seq 150); do q=$(curl -s -u admin:admin 127.0.0.1:15672/api/queues/%2F/db-hta-s3-dummy-data | python3 -c 'import sys,json;print(json.load(sys.stdin).get("messages",0))'); [ "$q" -lt 2000 ] && break; sleep 2; done
  sleep 30
  cap $TMPDIR/pika-blocklist -snap $M/$tag-pika-cold -out $M/$tag-pika-cold.csv -probe-out $M/$tag-pika-cold-probe.csv 2>/dev/null | grep -vE '^[0-9]{4}/'
  sleep 5
  cap $TMPDIR/pika-blocklist -snap $M/$tag-pika-warm -out $M/$tag-pika-warm.csv -probe-out $M/$tag-pika-warm-probe.csv 2>/dev/null | grep -vE '^[0-9]{4}/'
  sleep 5
  cap $TMPDIR/raw-burst -type flex -day 2026-11-22 -out $M/$tag-raw.csv -probe-out $M/$tag-raw-probe.csv 2>/dev/null | grep -vE '^[0-9]{4}/'
  docker stats --no-stream --format '{{.Name}} {{.MemUsage}} {{.CPUPerc}}' metricq-db-hta-s3-dummy-1
done
echo "== restore defaults $(date -u +%T)"
docker compose -f docker-compose-development.yml up -d --no-deps db-hta-s3-dummy >>$M/build.log 2>&1
for i in $(seq 300); do curl -sf 127.0.0.1:9092/readyz >/dev/null && break; sleep 2; done
curl -s 127.0.0.1:9092/metrics | grep -E 'parameter="(history_concurrency|s3_get_delay_seconds)"'
echo done
