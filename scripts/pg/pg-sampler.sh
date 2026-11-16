#!/bin/bash
# pg-sampler.sh <база> [замеров=30] [порог, с=3] — раз в 3 с: сколько активных запросов дольше порога, самый долгий
# активный, число клиентских сеансов; в конце — итог. Первое наблюдение после переключения: «долгих 0» — хорошо.
# Как запускать psql — scripts/pg/pg-common.sh (PSQL, PG_OS_USER).
set -uo pipefail
source "$(dirname "$0")/pg-common.sh"
databaseName="$1"; sampleCount="${2:-30}"; thresholdSeconds="${3:-3}"
[[ "$thresholdSeconds" =~ ^[0-9]+$ ]] || { echo "порог — целое число секунд" >&2; exit 2; }
for sampleNumber in $(seq 1 "$sampleCount"); do
  sampleLine=$(psqlRun -At -F ' ' -d "$databaseName" -c "select count(*) filter (where state = 'active' and now() - query_start > interval '$thresholdSeconds seconds'),
      coalesce(max(extract(epoch from now() - query_start)) filter (where state = 'active')::int, 0), count(*)
    from pg_stat_activity where datname = current_database() and backend_type = 'client backend' and pid <> pg_backend_pid()")
  echo "$(date +%T) $sampleLine"
  [ "$sampleNumber" -lt "$sampleCount" ] && sleep 3
done | awk -v threshold="$thresholdSeconds" '{ print $1, "долгих", $2, "самый долгий", $3 " с", "сеансов", $4; longCount += ($2 > 0); if ($3 > maxSeconds) maxSeconds = $3; if ($4 > maxSessions) maxSessions = $4 }
  END { print "итог: замеров " NR ", с долгими (>" threshold " с) " longCount ", самый долгий активный " maxSeconds " с, сеансов до " maxSessions }'
