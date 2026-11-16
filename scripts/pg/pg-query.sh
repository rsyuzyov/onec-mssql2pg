#!/bin/bash
# pg-query.sh <база> <pid> — полный текст запроса процесса PostgreSQL, длительность, состояние и ожидание.
# pid берется из pg-long.sh или из db-proc-info сеанса 1С (scripts/window/win-sessions.ps1).
# Как запускать psql — pg-common.sh (PSQL, PG_OS_USER).
set -uo pipefail
source "$(dirname "$0")/pg-common.sh"
databaseName="$1"; backendPid="$2"
[[ "$backendPid" =~ ^[0-9]+$ ]] || { echo "pid — число" >&2; exit 2; }
psqlRun -At -d "$databaseName" -c "select round(extract(epoch from now() - query_start)) || ' с, ' || state || ', ожидание '
    || coalesce(wait_event_type || ':' || wait_event, '-') || E'\n' || query
  from pg_stat_activity where pid = $backendPid"
