#!/bin/bash
# pg-long.sh <база> [порог, с=3] — активные запросы дольше порога: pid, начало, секунды, ожидание, таблицы 1С из текста
# (_InfoRg123, _AccumRg45 …; имя объекта по номеру — pg-dbnames.sh), затем сводка сеансов по состояниям.
# Полный текст запроса — pg-query.sh <база> <pid>. Как запускать psql — pg-common.sh (PSQL, PG_OS_USER).
set -uo pipefail
source "$(dirname "$0")/pg-common.sh"
databaseName="$1"; thresholdSeconds="${2:-3}"
[[ "$thresholdSeconds" =~ ^[0-9]+$ ]] || { echo "порог — целое число секунд" >&2; exit 2; }
psqlRun -At -F ' | ' -d "$databaseName" <<SQL
select pid, to_char(query_start, 'HH24:MI:SS'), round(extract(epoch from now() - query_start)),
  coalesce(wait_event_type || ':' || wait_event, '-'), left(regexp_replace(query, '\s+', ' ', 'g'), 40),
  (select string_agg(distinct tableMatch[1], ',') from regexp_matches(query, '(?:FROM|JOIN)\s+(_[A-Za-z]+\d+[A-Za-z0-9_]*)', 'gi') as tableMatch)
from pg_stat_activity
where datname = current_database() and state = 'active' and backend_type = 'client backend'
  and pid <> pg_backend_pid() and now() - query_start > interval '$thresholdSeconds seconds'
order by 3 desc;
select 'сеансов ' || state || ': ' || count(*) from pg_stat_activity
where datname = current_database() and backend_type = 'client backend' group by state order by 1;
SQL
