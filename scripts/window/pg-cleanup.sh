#!/bin/bash
# pg-cleanup.sh inventory|apply [-d <временная база>]... [-r <временная роль>] [-s <целевая база>]
# Уборка на хосте PostgreSQL после переезда. Без apply — только опись, ничего не меняет.
#   -d  база-структура и база окна (build-struct), удаляются целиком — только явно перечисленные;
#   -r  временная роль заливки: ее объекты передаются postgres (REASSIGN OWNED), затем снимаются ее права и сама роль;
#   -s  целевая база: удалить схему onec_mssql2pg (отметки LSN докатки) — после cdc-disable, когда докатка не нужна.
#   ./pg-cleanup.sh inventory -d wms_struct -d wms_win -r migrator -s wms
#   ./pg-cleanup.sh apply -d wms_struct -d wms_win -r migrator -s wms
# Подключение: от root через runuser к PG_OS_USER (postgres); PG_OS_USER= (пусто) — от текущего пользователя
# с переменными libpq (PGHOST, PGUSER, PGPASSWORD). PSQL — путь к psql (по умолчанию из PATH).
set -uo pipefail
runMode="${1:-inventory}"; shift || true
tempDatabases=(); tempRole=""; targetDb=""
while getopts "d:r:s:" optionName; do
  case "$optionName" in
    d) tempDatabases+=("$OPTARG") ;;
    r) tempRole="$OPTARG" ;;
    s) targetDb="$OPTARG" ;;
    *) echo "usage: $0 inventory|apply [-d база]... [-r роль] [-s целевая база]" >&2; exit 2 ;;
  esac
done
for objectName in "${tempDatabases[@]}" "$tempRole" "$targetDb"; do
  [[ -z "$objectName" || "$objectName" =~ ^[A-Za-z0-9_.-]+$ ]] || { echo "недопустимое имя: $objectName" >&2; exit 2; }
done
psqlBin="${PSQL:-psql}"; osUser="${PG_OS_USER-postgres}"
psqlRun() { if [ -n "$osUser" ]; then runuser -u "$osUser" -- "$psqlBin" -XAt -v ON_ERROR_STOP=1 "$@"; else "$psqlBin" -XAt -v ON_ERROR_STOP=1 "$@"; fi; }

echo "== базы"; psqlRun -d postgres -F ' | ' -c "select datname, pg_get_userbyid(datdba), pg_size_pretty(pg_database_size(oid)) from pg_database where not datistemplate order by 1"
echo "== роли"; psqlRun -d postgres -F ' | ' -c "select rolname, rolsuper, rolcanlogin from pg_roles where rolname !~ '^pg_' order by 1"
if [ -n "$tempRole" ]; then
  for databaseName in $(psqlRun -d postgres -c "select datname from pg_database where not datistemplate and datallowconn"); do
    echo "== объектов роли $tempRole в $databaseName: $(psqlRun -d "$databaseName" -c "select count(*) from pg_class where pg_get_userbyid(relowner) = '$tempRole'")"
  done
fi
[ -n "$targetDb" ] && echo "== схема onec_mssql2pg в $targetDb: $(psqlRun -d "$targetDb" -c "select count(*) from pg_namespace where nspname = 'onec_mssql2pg'")"
echo "== процессы утилиты и диагностики"; pgrep -fa "onec-mssql2pg|pg-sampler" | grep -v pgrep || echo "нет"
[ "$runMode" = apply ] || { echo "опись готова; убрать — apply"; exit 0; }

for databaseName in "${tempDatabases[@]}"; do
  psqlRun -d postgres -c "drop database if exists \"$databaseName\" with (force)" && echo "база $databaseName удалена (если была)"
done
if [ -n "$targetDb" ]; then
  psqlRun -d "$targetDb" -c "drop schema if exists onec_mssql2pg cascade" && echo "схема onec_mssql2pg в $targetDb удалена"
fi
if [ -n "$tempRole" ] && [ "$(psqlRun -d postgres -c "select count(*) from pg_roles where rolname = '$tempRole'")" = "1" ]; then
  for databaseName in $(psqlRun -d postgres -c "select datname from pg_database where not datistemplate and datallowconn"); do
    psqlRun -d "$databaseName" -c "reassign owned by \"$tempRole\" to postgres" -c "drop owned by \"$tempRole\"" >/dev/null &&
      echo "объекты $tempRole в $databaseName переданы postgres, права сняты"
  done
  psqlRun -d postgres -c "drop role \"$tempRole\"" && echo "роль $tempRole удалена"
fi
echo "== базы после"; psqlRun -d postgres -c "select datname from pg_database where not datistemplate order by 1"
