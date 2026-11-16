#!/bin/bash
# win-pg.sh <целевая база PG> <база служебных таблиц окна> <регулярка -exclude> — окно, шаги на хосте PostgreSQL.
# Запускать от root (make-target.sh работает через runuser postgres) после запрета работы в базе и после того,
# как build-struct.ps1 построил базу служебных таблиц на момент запрета (обычно <база>_win):
#   1) остановить цикл докатки (delta -loop) этой базы;
#   2) последний delta;
#   3) служебные таблицы из базы окна (make-target.sh service);
#   4) таблицы без уникального ключа — целиком, с очисткой (copy -nokey -truncate);
#   5) сверка числа строк (verify-counts, вместе со служебными — в том числе число строк binarydata);
#   6) по BINARYDATA_CHECK=1 — выборочная проверка ссылок на блочное хранилище (verify-binarydata). Она читает
#      колонки-хранилища и на большой базе идет минуты, поэтому по умолчанию выключена: ее место — до окна, после заливки.
# Подключения — переменные окружения, как у утилиты: MSSQL_DSN (живая база-источник, не снимок) и PG_DSN (целевая база).
# Пароли в них не печатаются. Пример:
#   export MSSQL_DSN='sqlserver://<логин>:<пароль в URL-кодировке>@192.0.2.20:1433?database=wms&encrypt=disable&packet+size=32767'
#   export PG_DSN='host=127.0.0.1 user=postgres dbname=wms sslmode=disable password=<пароль>'
#   ./win-pg.sh wms wms_win '^(_yearoffset|[^_].*|_accumrgt1234)$'
# Необязательные переменные: TOOL (путь к onec-mssql2pg, по умолчанию рядом со скриптом или в PATH),
# MAKE_TARGET (путь к make-target.sh), WORKERS (4), BINARYDATA_CHECK (0), PG_BIN (каталог psql/pg_dump, например /opt/pgpro/1c-18/bin).
set -uo pipefail
targetDb="$1"; windowStructDb="$2"; excludeRegex="$3"
scriptDir=$(cd "$(dirname "$0")" && pwd)
toolPath="${TOOL:-$scriptDir/onec-mssql2pg}"; [ -x "$toolPath" ] || toolPath=$(command -v onec-mssql2pg || true)
makeTarget="${MAKE_TARGET:-$scriptDir/../make-target.sh}"
workerCount="${WORKERS:-4}"
[ -n "${PG_BIN:-}" ] && export PATH="$PG_BIN:$PATH"
[ -x "$toolPath" ] || { echo "не найден onec-mssql2pg (TOOL)" >&2; exit 2; }
[ -n "${MSSQL_DSN:-}" ] && [ -n "${PG_DSN:-}" ] || { echo "нужны MSSQL_DSN и PG_DSN" >&2; exit 2; }
case "$PG_DSN" in *"dbname=$targetDb"*) ;; *) echo "PG_DSN указывает не на $targetDb" >&2; exit 2 ;; esac
failedSteps=0
stepStart() { echo "$(date +%T) == $1"; }
stepResult() { if [ "$1" -ne 0 ]; then echo "  ОШИБКА (код $1)"; failedSteps=$((failedSteps + 1)); fi; }

stepStart "стоп цикла докатки"
# Не pkill -f: шаблон совпадет и с командной строкой оболочки, которая его запускает. Ищем процесс утилиты
# с аргументами «-mode delta» по /proc и снимаем по PID.
for processId in $(pgrep -x "$(basename "$toolPath" | cut -c1-15)" || true); do
  commandLine=$(tr '\0' ' ' < "/proc/$processId/cmdline" 2>/dev/null)
  case "$commandLine" in *"-mode delta"*) echo "  PID $processId: $commandLine"; kill "$processId" ;; esac
done
sleep 2

stepStart "последний delta"
"$toolPath" -mode delta -workers "$workerCount" -exclude "$excludeRegex" 2>&1 | tail -3; stepResult "${PIPESTATUS[0]}"

stepStart "служебные таблицы из $windowStructDb"
"$makeTarget" service "$windowStructDb" "$targetDb" 2>&1 | tail -3; stepResult "${PIPESTATUS[0]}"

stepStart "таблицы без уникального ключа"
"$toolPath" -mode copy -nokey -truncate -workers "$workerCount" -exclude "$excludeRegex" 2>&1 | tail -3; stepResult "${PIPESTATUS[0]}"

stepStart "сверка числа строк"
"$toolPath" -mode verify-counts -workers "$workerCount" -exclude "$excludeRegex" 2>&1 |
  grep -E "РАСХОЖДЕНИЕ|служебные|сверка числа строк|ошибк" | tail -20; stepResult "${PIPESTATUS[0]}"

if [ "${BINARYDATA_CHECK:-0}" = 1 ]; then
  stepStart "блочное хранилище"
  "$toolPath" -mode verify-binarydata -workers "$workerCount" -sample-timeout 10 -exclude "$excludeRegex" 2>&1 |
    grep -E "РАСХОЖДЕНИЕ|ВНИМАНИЕ|блочное хранилище|ссылки|ключ" | tail -12; stepResult "${PIPESTATUS[0]}"
fi

stepStart "готово, шагов с ошибкой: $failedSteps"
[ "$failedSteps" -eq 0 ]
