#!/bin/bash
# drop-online-analyze.sh check|apply — на хосте Postgres Pro (от root): выключить online_analyze сразу
# (online_analyze.enable = off + pg_reload_conf) и убрать его из shared_preload_libraries к следующему перезапуску.
# check — только показать, что будет. Перед apply проверяет, что остальные библиотеки списка есть на диске
# (иначе сервер не стартует после перезапуска). После apply в pg_file_settings у shared_preload_libraries
# «setting could not be applied» — это «ждет перезапуска», не ошибка.
# Postgres Pro не рекомендует online_analyze с современными версиями 1С (документация, раздел online_analyze).
set -u
runMode="${1:-check}"
serviceName=$(systemctl list-units --type=service --state=running --no-legend 'postgrespro-*' | awk '{print $1}' | head -1)
[ -z "$serviceName" ] && { echo "$(hostname): Postgres Pro не запущен"; exit 0; }
pgVersion=${serviceName#postgrespro-}; pgVersion=${pgVersion%.service}
psqlRun() { runuser -u postgres -- "/opt/pgpro/$pgVersion/bin/psql" -XAtq -v ON_ERROR_STOP=1 "$@"; }
currentList=$(psqlRun -c "show shared_preload_libraries")
newList=$(echo "$currentList" | tr ',' '\n' | sed 's/^ *//; s/ *$//' | grep -v -x 'online_analyze' | grep -v '^$' | paste -sd, -)
quotedList=$(echo "$newList" | tr ',' '\n' | sed "s/^/'/; s/\$/'/" | paste -sd, -)
libraryDir=$(runuser -u postgres -- "/opt/pgpro/$pgVersion/bin/pg_config" --pkglibdir 2>/dev/null || echo "/opt/pgpro/$pgVersion/lib")
missingLibraries=$(for libraryName in $(echo "$newList" | tr ',' ' '); do [ -f "$libraryDir/$libraryName.so" ] || echo "$libraryName"; done)
echo "$(hostname) $pgVersion | было: $currentList | станет: ${newList:-<пусто>} | enable=$(psqlRun -c "select coalesce((select setting from pg_settings where name = 'online_analyze.enable'), '-')") | нет файлов: ${missingLibraries:-нет}"
[ "$runMode" = apply ] || exit 0
[ -n "$missingLibraries" ] && { echo "СТОП: нет библиотек $missingLibraries"; exit 1; }
if echo "$currentList" | grep -qw online_analyze; then
  psqlRun -c "alter system set online_analyze.enable = off" -c "select pg_reload_conf()" >/dev/null
  if [ -n "$newList" ]; then psqlRun -c "alter system set shared_preload_libraries = $quotedList" >/dev/null; else psqlRun -c "alter system set shared_preload_libraries = ''" >/dev/null; fi
  psqlRun -c "select pg_reload_conf()" >/dev/null; sleep 1
fi
echo "  после: enable=$(psqlRun -c "select setting from pg_settings where name = 'online_analyze.enable'") | auto.conf: $(grep -E '^shared_preload_libraries' "$(psqlRun -c 'show data_directory')/postgresql.auto.conf") | ошибки pg_file_settings: $(psqlRun -c "select coalesce(string_agg(name || ': ' || error, '; '), 'нет') from pg_file_settings where error is not null")"
