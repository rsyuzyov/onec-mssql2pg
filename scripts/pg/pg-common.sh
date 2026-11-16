# Общее для скриптов диагностики: как запускать psql. Подключается через source.
#   PSQL        — путь к psql (по умолчанию psql из PATH), например /opt/pgpro/1c-18/bin/psql;
#   PG_OS_USER  — пользователь ОС, от которого psql идет через peer (по умолчанию postgres, нужен root);
#                 пусто (PG_OS_USER=) — psql от текущего пользователя с переменными libpq: PGHOST, PGPORT, PGUSER,
#                 пароль — PGPASSWORD или ~/.pgpass.
psqlBin="${PSQL:-psql}"
pgOsUser="${PG_OS_USER-postgres}"
psqlRun() {
  if [ -n "$pgOsUser" ] && [ "$(id -un)" != "$pgOsUser" ]; then
    runuser -u "$pgOsUser" -- "$psqlBin" -X "$@"
  else
    "$psqlBin" -X "$@"
  fi
}
