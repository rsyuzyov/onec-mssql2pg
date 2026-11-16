# Обвязка сценария переезда

Порядок шагов и команды — [docs/migration.md](../docs/migration.md). Здесь — что где лежит и как передаются пароли.

## Пароли

Единый способ для всех скриптов — **переменные окружения процесса**. В параметрах, файлах рядом со скриптами
и в выводе паролей нет; имена пользователей передаются параметрами.

| переменная | кто читает | что |
| --- | --- | --- |
| `ONEC_IB_PWD` | `window/*.ps1`, `register-pg.ps1` | пароль пользователя информационной базы (`-IbUser`) |
| `ONEC_CLUSTER_PWD` | `window/*.ps1`, `register-pg.ps1` | пароль администратора кластера 1С, если задан `-ClusterUser` |
| `ONEC_DB_PWD` | `register-pg.ps1` | пароль пользователя PostgreSQL для новой регистрации базы (`-DbUser`) |
| `LOCAL_SQL`, `SOURCE_SQL`, `PG_USER`, `PG_PASSWORD` | `build-struct.ps1` | SQL Server заготовки и источника (`sqlserver://логин:пароль@сервер:1433`), PostgreSQL для `ibcmd` |
| `SQLCMDPASSWORD` | `window/cleanup-mssql.ps1` (сам `sqlcmd`) | пароль `-SqlUser` |
| `MSSQL_DSN`, `PG_DSN` | утилита, `window/win-pg.sh` | строки подключения утилиты |
| `PGPASSWORD` или `~/.pgpass` | `pg/*.sh`, `window/pg-cleanup.sh` при `PG_OS_USER=` | пароль PostgreSQL, если вход не через peer |

Задать на время сеанса так, чтобы пароль не попал в историю:

```powershell
# PowerShell 7
$env:ONEC_IB_PWD = Read-Host 'пароль пользователя базы' -MaskInput
# Windows PowerShell 5.1
$env:ONEC_IB_PWD = [Net.NetworkCredential]::new('', (Read-Host 'пароль пользователя базы' -AsSecureString)).Password
```

```bash
read -rs -p 'пароль PostgreSQL: ' pgPassword; echo
export PG_DSN="host=127.0.0.1 user=postgres dbname=wms sslmode=disable password=$pgPassword"; unset pgPassword
```

После окна — закрыть сеанс или `Remove-Item Env:ONEC_*`. ⚠️ `rac`, `sqlcmd`, `bcp` и `ibcmd` принимают пароли только
аргументами командной строки: пока процесс работает, их видят администраторы хоста в списке процессов.

`build-struct.ps1` и `register-pg.ps1` по-прежнему принимают и файл (`-EnvFile` key=value, `-SecretsFile` JSON —
второй удаляется сразу после чтения), если так удобнее доставлять секреты.

## Состав

| файл | где запускать | что делает |
| --- | --- | --- |
| `gen-schema-ddl.sql` | SQL Server источника | DDL таблиц и индексов `dbo` для заготовки |
| `build-struct.ps1` | Windows: SQL Server заготовки, `ibcmd`, `bcp` | база-структура в PostgreSQL в формате новой платформы, со служебными таблицами источника |
| `make-target.sh` | хост PostgreSQL, root | `create` — целевая база без индексов; `service` — заменить служебные таблицы целевой базы таблицами базы-структуры |
| `register-pg.ps1` | сервер 1С | сменить СУБД в регистрации базы; печатает прежнюю регистрацию (параметры отката) |
| `window/window-common.ps1` | — | общие функции скриптов окна: `rac`, кластер с администратором, поиск базы по имени в кластере |
| `window/win-deny.ps1` | сервер 1С | запрет входа и регламентных с кодом разрешения, прежние флаги — в файл, снятие сеансов; `-DryRun` — проверка без запрета |
| `window/win-kill.ps1` | сервер 1С | снять сеансы и соединения; оставшиеся служебные соединения — сигнал перезапустить агент 1С |
| `window/win-sessions.ps1` | сервер 1С | сеансы с текущим вызовом СУБД и pid процесса PostgreSQL (`db-proc-info`) |
| `window/win-pg.sh` | хост PostgreSQL, root | шаги окна в PostgreSQL: стоп цикла докатки, последний `delta`, служебные таблицы, таблицы без ключа, сверка |
| `window/win-check.ps1` | сервер 1С | проверки после смены СУБД: вход через COM с кодом разрешения, запросы, хранилища значений, веб-сервисы |
| `window/win-allow.ps1` | сервер 1С | вернуть прежние флаги запрета |
| `window/cleanup-mssql.ps1` | SQL Server источника | опись и уборка: CDC, сессия XE, заготовка, снимки |
| `window/pg-cleanup.sh` | хост PostgreSQL, root | опись и уборка: временные базы, временная роль, схема докатки |
| `pg/pg-sampler.sh`, `pg/pg-long.sh`, `pg/pg-query.sh` | хост PostgreSQL | наблюдение после переключения: долгие запросы, их текст |
| `pg/pg-dbnames.sh` | хост PostgreSQL | объект 1С по номеру таблицы (`_InfoRg5678` → guid объекта метаданных) |
| `pg-setup/pgpro-1c-setup.sh` | новый контейнер или ВМ Debian/Ubuntu, root | установка Postgres Pro для 1С с настройками под 1С |
| `pg-setup/drop-online-analyze.sh` | хост Postgres Pro, root | снять `online_analyze` |

Общие параметры скриптов окна: `-Infobase` — имя базы **в кластере 1С** (может отличаться от имени БД в СУБД),
`-RacPath` — `rac.exe` той же версии, что агент кластера, `-RasAddress` (`localhost:1545`), `-ClusterUser` —
администратор кластера, если он задан (без него `rac` отвечает «Администратор кластера не аутентифицирован»),
`-ClusterId` — если на RAS несколько кластеров (по умолчанию первый).

Скрипты PostgreSQL: `PSQL` — путь к `psql` (например `/opt/pgpro/1c-18/bin/psql`), `PG_OS_USER` — от кого
запускать `psql` через peer (по умолчанию `postgres`, нужен root); `PG_OS_USER=` — от текущего пользователя
с `PGHOST`/`PGUSER`/`PGPASSWORD`.

Временные файлы скриптов окна (`win-flags.txt` с прежними флагами) создаются рядом со скриптами — держите
скрипты в каталоге, закрытом от обычных пользователей хоста, и удалите его после переезда.
