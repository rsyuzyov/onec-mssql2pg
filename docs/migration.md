# Переезд базы 1С с MS SQL на PostgreSQL: пошаговая инструкция

Порядок прошел генеральную репетицию и несколько боевых переездов складских баз (платформа 8.3.18 и 8.5 на
источнике, 8.5 на цели, MS SQL Server 2017 и 2022, Postgres Pro 1c-18). Времена в скобках — оттуда.

Имена в примерах — заглушки, замените своими:

| что | в примерах |
| --- | --- |
| база 1С в кластере (`-Infobase`, имя в консоли кластера) | `wms` |
| база MS SQL источника и целевая база PostgreSQL | `wms` (имена могут не совпадать с именем в кластере) |
| SQL Server источника | `192.0.2.20` |
| сервер PostgreSQL | `192.0.2.10` |
| сервер 1С, где база зарегистрирована | `<сервер 1С>` |
| `rac.exe` и `ibcmd.exe` новой платформы | `C:\Program Files\1cv8\8.5.1.1529\bin\…` |
| регистр с отключенными итогами, итоги которого не переносим | `_AccumRgT1234` |

Где что запускается:

- **Windows-хост с SQL Server** (обычно сам сервер источника или его соседи): `build-struct.ps1` — нужен SQL Server для
  пустой заготовки, `bcp`/`sqlcmd` и `ibcmd` новой платформы. Сюда же — утилита для заливки своей доли.
- **Хост PostgreSQL**: `make-target.sh`, `win-pg.sh`, диагностика `scripts/pg/`, утилита для второй доли заливки,
  индексов и докатки (ей нужен доступ к SQL Server источника по TCP 1433).
- **Сервер 1С**: скрипты `scripts/window/*.ps1` и `register-pg.ps1` — нужен `rac` той же версии, что агент кластера,
  для проверок — COM-коннектор.

Пароли — только переменными окружения, см. [scripts/README.md](../scripts/README.md#пароли). Подключения утилиты —
`MSSQL_DSN` и `PG_DSN`, в примерах ниже они уже заданы:

```bash
export MSSQL_DSN='sqlserver://<логин>:<пароль в URL-кодировке>@192.0.2.20:1433?database=wms&encrypt=disable&packet+size=32767'
export PG_DSN='host=192.0.2.10 user=postgres dbname=wms sslmode=disable password=<пароль>'
# таблицы данных; служебные переносит ibcmd, итоги без использования не переносим
export EXCLUDE='^(_yearoffset|[^_].*|_accumrgt1234)$'
```

На Windows те же переменные: `$env:MSSQL_DSN = '…'`, `$env:EXCLUDE = '^(_yearoffset|[^_].*|_accumrgt1234)$'`.

## Сколько это занимает

| база | заливка | индексы | окно |
| --- | --- | --- | --- |
| 3,27 млрд строк (репетиция; таблицу итогов не переносили) | 23 мин, два хоста | 26 мин | ~7,5 мин |
| 0,41 млрд строк | 7 мин, один хост, 10 потоков | 5 мин | 4 мин 39 с |
| 0,62 млрд строк | 22 мин, один хост, 10 потоков | 12 мин | 5 мин 01 с |
| 3,74 млрд строк, ~760 ГБ в MS SQL (~1,4 ТБ в PG с индексами) | 41 мин, два хоста (10 + 8 потоков, ~1,3 млн строк/с) | 37 мин, 10 потоков | 26 мин вместо 15 — см. шаг 9 |
| 0,24 млрд строк, PostgreSQL общий с боевыми базами (без `prepare`) | 12 мин, 6 потоков | 9 мин, 3 потока | — |

Окно растягивают не данные, а площадка: кластер 1С с администратором, у которого скрипты запрета не передали
пароль, и служебные соединения, из-за которых не прошла смена СУБД, — до перезапуска агента 1С.

---

## Шаг 1. Проверки источника (за несколько дней)

1. **Имя SQL Server совпадает с именем машины.** Иначе CDC не включится ни на одной таблице: задания агента SQL для
   захвата не создаются (ошибка 14234 «недопустимый @srv» через 22832).
   ```sql
   SELECT @@SERVERNAME AS server_name, SERVERPROPERTY('MachineName') AS machine_name;
   -- различаются (машину переименовали после установки SQL Server):
   EXEC sp_dropserver '<старое имя>'; EXEC sp_addserver '<имя машины>', 'local';
   -- и перезапустить службу SQL Server (секунды простоя)
   ```
2. **Агент SQL Server запущен** и стартует автоматически: CDC захватывает изменения его заданиями.
   ```sql
   SELECT servicename, status_desc, startup_type_desc FROM sys.dm_server_services;
   ```
3. **Редакция** — для снимка базы (`CREATE DATABASE … AS SNAPSHOT`, шаг 5) нужна Enterprise или Developer.
   Заливка из живой базы без снимка не проверялась.
   ```sql
   SELECT SERVERPROPERTY('Edition'), SERVERPROPERTY('ProductVersion');
   ```
4. **Версия платформы.** Если вместе с СУБД меняется платформа (8.3.18 с PostgreSQL 18 не работает), проверить, что
   новая открывает базу: временные службы агента и RAS новой версии на свободных портах рядом с рабочим
   кластером, `rac infobase create` для существующей базы без создания БД и с `--scheduled-jobs-deny=on`, вход через
   COM-коннектор новой версии, пара запросов. Снять — остановить службы и удалить каталог временного кластера.
5. **Служебные таблицы и `BinaryData`.** У базы, которая уже работает на 8.5, среди служебных таблиц может быть
   `BinaryData` — блочное хранилище двоичных данных. Без нее в PostgreSQL падает все, что читает хранилища
   значений («Ошибка блочного хранения двоичных данных»): у одной из баз ТСД и фоновые задания падали 20 минут после
   разрешения работы, пока не нашли причину, и базу закрывали второй раз. `build-struct.ps1` берет список служебных таблиц из
   источника, а `verify-counts` и `verify-binarydata` это проверяют.
   ```sql
   SELECT name FROM sys.tables WHERE schema_id = SCHEMA_ID('dbo') AND is_ms_shipped = 0 AND name NOT LIKE '[_]%' ORDER BY name;
   ```
6. **Итоги, которые не нужно переносить.** Самые большие таблицы базы часто — итоги регистров накопления
   (`_AccumRgT<номер>`). Если у регистра итоги не используются (в таблице настроек `_AccumRgOpt<номер>` поле
   `_UseTotals` = 0), их таблицу можно исключить из переноса — добавить в `EXCLUDE`. У одной базы так ушли 300 ГБ
   из 760. Движения регистра переносятся как обычно. Список таблиц по объему:
   ```sql
   SELECT TOP 20 t.name, SUM(p.rows) AS rows_count, SUM(a.total_pages) * 8 / 1024 AS size_mb
   FROM sys.tables t JOIN sys.partitions p ON p.object_id = t.object_id AND p.index_id IN (0, 1)
   JOIN sys.allocation_units a ON a.container_id = p.partition_id
   GROUP BY t.name ORDER BY size_mb DESC;
   ```
7. **Платформа не делает `TRUNCATE`.** На таблице с CDC `TRUNCATE` запрещен. Сессия Extended Events на час
   штатной работы (каталог — закрытый от пользователей, у службы SQL Server — право записи):
   ```sql
   CREATE EVENT SESSION truncate_watch ON SERVER
   ADD EVENT sqlserver.sql_statement_completed (WHERE sqlserver.database_name = N'wms' AND sqlserver.like_i_sql_unicode_string(statement, N'%TRUNCATE TABLE%')),
   ADD EVENT sqlserver.sp_statement_completed (WHERE sqlserver.database_name = N'wms' AND sqlserver.like_i_sql_unicode_string(statement, N'%TRUNCATE TABLE%')),
   ADD EVENT sqlserver.sql_batch_completed (WHERE sqlserver.database_name = N'wms' AND sqlserver.like_i_sql_unicode_string(batch_text, N'%TRUNCATE TABLE%')),
   ADD EVENT sqlserver.rpc_completed (WHERE sqlserver.database_name = N'wms' AND sqlserver.like_i_sql_unicode_string(statement, N'%TRUNCATE TABLE%'))
   ADD TARGET package0.event_file (SET filename = N'C:\temp\migration\xe\truncate_watch.xel');
   ALTER EVENT SESSION truncate_watch ON SERVER STATE = START;
   -- через час: события без «#» (временные таблицы tempdb не мешают)
   SELECT CAST(event_data AS xml) FROM sys.fn_xe_file_target_read_file(N'C:\temp\migration\xe\truncate_watch*.xel', NULL, NULL, NULL);
   ```
   ⚠️ Ловите и `sql_batch_completed`: одного `sql_statement_completed` не хватило даже на контрольный запрос.
   Платформа 8.3.18 за час штатной работы складской базы не сделала ни одного `TRUNCATE` таблиц данных.
8. **Заморозить конфигурацию** до переезда: структура таблиц берется заранее. Пользователей, расширения и прочие
   служебные данные замораживать не нужно — служебные таблицы переносятся в окне.

## Шаг 2. Целевой PostgreSQL

1. **Установка.** Для нового контейнера или ВМ Debian/Ubuntu — `scripts/pg-setup/pgpro-1c-setup.sh` (локаль ru_RU.UTF-8
   до установки, Postgres Pro для 1С официальным скриптом репозитория, `plantuner`, `pg_hba` для подсети серверов 1С):
   ```bash
   ./pgpro-1c-setup.sh 192.0.2.0/24 8GB 24GB Europe/Moscow 1c-18
   runuser -u postgres -- /opt/pgpro/1c-18/bin/psql -c '\password postgres'
   ```
   `online_analyze` не включайте: Postgres Pro не рекомендует его с современными версиями 1С. На уже работающем
   сервере снять — `scripts/pg-setup/drop-online-analyze.sh check`, затем `apply`.
2. **Режим заливки** — только если на этом PostgreSQL нет боевых баз. `prepare` ставит `wal_level=minimal`,
   `max_wal_senders=0`, выключает `fsync`, `full_page_writes` и автоочистку, прежние значения пишет в `-state`:
   ```bash
   onec-mssql2pg -mode prepare -state /root/migration/pg-state.json -restart-cmd 'systemctl restart postgrespro-1c-18'
   ```
   До `restore` база не защищена от сбоя питания — при сбое ее просто льют заново. `-safe` оставляет `fsync` и
   `full_page_writes`. Сервер общий с боевыми базами — `prepare` не запускать (перезапуск и `fsync=off` заденут
   соседей): заливка идет при `wal_level=replica` без схождения частей в один `COPY` и медленнее, а повторный
   `copy -nokey` — только с `-truncate`.

## Шаг 3. Заготовка структуры (1–2 мин)

1. **База-структура** — пустая база в PostgreSQL, построенная `ibcmd` новой платформы по структуре и служебным
   таблицам источника. На Windows-хосте с SQL Server:
   ```powershell
   $env:LOCAL_SQL = 'sqlserver://<логин>:<пароль>@localhost:1433'      # SQL Server для заготовки
   $env:SOURCE_SQL = 'sqlserver://<логин>:<пароль>@192.0.2.20:1433'    # источник, только чтение
   $env:PG_USER = 'postgres'; $env:PG_PASSWORD = '<пароль>'
   .\scripts\build-struct.ps1 -SourceDb wms -TargetPg wms_struct -PgServer 192.0.2.10 -SchemaDb wms_schema `
       -IbcmdPath 'C:\Program Files\1cv8\8.5.1.1529\bin\ibcmd.exe'
   ```
   Скрипт печатает список служебных таблиц: проверьте, что `BinaryData` там есть, если она есть в источнике.
   Посторонние таблицы (журнал обслуживания и т.п.) `ibcmd` не переносит. Старые `sqlcmd`/`bcp` — `-SqlToolsDir`.
   ⚠️ Таблица `ConfigSave` с записями — в базе загружена, но не применена конфигурация. Переносу не мешает, но
   выясните до окна, чья она.
2. **Целевая база** — таблицы без индексов и служебные таблицы (секунды). На хосте PostgreSQL от root:
   ```bash
   ./scripts/make-target.sh create wms_struct wms
   runuser -u postgres -- /opt/pgpro/1c-18/bin/pg_dump -s --section=post-data -d wms_struct > /root/migration/post-data.sql
   ```
3. **Снимок структуры для проверки перед окном**: сохранить вывод `plan` — строки «структура:» перечисляют таблицы
   и колонки, которые есть только с одной стороны (у PostgreSQL-платформы есть свои служебные таблицы):
   ```bash
   onec-mssql2pg -mode plan -exclude "$EXCLUDE" 2>&1 | grep 'структура:' > /root/migration/structure-before.txt
   ```

## Шаг 4. CDC на источнике (~5 мин на 1500 таблиц)

```bash
onec-mssql2pg -mode cdc-enable -exclude "$EXCLUDE"
```

- Включает CDC в базе и на каждой таблице с уникальным ключом. `sp_cdc_enable_table` берет блокировку схемы таблицы:
  ожидание ограничено `-lock-timeout` (2 с), таблица, которую сейчас не взять, откладывается на следующий круг
  (`-rounds 20`). Иначе один долгий запрос на таблице ставит в очередь за собой все запросы приложения.
- Заодно ставит на сервере `max text repl size = -1` и печатает «было/стало». Пока на таблице CDC, запись большого
  объекта длиннее этого предела (по умолчанию 65536 байт) падает у пользователя с ошибкой 7139 «Длина данных больших
  объектов (…) для репликации превышает заданный максимум» — у 1С так падает, например, сохранение настроек формы.
  `cdc-disable` значение не возвращает: без CDC оно ни на что не влияет.
- Первые ошибки печатаются сразу; не включились первые 20 таблиц подряд — остановка: причина системная (шаг 1.1–1.2).
- Таблицы без уникального ключа CDC не докатывает — их переливают целиком в окне (`-nokey`).

## Шаг 5. Заливка и индексы

1. **Снимок источника** сразу после `cdc-enable` (секунды). Все файлы данных базы — в `ON (…)`:
   ```sql
   SELECT name, physical_name FROM sys.master_files WHERE database_id = DB_ID('wms') AND type = 0;
   CREATE DATABASE wms_snap ON (NAME = <логическое имя>, FILENAME = 'D:\Data\wms_snap.ss') AS SNAPSHOT OF wms;
   ```
   ⚠️ Снимок читается с тех же дисков, что и боевая база, и copy-on-write нагружает бой — удалите его сразу после заливки.
2. **Заливка из снимка**, на двух хостах долями (`MSSQL_DSN` — с `database=wms_snap`):
   ```bash
   # Windows-хост
   onec-mssql2pg -mode copy -phase load -shard 1/2 -workers 10 -split-rows 15000000 -split-mb 4096 -exclude "$EXCLUDE"
   # хост PostgreSQL
   onec-mssql2pg -mode copy -phase load -shard 2/2 -workers 8 -split-rows 15000000 -split-mb 4096 -exclude "$EXCLUDE"
   ```
   Если на хосте есть `bcp` (mssql-tools18, путь — `-bcp`) и в `MSSQL_DSN` SQL-логин, чтение идет через `bcp`
   (`-reader auto` по умолчанию; нет `bcp` — драйвером, строка в журнале): процессора на строку на ~40 % меньше, а сам
   процесс утилиты тратит в 4 раза меньше (README, «`copy -reader`»). Время это сокращает, только если упирались в
   процессор: на сети 1 Гбит/с потолок прямой заливки — ~115 МБ/с при любом чтении.
   **Сеть 1–2 Гбит/с и у источника есть запас процессора** — читатель у источника со сжатием (README, «`serve` и
   `copy -relay`»): на хосте MS SQL `onec-mssql2pg -mode serve -listen <адрес>:<порт> -relay-allow <адрес PG>`,
   на хосте PostgreSQL та же команда заливки с `-relay <адрес>:<порт>`; `RELAY_TOKEN` — общий токен в окружении
   обоих. Таблицы 1С сжимаются в 3–30 раз (две крупнейшие таблицы складской базы — ×5,4), сеть перестает быть
   пределом; 4 потока — на треть быстрее прямой заливки, нагрузка переезжает на процессор источника (около ядра
   на поток). Порт читателя — открыть в брандмауэре источника для адреса PG, после заливки закрыть. Со снимком
   (`database=wms_snap`) читатель работает так же — DSN у него свой.
   **Параметры по ресурсам** — `onec-mssql2pg -mode plan -profile <профиль> -exclude "$EXCLUDE" -plan-json plan.json`
   (опись и пробный замер только на чтение, ~30–60 с; README, «`plan` и `copy -profile`»), затем та же команда
   заливки с `-profile <профиль> -plan-file plan.json`. Днем рядом с боем — `gentle` (≤ 25 % свободного ЦП источника,
   ≤ 40 % канала, `MAXDOP 1`, низкий приоритет `bcp`), вечером — `balanced`, в окне — `max`. Явные `-workers`,
   `-compress`, `-net-limit` важнее профиля. Предупреждение «источник общий с другой нагрузкой» — повод лить из
   снимка или реплики.
   Нагрузку по ходу держит `-autotune` (README, «`copy -autotune`»): потоки добавляются, пока растет скорость,
   и снимаются, когда ЦП источника выше предела профиля. Источник со сжатием занят почти целиком — сначала
   поднять ему vCPU на время заливки; нельзя — читатели-помощники рядом с источником, `-relay п1:порт,п2:порт`
   (README, «Несколько читателей»), но только если до них быстрый несжатый канал (та же нода гипервизора, 10 Гбит/с).
   Заливка падает на старте с ошибкой временного каталога — проверить `TMP`/`TEMP` сеанса или задать `-temp-dir`.
   Одного хоста хватает для баз до ~0,6 млрд строк. Хвост заливки — самые большие таблицы: части одной таблицы
   сходятся в один `COPY`, а один процесс PostgreSQL пишет 0,4–0,9 млн строк/с. Сильно фрагментированная таблица в
   MS SQL читается по ключу вразброс (`PAGEIOLATCH_SH`) — ее части идут медленнее остальных.
3. **Индексы** на хосте PostgreSQL (первичный ключ каждой таблицы первым):
   ```bash
   onec-mssql2pg -mode ddl -ddl /root/migration/post-data.sql -workers 10
   ```
4. **Снимок источника удалить**: `DROP DATABASE wms_snap`.
5. **Сверка** до окна — `onec-mssql2pg -mode verify-counts -exclude "$EXCLUDE"` (MS SQL — живая база: расхождения
   на изменяемых таблицах до докатки ожидаемы) и `onec-mssql2pg -mode verify-binarydata -exclude "$EXCLUDE"` —
   выборочная проверка ссылок полей-хранилищ на блочное хранилище; читает колонки-хранилища, поэтому до окна.

## Шаг 6. Restore и ANALYZE

Если между заливкой и окном больше нескольких часов, вернуть PostgreSQL в обычный режим сразу, не дожидаясь окна:
докатка работает и при обычных настройках, а окно становится короче.

```bash
onec-mssql2pg -mode restore -state /root/migration/pg-state.json -restart-cmd 'systemctl restart postgrespro-1c-18'
runuser -u postgres -- /opt/pgpro/1c-18/bin/vacuumdb --analyze-only --jobs=16 -d wms      # 1–2 мин на 16 потоках
```

`restore` возвращает настройки, включает автоочистку таблиц, делает `checkpoint` и `sync` ОС: файлы, записанные при
`fsync=off`, PostgreSQL сам не досинхронизирует. `prepare` не запускали — шаг пропустить, `ANALYZE` все равно нужен.

## Шаг 7. Докатка циклом до окна

На хосте PostgreSQL, `MSSQL_DSN` — на живую базу (`database=wms`):

```bash
nohup onec-mssql2pg -mode delta -loop 60 -workers 4 -exclude "$EXCLUDE" >> /root/migration/delta.log 2>&1 &
```

Первый проход догоняет изменения за время заливки (430 тыс. изменений за 6,8 с), дальше — секунды раз в минуту.
Повтор безопасен: изменения применяются вместе с отметкой LSN одной транзакцией.

## Шаг 8. Проверка перед окном (за час)

1. Докатка жива: в `delta.log` свежие проходы без ошибок.
2. **Структура не менялась** с шага 3 (никто не обновил конфигурацию):
   ```bash
   onec-mssql2pg -mode plan -exclude "$EXCLUDE" 2>&1 | grep 'структура:' | diff /root/migration/structure-before.txt - && echo 'структура та же'
   onec-mssql2pg -mode verify-counts -only '^$'    # только служебные: config должна совпасть, v8users/params могут отличаться — их обновит окно
   ```
   Изменилась конфигурация — заготовка (шаг 3) и заливка измененных таблиц заново.
3. **Сухой прогон скриптов окна на этом сервере 1С** — проверяет `rac`, администратора кластера, имя базы в кластере
   и пароли, ничего не меняя:
   ```powershell
   $env:ONEC_IB_PWD = Read-Host 'пароль пользователя базы' -MaskInput
   $env:ONEC_CLUSTER_PWD = Read-Host 'пароль администратора кластера' -MaskInput   # если кластер с администратором
   $env:ONEC_DB_PWD = Read-Host 'пароль postgres' -MaskInput
   $racPath = 'C:\Program Files\1cv8\8.5.1.1529\bin\rac.exe'
   .\scripts\window\win-deny.ps1 -Infobase wms -RacPath $racPath -IbUser <пользователь> -PermissionCode <код> -ClusterUser <админ> -DryRun
   .\scripts\register-pg.ps1 -Infobase wms -DbServer 192.0.2.10 -DbName wms -RacPath $racPath -IbUser <пользователь> -DbUser postgres -ClusterUser <админ> -DryRun
   ```
   Сухой прогон показывает и число соединений базы. Если кластер требует администратора, а `-ClusterUser` не
   передан, `rac` ответит «Администратор кластера не аутентифицирован» — именно так у одной из баз не встал запрет
   в окне. Сухой прогон — на каждом сервере 1С, а не на одном.
4. Подготовить контрольные запросы для `win-check.ps1` и выполнить их на MS SQL — после окна числа должны совпасть.

## Шаг 9. Окно

Ориентир — 5 минут для базы на 0,4–0,6 млрд строк. Время в первом столбце — от запрета.

| время | где | шаг |
| --- | --- | --- |
| 0:00 | сервер 1С | `win-deny.ps1`: запрет входа и регламентных с кодом разрешения, прежние флаги — в файл, сеансы сняты (секунды) |
| 0:00–1:00 | Windows-хост с SQL Server | `build-struct.ps1 -TargetPg wms_win …`: служебные таблицы на момент запрета (30–70 с) |
| 1:00–3:00 | хост PostgreSQL | `win-pg.sh`: стоп цикла докатки, последний `delta`, служебные таблицы из `wms_win`, таблицы без ключа, сверка |
| 3:00 | сервер 1С | `win-kill.ps1`; остались служебные соединения — перезапуск службы агента 1С **до** регистрации |
| 3:30 | сервер 1С | `register-pg.ps1`: смена СУБД в регистрации, прежняя регистрация печатается первой строкой |
| 4:00 | сервер 1С | `win-check.ps1`: вход с кодом разрешения, запросы, хранилища значений, веб-сервисы |
| 4:40 | сервер 1С | `win-allow.ps1`: вернуть прежние флаги |

Команды по порядку:

```powershell
# сервер 1С
.\scripts\window\win-deny.ps1 -Infobase wms -RacPath $racPath -IbUser <пользователь> -PermissionCode <код> -ClusterUser <админ>
```

```powershell
# Windows-хост с SQL Server — LOCAL_SQL, SOURCE_SQL, PG_USER, PG_PASSWORD как на шаге 3
.\scripts\build-struct.ps1 -SourceDb wms -TargetPg wms_win -PgServer 192.0.2.10 -SchemaDb wms_schema `
    -IbcmdPath 'C:\Program Files\1cv8\8.5.1.1529\bin\ibcmd.exe'
```

```bash
# хост PostgreSQL, root; MSSQL_DSN — живая база, PG_DSN — целевая
PG_BIN=/opt/pgpro/1c-18/bin TOOL=/root/migration/onec-mssql2pg ./scripts/window/win-pg.sh wms wms_win "$EXCLUDE"
```

`win-pg.sh` выполняет:

1. останавливает цикл `delta` по PID (не `pkill -f`: шаблон совпадает и с командной строкой оболочки, которая его запускает);
2. последний `delta` — 0 изменений, если запрет встал;
3. `make-target.sh service wms_win wms` — служебные таблицы (пользователи, расширения, параметры) на момент запрета
   одной транзакцией;
4. `copy -nokey -truncate` — таблицы без уникального ключа целиком (90–100 таблиц, 1–4 с);
5. `verify-counts` — таблицы данных и служебные; служебные, которые есть только в одной базе, перечисляются отдельно.
   Расхождение в этом шаге — стоп: разбираться до регистрации, источник еще не тронут.

```powershell
# сервер 1С
.\scripts\window\win-kill.ps1 -Infobase wms -RacPath $racPath -IbUser <пользователь> -ClusterUser <админ>
# код 2 — остались служебные соединения (WebServerExtension, JobScheduler, консоль кластера): rac их не снимает.
# Перезапустить службу агента 1С (~30 с, заденет соседние базы кластера) и запустить win-kill.ps1 еще раз.
.\scripts\register-pg.ps1 -Infobase wms -DbServer 192.0.2.10 -DbName wms -RacPath $racPath -IbUser <пользователь> -DbUser postgres -ClusterUser <админ>
.\scripts\window\win-check.ps1 -Infobase wms -RacPath $racPath -IbUser <пользователь> -PermissionCode <код> -ClusterUser <админ> `
    -Queries @('ВЫБРАТЬ КОЛИЧЕСТВО(*) КАК Количество, МАКСИМУМ(Дата) КАК Последний ИЗ Документ.<документ>') `
    -StorageQuery 'ВЫБРАТЬ ПЕРВЫЕ 5 Наименование КАК ObjectName, ХранилищеОбработки КАК Storage ИЗ Справочник.ДополнительныеОтчетыИОбработки' `
    -WebUrls @('http://localhost/wms/ws/<сервис>?wsdl')
.\scripts\window\win-allow.ps1 -Infobase wms -RacPath $racPath -IbUser <пользователь> -ClusterUser <админ>
```

- Смена СУБД не проходит, пока у базы есть соединения: «Информационная база имеет непустой список соединений».
  Запрет новых не пускает, но служебные соединения остаются. В одном из окон это выяснилось только на регистрации и
  стоило 10 минут — поэтому `win-kill.ps1` и перезапуск агента стоят перед регистрацией.
- Под запретом веб-сервисы отвечают 403 — для проверки это норма: публикация жива.
- Вернуть нужно прежние флаги, а не `off`: у копии с выключенными регламентными `--scheduled-jobs-deny=off` разбудит
  задания. `win-allow.ps1` берет их из файла `win-deny.ps1`.
- Если меняется и платформа — агент и RAS переключаются на новую версию до регистрации; модуль веб-сервера —
  на новую версию с полным перезапуском Apache или IIS (`graceful` старый модуль не выгружает).
- Установка расширений через HTTP-публикацию под запретом не пройдет: ставить сразу после разрешения работы.

**Откат.** До регистрации источник не тронут: `win-allow.ps1`. После регистрации, пока работа не разрешена,
`register-pg.ps1 -Dbms MSSQLServer` с прежними параметрами из строки «было» — данные MS SQL не менялись. После
разрешения работы вернуться на MS SQL можно только с потерей изменений, сделанных в PostgreSQL: обратной докатки нет.

## Шаг 10. Наблюдение (первый час)

1. **PostgreSQL** на хосте СУБД:
   ```bash
   export PSQL=/opt/pgpro/1c-18/bin/psql
   ./scripts/pg/pg-sampler.sh wms 30      # 30 замеров раз в 3 с: «долгих 0» — хорошо
   ./scripts/pg/pg-long.sh wms            # активные дольше 3 с: pid, ожидание, таблицы 1С
   ./scripts/pg/pg-query.sh wms <pid>     # полный текст
   ```
   Кто из пользователей 1С стоит за запросом — `win-sessions.ps1 -OnlyDbms`: `db-proc-info` сеанса — pid процесса PostgreSQL.
2. **Журнал регистрации**: ошибки после разрешения работы против того же интервала до окна. Отдельно — «Ошибка блочного
   хранения двоичных данных»: она значит, что `binarydata` не перенесена (шаг 1.5); лечится переносом служебной таблицы
   `BinaryData` (`build-struct.ps1` в новую базу + `make-target.sh service` или перенос одной таблицы транзакцией).
3. **Минутные запросы на PostgreSQL**, которых на MS SQL не было, — чаще всего срез последних регистра сведений без
   отбора: `РегистрСведений.<имя>.СрезПоследних()` без условия в параметрах виртуальной таблицы. На MS SQL такой
   запрос не выделялся, на PostgreSQL метод веб-сервиса обмена с ним шел 150–210 с.
   Как найти объект:
   ```bash
   ./scripts/pg/pg-long.sh wms                    # в столбце таблиц — например _InfoRg5678
   ./scripts/pg/pg-dbnames.sh wms '5678'          # guid объекта метаданных и вид: InfoRg, Fld, VT…
   ```
   guid ищется в XML-выгрузке конфигурации (`rg -l '<guid>'` по каталогу выгрузки) — это файл регистра. Код, который
   читает срез, — поиск по имени регистра в модулях; виновник — вызов без параметров. Лечение — перенести условие из
   `ГДЕ` в параметры виртуальной таблицы (`СрезПоследних(&Период, Номенклатура В (&Номенклатура))`) в расширении,
   не трогая типовую конфигурацию. Прежде чем чинить, проверьте, что этот запрос долгий именно на PostgreSQL.

## Шаг 11. Уборка (в течение дня)

```powershell
# SQL Server источника: сначала опись, потом -Apply
$env:SQLCMDPASSWORD = Read-Host 'пароль' -MaskInput
.\scripts\window\cleanup-mssql.ps1 -Database wms -SchemaDb wms_schema -XeSession truncate_watch -SqlUser <логин>
.\scripts\window\cleanup-mssql.ps1 -Database wms -SchemaDb wms_schema -XeSession truncate_watch -SqlUser <логин> -Apply
```

`cleanup-mssql.ps1 -Apply` снимает CDC с базы (`sp_cdc_disable_db`, то же делает `onec-mssql2pg -mode cdc-disable`),
останавливает и удаляет сессию XE, удаляет базу-заготовку и оставшиеся снимки. `max text repl size = -1` остается.
Файлы `.xel` и каталог с утилитой и скриптами — удалить вручную. Саму базу MS SQL — по своему регламенту, после
бэкапа PostgreSQL.

```bash
# хост PostgreSQL: опись, затем apply
./scripts/window/pg-cleanup.sh inventory -d wms_struct -d wms_win -s wms [-r <временная роль>]
./scripts/window/pg-cleanup.sh apply -d wms_struct -d wms_win -s wms [-r <временная роль>]
```

Удаляет базу-структуру и базу окна, схему `onec_mssql2pg` (отметки докатки) в целевой базе и временную роль заливки,
если ее заводили (объекты роли передаются `postgres`). Затем — бэкап PostgreSQL и, если `prepare` был, проверка,
что `restore` прошел (`fsync`, `full_page_writes`, `autovacuum` — `on`). На сервере 1С удалить `win-flags.txt` и
скрипты, закрыть сеанс PowerShell с паролями в переменных окружения.
