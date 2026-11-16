#!/bin/bash
# pg-dbnames.sh <база> <номера> — какой объект 1С стоит за номером таблицы или поля: _InfoRg5678 → 5678.
# Номера — регулярка по числу целиком, например '5678' или '5678|5679'.
# Читает служебную запись DBNames (таблица params; deflate без заголовка) и печатает строки соответствия
# «guid объекта метаданных, вид, номер»: вид — InfoRg, AccumRg, Fld, VT…, guid ищется в выгрузке конфигурации
# (rg -l '<guid>' в XML-выгрузке) или в конфигураторе.
# Нужен python3. Как запускать psql — pg-common.sh (PSQL, PG_OS_USER).
set -uo pipefail
source "$(dirname "$0")/pg-common.sh"
databaseName="$1"; numberPattern="$2"
psqlRun -At -d "$databaseName" -c "copy (select encode(binarydata, 'base64') from params where filename = 'DBNames') to stdout" |
  python3 -c '
import sys, base64, zlib, re
encoded = sys.stdin.read().replace("\\n", "").replace("\n", "")
if not encoded:
    sys.exit("в params нет записи DBNames")
text = zlib.decompress(base64.b64decode(encoded), -15).decode("utf-8-sig", "replace")
found = 0
for entry in re.finditer(r"\{([0-9a-f-]{36}),\"(\w+)\",(\d+)\}", text):
    if re.fullmatch(sys.argv[1], entry.group(3)):
        print(entry.group(1), entry.group(2), entry.group(3))
        found += 1
if not found:
    sys.exit("номера не найдены в DBNames")
' "$numberPattern"
