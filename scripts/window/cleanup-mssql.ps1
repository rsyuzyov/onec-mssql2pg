# Уборка на SQL Server после переезда: CDC базы-источника, сессия Extended Events проверки TRUNCATE, база-заготовка
# build-struct, снимки базы-источника. Без -Apply — только опись (ничего не меняет).
# Боевую базу и сам SQL Server не трогает; 'max text repl size' = -1 оставляет (без CDC ни на что не влияет).
# Подключение — sqlcmd: -SqlUser и пароль в $env:SQLCMDPASSWORD (sqlcmd читает его сам), без -SqlUser — вход Windows.
#   .\cleanup-mssql.ps1 -Database wms -SchemaDb onec_schema -XeSession truncate_watch [-SqlUser sa] [-Apply]
param(
    [Parameter(Mandatory)][string]$Database,
    [string[]]$SchemaDb = @(),
    [string]$XeSession = '',
    [string]$SqlServer = 'localhost',
    [string]$SqlUser = '',
    [string]$SqlToolsDir = 'C:\Program Files\Microsoft SQL Server\Client SDK\ODBC\170\Tools\Binn',
    [switch]$Apply
)
$ErrorActionPreference = 'Stop'
$sqlcmdExe = Join-Path $SqlToolsDir 'SQLCMD.EXE'
$authArgs = if ($SqlUser) { @('-U', $SqlUser) } else { @('-E') }
if ($SqlUser -and -not $env:SQLCMDPASSWORD) { throw 'задай $env:SQLCMDPASSWORD' }
function Invoke-Sql([string]$queryText, [string]$databaseName = 'master') {
    $ErrorActionPreference = 'Continue'
    $output = & $sqlcmdExe -S $SqlServer @authArgs -C -d $databaseName -W -h -1 -s '|' -b -Q "SET NOCOUNT ON; $queryText" 2>&1 | ForEach-Object { "$_" }
    if ($LASTEXITCODE -ne 0) { throw "sqlcmd: $($output -join ' ')" }
    $output
}
function Format-SqlString([string]$text) { $text.Replace("'", "''") }

$databaseLiteral = Format-SqlString $Database
'== опись'
Invoke-Sql "SELECT 'база', name, 'cdc=' + CAST(is_cdc_enabled AS varchar), 'снимок=' + CASE WHEN source_database_id IS NULL THEN '0' ELSE '1' END
    FROM sys.databases WHERE name = '$databaseLiteral' OR source_database_id = DB_ID('$databaseLiteral')
    $(foreach ($schemaName in $SchemaDb) { "OR name = '$(Format-SqlString $schemaName)'" });
  SELECT 'задание', name, enabled FROM msdb.dbo.sysjobs WHERE name LIKE 'cdc.' + '$databaseLiteral' + '[_]%';
  SELECT 'xe', name FROM sys.server_event_sessions WHERE name = '$(Format-SqlString $XeSession)';
  SELECT 'параметр', name, CAST(value_in_use AS varchar) FROM sys.configurations WHERE name = 'max text repl size (B)';"
if (-not $Apply) { 'опись готова; убрать — с -Apply'; return }

'== CDC'
Invoke-Sql "IF EXISTS (SELECT 1 FROM sys.databases WHERE name = DB_NAME() AND is_cdc_enabled = 1) EXEC sys.sp_cdc_disable_db;
  SELECT 'cdc после', is_cdc_enabled FROM sys.databases WHERE name = DB_NAME();" $Database
if ($XeSession) {
    '== Extended Events'
    $xeLiteral = Format-SqlString $XeSession
    Invoke-Sql "IF EXISTS (SELECT 1 FROM sys.dm_xe_sessions WHERE name = '$xeLiteral') ALTER EVENT SESSION [$XeSession] ON SERVER STATE = STOP;
      IF EXISTS (SELECT 1 FROM sys.server_event_sessions WHERE name = '$xeLiteral') DROP EVENT SESSION [$XeSession] ON SERVER;
      SELECT 'xe осталось', COUNT(*) FROM sys.server_event_sessions WHERE name = '$xeLiteral';"
    '  файлы .xel сессии удалить вручную (путь — в определении сессии)'
}
'== снимки и заготовка'
$snapshotNames = Invoke-Sql "SELECT name FROM sys.databases WHERE source_database_id = DB_ID('$databaseLiteral')" | Where-Object { $_ -match '\S' }
foreach ($databaseToDrop in @($snapshotNames) + $SchemaDb) {
    if (-not $databaseToDrop -or $databaseToDrop -eq $Database) { continue }
    $dropLiteral = Format-SqlString $databaseToDrop
    Invoke-Sql "IF DB_ID('$dropLiteral') IS NOT NULL AND DATABASEPROPERTYEX('$dropLiteral', 'IsSnapshot') = 0 ALTER DATABASE [$databaseToDrop] SET SINGLE_USER WITH ROLLBACK IMMEDIATE;
      IF DB_ID('$dropLiteral') IS NOT NULL DROP DATABASE [$databaseToDrop];
      SELECT 'удалена', '$dropLiteral', CASE WHEN DB_ID('$dropLiteral') IS NULL THEN 'да' ELSE 'НЕТ' END;"
}
'== готово'
