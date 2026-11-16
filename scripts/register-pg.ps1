# Перевести регистрацию базы в кластере 1С на другую СУБД (rac infobase update). Имя базы, публикации и строки
# соединения клиентов не меняются. Запускать на хосте сервера 1С, rac той же версии, что и агент кластера.
# Откат — тот же вызов с прежними параметрами: они печатаются первой строкой («было: ...»).
#
# Пароли — переменные окружения (как у скриптов окна, см. window/window-common.ps1):
#   ONEC_IB_PWD      — пароль пользователя базы (-IbUser);
#   ONEC_DB_PWD      — пароль пользователя СУБД новой регистрации (-DbUser);
#   ONEC_CLUSTER_PWD — пароль администратора кластера, если задан -ClusterUser.
# Прежний способ тоже работает: JSON-файл -SecretsFile {"clusterUser","clusterPassword","ibUser","ibPassword","dbUser","dbPassword"},
# удаляется сразу после чтения.
#
# Перед сменой СУБД проверяется список соединений базы: rac не меняет СУБД, пока он не пуст («Информационная база
# имеет непустой список соединений»). Служебные соединения (WebServerExtension, JobScheduler, консоль) не снимаются —
# перезапустить службу агента 1С, затем запускать скрипт. -IgnoreConnections — не проверять.
#   .\register-pg.ps1 -Infobase wms -DbServer 192.0.2.10 -DbName wms -RacPath 'C:\Program Files\1cv8\8.5.1.1529\bin\rac.exe' `
#       -IbUser Администратор -DbUser postgres [-ClusterUser <админ кластера>] [-DryRun]
param(
    [Parameter(Mandatory)][string]$Infobase,
    [Parameter(Mandatory)][string]$DbServer,
    [Parameter(Mandatory)][string]$DbName,
    [Parameter(Mandatory)][string]$RacPath,
    [ValidateSet('PostgreSQL', 'MSSQLServer')][string]$Dbms = 'PostgreSQL',
    [string]$RasAddress = 'localhost:1545',
    [string]$IbUser = '',
    [string]$DbUser = '',
    [string]$ClusterUser = '',
    [string]$ClusterId = '',
    [string]$SecretsFile = '',
    [switch]$IgnoreConnections,
    [switch]$DryRun
)
. (Join-Path $PSScriptRoot 'window\window-common.ps1')

if ($SecretsFile) {
    $secrets = Get-Content $SecretsFile -Raw -Encoding UTF8 | ConvertFrom-Json
    Remove-Item $SecretsFile -Force
    if ($secrets.clusterUser) { $ClusterUser = $secrets.clusterUser; $env:ONEC_CLUSTER_PWD = $secrets.clusterPassword }
    if ($secrets.ibUser) { $IbUser = $secrets.ibUser; $env:ONEC_IB_PWD = $secrets.ibPassword }
    if ($secrets.dbUser) { $DbUser = $secrets.dbUser; $env:ONEC_DB_PWD = $secrets.dbPassword }
}
if (-not $IbUser -or -not $DbUser) { throw 'нужны -IbUser и -DbUser (пароли — $env:ONEC_IB_PWD, $env:ONEC_DB_PWD)' }
$dbPassword = Get-RequiredEnv 'ONEC_DB_PWD'

Initialize-Rac $RacPath $RasAddress $ClusterUser $ClusterId | Out-Null
$infobaseId = Get-InfobaseId $Infobase
$infobaseArgs = Get-InfobaseArgs $infobaseId $IbUser

function Show-Registration([string]$label) {
    $info = @{}
    foreach ($line in (Invoke-Rac (@('infobase', 'info') + $infobaseArgs))) {
        if ($line -match '^([\w-]+)\s*:\s*(.*)$') { $info[$Matches[1]] = $Matches[2].Trim().Trim('"') }
    }
    '{0}: -Dbms {1} -DbServer {2} -DbName {3} (db-user {4}; scheduled-jobs-deny {5}, sessions-deny {6})' -f $label,
        $info['dbms'], $info['db-server'], $info['db-name'], $info['db-user'], $info['scheduled-jobs-deny'], $info['sessions-deny']
}

Show-Registration 'было'
$connections = Get-InfobaseConnections $infobaseId
if ($connections.Count -gt 0) {
    "соединений у базы: $($connections.Count) — $(($connections | ForEach-Object { $_['application'] }) -join ', ')"
}
if ($DryRun) { "план: -Dbms $Dbms -DbServer $DbServer -DbName $DbName (db-user $DbUser)"; return }
if ($connections.Count -gt 0 -and -not $IgnoreConnections) {
    throw 'список соединений не пуст: снять win-kill.ps1, служебные — перезапуском службы агента 1С, затем повторить'
}
Invoke-Rac (@('infobase', 'update') + $infobaseArgs + @("--dbms=$Dbms", "--db-server=$DbServer", "--db-name=$DbName",
    "--db-user=$DbUser", "--db-pwd=$dbPassword")) | Out-Null
Show-Registration 'стало'
