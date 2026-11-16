# Сеансы базы с текущим вызовом СУБД: кто сейчас ждет базу данных и какой процесс PostgreSQL его обслуживает.
# db-proc-info — pid серверного процесса СУБД: по нему в PostgreSQL ищется запрос (scripts/pg/pg-query.sh <база> <pid>).
# Пароль администратора кластера — $env:ONEC_CLUSTER_PWD, если задан -ClusterUser.
#   .\win-sessions.ps1 -Infobase wms -RacPath 'C:\Program Files\1cv8\8.5.1.1529\bin\rac.exe' [-ClusterUser <админ>] [-OnlyDbms]
param(
    [Parameter(Mandatory)][string]$Infobase,
    [Parameter(Mandatory)][string]$RacPath,
    [string]$RasAddress = 'localhost:1545',
    [string]$ClusterUser = '',
    [string]$ClusterId = '',
    [switch]$OnlyDbms
)
. (Join-Path $PSScriptRoot 'window-common.ps1')

Initialize-Rac $RacPath $RasAddress $ClusterUser $ClusterId | Out-Null
$infobaseId = Get-InfobaseId $Infobase
$sessions = Get-InfobaseSessions $infobaseId
if ($OnlyDbms) { $sessions = @($sessions | Where-Object { [int]("0" + $_['duration-current-dbms']) -gt 0 }) }
'сеанс | приложение | пользователь | компьютер | в СУБД сейчас, мс | процесс СУБД | начало'
foreach ($session in ($sessions | Sort-Object { -[int]("0" + $_['duration-current-dbms']) })) {
    '{0} | {1} | {2} | {3} | {4} | {5} | {6}' -f $session['session-id'], $session['app-id'], $session['user-name'], $session['host'],
        $session['duration-current-dbms'], $session['db-proc-info'], $session['started-at']
}
"всего: $($sessions.Count)"
