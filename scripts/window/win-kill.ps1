# Снять сеансы и соединения базы (флаги запрета не трогает). Нужен перед register-pg.ps1: смена СУБД
# в регистрации не проходит, пока у базы есть соединения («Информационная база имеет непустой список соединений»).
# Служебные соединения (WebServerExtension — веб-публикация, JobScheduler, консоль кластера) rac не снимает
# («Служебное соединение не может быть удалено») — если они остались, перезапустить службу агента 1С
# (заденет соседние базы кластера, ~30 с) и только потом регистрировать.
# Пароли — $env:ONEC_IB_PWD и, если задан -ClusterUser, $env:ONEC_CLUSTER_PWD (см. window-common.ps1).
#   .\win-kill.ps1 -Infobase wms -RacPath 'C:\Program Files\1cv8\8.5.1.1529\bin\rac.exe' -IbUser Администратор [-ClusterUser <админ>]
param(
    [Parameter(Mandatory)][string]$Infobase,
    [Parameter(Mandatory)][string]$RacPath,
    [Parameter(Mandatory)][string]$IbUser,
    [string]$RasAddress = 'localhost:1545',
    [string]$ClusterUser = '',
    [string]$ClusterId = '',
    [int]$Rounds = 4
)
. (Join-Path $PSScriptRoot 'window-common.ps1')

$clusterIdFound = Initialize-Rac $RacPath $RasAddress $ClusterUser $ClusterId
$infobaseId = Get-InfobaseId $Infobase
"$env:COMPUTERNAME | $Infobase | cluster $clusterIdFound | infobase $infobaseId"
$ibPassword = Get-RequiredEnv 'ONEC_IB_PWD'
$connections = @()
for ($round = 1; $round -le $Rounds; $round++) {
    $sessions = Get-InfobaseSessions $infobaseId
    foreach ($session in $sessions) {
        try {
            Invoke-Rac (@('session', 'terminate') + $script:ClusterArgs + @("--session=$($session['session'])")) | Out-Null
            "  снят сеанс $($session['session-id']) $($session['app-id']) $($session['user-name'])"
        } catch { "  сеанс $($session['session-id']): $($_.Exception.Message)" }
    }
    $connections = Get-InfobaseConnections $infobaseId
    foreach ($connection in $connections) {
        try {
            Invoke-Rac (@('connection', 'disconnect') + $script:ClusterArgs + @("--process=$($connection['process'])",
                "--connection=$($connection['connection'])", "--infobase-user=$IbUser", "--infobase-pwd=$ibPassword")) | Out-Null
            "  отключено соединение $($connection['application']) $($connection['host'])"
        } catch { "  соединение $($connection['application']) $($connection['host']): $($_.Exception.Message)" }
    }
    Write-Stamp "круг $round : сеансов $($sessions.Count), соединений $($connections.Count)"
    if ($sessions.Count -eq 0 -and $connections.Count -eq 0) { break }
    Start-Sleep -Seconds 3
}
$connections = Get-InfobaseConnections $infobaseId
if ($connections.Count -gt 0) {
    "ОСТАЛИСЬ соединения ($($connections.Count)): $(($connections | ForEach-Object { $_['application'] }) -join ', ')"
    'перезапусти службу агента 1С, затем проверь еще раз и регистрируй'
    exit 2
}
'соединений нет — можно регистрировать'
