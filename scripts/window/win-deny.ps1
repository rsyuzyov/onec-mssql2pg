# Окно, шаг 1: запретить вход и регламентные задания, снять сеансы. Запускать на сервере 1С (или где доступен RAS).
# Прежние флаги (sessions-deny, scheduled-jobs-deny, denied-message, permission-code) сохраняются в -FlagsFile
# до первой смены и больше не перезаписываются: повторный запуск не затрет их уже выставленным запретом.
# win-allow.ps1 возвращает именно их, а не «off»: у копии с выключенными регламентными off разбудит задания.
# Код разрешения (-PermissionCode) нужен проверкам после переключения (win-check.ps1 входит с ним под запретом).
# Пароли — $env:ONEC_IB_PWD и, если задан -ClusterUser, $env:ONEC_CLUSTER_PWD (см. window-common.ps1).
#   .\win-deny.ps1 -Infobase wms -RacPath 'C:\Program Files\1cv8\8.5.1.1529\bin\rac.exe' -IbUser Администратор `
#       -PermissionCode <код> [-ClusterUser <админ кластера>] [-DryRun]
param(
    [Parameter(Mandatory)][string]$Infobase,
    [Parameter(Mandatory)][string]$RacPath,
    [Parameter(Mandatory)][string]$IbUser,
    [Parameter(Mandatory)][string]$PermissionCode,
    [string]$RasAddress = 'localhost:1545',
    [string]$ClusterUser = '',
    [string]$ClusterId = '',
    [string]$DeniedMessage = 'Переход базы на новую СУБД, работа возобновится через 15-30 минут',
    [string]$FlagsFile = (Join-Path $PSScriptRoot 'win-flags.txt'),
    [int]$TerminateRounds = 12,
    [switch]$DryRun
)
. (Join-Path $PSScriptRoot 'window-common.ps1')

$clusterIdFound = Initialize-Rac $RacPath $RasAddress $ClusterUser $ClusterId
$infobaseId = Get-InfobaseId $Infobase
$infobaseArgs = Get-InfobaseArgs $infobaseId $IbUser
"$env:COMPUTERNAME | $Infobase | cluster $clusterIdFound | infobase $infobaseId"

$flagPattern = '^(sessions-deny|scheduled-jobs-deny|denied-message|permission-code)\s*:'
# infobase info заодно проверяет пароль пользователя базы: на неверный rac отвечает «Недостаточно прав пользователя»
$currentFlags = Invoke-Rac (@('infobase', 'info') + $infobaseArgs) | Where-Object { $_ -match $flagPattern }
'флаги сейчас:'
$currentFlags | ForEach-Object { "  $_" }
if ($DryRun) {
    "сеансов сейчас: $((Get-InfobaseSessions $infobaseId).Count), соединений: $((Get-InfobaseConnections $infobaseId).Count)"
    'сухой прогон: rac, кластер, база и пароли проверены; запрет не ставился, флаги не сохранялись'
    return
}
if (Test-Path $FlagsFile) {
    "прежние флаги уже сохранены в $FlagsFile (не перезаписан):"
    Get-Content $FlagsFile -Encoding UTF8 | ForEach-Object { "  $_" }
} else {
    $currentFlags | Set-Content $FlagsFile -Encoding UTF8
    "прежние флаги сохранены в $FlagsFile"
}

Invoke-Rac (@('infobase', 'update') + $infobaseArgs + @('--sessions-deny=on', '--scheduled-jobs-deny=on',
    "--denied-message=$DeniedMessage", "--permission-code=$PermissionCode")) | Out-Null
Write-Stamp 'запрет установлен'

for ($round = 1; $round -le $TerminateRounds; $round++) {
    $sessions = Get-InfobaseSessions $infobaseId
    if ($sessions.Count -eq 0) { break }
    foreach ($session in $sessions) {
        try {
            Invoke-Rac (@('session', 'terminate') + $script:ClusterArgs + @("--session=$($session['session'])",
                '--error-message=Переход базы на новую СУБД')) | Out-Null
        } catch { "  сеанс $($session['session-id']) $($session['app-id']): $($_.Exception.Message)" }
    }
    Start-Sleep -Seconds 5
}
$sessionsLeft = Get-InfobaseSessions $infobaseId
$connectionsLeft = Get-InfobaseConnections $infobaseId
Write-Stamp "сеансов осталось: $($sessionsLeft.Count), соединений: $($connectionsLeft.Count)"
foreach ($connection in $connectionsLeft) { "  соединение $($connection['application']) $($connection['host']) процесс $($connection['process'])" }
if ($connectionsLeft.Count -gt 0) {
    'соединения остались: снять win-kill.ps1; служебные (WebServerExtension, JobScheduler, консоль) не снимаются —'
    'перезапусти службу агента 1С ДО регистрации (register-pg.ps1 не сменит СУБД, пока список соединений не пуст)'
}
