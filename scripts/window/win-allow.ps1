# Окно, последний шаг: вернуть флаги, сохраненные win-deny.ps1 (-FlagsFile), а не выставить «off».
# Пароли — $env:ONEC_IB_PWD и, если задан -ClusterUser, $env:ONEC_CLUSTER_PWD (см. window-common.ps1).
#   .\win-allow.ps1 -Infobase wms -RacPath 'C:\Program Files\1cv8\8.5.1.1529\bin\rac.exe' -IbUser Администратор [-ClusterUser <админ>]
param(
    [Parameter(Mandatory)][string]$Infobase,
    [Parameter(Mandatory)][string]$RacPath,
    [Parameter(Mandatory)][string]$IbUser,
    [string]$RasAddress = 'localhost:1545',
    [string]$ClusterUser = '',
    [string]$ClusterId = '',
    [string]$FlagsFile = (Join-Path $PSScriptRoot 'win-flags.txt')
)
. (Join-Path $PSScriptRoot 'window-common.ps1')

if (-not (Test-Path $FlagsFile)) { throw "нет файла прежних флагов $FlagsFile — вернуть флаги вручную" }
$savedFlags = @{}
Get-Content $FlagsFile -Encoding UTF8 | ForEach-Object { if ($_ -match '^(\S+)\s*:\s*(.*)$') { $savedFlags[$Matches[1]] = $Matches[2].Trim().Trim('"') } }
foreach ($flagName in @('sessions-deny', 'scheduled-jobs-deny')) {
    if ($savedFlags[$flagName] -notin @('on', 'off')) { throw "в $FlagsFile нет значения $flagName" }
}
Initialize-Rac $RacPath $RasAddress $ClusterUser $ClusterId | Out-Null
$infobaseId = Get-InfobaseId $Infobase
$infobaseArgs = Get-InfobaseArgs $infobaseId $IbUser
Invoke-Rac (@('infobase', 'update') + $infobaseArgs + @("--sessions-deny=$($savedFlags['sessions-deny'])",
    "--scheduled-jobs-deny=$($savedFlags['scheduled-jobs-deny'])", "--denied-message=$($savedFlags['denied-message'])",
    "--permission-code=$($savedFlags['permission-code'])")) | Out-Null
Invoke-Rac (@('infobase', 'info') + $infobaseArgs) |
    Where-Object { $_ -match '^(dbms|db-server|db-name|db-user|sessions-deny|scheduled-jobs-deny|permission-code)\s*:' } | ForEach-Object { "  $_" }
Write-Stamp 'работа разрешена (прежние флаги возвращены)'
"файл $FlagsFile больше не нужен — удалить после проверки"
