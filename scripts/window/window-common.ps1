# Общие функции скриптов окна: вызов rac, поиск кластера и информационной базы, пароли из переменных окружения.
# Подключается из скриптов окна: . (Join-Path $PSScriptRoot 'window-common.ps1')
#
# Пароли — только переменные окружения процесса (не параметры и не файлы рядом со скриптом):
#   ONEC_CLUSTER_PWD — пароль администратора кластера (нужен, если задан -ClusterUser);
#   ONEC_IB_PWD      — пароль пользователя информационной базы (-IbUser);
#   ONEC_DB_PWD      — пароль пользователя СУБД для новой регистрации (register-pg.ps1).
# Задать на время сеанса и не оставлять в истории: $env:ONEC_IB_PWD = Read-Host -MaskInput  (PowerShell 7)
# или [Net.NetworkCredential]::new('', (Read-Host -AsSecureString)).Password (Windows PowerShell 5.1).
# ⚠️ rac принимает пароли только аргументами командной строки: пока он работает, их видно в списке процессов
# администраторам хоста.

$ErrorActionPreference = 'Stop'

function Get-RequiredEnv([string]$name) {
    $value = [Environment]::GetEnvironmentVariable($name)
    if (-not $value) { throw "не задана переменная окружения $name" }
    $value
}

# Initialize-Rac запоминает путь rac, адрес RAS и аутентификацию администратора кластера.
# Кластер выбирается по -ClusterId, иначе первый в списке RAS.
function Initialize-Rac([string]$RacPath, [string]$RasAddress, [string]$ClusterUser, [string]$ClusterId) {
    if (-not (Test-Path $RacPath)) { throw "rac не найден: $RacPath (версия rac должна совпадать с версией агента кластера)" }
    $script:RacExe = $RacPath
    $script:RacAddress = $RasAddress
    $script:ClusterAuthArgs = @()
    if ($ClusterUser) { $script:ClusterAuthArgs = @("--cluster-user=$ClusterUser", "--cluster-pwd=$(Get-RequiredEnv 'ONEC_CLUSTER_PWD')") }
    if (-not $ClusterId) {
        $ClusterId = (Get-RacBlocks @('cluster', 'list') | Select-Object -First 1)['cluster']
        if (-not $ClusterId) { throw "кластер на $RasAddress не найден" }
    }
    $script:ClusterArgs = @("--cluster=$ClusterId") + $script:ClusterAuthArgs
    $ClusterId
}

function Invoke-Rac([string[]]$arguments) {
    $ErrorActionPreference = 'Continue'
    $output = & $script:RacExe $script:RacAddress @arguments 2>&1 | ForEach-Object { "$_" }
    if ($LASTEXITCODE -ne 0) {
        $hint = ''
        if (($output -join ' ') -match 'Администратор кластера не аутентифицирован|cluster administrator is not authenticated') {
            $hint = ' — у кластера есть администратор: передай -ClusterUser и $env:ONEC_CLUSTER_PWD'
        }
        throw "rac $($arguments[0..1] -join ' '): $($output -join ' ')$hint"
    }
    $output
}

# Get-RacBlocks — вывод rac как список словарей «поле -> значение» (блоки разделены пустой строкой).
function Get-RacBlocks([string[]]$arguments) {
    $blocks = @()
    $current = @{}
    foreach ($line in (Invoke-Rac $arguments)) {
        if ($line -match '^\s*$') {
            if ($current.Count -gt 0) { $blocks += , $current; $current = @{} }
            continue
        }
        if ($line -match '^([\w-]+)\s*:\s*(.*)$') { $current[$Matches[1]] = $Matches[2].Trim().Trim('"') }
    }
    if ($current.Count -gt 0) { $blocks += , $current }
    $blocks
}

# Get-InfobaseId — идентификатор базы по имени в кластере (имя в rac может отличаться от имени БД в СУБД).
function Get-InfobaseId([string]$InfobaseName) {
    $found = Get-RacBlocks (@('infobase', 'summary', 'list') + $script:ClusterArgs) | Where-Object { $_['name'] -eq $InfobaseName }
    if (-not $found) { throw "база $InfobaseName в кластере не найдена (имя — как в консоли кластера, а не имя БД)" }
    @($found)[0]['infobase']
}

function Get-InfobaseArgs([string]$InfobaseId, [string]$IbUser) {
    $infobaseArgs = $script:ClusterArgs + @("--infobase=$InfobaseId")
    if ($IbUser) { $infobaseArgs += @("--infobase-user=$IbUser", "--infobase-pwd=$(Get-RequiredEnv 'ONEC_IB_PWD')") }
    $infobaseArgs
}

# Get-InfobaseSessions и Get-InfobaseConnections возвращают массив целиком (запятая): иначе PowerShell развернет
# его, и у единственного элемента-словаря .Count вернет число полей.
function Get-InfobaseSessions([string]$InfobaseId) {
    , @(Get-RacBlocks (@('session', 'list') + $script:ClusterArgs + @("--infobase=$InfobaseId")) | Where-Object { $_['session'] })
}

function Get-InfobaseConnections([string]$InfobaseId) {
    , @(Get-RacBlocks (@('connection', 'list') + $script:ClusterArgs + @("--infobase=$InfobaseId")) | Where-Object { $_['connection'] })
}

function Write-Stamp([string]$message) { '{0:HH:mm:ss} {1}' -f (Get-Date), $message }
