# Окно, проверки после смены СУБД (база еще под запретом): регистрация в кластере, вход через COM-соединение
# с кодом разрешения, контрольные запросы, чтение хранилищ значений, веб-сервисы.
# Запускать на сервере 1С с зарегистрированным COM-коннектором той же версии, что и кластер
# (ProgID есть, а вызов дает TYPE_E_LIBNOTREGISTERED — regsvr32 comcntr.dll нужной версии).
# Пароли — $env:ONEC_IB_PWD и, если задан -ClusterUser, $env:ONEC_CLUSTER_PWD (см. window-common.ps1).
#
#   -Queries — запросы 1С, печатается первая строка результата, например
#       'ВЫБРАТЬ КОЛИЧЕСТВО(*) КАК Количество, МАКСИМУМ(Дата) КАК Последний ИЗ Документ.ЗаказКлиента'
#     (сравнить с тем же запросом на MS SQL до окна: число и дата последнего документа должны совпасть);
#   -StorageQuery — запрос с полями ObjectName и Storage (ХранилищеЗначения), значения хранилищ читаются через Получить():
#       'ВЫБРАТЬ ПЕРВЫЕ 5 Наименование КАК ObjectName, ХранилищеОбработки КАК Storage ИЗ Справочник.ДополнительныеОтчетыИОбработки'
#     — так ловится непереехавшее блочное хранилище («Ошибка блочного хранения двоичных данных»);
#   -WebUrls — адреса для GET, например 'http://localhost/wms/ws/Exchange?wsdl' (под запретом ответ 403 — это норма:
#     сервис жив, а вход запрещен).
#
#   .\win-check.ps1 -Infobase wms -RacPath 'C:\Program Files\1cv8\8.5.1.1529\bin\rac.exe' -IbUser Администратор `
#       -PermissionCode <код> -Queries @('...') -StorageQuery '...' -WebUrls @('http://localhost/wms/ws/Exchange?wsdl')
param(
    [Parameter(Mandatory)][string]$Infobase,
    [Parameter(Mandatory)][string]$RacPath,
    [Parameter(Mandatory)][string]$IbUser,
    [Parameter(Mandatory)][string]$PermissionCode,
    [string]$RasAddress = 'localhost:1545',
    [string]$ClusterUser = '',
    [string]$ClusterId = '',
    [string]$ServerAddress = 'localhost',
    [string]$ComProgId = 'V85.COMConnector',
    [string[]]$Queries = @(),
    [string]$StorageQuery = '',
    [string[]]$WebUrls = @()
)
. (Join-Path $PSScriptRoot 'window-common.ps1')

Initialize-Rac $RacPath $RasAddress $ClusterUser $ClusterId | Out-Null
$infobaseId = Get-InfobaseId $Infobase
$infobaseArgs = Get-InfobaseArgs $infobaseId $IbUser
'регистрация:'
Invoke-Rac (@('infobase', 'info') + $infobaseArgs) |
    Where-Object { $_ -match '^(dbms|db-server|db-name|db-user|sessions-deny|scheduled-jobs-deny)\s*:' } | ForEach-Object { "  $_" }

# Свойства объектов 1С через адаптер PowerShell не читаются ($connection.Metadata = $null) — только InvokeMember.
function Invoke-Com($target, [string]$memberName, [System.Reflection.BindingFlags]$memberKind, $arguments) {
    , ([System.__ComObject].InvokeMember($memberName, $memberKind, $null, $target, $arguments))
}
$getProperty = [System.Reflection.BindingFlags]::GetProperty
$setProperty = [System.Reflection.BindingFlags]::SetProperty
$invokeMethod = [System.Reflection.BindingFlags]::InvokeMethod
function Invoke-1cQuery($connection, [string]$queryText) {
    $queryObject = Invoke-Com $connection 'NewObject' $invokeMethod @('Query')
    Invoke-Com $queryObject 'Text' $setProperty @($queryText) | Out-Null
    Invoke-Com $queryObject 'Execute' $invokeMethod $null
}

$failures = 0
try {
    $connectionString = 'Srvr="{0}";Ref="{1}";Usr="{2}";Pwd="{3}";UC="{4}";' -f $ServerAddress, $Infobase, $IbUser,
        (Get-RequiredEnv 'ONEC_IB_PWD'), $PermissionCode
    $connection = (New-Object -ComObject $ComProgId).Connect($connectionString)
    'конфигурация: ' + (Invoke-Com (Invoke-Com $connection 'Metadata' $getProperty $null) 'Version' $getProperty $null)
    foreach ($queryText in $Queries) {
        $resultTable = Invoke-Com (Invoke-1cQuery $connection $queryText) 'Unload' $invokeMethod $null
        $columns = Invoke-Com $resultTable 'Columns' $getProperty $null
        $columnCount = Invoke-Com $columns 'Count' $invokeMethod $null
        if ((Invoke-Com $resultTable 'Count' $invokeMethod $null) -eq 0) { "  $queryText -> пусто"; continue }
        $firstRow = Invoke-Com $resultTable 'Get' $invokeMethod @(0)
        $fieldValues = for ($columnIndex = 0; $columnIndex -lt $columnCount; $columnIndex++) {
            $columnName = Invoke-Com (Invoke-Com $columns 'Get' $invokeMethod @($columnIndex)) 'Name' $getProperty $null
            "$columnName=$(Invoke-Com $firstRow 'Get' $invokeMethod @($columnIndex))"
        }
        "  $queryText -> $($fieldValues -join ', ')"
    }
    if ($StorageQuery) {
        $selection = Invoke-Com (Invoke-1cQuery $connection $StorageQuery) 'Select' $invokeMethod $null
        while (Invoke-Com $selection 'Next' $invokeMethod $null) {
            $objectName = Invoke-Com $selection 'ObjectName' $getProperty $null
            try {
                $storedValue = Invoke-Com (Invoke-Com $selection 'Storage' $getProperty $null) 'Get' $invokeMethod $null
                $valueText = if ($null -eq $storedValue) { 'пусто' } else { try { 'двоичные ' + (Invoke-Com $storedValue 'Size' $invokeMethod $null) + ' байт' } catch { 'значение' } }
                "  хранилище $objectName : $valueText"
            } catch { $failures++; "  хранилище $objectName : ОШИБКА $($_.Exception.InnerException.Message)" }
        }
    }
} catch { $failures++; "ОШИБКА COM: $($_.Exception.InnerException.Message) | $($_.Exception.Message)" }

foreach ($webUrl in $WebUrls) {
    try {
        $webResponse = Invoke-WebRequest -UseBasicParsing -Uri $webUrl -TimeoutSec 60
        "  $webUrl -> $($webResponse.StatusCode)"
    } catch {
        $statusCode = $_.Exception.Response.StatusCode.value__
        if ($statusCode -ne 403) { $failures++ }
        "  $webUrl -> $(if ($statusCode) { $statusCode } else { $_.Exception.Message })"
    }
}
if ($failures -gt 0) { "ПРОВЕРКА НЕ ПРОШЛА: ошибок $failures"; exit 1 }
'проверки прошли'
