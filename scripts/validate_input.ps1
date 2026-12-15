param(
    [string]$CsvPath = (Join-Path $PSScriptRoot '..\data\raw\upi_transactions_sample.csv')
)

$ErrorActionPreference = 'Stop'

$expectedColumns = @(
    'transaction_id',
    'timestamp',
    'sender_id',
    'receiver_id',
    'amount',
    'transaction_type',
    'merchant_category',
    'device_type',
    'state',
    'is_fraud'
)

if (-not (Test-Path -LiteralPath $CsvPath -PathType Leaf)) {
    throw "CSV input does not exist: $CsvPath"
}

$rows = @(Import-Csv -LiteralPath $CsvPath)
if ($rows.Count -eq 0) {
    throw 'CSV contains no data records.'
}

$actualColumns = @($rows[0].PSObject.Properties.Name)
if (($actualColumns -join "`0") -ne ($expectedColumns -join "`0")) {
    throw 'CSV header does not match the expected ten-column schema.'
}

$ids = New-Object 'System.Collections.Generic.HashSet[string]'
$amountSum = [decimal]0
$fraudCount = 0
$recordNumber = 0
$invariant = [Globalization.CultureInfo]::InvariantCulture

foreach ($row in $rows) {
    $recordNumber++

    foreach ($column in $expectedColumns) {
        if ([string]::IsNullOrWhiteSpace([string]$row.$column)) {
            throw "CSV record $recordNumber has an empty required field."
        }
    }

    if (-not $ids.Add([string]$row.transaction_id)) {
        throw "CSV record $recordNumber has a duplicate transaction_id."
    }

    $parsedTimestamp = [datetime]::MinValue
    if (-not [datetime]::TryParseExact(
        [string]$row.timestamp,
        'yyyy-MM-dd HH:mm:ss',
        $invariant,
        [Globalization.DateTimeStyles]::None,
        [ref]$parsedTimestamp
    )) {
        throw "CSV record $recordNumber has an invalid timestamp."
    }

    $amount = [decimal]0
    if (-not [decimal]::TryParse(
        [string]$row.amount,
        [Globalization.NumberStyles]::AllowDecimalPoint,
        $invariant,
        [ref]$amount
    ) -or $amount -lt 0) {
        throw "CSV record $recordNumber has an invalid amount."
    }
    $amountSum += $amount

    if ($row.is_fraud -notin @('0', '1')) {
        throw "CSV record $recordNumber has an invalid is_fraud value."
    }
    if ($row.is_fraud -eq '1') {
        $fraudCount++
    }
}

$namenodeId = docker ps -q --filter 'name=upi-bigdata-analytics-namenode-1' |
    Select-Object -First 1
if (-not $namenodeId) {
    throw 'The project NameNode container is not running.'
}

$hdfsScript = 'set -o pipefail; hdfs dfs -cat /upi/raw/upi_transactions_sample.csv 2>/dev/null | wc -l'
$hdfsOutput = @(docker exec $namenodeId bash -lc $hdfsScript 2>$null)
if ($LASTEXITCODE -ne 0 -or $hdfsOutput.Count -eq 0) {
    throw 'Could not read the expected HDFS input file.'
}

$hdfsLineCount = [int]$hdfsOutput[-1].Trim()
if ($hdfsLineCount -ne ($rows.Count + 1)) {
    throw "HDFS line count does not match the local CSV record count plus header."
}

Write-Output 'INPUT_VALIDATION_PASSED'
Write-Output "LOCAL_RECORDS=$($rows.Count)"
Write-Output "HDFS_RECORDS=$($hdfsLineCount - 1)"
Write-Output "UNIQUE_TRANSACTION_IDS=$($ids.Count)"
Write-Output "FRAUD_RECORDS=$fraudCount"
Write-Output "AMOUNT_SUM=$amountSum"
