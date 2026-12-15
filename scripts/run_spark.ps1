param(
    [string]$InputPath = 'hdfs://namenode:9000/upi/raw/upi_transactions_sample.csv',
    [string]$OutputPath = 'hdfs://namenode:9000/upi/processed/upi_transactions_parquet_v2',
    [int]$ExpectedCount = 100,
    [string]$Network = ''
)
$ErrorActionPreference = 'Stop'
if ($ExpectedCount -le 0) { throw 'ExpectedCount must be positive.' }
$root = Split-Path $PSScriptRoot -Parent
docker build -t upi-pyspark:3.5.5 (Join-Path $root 'spark')
if ($LASTEXITCODE -ne 0) { throw 'Spark image build failed.' }
if (-not $Network) {
    $namenodes = @(docker ps -q --filter 'label=com.docker.compose.service=namenode' --filter 'label=com.docker.compose.project=upi-bigdata-analytics')
    if ($LASTEXITCODE -ne 0 -or $namenodes.Count -ne 1) { throw 'Expected one project NameNode. Supply -Network if using a different Compose project name.' }
    $Network = docker inspect $namenodes[0] --format '{{range $name, $value := .NetworkSettings.Networks}}{{$name}}{{end}}'
}
if (-not $Network) { throw 'Unable to identify the NameNode network.' }
docker run --rm --network $Network --memory 1536m -e HADOOP_USER_NAME=hadoop upi-pyspark:3.5.5 --input $InputPath --output $OutputPath --expected-count $ExpectedCount
if ($LASTEXITCODE -ne 0) { throw 'Spark execution failed.' }
