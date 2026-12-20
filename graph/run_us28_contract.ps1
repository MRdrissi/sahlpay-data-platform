# ST-28-01. Fixture only. No production data or Gold output is accessed.
[CmdletBinding()]
param()

$ErrorActionPreference = "Stop"
$driver = "sahlpay-us28-contract"
Push-Location (Split-Path -Parent $PSScriptRoot)
try {
    $dockerArgs = @(
        "compose", "run", "--rm", "-T", "--no-deps",
        "--name", $driver,
        "--volume", "${PSScriptRoot}:/home/spark/graph:ro",
        "-e", "US28_TEST_MINIO=1",
        "--entrypoint", "/opt/spark/bin/spark-submit",
        "jupyter",
        "--master", "spark://spark-master:7077",
        "--deploy-mode", "client",
        "--executor-memory", "1g",
        "--executor-cores", "2",
        "--total-executor-cores", "4",
        "--conf", "spark.driver.host=$driver",
        "--conf", "spark.driver.bindAddress=0.0.0.0",
        "--conf", "spark.ui.showConsoleProgress=false",
        "/home/spark/graph/tests/test_us28_graph_analysis.py"
    )
    $lines = @(& docker @dockerArgs | ForEach-Object {
        Write-Host $_
        $_
    })
    if ($LASTEXITCODE -ne 0 -or $lines -notcontains "US-28 CONTRACT OK") {
        throw "US-28 contract checks failed. Inspect the Spark log."
    }
    if (-not ($lines -match '^Destination: s3a://lake/_tests/us28/[0-9a-f]{32}/graph_analysis/$')) {
        throw "Expected an isolated MinIO test directory."
    }
}
finally {
    Pop-Location
}
