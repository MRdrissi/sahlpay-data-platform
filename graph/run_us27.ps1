# ST-27-03. Detect anomalies on the full US-23 graph with the Spark cluster.
#   check   : signals, recall, false positives and sensitivity, no writes
#   publish : same, then write s3a://lake/gold/graph_anomalies/{signals,evaluation,sensitivity}/
#             (-Overwrite to replace a previous publication)
[CmdletBinding()]
param(
    [ValidateSet("check", "publish")]
    [string] $Action = "check",
    [switch] $Overwrite
)

$ErrorActionPreference = "Stop"
$repo = Split-Path -Parent $PSScriptRoot
$driver = "sahlpay-us27-driver"

Push-Location $repo
try {
    $dockerArgs = @(
        "compose", "run", "--rm", "-T", "--no-deps",
        "--name", $driver,
        "--volume", "${PSScriptRoot}:/home/spark/graph:ro",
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
        "/home/spark/graph/graphframes/run_us27_detection.py",
        "--action", $Action
    )
    if ($Overwrite) { $dockerArgs += "--overwrite" }
    $lines = @(& docker @dockerArgs | ForEach-Object {
        Write-Host $_
        $_
    })
    if ($LASTEXITCODE -ne 0) {
        throw "US-27 $Action failed (exit code $LASTEXITCODE). Check the Spark log above."
    }
    $okLine = "US-27 $($Action.ToUpperInvariant()) OK"
    if (-not ($lines | Where-Object { $_ -like "$okLine*" })) {
        throw "US-27 $Action did not print '$okLine'."
    }
}
finally {
    Pop-Location
}
