# ST-28-02. Defaults to a read-only check. Replay verifies Gold before replacing it.
[CmdletBinding()]
param(
    [ValidateSet("check", "publish", "replay")]
    [string] $Action = "check"
)

$ErrorActionPreference = "Stop"
$Action = $Action.ToLowerInvariant()
$driver = "sahlpay-us28-export"
Push-Location (Split-Path -Parent $PSScriptRoot)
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
        "/home/spark/graph/graphframes/run_us28_export.py",
        "--action", $Action
    )
    $lines = @(& docker @dockerArgs | ForEach-Object {
        Write-Host $_
        $_
    })
    $marker = "US-28 $($Action.ToUpperInvariant()) OK"
    if ($LASTEXITCODE -ne 0 -or -not ($lines -like "$marker*")) {
        throw "US-28 $Action failed. Check the Spark log above."
    }
    if ($Action -eq "replay" -and -not ($lines -like "IDEMPOTENCE OK*")) {
        throw "Missing idempotence check."
    }
}
finally {
    Pop-Location
}
