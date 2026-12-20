# Launch a disposable Spark driver on the existing Compose network.
[CmdletBinding()]
param(
    [ValidateSet("check", "publish", "replay")]
    [string] $Action = "check"
)

$ErrorActionPreference = "Stop"
$repo = Split-Path -Parent $PSScriptRoot
$driver = "sahlpay-us23-driver"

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
        "/home/spark/graph/graphframes/run_us23_graph.py",
        "--action", $Action.ToLowerInvariant()
    )
    & docker @dockerArgs
    if ($LASTEXITCODE -ne 0) {
        throw "US-23 $Action failed (exit code $LASTEXITCODE). Check the Spark log above."
    }
}
finally {
    Pop-Location
}
