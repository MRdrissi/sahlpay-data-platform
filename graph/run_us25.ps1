# ST-25-01 to ST-25-04. The default task only reads the graph.
[CmdletBinding()]
param(
    [ValidateSet("fixture", "parquet")]
    [string] $Source = "fixture",
    [string] $GraphPath,
    [ValidateSet("load", "degrees", "components", "pagerank")]
    [string] $Task = "load",
    [ValidateScript({ $_ -gt 0 -and $_ -lt 0.15 })]
    [double] $Tolerance = 0.0001
)

$ErrorActionPreference = "Stop"
$driver = "sahlpay-us25-driver"
$mode = $Source.ToLowerInvariant()
$tol = $Tolerance.ToString("R", [Globalization.CultureInfo]::InvariantCulture)
if ([string]::IsNullOrWhiteSpace($GraphPath)) {
    $GraphPath = if ($mode -eq "fixture") {
        "/home/spark/graph/fixtures/us23"
    } else {
        "s3a://lake/silver/graph/"
    }
}

Push-Location (Split-Path -Parent $PSScriptRoot)
try {
    $dockerArgs = @(
        "compose", "run", "--rm", "-T", "--no-deps",
        "--name", $driver,
        "--volume", "${PSScriptRoot}:/home/spark/graph:ro",
        "-e", "US25_SOURCE=$mode",
        "-e", "US25_GRAPH_PATH=$GraphPath",
        "-e", "US25_TOLERANCE=$tol",
        "--entrypoint", "/opt/spark/bin/spark-shell",
        "jupyter",
        "--master", "spark://spark-master:7077",
        "--deploy-mode", "client",
        "--executor-memory", "1g",
        "--executor-cores", "2",
        "--total-executor-cores", "4",
        "--conf", "spark.driver.host=$driver",
        "--conf", "spark.driver.bindAddress=0.0.0.0",
        "--conf", "spark.ui.showConsoleProgress=false",
        "--conf", "spark.sql.shuffle.partitions=4",
        "-i", "/home/spark/graph/graphx/us25_load_graph.scala"
    )
    $taskName = $Task.ToLowerInvariant()
    if ($taskName -ne "load") {
        $dockerArgs += @("-i", "/home/spark/graph/graphx/us25_${taskName}.scala")
    }
    # A REPL can exit successfully even if a Scala statement failed.
    $lines = @(":quit" | & docker @dockerArgs | ForEach-Object {
        Write-Host $_
        $_
    })
    if ($LASTEXITCODE -ne 0 -or $lines -notcontains "US-25 LOAD OK") {
        throw "GraphX load failed. Check the spark-shell output above."
    }
    if ($taskName -ne "load" -and $lines -notcontains "US-25 $($taskName.ToUpperInvariant()) OK") {
        throw "GraphX $taskName or Parquet validation failed. Check the spark-shell output above."
    }
}
finally {
    Pop-Location
}
