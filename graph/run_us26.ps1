# ST-26-01. Check, publish or verify the US-26 common subgraph on the Spark cluster.
#   check   : extract from s3a://lake/silver/graph/ and print the fingerprint, no writes
#   publish : write s3a://lake/gold/graph_comparison/subgraph/ (refused if it exists)
#   verify  : fingerprint of the published Parquet in PySpark AND in Scala, then compare
# ST-26-02.
#   graphframes : time GraphFrames on the subgraph and export results and timings
#                 (-Overwrite to measure again)
[CmdletBinding()]
param(
    [ValidateSet("check", "publish", "verify", "graphframes")]
    [string] $Action = "check",
    [switch] $Overwrite
)

$ErrorActionPreference = "Stop"
$repo = Split-Path -Parent $PSScriptRoot
$driver = "sahlpay-us26-driver"
$cluster = @(
    "--master", "spark://spark-master:7077",
    "--deploy-mode", "client",
    "--executor-memory", "1g",
    "--executor-cores", "2",
    "--total-executor-cores", "4",
    "--conf", "spark.driver.host=$driver",
    "--conf", "spark.driver.bindAddress=0.0.0.0",
    "--conf", "spark.ui.showConsoleProgress=false"
)

function Invoke-Driver([string] $Entrypoint, [string[]] $Arguments, [string] $Stdin) {
    $dockerArgs = @(
        "compose", "run", "--rm", "-T", "--no-deps",
        "--name", $driver,
        "--volume", "${PSScriptRoot}:/home/spark/graph:ro",
        "--entrypoint", $Entrypoint,
        "jupyter"
    ) + $cluster + $Arguments
    $lines = @($Stdin | & docker @dockerArgs | ForEach-Object {
        Write-Host $_
        $_
    })
    if ($LASTEXITCODE -ne 0) {
        throw "US-26 $Action failed (exit code $LASTEXITCODE). Check the Spark log above."
    }
    return ,$lines
}

function Get-Fingerprint([string[]] $Lines, [string] $Side) {
    $found = @($Lines | Where-Object { $_ -like "US-26 FINGERPRINT *" })
    if ($found.Count -ne 1) {
        throw "Missing $Side fingerprint line."
    }
    return $found[0]
}

Push-Location $repo
try {
    if ($Action -eq "graphframes") {
        $pyArgs = @("/home/spark/graph/graphframes/run_us26_graphframes.py")
        if ($Overwrite) { $pyArgs += "--overwrite" }
    } else {
        $pyArgs = @(
            "/home/spark/graph/graphframes/run_us26_subgraph.py", "--action", $Action.ToLowerInvariant()
        )
    }
    $python = Invoke-Driver "/opt/spark/bin/spark-submit" $pyArgs ""
    $okLine = "US-26 $($Action.ToUpperInvariant()) OK"
    if (-not ($python | Where-Object { $_ -like "$okLine*" })) {
        throw "PySpark step did not print '$okLine'."
    }
    $pyPrint = Get-Fingerprint $python "PySpark"

    if ($Action -eq "verify") {
        # A REPL can exit successfully even if a Scala statement failed.
        $scala = Invoke-Driver "/opt/spark/bin/spark-shell" @(
            "-i", "/home/spark/graph/graphx/us26_fingerprint.scala"
        ) ":quit"
        if ($scala -notcontains "US-26 SCALA FINGERPRINT OK") {
            throw "Scala fingerprint failed. Check the spark-shell output above."
        }
        $scalaPrint = Get-Fingerprint $scala "Scala"
        Write-Host ""
        Write-Host "PySpark: $pyPrint"
        Write-Host "Scala  : $scalaPrint"
        if ($pyPrint -cne $scalaPrint) {
            throw "PySpark and Scala do not read the same subgraph."
        }
        Write-Host "US-26 SAME SUBGRAPH OK"
    }
}
finally {
    Pop-Location
}
