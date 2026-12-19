# ST-25-01 to ST-25-05. Default task: read only.
[CmdletBinding()]
param(
    [ValidateSet("fixture", "parquet")]
    [string] $Source = "fixture",
    [string] $GraphPath,
    [ValidateSet("load", "degrees", "components", "pagerank", "full")]
    [string] $Task = "load",
    [ValidateScript({ $_ -gt 0 -and $_ -lt 0.15 })]
    [double] $Tolerance = 0.0001,
    [ValidateRange(0, 900)]
    [int] $UiSeconds = 120,
    [switch] $UpdateReport
)

$ErrorActionPreference = "Stop"
$driver = "sahlpay-us25-driver"
$mode = $Source.ToLowerInvariant()
$taskName = $Task.ToLowerInvariant()
$tol = $Tolerance.ToString("R", [Globalization.CultureInfo]::InvariantCulture)
if ([string]::IsNullOrWhiteSpace($GraphPath)) {
    $GraphPath = if ($mode -eq "fixture") {
        "/home/spark/graph/fixtures/us23"
    } else {
        "s3a://lake/silver/graph/"
    }
}

$full = $taskName -eq "full"
if ($full -and ($mode -ne "parquet" -or $GraphPath -cne "s3a://lake/silver/graph/")) {
    throw "Use -Source parquet -Task full with the default US-23 graph."
}
if ($UpdateReport -and -not $full) { throw "-UpdateReport requires -Task full." }

Push-Location (Split-Path -Parent $PSScriptRoot)
try {
    if ($UpdateReport) {
        $report = Join-Path (Get-Location).Path "docs/epics/epic-06/us-25-graphx.md"
        $original = [IO.File]::ReadAllText($report)
        $begin = "<!-- US25:BEGIN -->"
        $end = "<!-- US25:END -->"
        $left = $original.IndexOf($begin)
        $right = $original.IndexOf($end)
        if ($left -lt 0 -or $right -le $left -or $original.LastIndexOf($begin) -ne $left -or
            $original.LastIndexOf($end) -ne $right) { throw "Invalid US-25 report markers." }
    }
    $dockerArgs = @(
        "compose", "run", "--rm", "-T", "--no-deps",
        "--name", $driver,
        "--volume", "${PSScriptRoot}:/home/spark/graph:ro",
        "-e", "US25_SOURCE=$mode",
        "-e", "US25_GRAPH_PATH=$GraphPath",
        "-e", "US25_TOLERANCE=$tol"
    )
    if ($full) {
        $dockerArgs += @("-e", "US25_FULL=1", "-e", "US25_UI_SECONDS=$UiSeconds")
        if ($UiSeconds -gt 0) {
            $dockerArgs += @("--publish", "127.0.0.1:4050:4040")
            Write-Host "Spark UI during execution: http://127.0.0.1:4050/jobs/"
        }
    }
    $dockerArgs += @(
        "--entrypoint", "/opt/spark/bin/spark-shell", "jupyter",
        "--master", "spark://spark-master:7077",
        "--deploy-mode", "client",
        "--executor-memory", "1g",
        "--executor-cores", "2",
        "--total-executor-cores", "4",
        "--conf", "spark.driver.host=$driver",
        "--conf", "spark.driver.bindAddress=0.0.0.0",
        "--conf", "spark.ui.showConsoleProgress=false",
        "--conf", "spark.sql.shuffle.partitions=4"
    )
    if ($full) {
        $dockerArgs += @("--name", "SahlPay-US25-GraphX", "--conf", "spark.ui.port=4040")
    }
    $scripts = @("load_graph")
    if ($full) { $scripts += @("degrees", "components", "pagerank", "full") }
    elseif ($taskName -ne "load") { $scripts += $taskName }
    foreach ($scriptName in $scripts) {
        $dockerArgs += @("-i", "/home/spark/graph/graphx/us25_${scriptName}.scala")
    }
    # A REPL can exit successfully even if a Scala statement failed.
    $lines = @(":quit" | & docker @dockerArgs | ForEach-Object {
        Write-Host $_
        $_
    })
    if ($LASTEXITCODE -ne 0 -or $lines -notcontains "US-25 LOAD OK") {
        throw "GraphX load or container failed. Check the spark-shell output above."
    }
    $success = if ($full) { "US-25 FULL VALIDATION OK" } else { "US-25 $($taskName.ToUpperInvariant()) OK" }
    if ($lines -notcontains $success) { throw "GraphX $taskName failed. Check the spark-shell output above." }
    if ($UpdateReport) {
        $first = [array]::IndexOf($lines, "===== ST-25-05 | GRAPHX FULL =====")
        $last = [array]::IndexOf($lines, $success)
        if ($first -lt 0 -or $last -le $first) { throw "Incomplete summary. Report unchanged." }
        $summary = $lines[$first..$last] -join "`n"
        foreach ($required in @("master=spark://spark-master:7077", "Application: app-", "Top degrees:",
                "Components=", "Top PageRank:", "Gold: s3a://lake/gold/graph_metrics/graphx/",
                "Parquet read-back: 3/3 OK")) {
            if (-not $summary.Contains($required)) { throw "Missing summary field: $required" }
        }
        if ([IO.File]::ReadAllText($report) -cne $original) { throw "Report edited during execution. No changes made." }
        $block = @($begin, '```text', $summary, '```', $end) -join "`n"
        $newText = $original.Substring(0, $left) + $block + $original.Substring($right + $end.Length)
        $temp = "$report.$([guid]::NewGuid()).tmp"
        try {
            [IO.File]::WriteAllText($temp, $newText, [Text.UTF8Encoding]::new($false))
            [IO.File]::Replace($temp, $report, "$temp.bak")
        } finally {
            Remove-Item -LiteralPath $temp, "$temp.bak" -ErrorAction SilentlyContinue
        }
        Write-Host "US-25 REPORT UPDATED"
    }
} finally {
    Pop-Location
}
