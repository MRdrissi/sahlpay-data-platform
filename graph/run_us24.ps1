# ST-24-04. Read the US-23 graph via the Spark cluster.
[CmdletBinding()]
param([switch] $UpdateReport)

$ErrorActionPreference = "Stop"
$repo = Split-Path -Parent $PSScriptRoot
$driver = "sahlpay-us24-driver"
$report = Join-Path $repo "docs/epics/epic-06/us-24-graphframes.md"
$begin = "<!-- US24:BEGIN -->"
$end = "<!-- US24:END -->"

Push-Location $repo
try {
    if ($UpdateReport) {
        $original = [IO.File]::ReadAllText($report)
        $left = $original.IndexOf($begin)
        $right = $original.IndexOf($end)
        if ($left -lt 0 -or $right -le $left -or
            $original.LastIndexOf($begin) -ne $left -or $original.LastIndexOf($end) -ne $right) {
            throw "Invalid US-24 report markers."
        }
    }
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
        "/home/spark/graph/graphframes/run_us24_graphframes.py"
    )
    $lines = @(& docker @dockerArgs | ForEach-Object {
        Write-Host $_
        $_
    })
    if ($LASTEXITCODE -ne 0) {
        throw "US-24 failed (exit code $LASTEXITCODE). Report unchanged."
    }
    $first = [array]::IndexOf($lines, "[3/3] US-24 SUMMARY")
    $last = [array]::IndexOf($lines, "US-24 VALIDATION OK")
    if ($first -lt 0 -or $last -le $first) {
        throw "Incomplete validation output. Report unchanged."
    }
    if ($UpdateReport) {
        $summary = $lines[$first..$last] -join "`n"
        if (-not $summary.Contains("Master: spark://spark-master:7077 |") -or
            -not $summary.Contains("Elapsed") -or [IO.File]::ReadAllText($report) -cne $original) {
            throw "Unexpected master, missing timings or modified report. Report unchanged."
        }
        $block = @($begin, '```text', $summary, '```', $end) -join "`n"
        $newText = $original.Substring(0, $left) + $block + $original.Substring($right + $end.Length)
        $temp = "$report.$([guid]::NewGuid()).tmp"
        try {
            [IO.File]::WriteAllText($temp, $newText, [Text.UTF8Encoding]::new($false))
            [IO.File]::Replace($temp, $report, "$temp.bak")
        }
        finally {
            Remove-Item -LiteralPath $temp, "$temp.bak" -ErrorAction SilentlyContinue
        }
        Write-Host "US-24 REPORT UPDATED"
    }
}
finally {
    Pop-Location
}
