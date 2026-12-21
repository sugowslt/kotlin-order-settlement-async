param(
    [string]$BaseUrl = "http://localhost:8080",
    [string]$OutFile = "c:\backendgo\project2\performance-week2-result.json",
    [Nullable[long]]$OrderIdBase
)

Set-StrictMode -Version Latest
$ErrorActionPreference = "Stop"
. (Join-Path $PSScriptRoot "benchmark-order-ids.ps1")

function Get-P95 {
    param([double[]]$Values)
    if ($Values.Count -eq 0) { return 0.0 }
    $sorted = $Values | Sort-Object
    $idx = [math]::Ceiling($sorted.Count * 0.95) - 1
    if ($idx -lt 0) { $idx = 0 }
    return [math]::Round([double]$sorted[$idx], 2)
}

function Invoke-Scenario {
    param(
        [string]$Name,
        [object]$OrderRange,
        [int]$Seconds,
        [int]$Concurrency,
        [double]$FailRatio,
        [int]$TargetRps
    )

    $jobs = @()
    foreach ($lane in (Get-BenchmarkOrderWorkers $OrderRange)) {
        $jobs += Start-Job -ScriptBlock {
            param($RequestsForWorker, $FailRatio, $BaseUrl, $Worker, $TargetRps, $Concurrency, [long]$FirstOrderId)

            $rows = New-Object System.Collections.Generic.List[object]
            $workerRps = [math]::Max(1.0, [double]$TargetRps / [double]$Concurrency)
            $targetIntervalMs = [math]::Max(1.0, 1000.0 / $workerRps)
            $nextTick = [DateTime]::UtcNow

            for ($i = 0; $i -lt $RequestsForWorker; $i++) {
                $now = [DateTime]::UtcNow
                if ($now -lt $nextTick) {
                    Start-Sleep -Milliseconds ([int][math]::Max(1, ($nextTick - $now).TotalMilliseconds))
                }

                $orderId = $FirstOrderId + [long]$i * $Concurrency
                $forceFail = ((Get-Random -Minimum 0.0 -Maximum 1.0) -lt $FailRatio)
                $traceId = "trace-week2-{0}-{1}" -f $Worker, ([guid]::NewGuid().ToString("N").Substring(0, 8))

                $payloadObj = @{
                    orderId = $orderId
                    userId = 2000 + $Worker
                    amount = 12345.67
                    currency = "KRW"
                    traceId = $traceId
                    forceFail = $forceFail
                }

                $body = $payloadObj | ConvertTo-Json -Compress
                $sw = [System.Diagnostics.Stopwatch]::StartNew()
                $isError = $false
                $statusCode = 202

                try {
                    Invoke-RestMethod -Uri "$BaseUrl/api/v1/events/orders" -Method Post -ContentType "application/json" -Body $body -TimeoutSec 15 | Out-Null
                }
                catch {
                    $isError = $true
                    $statusCode = 500
                }
                finally {
                    $sw.Stop()
                }

                $rows.Add([pscustomobject]@{
                    ms = [double]$sw.Elapsed.TotalMilliseconds
                    error = [bool]$isError
                    statusCode = [int]$statusCode
                }) | Out-Null

                $nextTick = $nextTick.AddMilliseconds($targetIntervalMs)
            }

            return $rows
        } -ArgumentList $lane.requests, $FailRatio, $BaseUrl, $lane.worker, $TargetRps, $Concurrency, $lane.firstOrderId
    }

    Wait-Job -Job $jobs | Out-Null
    $allRows = @($jobs | Receive-Job)
    $jobs | Remove-Job -Force | Out-Null

    $latencies = @($allRows | ForEach-Object { [double]$_.ms })
    $total = $allRows.Count
    $errors = @($allRows | Where-Object { $_.error }).Count
    $errorRate = if ($total -eq 0) { 0 } else { [math]::Round(($errors / $total) * 100, 2) }
    $avg = if ($total -eq 0) { 0 } else { [math]::Round((($latencies | Measure-Object -Average).Average), 2) }
    $p95 = Get-P95 -Values $latencies
    $tps = [math]::Round(($total / $Seconds), 2)

    return [pscustomobject]@{
        scenario = $Name
        seconds = $Seconds
        concurrency = $Concurrency
        targetRps = $TargetRps
        failRatio = $FailRatio
        requests = $total
        errors = $errors
        errorRate = $errorRate
        avgMs = $avg
        p95Ms = $p95
        tps = $tps
    }
}

$steps = @(
    @{ name = "Warmup"; seconds = 30; concurrency = 10; targetRps = 100; failRatio = 0.0; pause = 10 },
    @{ name = "A"; seconds = 60; concurrency = 10; targetRps = 120; failRatio = 0.0; pause = 15 },
    @{ name = "B"; seconds = 180; concurrency = 50; targetRps = 300; failRatio = 0.0; pause = 20 },
    @{ name = "C"; seconds = 180; concurrency = 30; targetRps = 200; failRatio = 0.05; pause = 0 }
)
$orderPlan = @(New-BenchmarkOrderPlan -Steps $steps -OrderIdBase $OrderIdBase)
Write-Host "[Order IDs] $($orderPlan[0].firstOrderId)..$($orderPlan[-1].lastOrderId)"
$results = @()
for ($s = 0; $s -lt $steps.Count; $s++) {
    $step = $steps[$s]
    Write-Host "[$($step.name)] sec=$($step.seconds), c=$($step.concurrency), rps=$($step.targetRps), failRatio=$($step.failRatio)"
    $result = Invoke-Scenario -OrderRange $orderPlan[$s] -Name $step.name -Seconds $step.seconds -Concurrency $step.concurrency -FailRatio $step.failRatio -TargetRps $step.targetRps
    if ($step.name -ne "Warmup") { $results += $result }
    if ($step.pause -gt 0) { Start-Sleep -Seconds $step.pause }
}

$results | ConvertTo-Json -Depth 4 | Set-Content -Path $OutFile -Encoding UTF8
$results | Format-Table scenario,seconds,concurrency,requests,errors,errorRate,avgMs,p95Ms,tps -AutoSize | Out-String | Write-Host
Write-Host "Saved: $OutFile"
