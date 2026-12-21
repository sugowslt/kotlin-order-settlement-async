# Pure allocator checks. Never start a job, send a request or write a benchmark result.
Set-StrictMode -Version Latest
$ErrorActionPreference = "Stop"
. (Join-Path $PSScriptRoot "benchmark-order-ids.ps1")

function New-Step([int]$Requests, [int]$Workers) {
    return @{ seconds = 1; targetRps = $Requests; concurrency = $Workers }
}

function Assert-Rejected([scriptblock]$Action, [string]$Reason) {
    try { & $Action | Out-Null }
    catch { if ($_.Exception.Message -like "*$Reason*") { return }; throw }
    throw "Expected rejection: $Reason"
}

function Assert-Range([object[]]$Steps, [long]$First, [long]$Last) {
    $plan = @(New-BenchmarkOrderPlan -Steps $Steps -OrderIdBase $First)
    if ($plan.Count -ne $Steps.Count -or $plan[0].firstOrderId -ne $First -or $plan[-1].lastOrderId -ne $Last) {
        throw "Incorrect run boundaries."
    }
    $seen = [System.Collections.Generic.HashSet[long]]::new()
    foreach ($stage in $plan) {
        $workers = @(Get-BenchmarkOrderWorkers $stage)
        if ($workers.Count -ne [math]::Min($stage.requests, $stage.concurrency)) { throw "Unexpected worker count." }
        foreach ($lane in $workers) {
            if ($lane.requests -le 0) { throw "Unexpected empty worker." }
            for ($i = 0; $i -lt $lane.requests; $i++) {
                $id = $lane.firstOrderId + [long]$i * $stage.concurrency
                if ($id -isnot [long] -or $id -lt $stage.firstOrderId -or $id -gt $stage.lastOrderId -or -not $seen.Add($id)) {
                    throw "Duplicate or out-of-range order ID: $id"
                }
            }
        }
    }
    if ($seen.Count -ne ($Last - $First + 1L)) { throw "Gap in run." }
}

$max = [long]::MaxValue
Assert-Range @((New-Step 1 1)) 1 1
Assert-Range @((New-Step 1 1)) $max $max
Assert-Range @((New-Step 3 50), (New-Step 5 2)) ($max - 7L) $max
Assert-Range @((New-Step 54 27), (New-Step 997 220), (New-Step 123 100)) 50 1223
Assert-Range @(@{ seconds = 3; targetRps = 17; concurrency = 11 }) 100 150

$one = @(New-Step 1 1)
Assert-Rejected { New-BenchmarkOrderPlan $one 0 } "positive Int64"
Assert-Rejected { New-BenchmarkOrderPlan $one -1 } "positive Int64"
Assert-Rejected { New-BenchmarkOrderPlan @() 1 } "At least one"
Assert-Rejected { New-BenchmarkOrderPlan @(New-Step 0 1) 1 } "must be positive"
Assert-Rejected { New-BenchmarkOrderPlan @(New-Step 1 0) 1 } "must be positive"
Assert-Rejected { New-BenchmarkOrderPlan @(@{ seconds = -1; targetRps = 10; concurrency = 1 }) 1 } "must be positive"
Assert-Rejected { New-BenchmarkOrderPlan @(@{ seconds = 2; targetRps = [int]::MaxValue; concurrency = 1 }) 1 } "capacity"
Assert-Rejected { New-BenchmarkOrderPlan @((New-Step 4 2), (New-Step 4 2)) ($max - 6L) } "Int64.MaxValue"

$randomPlan = New-BenchmarkOrderPlan $one
if ($randomPlan.firstOrderId -lt 1 -or $randomPlan.firstOrderId -gt 4503599627370496L) { throw "Random base outside 52-bit window." }
Write-Host "Passed 5 exact ID ranges, 8 preflight rejections and the default range check."
