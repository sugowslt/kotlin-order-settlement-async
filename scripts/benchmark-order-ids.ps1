# Reserve a contiguous range for every step before any benchmark worker starts.
function New-BenchmarkOrderPlan {
    param([object[]]$Steps, [Nullable[long]]$OrderIdBase)

    if ($null -eq $Steps -or $Steps.Count -eq 0) { throw "At least one load step is required." }
    if ($null -eq $OrderIdBase) {
        # Only an explicit range or a fresh ledger guarantees separation across runs.
        $random = [BitConverter]::ToInt64([guid]::NewGuid().ToByteArray(), 0)
        $OrderIdBase = ($random -band 4503599627370495L) + 1L
    }
    if ($OrderIdBase -le 0) { throw "OrderIdBase must be a positive Int64." }

    $offset = 0L
    $plan = foreach ($step in $Steps) {
        if ($step.seconds -lt 1 -or $step.targetRps -lt 1 -or $step.concurrency -lt 1) {
            throw "Seconds, TargetRps and Concurrency must be positive."
        }
        $count = [long]$step.seconds * [long]$step.targetRps
        if ($count -gt [int]::MaxValue) { throw "Step exceeds the result collection capacity." }
        if ($count - 1L -gt [long]::MaxValue - $OrderIdBase - $offset) {
            throw "The requested order ID range exceeds Int64.MaxValue."
        }

        $first = $OrderIdBase + $offset
        [pscustomobject]@{
            firstOrderId = $first
            lastOrderId = $first + ($count - 1L)
            requests = [int]$count
            concurrency = [int]$step.concurrency
        }
        $offset += $count
    }
    return $plan
}

function Get-BenchmarkOrderWorkers {
    param([object]$Stage)

    # Worker w takes offsets w, w + concurrency, ...; only the first remainder workers
    # receive an extra request. Zero-request workers need no process.
    $perWorker = [int][math]::Floor($Stage.requests / $Stage.concurrency)
    $remainder = $Stage.requests % $Stage.concurrency
    $active = [math]::Min($Stage.requests, $Stage.concurrency)
    for ($w = 0; $w -lt $active; $w++) {
        [pscustomobject]@{
            worker = $w + 1
            firstOrderId = $Stage.firstOrderId + $w
            requests = $perWorker + [int]($w -lt $remainder)
        }
    }
}
