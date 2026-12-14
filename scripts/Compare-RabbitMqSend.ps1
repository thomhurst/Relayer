# Run from the repository root against a disposable broker.
param([Parameter(Mandatory)][string]$OutputDirectory)

$ErrorActionPreference = 'Stop'
if (-not $env:RELAYER_RABBITMQ_URI) {
    throw 'Set RELAYER_RABBITMQ_URI to a disposable RabbitMQ broker.'
}

New-Item -ItemType Directory -Force $OutputDirectory | Out-Null
$project = 'benchmarks/ConfirmedSend'
dotnet build -c Release $project
if ($LASTEXITCODE) { throw 'Benchmark build failed.' }

dotnet list $project package --include-transitive --no-restore > "$OutputDirectory/packages.txt"
if ($LASTEXITCODE) { throw 'Could not record package versions.' }

$rows = foreach ($sender in 'native', 'relayer', 'masstransit', 'rebus',
        'rebus', 'masstransit', 'relayer', 'native',
        'relayer', 'native', 'rebus', 'masstransit') {
    $sample = dotnet "$project/bin/Release/net10.0/ConfirmedSend.dll" $sender
    if ($LASTEXITCODE) { throw "Failed $sender sample." }
    $row = $sample | ConvertFrom-Json
    if ($row.count -ne 1000 -or $row.warmup -ne 100 -or $row.sender -ne $sender -or $row.delivered -ne 1101 -or $row.duplicates -ne 0) {
        throw "Unexpected $sender sample."
    }
    $row
}
$rows | Export-Csv "$OutputDirectory/samples.csv"
$summary = foreach ($group in $rows | Group-Object sender) {
    foreach ($metric in 'messagesPerSecond','p50Us','p95Us','p99Us','allocatedBytesPerSend',
            'cpuSecondsPerMillion','workingSetBytes','firstConfirmMs') {
        $values = $group.Group.$metric | Sort-Object
        [pscustomobject]@{
            sender = $group.Name
            metric = $metric
            minimum = $values[0]
            median = $values[1]
            maximum = $values[2]
        }
    }
}
$summary | Export-Csv "$OutputDirectory/ranges.csv"
$summary | Format-Table
