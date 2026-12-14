# Run from the repository root against a disposable broker.
param([Parameter(Mandatory)][string]$OutputDirectory)

$ErrorActionPreference = 'Stop'
if (-not $env:RELAYER_RABBITMQ_URI) {
    throw 'Set RELAYER_RABBITMQ_URI to a disposable RabbitMQ broker.'
}

New-Item -ItemType Directory -Force $OutputDirectory | Out-Null
$project = 'benchmarks/Receive'
dotnet build -c Release $project
if ($LASTEXITCODE) { throw 'Benchmark build failed.' }

dotnet list $project package --include-transitive > "$OutputDirectory/packages.txt"
if ($LASTEXITCODE) { throw 'Package inventory failed.' }

$rows = foreach ($receiver in 'native', 'relayer', 'masstransit', 'rebus', 'wolverine', 'brighter',
        'brighter', 'wolverine', 'rebus', 'masstransit', 'relayer', 'native',
        'rebus', 'wolverine', 'brighter', 'native', 'relayer', 'masstransit') {
    $sample = dotnet "$project/bin/Release/net10.0/Receive.dll" $receiver
    if ($LASTEXITCODE) { throw "Failed $receiver sample." }
    $row = $sample | ConvertFrom-Json
    if ($row.receiver -ne $receiver -or $row.delivered -ne 1101 -or $row.duplicates -ne 0) {
        throw "Unexpected $receiver sample."
    }
    $row
}
$rows | Export-Csv "$OutputDirectory/samples.csv"
$summary = foreach ($group in $rows | Group-Object receiver) {
    foreach ($metric in 'messagesPerSecond','p50Us','p95Us','p99Us','allocatedBytesPerReceive',
            'cpuSecondsPerMillion','workingSetBytes','firstHandlerMs') {
        $values = $group.Group.$metric | Sort-Object
        [pscustomobject]@{
            receiver = $group.Name
            metric = $metric
            minimum = $values[0]
            median = $values[1]
            maximum = $values[2]
        }
    }
}
$summary | Export-Csv "$OutputDirectory/ranges.csv"
$summary | Format-Table
