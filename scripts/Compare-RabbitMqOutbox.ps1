# Run from the repository root against a disposable broker and PostgreSQL instance.
param([Parameter(Mandatory)][string]$OutputDirectory)

$ErrorActionPreference = 'Stop'
if (-not $env:RELAYER_RABBITMQ_URI -or -not $env:RELAYER_POSTGRES) {
    throw 'Set RELAYER_RABBITMQ_URI and RELAYER_POSTGRES for disposable services.'
}

New-Item -ItemType Directory -Force $OutputDirectory | Out-Null
$project = 'benchmarks/Outbox'
dotnet build -c Release $project
if ($LASTEXITCODE) { throw 'Benchmark build failed.' }

dotnet list $project package --include-transitive > "$OutputDirectory/packages.txt"
if ($LASTEXITCODE) { throw 'Failed to record packages.' }

$rows = foreach ($sender in 'relayer', 'cap', 'masstransit', 'cap', 'masstransit', 'relayer', 'masstransit', 'relayer', 'cap') {
    $sample = dotnet "$project/bin/Release/net10.0/Outbox.dll" $sender
    if ($LASTEXITCODE) { throw "Failed $sender sample." }
    $row = $sample | ConvertFrom-Json
    if ($row.sender -ne $sender -or $row.delivered -ne 1101 -or $row.duplicates -ne 0) {
        throw "Unexpected $sender sample."
    }
    $row
}
$rows | Export-Csv "$OutputDirectory/samples.csv"
$summary = foreach ($group in $rows | Group-Object sender) {
    foreach ($metric in 'messagesPerSecond','commitP50Us','commitP95Us','commitP99Us',
            'deliveryP50Us','deliveryP95Us','deliveryP99Us','allocatedBytesPerSend',
            'cpuSecondsPerMillion','workingSetBytes','firstCommitMs','firstDeliveryMs') {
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
