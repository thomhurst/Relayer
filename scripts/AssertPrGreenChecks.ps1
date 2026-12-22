#!/usr/bin/env pwsh
# Check evaluation for Assert-PrGreen.ps1, kept free of `gh` calls so it can be unit tested
# (scripts/Test-AssertPrGreenChecks.ps1).

# Workflows whose every job feeds a required check (`CI Passed` aggregates all of ci.yml).
# GitHub's auto-merge waits for required checks, so only these may still be pending when
# auto-merge is armed. Test-AssertPrGreenChecks.ps1 pins the aggregator's coverage.
$AutoMergeAwaitedWorkflows = @('CI')

$PassingConclusions = @('SUCCESS', 'SKIPPED', 'NEUTRAL')
$PendingStates = @('EXPECTED', 'REQUESTED', 'WAITING', 'QUEUED', 'PENDING', 'IN_PROGRESS')

# GitHub calculates mergeability in the background and reports UNKNOWN until it finishes, for
# example right after `gh pr ready`. Reads again while it does, for at most 30 seconds, and
# returns the last view, so the caller still denies a value that stays UNKNOWN.
function Get-SettledPullRequest {
    param(
        [Parameter(Mandatory)][scriptblock]$Fetch,
        [int]$Attempts = 7,
        [int]$DelaySeconds = 5
    )

    for ($attempt = 1; ; $attempt++) {
        $view = & $Fetch
        if ($view.mergeable -cne 'UNKNOWN' -or $attempt -ge $Attempts) { return $view }
        Start-Sleep -Seconds $DelaySeconds
    }
}

function Test-IsCheckRun($Check) {
    ([string]$Check.__typename -eq 'CheckRun') -or ($null -ne $Check.status)
}

function Get-CheckLabel($Check) {
    if ($Check.PSObject.Properties['name'] -and $Check.name) { return [string]$Check.name }
    return [string]$Check.context
}

function Get-WorkflowRunId($Check) {
    [long]$id = 0
    if ($Check.PSObject.Properties['detailsUrl'] -and
        $Check.detailsUrl -match '/actions/runs/([0-9]+)/job/[0-9]+(?:[?#].*)?$' -and
        [long]::TryParse($Matches[1], [ref]$id)) {
        return $id
    }
    return 0
}

function Get-LatestWorkflowRunIds([object[]]$Checks, [hashtable]$DraftRuns = @{}) {
    $latest = @{}
    foreach ($check in $Checks) {
        if (-not $check -or -not (Test-IsCheckRun $check) -or -not $check.workflowName) { continue }
        $id = Get-WorkflowRunId $check
        if ($DraftRuns[$id]) { continue }
        if ($id -gt $latest[$check.workflowName]) { $latest[$check.workflowName] = $id }
    }
    return $latest
}

# A replacement run supersedes even jobs it has not registered yet, such as CI Passed.
# Within a run (including retries), or without a run ID, use the latest start per job.
# A check that has not started yet is the newest.
function Select-CurrentCheck {
    [CmdletBinding()]
    param([AllowNull()][object[]]$Checks)

    # Ordinary draft events run in a separate concurrency group. Their skipped jobs
    # must not replace ready validation, even when the draft event arrives later.
    $draftRuns = @{}
    foreach ($check in $Checks) {
        if ($check -and (Test-IsCheckRun $check) -and $check.workflowName -ceq 'CI' -and
            $check.name -ceq 'Detect Changes' -and (Get-CheckState $check) -eq 'SKIPPED') {
            $id = Get-WorkflowRunId $check
            if ($id) { $draftRuns[$id] = $true }
        }
    }

    $runs = Get-LatestWorkflowRunIds $Checks $draftRuns
    $latest = [ordered]@{}
    $statuses = [Collections.Generic.List[object]]::new()
    foreach ($check in @($Checks | Where-Object { $null -ne $_ })) {
        if (-not (Test-IsCheckRun $check)) { $statuses.Add($check); continue }
        $id = Get-WorkflowRunId $check
        # Keep independent work such as a failed Disarm auto-merge job visible.
        if ($draftRuns[$id] -and (Get-CheckState $check) -eq 'SKIPPED') { continue }
        if ($id -and $check.workflowName -and $id -lt $runs[$check.workflowName]) { continue }
        $key = '{0}|{1}' -f $check.workflowName, $check.name
        # ConvertFrom-Json already turns ISO timestamps into DateTime values.
        $value = if ($check.PSObject.Properties['startedAt']) { $check.startedAt } else { $null }
        $started = if ($value -is [DateTime]) { [DateTimeOffset]::new($value.ToUniversalTime()) }
        elseif ($value) { [DateTimeOffset]::Parse([string]$value, [Globalization.CultureInfo]::InvariantCulture).ToUniversalTime() }
        else { [DateTimeOffset]::MaxValue }
        if ($started.Year -le 1) { $started = [DateTimeOffset]::MaxValue }
        if (-not $latest.Contains($key) -or $started -ge $latest[$key].Started) {
            $latest[$key] = @{ Started = $started; Check = $check }
        }
    }
    return @(@($latest.Values | ForEach-Object { $_.Check }) + $statuses)
}

function Get-CheckState($Check) {
    if (Test-IsCheckRun $Check) {
        if ([string]$Check.status -ne 'COMPLETED') { return [string]$Check.status }
        return [string]$Check.conclusion
    }
    return [string]$Check.state
}

function Test-AdvisoryCheck($Check) {
    (Test-IsCheckRun $Check) -and [string]$Check.workflowName -ceq 'Performance'
}

function Test-MergeStateAllowed {
    param([string]$State, [object[]]$Checks, [switch]$ForAutoMerge)

    if ($ForAutoMerge) { return $State -in @('CLEAN', 'BLOCKED', 'UNSTABLE', 'HAS_HOOKS') }
    if ($State -eq 'CLEAN') { return $true }
    # GitHub reports UNSTABLE even when only the advisory workflow is red or pending.
    # Get-CheckDenial still enforces every other check before a merge can proceed.
    if ($State -eq 'UNSTABLE') {
        return @($Checks | Where-Object {
            (Test-AdvisoryCheck $_) -and $PassingConclusions -notcontains (Get-CheckState $_)
        }).Count -gt 0
    }
    return $false
}

# Returns one denial per check that blocks a merge (or, with -ForAutoMerge, arming).
function Get-CheckDenial {
    [CmdletBinding()]
    param(
        [AllowNull()][object[]]$Checks,
        [switch]$ForAutoMerge
    )

    foreach ($check in @($Checks)) {
        $label = Get-CheckLabel $check
        $state = Get-CheckState $check
        if ([string]::IsNullOrWhiteSpace($label) -or [string]::IsNullOrWhiteSpace($state)) {
            "unrecognized check entry: $($check | ConvertTo-Json -Compress)"
            continue
        }
        if (Test-AdvisoryCheck $check) { continue }
        $passing = if (Test-IsCheckRun $check) { $PassingConclusions -contains $state } else { $state -eq 'SUCCESS' }
        if ($passing) { continue }
        if ($ForAutoMerge -and $PendingStates -contains $state -and
            $AutoMergeAwaitedWorkflows -contains [string]$check.workflowName) {
            continue
        }
        "${label}: state=$state"
    }
}

# The Claude review workflow posts one issue comment per run that starts with
# `<!-- REVIEW_RUN: <run>/<attempt>; HEAD: <sha> -->`.
function Get-ClaudeReviewAttempt {
    param([string[]]$Markers, [string]$Head)

    $attempt = $null
    $pattern = '^<!-- REVIEW_RUN: ([1-9][0-9]*)/([1-9][0-9]*); HEAD: ' + [regex]::Escape($Head) + ' -->$'
    # The API returns comments oldest first. Use the latest matching invocation.
    foreach ($marker in $Markers) {
        if ($marker -cmatch $pattern) {
            $attempt = "$($Matches[1])/attempts/$($Matches[2])"
        }
    }
    return $attempt
}

function Test-TrustedClaudeReviewRun {
    param($Run, [int]$Pr, [string]$DefaultBranch)

    if ($Run.path -cne '.github/workflows/claude-code-review.yml' -or
        $Run.status -ne 'completed' -or $Run.conclusion -ne 'success') { return $false }
    # Older heads may still carry a review from the original base-context trigger.
    if ($Run.event -eq 'pull_request_target') { return $true }
    if (-not $DefaultBranch -or $Run.head_branch -cne $DefaultBranch) { return $false }
    if ($Run.display_title -ceq "Review PR $Pr") {
        return $Run.event -in @('workflow_run', 'workflow_dispatch')
    }
    # Recovery dispatches before the explicit run-name used the workflow name.
    return $Run.event -eq 'workflow_dispatch' -and $Run.display_title -ceq 'Claude Code Review'
}
