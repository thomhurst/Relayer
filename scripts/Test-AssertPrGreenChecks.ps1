#!/usr/bin/env pwsh
# Exercises the merge/auto-merge check gate in AssertPrGreenChecks.ps1 and pins the workflow
# contracts it relies on, without GitHub.
$ErrorActionPreference = 'Stop'
. (Join-Path $PSScriptRoot 'AssertPrGreenChecks.ps1')
$workflows = Join-Path $PSScriptRoot '../.github/workflows'

function Assert-Equal($Actual, $Expected, [string]$Message) {
    $actualJson = ConvertTo-Json -InputObject $Actual -Compress -Depth 10
    $expectedJson = ConvertTo-Json -InputObject $Expected -Compress -Depth 10
    if ($actualJson -ne $expectedJson) { throw "$Message. Expected $expectedJson, got $actualJson." }
}

function New-Check([string]$Name, [string]$Workflow, [string]$Status, [string]$Conclusion = '', $StartedAt = '2026-10-28T12:00:00Z', [long]$RunId = 0) {
    [pscustomobject]@{
        __typename = 'CheckRun'; name = $Name; workflowName = $Workflow
        status = $Status; conclusion = $Conclusion; startedAt = $StartedAt
        detailsUrl = if ($RunId) { "https://github.com/owner/repo/actions/runs/$RunId/job/123" }
    }
}

# Superseded executions on the same head: the newest per workflow and name wins.
$draftSkip = New-Check 'Detect Changes' 'CI' 'COMPLETED' 'SKIPPED' '2026-10-28T10:00:00Z'
$cancelled = New-Check 'Detect Changes' 'CI' 'COMPLETED' 'CANCELLED' '2026-10-28T11:00:00Z'
$current = New-Check 'Detect Changes' 'CI' 'COMPLETED' 'SUCCESS' ([DateTime]::new(2026, 10, 28, 12, 0, 0, [DateTimeKind]::Utc))
$selected = @(Select-CurrentCheck @($cancelled, $current, $draftSkip))
Assert-Equal $selected.Count 1 'Only the newest execution of a check counts'
Assert-Equal $selected[0].conclusion 'SUCCESS' 'A cancelled or skipped superseded execution must not deny'
$queued = New-Check 'Detect Changes' 'CI' 'QUEUED' '' '0001-01-01T00:00:00Z'
Assert-Equal (@(Select-CurrentCheck @($current, $queued))[0].status) 'QUEUED' 'A check that has not started is the newest execution'
$status = [pscustomobject]@{ __typename = 'StatusContext'; context = 'legacy'; state = 'SUCCESS' }
Assert-Equal (@(Select-CurrentCheck @($status, $current)).Count) 2 'Status contexts pass through'
Assert-Equal (@(Select-CurrentCheck @(New-Check 'Build' 'CI' 'COMPLETED' 'SUCCESS'; New-Check 'Build' 'Other' 'COMPLETED' 'FAILURE')).Count) 2 'Same-named checks of different workflows are distinct'

# Replacement CI has not registered its aggregate yet. The old run may finish later.
$oldGate = New-Check 'CI Passed' 'CI' 'COMPLETED' 'FAILURE' -RunId 9999999999
$detect = New-Check 'Detect Changes' 'CI' 'COMPLETED' 'SUCCESS' -RunId 10000000000
$build = New-Check 'Build & Test' 'CI' 'IN_PROGRESS' -RunId 10000000000
$replacement = @(Select-CurrentCheck @($detect, $oldGate, $build))
Assert-Equal @(Get-CheckDenial $replacement -ForAutoMerge).Count 0 'A cancelled run cannot block arming its replacement'
Assert-Equal @(Get-CheckDenial $replacement) @('Build & Test: state=IN_PROGRESS') 'Merge still waits for the current build'
$other = New-Check 'Lint' 'Other' 'COMPLETED' 'FAILURE' -RunId 12
$failure = New-Check 'Build & Test' 'CI' 'COMPLETED' 'FAILURE' -RunId 10000000000
$failed = @(Select-CurrentCheck @($oldGate, $other, $detect, $failure, $status))
Assert-Equal @(Get-CheckDenial $failed -ForAutoMerge) @('Lint: state=FAILURE', 'Build & Test: state=FAILURE') 'Other workflows and current failures still block'

# A delayed draft runs in a separate concurrency group and skips validation.
$lateDraft = New-Check 'Detect Changes' 'CI' 'COMPLETED' 'SKIPPED' -RunId 10000000001
$draftBuild = New-Check 'Build & Test' 'CI' 'COMPLETED' 'SKIPPED' -RunId 10000000001
$withDraft = @(Select-CurrentCheck @($draftBuild, $detect, $failure, $lateDraft))
Assert-Equal @(Get-CheckDenial $withDraft -ForAutoMerge) @('Build & Test: state=FAILURE') 'A delayed draft cannot hide a validation failure'
$disarm = New-Check 'Disarm auto-merge' 'CI' 'COMPLETED' 'FAILURE' -RunId 10000000001
$both = @(Select-CurrentCheck @($failure, $lateDraft, $disarm))
Assert-Equal @(Get-CheckDenial $both) @('Build & Test: state=FAILURE', 'Disarm auto-merge: state=FAILURE') 'Independent draft work cannot replace validation'

$retry = New-Check 'Build & Test' 'CI' 'QUEUED' -StartedAt $null -RunId 10000000000
$unknown = New-Check 'External' 'CI' 'COMPLETED' 'FAILURE'
$retried = @(Select-CurrentCheck @($retry, $unknown, $failure))
Assert-Equal @(Get-CheckDenial $retried) @('Build & Test: state=QUEUED', 'External: state=FAILURE') 'Same-run retries use start time and unidentified jobs remain visible'

# Merge mode: everything terminal and passing.
$green = @((New-Check 'CI Passed' 'CI' 'COMPLETED' 'SUCCESS'), (New-Check 'Docs' 'CI' 'COMPLETED' 'SKIPPED'), (New-Check 'CodeRabbit' '' 'COMPLETED' 'NEUTRAL'))
Assert-Equal @(Get-CheckDenial $green).Count 0 'Passing, skipped and neutral checks allow a merge'
$pendingCi = New-Check 'Build & Pack' 'CI' 'IN_PROGRESS'
Assert-Equal @(Get-CheckDenial @($pendingCi)) @('Build & Pack: state=IN_PROGRESS') 'Merge mode denies pending checks'
Assert-Equal @(Get-CheckDenial @([pscustomobject]@{ context = 'legacy'; state = 'PENDING' })) @('legacy: state=PENDING') 'Merge mode denies a pending status context'

# Auto-merge mode: only the required workflows may still be pending.
Assert-Equal @(Get-CheckDenial @($pendingCi, (New-Check 'CI Passed' 'CI' 'QUEUED')) -ForAutoMerge).Count 0 'Required workflows may be pending when arming'
Assert-Equal @(Get-CheckDenial @(New-Check 'Unit Tests' 'CI' 'COMPLETED' 'FAILURE') -ForAutoMerge) @('Unit Tests: state=FAILURE') 'A failed check denies arming'
Assert-Equal @(Get-CheckDenial @(New-Check 'Lint' 'Other' 'IN_PROGRESS') -ForAutoMerge) @('Lint: state=IN_PROGRESS') 'A pending check of a non-required workflow denies arming'
Assert-Equal @(Get-CheckDenial @(New-Check 'Greptile Review' '' 'IN_PROGRESS') -ForAutoMerge) @('Greptile Review: state=IN_PROGRESS') 'A pending app check denies arming'

# The Performance workflow is advisory (D18); it must not become a local merge requirement.
foreach ($mode in @($false, $true)) {
    foreach ($state in @('FAILURE', 'CANCELLED', 'TIMED_OUT', 'IN_PROGRESS', 'QUEUED')) {
        $check = if ($state -in @('IN_PROGRESS', 'QUEUED')) {
            New-Check 'Performance regression gate' 'Performance' $state
        } else { New-Check 'Performance regression gate' 'Performance' 'COMPLETED' $state }
        Assert-Equal @(Get-CheckDenial @($green + $check) -ForAutoMerge:$mode).Count 0 "Advisory $state does not block (auto=$mode)"
    }
    $requiredFailure = New-Check 'Performance regression gate' 'CI' 'COMPLETED' 'FAILURE'
    Assert-Equal @(Get-CheckDenial @($requiredFailure) -ForAutoMerge:$mode) @('Performance regression gate: state=FAILURE') 'A matching job name in CI is still required'
}
$advisoryFailure = New-Check 'Performance regression gate' 'Performance' 'COMPLETED' 'FAILURE'
Assert-Equal (Test-MergeStateAllowed 'UNSTABLE' @($green + $advisoryFailure)) $true 'Advisory failure can explain UNSTABLE'
Assert-Equal (Test-MergeStateAllowed 'UNSTABLE' $green) $false 'Unexplained UNSTABLE still denies merging'
Assert-Equal (Test-MergeStateAllowed 'BLOCKED' @($green + $advisoryFailure)) $false 'Advisory failure cannot explain blocked protection'
Assert-Equal (Test-MergeStateAllowed 'DIRTY' @($green + $advisoryFailure) -ForAutoMerge) $false 'Conflicts still deny arming'
Assert-Equal @(Get-CheckDenial @($green + $advisoryFailure + $pendingCi)) @('Build & Pack: state=IN_PROGRESS') 'Advisory failure does not hide pending CI'
Assert-Equal @(Get-CheckDenial @($advisoryFailure, $requiredFailure) -ForAutoMerge) @('Performance regression gate: state=FAILURE') 'Advisory failure does not hide failed CI'
Assert-Equal @(Get-CheckDenial @([pscustomobject]@{ context = 'Performance'; state = 'FAILURE' })) @('Performance: state=FAILURE') 'A legacy status cannot impersonate the advisory workflow'

# The review run belongs to the default branch. Look up the exact attempt that
# posted the latest current-head marker, including retries of a prior run.
$marker = '<!-- REVIEW_RUN: 123/1; HEAD: abc -->'
$retry = '<!-- REVIEW_RUN: 123/2; HEAD: abc -->'
$stale = '<!-- REVIEW_RUN: 456/1; HEAD: def -->'
Assert-Equal (Get-ClaudeReviewAttempt @($marker, $retry, $stale) 'abc') '123/attempts/2' 'Use the latest matching attempt'
Assert-Equal (Get-ClaudeReviewAttempt @($stale) 'abc') $null 'A different head cannot authorize a merge'
Assert-Equal (Get-ClaudeReviewAttempt @('<!-- REVIEW_RUN: invalid; HEAD: abc -->') 'abc') $null 'Reject invalid run identities'

$run = @{ path = '.github/workflows/claude-code-review.yml'; status = 'completed'; conclusion = 'success';
    event = 'workflow_run'; display_title = 'Review PR 42'; head_branch = 'main' }
Assert-Equal (Test-TrustedClaudeReviewRun $run 42 'main') $true 'Successful default-branch review for the PR'
foreach ($change in @(
    @{ path = '.github/workflows/ci.yml' }, @{ event = 'pull_request' }, @{ head_branch = 'topic' },
    @{ display_title = 'Review PR 43' }, @{ status = 'in_progress' }, @{ conclusion = 'failure' }
)) {
    $candidate = $run.Clone()
    foreach ($key in $change.Keys) { $candidate[$key] = $change[$key] }
    Assert-Equal (Test-TrustedClaudeReviewRun $candidate 42 'main') $false "Reject $($change | ConvertTo-Json -Compress)"
}
$run.event = 'workflow_dispatch'
Assert-Equal (Test-TrustedClaudeReviewRun $run 42 'main') $true 'A current trusted dispatch counts'
$run.display_title = 'Claude Code Review'
Assert-Equal (Test-TrustedClaudeReviewRun $run 42 'main') $true 'A trusted recovery dispatch before migration counts'

# A verified verdict is not a replacement for a failed PR-associated check (#220).
$receiptFailure = New-Check 'claude-review' 'Claude Code Review' 'COMPLETED' 'FAILURE' '2026-11-02T12:00:00Z'
foreach ($mode in @($false, $true)) {
    Assert-Equal @(Get-CheckDenial @(Select-CurrentCheck @($green + $receiptFailure)) -ForAutoMerge:$mode) @('claude-review: state=FAILURE') "A valid verdict does not clear the failed PR check (auto=$mode)"
    $originalRetry = New-Check 'claude-review' 'Claude Code Review' 'COMPLETED' 'SUCCESS' '2026-11-02T13:00:00Z'
    Assert-Equal @(Get-CheckDenial @(Select-CurrentCheck @($green + $receiptFailure + $originalRetry)) -ForAutoMerge:$mode).Count 0 "A successful PR-associated retry replaces the failed execution (auto=$mode)"
}

# GitHub reports UNKNOWN until it has calculated mergeability (#2322).
foreach ($case in @(
    @{ States = @('UNKNOWN', 'UNKNOWN', 'MERGEABLE'); Result = 'MERGEABLE'; Reads = 3 },
    @{ States = @('UNKNOWN') * 5; Result = 'UNKNOWN'; Reads = 4 },
    @{ States = @('CONFLICTING', 'MERGEABLE'); Result = 'CONFLICTING'; Reads = 1 }
)) {
    $script:reads = 0
    $settled = Get-SettledPullRequest -Attempts 4 -DelaySeconds 0 -Fetch {
        [pscustomobject]@{ mergeable = $case.States[$script:reads++] }
    }
    Assert-Equal $settled.mergeable $case.Result "Mergeability settles from $($case.States -join ', ')"
    Assert-Equal $script:reads $case.Reads "Reads for $($case.States -join ', ')"
}

# Workflow contracts the auto-merge gate relies on.
$ci = Get-Content -Raw (Join-Path $workflows 'ci.yml')
Assert-Equal ([regex]::Match($ci, '(?m)^name:\s*(.+)$').Groups[1].Value.Trim()) 'CI' 'ci.yml is the awaited CI workflow'
Assert-Equal (@($AutoMergeAwaitedWorkflows) -join ',') 'CI' 'Only required-check workflows are awaited'
$performance = Get-Content -Raw (Join-Path $workflows 'performance.yml')
Assert-Equal ([regex]::Match($performance, '(?m)^name:\s*(.+)$').Groups[1].Value.Trim()) 'Performance' 'The advisory workflow identity matches the gate'
$aggregator = [regex]::Match($ci, '(?ms)^  ci-passed:\r?\n(.*?)(?=^  \S|\z)').Groups[1].Value
if (-not $aggregator) { throw 'ci.yml has no ci-passed job' }
if ($aggregator -notmatch "(?m)^    name: \$\{\{ needs\.changes\.result == 'success' && 'CI Passed' \|\| 'CI Passed \(incomplete\)' \}\}\s*$") {
    throw 'The required CI Passed name must be computed so a skipped draft run cannot report it'
}
if ($aggregator -notmatch "(?m)^    if: always\(\) && \(github\.event_name != 'pull_request' \|\| github\.event\.pull_request\.draft == false\)\s*$") {
    throw 'ci-passed must skip draft PR events'
}
$jobsSection = [regex]::Match($ci, '(?ms)^jobs:\s*$(.*)').Groups[1].Value
$jobs = @([regex]::Matches($jobsSection, '(?m)^  ([A-Za-z0-9_-]+):\s*$') | ForEach-Object { $_.Groups[1].Value } | Where-Object { $_ -ne 'ci-passed' })
$needs = @(([regex]::Match($aggregator, '(?m)^    needs: \[(.*)\]').Groups[1].Value -split ',') | ForEach-Object { $_.Trim() })
$missing = @($jobs | Where-Object { $needs -notcontains $_ })
Assert-Equal $missing @() 'ci-passed must need every ci.yml job, or the required check misses its failure'

Write-Host 'Assert-PrGreen check gate tests passed.'
