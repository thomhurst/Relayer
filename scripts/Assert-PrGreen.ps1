#!/usr/bin/env pwsh
# Assert-PrGreen.ps1
# Fail-closed merge gate for the issue-pr-loop skill.
#
# Exits 0 ONLY when PR #<N> is provably safe to merge:
#   - state OPEN and not a draft
#   - mergeable == MERGEABLE (read again for up to 30 seconds while GitHub reports UNKNOWN)
#   - mergeStateStatus == CLEAN, or UNSTABLE explained by advisory Performance checks
#   - every non-advisory current status check is terminal AND passing (CheckRun: status=COMPLETED and
#     conclusion in SUCCESS/SKIPPED/NEUTRAL; StatusContext: state=SUCCESS).
#     Performance is advisory under D18 and never blocks merging or arming. Only the newest
#     execution of each check counts, so a run superseded on the same head (a skipped draft
#     run, or one cancelled by `converted_to_draft`) does not deny forever.
#   - no current-head top-level review has actionable finding headings
#   - no unresolved review threads
#
# -ForAutoMerge is the gate for arming native auto-merge (Enable-AutoMerge.ps1). GitHub's
# auto-merge waits only for the `Main` ruleset's required checks, so this mode lets checks of
# the workflow those aggregate (CI) still be pending, plus advisory Performance:
#   - mergeStateStatus may be BLOCKED or UNSTABLE while required checks run
#   - every other non-advisory check is terminal and passing, and none has failed
#   - the Claude review workflow has posted its review of the current head
#   - no actionable top-level review and no unresolved review threads
#
# Any other state — blocking pending checks, an empty rollup, a failed non-advisory
# check, an unresolved thread, or an API hiccup — exits 1 so the caller MUST NOT
# merge. The default on uncertainty is DENY. The caller still judges review content.
#
# Usage: pwsh scripts/Assert-PrGreen.ps1 -Pr 1234 [-Repo owner/name] [-ForAutoMerge]
# Exit:  0 = safe to merge (or arm); 1 = DO NOT MERGE (reason printed to stderr).

[CmdletBinding()]
param(
    [Parameter(Mandatory)][int]$Pr,
    [string]$Repo,
    [switch]$ForAutoMerge
)

$ErrorActionPreference = 'Stop'
. (Join-Path $PSScriptRoot 'AssertPrGreenChecks.ps1')
. (Join-Path $PSScriptRoot 'AssertPrGreenReviewHeuristics.ps1')
. (Join-Path $PSScriptRoot 'AssertPrGreenReviewThreads.ps1')
. (Join-Path $PSScriptRoot 'GateScriptSource.ps1')

function Deny([string]$reason) {
    [Console]::Error.WriteLine("DO NOT MERGE #${Pr} -- $reason")
    exit 1
}

$repoArgs = @()
if ($Repo) { $repoArgs = @('--repo', $Repo) }
if ($Repo) {
    $owner, $name = $Repo -split '/', 2
}
else {
    $nwo = gh repo view --json nameWithOwner --jq '.nameWithOwner' 2>$null
    if ($LASTEXITCODE -ne 0 -or -not $nwo) { Deny "could not resolve the repository" }
    $owner, $name = $nwo.Trim() -split '/', 2
}

# Judge the PR by the base branch's rules, not a stale or PR-modified local copy of this gate.
$base = gh pr view $Pr @repoArgs --json baseRefName --jq '.baseRefName' 2>$null
if ($LASTEXITCODE -ne 0 -or -not $base) { Deny "could not read the PR target branch" }
$selfArgs = @('-Pr', $Pr, '-Repo', "$owner/$name")
if ($ForAutoMerge) { $selfArgs += '-ForAutoMerge' }
try { $pinnedExit = Invoke-GateFromBase -ScriptPath $PSCommandPath -Branch $base.Trim() -Arguments $selfArgs }
catch { Deny $_.Exception.Message }
if ($null -ne $pinnedExit) { exit $pinnedExit }

# Re-fetch fresh — survey output goes stale within seconds.
try {
    $view = Get-SettledPullRequest -Fetch {
        $raw = gh pr view $Pr @repoArgs --json number,state,isDraft,headRefOid,mergeable,mergeStateStatus,statusCheckRollup,latestReviews,commits 2>$null
        if ($LASTEXITCODE -ne 0) { throw "gh pr view failed (exit $LASTEXITCODE)" }
        $raw | ConvertFrom-Json
    }
}
catch {
    Deny "could not read PR state: $($_.Exception.Message)"
}

if ($view.state -ne 'OPEN') { Deny "state=$($view.state) (need OPEN)" }
if ($view.isDraft) { Deny "PR is a draft; mark it ready only after the draft review lifecycle approves its head" }
if ($view.mergeable -ne 'MERGEABLE') { Deny "mergeable=$($view.mergeable) (need MERGEABLE)" }
$head = [string]$view.headRefOid
if (-not $head) { Deny "PR state omitted headRefOid" }

$checks = @(Select-CurrentCheck @($view.statusCheckRollup))
if ($checks.Count -eq 0) {
    Deny "statusCheckRollup is empty -- no checks registered yet; refusing to merge blind"
}
if (-not (Test-MergeStateAllowed -State $view.mergeStateStatus -Checks $checks -ForAutoMerge:$ForAutoMerge)) {
    Deny "mergeStateStatus=$($view.mergeStateStatus) is not allowed by the merge policy"
}

$bad = @(Get-CheckDenial -Checks $checks -ForAutoMerge:$ForAutoMerge)
if ($bad.Count -gt 0) {
    Deny ("checks not green: " + ($bad -join '; '))
}

# workflow_run and workflow_dispatch checks can belong to the default branch.
# A posted comment precedes receipt verification, so check its exact attempt.
$markers = @(gh api "repos/$owner/$name/issues/$Pr/comments" --paginate `
        --jq '.[] | select(.user.login == "github-actions[bot]") | .body | split("\n")[0]' 2>$null)
if ($LASTEXITCODE -ne 0) { Deny "could not fetch PR comments (exit $LASTEXITCODE)" }
$attempt = Get-ClaudeReviewAttempt -Markers $markers -Head $head
if (-not $attempt) { Deny "no Claude review of head $head yet" }
$runEndpoint = "repos/$owner/$name/actions/runs/$attempt"
$run = gh api $runEndpoint | ConvertFrom-Json
if ($LASTEXITCODE -ne 0) { Deny "could not read Claude review $attempt" }
$defaultBranch = gh api "repos/$owner/$name" --jq '.default_branch'
if ($LASTEXITCODE -ne 0 -or -not (Test-TrustedClaudeReviewRun $run $Pr $defaultBranch)) {
    Deny "Claude review $attempt has not succeeded for this PR on a trusted ref"
}
$receipt = gh api "$runEndpoint/jobs" --paginate --jq '
    .jobs[] | select(.name == "claude-review") | .steps[] |
    select(.name == "Verify the posted review receipt") | .conclusion'
if ($LASTEXITCODE -ne 0 -or $receipt -cne 'success') { Deny "Claude review $attempt lacks a successful receipt check" }

$headCommit = @($view.commits | Where-Object { $null -ne $_ }) | Select-Object -Last 1
$headCommittedAt = if ($headCommit) { ConvertTo-UtcDateTimeOffset $headCommit.committedDate } else { $null }

# Top-level review comments are not review threads, so GitHub does not expose a
# resolved flag for them. Fail closed on common review-finding shapes instead
# of treating a COMMENTED review as automatically safe. A stale Claude review
# from before the current head commit is ignored only when the current-head
# claude-review check completed green.
$latestReviews = @($view.latestReviews | Where-Object { $null -ne $_ })
$requestedChanges = @($latestReviews | Where-Object { $_.state -eq 'CHANGES_REQUESTED' })
if ($requestedChanges.Count -gt 0) {
    $authors = ($requestedChanges | ForEach-Object { $_.author.login }) -join ', '
    Deny "latest review requests changes from: $authors"
}

$actionableReviews = @()
foreach ($review in $latestReviews) {
    if ($review.state -ne 'COMMENTED') { continue }
    if (Test-StaleBotReviewCanBeIgnored -Review $review -HeadCommitCommittedAt $headCommittedAt -VerifiedReviewCompletedAt $run.updated_at) {
        continue
    }

    $body = [string]$review.body
    $reason = Get-ActionableReviewBodyReason -Body $body
    if ($reason) {
        $actionableReviews += "$($review.author.login): $reason"
    }
}
if ($actionableReviews.Count -gt 0) {
    Deny ("latest top-level review comment has actionable finding(s): " + ($actionableReviews -join '; '))
}

# Unresolved review threads block merge even when a review's state is COMMENTED.
$query = 'query($owner:String!,$repo:String!,$pr:Int!,$cursor:String){repository(owner:$owner,name:$repo){pullRequest(number:$pr){reviewThreads(first:100,after:$cursor){pageInfo{hasNextPage endCursor} nodes{isResolved}}}}}'
try {
    $reviewThreads = @(Get-AllReviewThreads -FetchPage {
        param($cursor)

        $ghArgs = @(
            'api', 'graphql',
            '-f', "query=$query",
            '-F', "owner=$owner",
            '-F', "repo=$name",
            '-F', "pr=$Pr"
        )
        if ($null -ne $cursor) {
            $ghArgs += @('-f', "cursor=$cursor")
        }

        $threadsRaw = & gh @ghArgs 2>$null
        if ($LASTEXITCODE -ne 0) {
            throw "gh api graphql failed (exit $LASTEXITCODE)."
        }

        $page = ($threadsRaw | ConvertFrom-Json).data.repository.pullRequest.reviewThreads
        if ($null -eq $page) {
            throw 'GraphQL response did not contain review threads.'
        }

        return $page
    })
}
catch {
    Deny "could not fetch or parse review threads: $($_.Exception.Message)"
}
$unresolved = @($reviewThreads | Where-Object { -not $_.isResolved }).Count
if ($unresolved -gt 0) { Deny "$unresolved unresolved review thread(s)" }

if ($ForAutoMerge) {
    Write-Host "OK #${Pr} -- MERGEABLE, no blocking checks, Claude reviewed $head, no unresolved threads. Safe to arm auto-merge."
}
else {
    Write-Host "OK #${Pr} -- MERGEABLE, $($view.mergeStateStatus), all non-advisory checks green, no unresolved threads. Safe to merge."
}
exit 0
