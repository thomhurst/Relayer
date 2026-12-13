#!/usr/bin/env pwsh
# Enable-AutoMerge.ps1
# Arms GitHub native auto-merge (squash) for PR #<N>, pinned to the reviewed head.
#
#   First, re-runs itself from origin/<base> when the local scripts differ from it
#   (GateScriptSource.ps1), so a stale shared checkout cannot apply outdated gate rules.
#   0. with -MarkReady, promotes the approved draft (`gh pr ready`), undoes the promotion if
#      the head moved, and waits for the ready CI run to register
#      (first verifies an active ruleset requiring CI Passed on the target branch)
#   1. captures the head, then runs  Assert-PrGreen.ps1 -ForAutoMerge  (ready, no failed
#      non-advisory check, nothing pending outside CI except advisory Performance,
#      finished verdicts from the non-required path-filtered workflows the PR triggers, a
#      Claude review of this head, no unresolved threads) and stops on any denial
#   2. arms  gh pr merge --auto --squash --match-head-commit <head>, refusing when GitHub would
#      merge at once (the caller can bypass the ruleset) before CI Passed succeeded on the head
#
# GitHub then merges once the `Main` ruleset's required check (`CI Passed`) passes on that
# head. Draft runs never report the required `CI Passed` name, so arming right after
# `gh pr ready` waits for the ready run. A later push
# disarms auto-merge (the `disarm-auto-merge` job in ci.yml), so each new head needs its own
# review cycle and a new call to this script.
#
# The caller must read and dispose of every review body, inline finding and issue comment,
# including both required reviewers' verdicts on this head, BEFORE running this; the gate
# cannot judge review content.
#
# Auto-merge leaves the PR's worktree in place; scripts/Remove-MergedWorktrees.ps1 removes it
# after the merge. Use scripts/Merge-Pr.ps1 instead to merge an already green PR immediately.
#
# Usage: pwsh scripts/Enable-AutoMerge.ps1 -Pr 1234 [-MarkReady] [-Repo owner/name]
# Exit:  0 = armed; 1 = not armed (reason printed to stderr).

[CmdletBinding()]
param(
    [Parameter(Mandatory)][int]$Pr,
    [switch]$MarkReady,
    [string]$Repo
)

$ErrorActionPreference = 'Stop'
. (Join-Path $PSScriptRoot 'AssertPrGreenChecks.ps1')
. (Join-Path $PSScriptRoot 'AutoMergeProtection.ps1')
. (Join-Path $PSScriptRoot 'GateScriptSource.ps1')

function Fail([string]$reason) {
    [Console]::Error.WriteLine("NOT ARMED #${Pr} -- $reason")
    exit 1
}

$repoArgs = @()
if ($Repo) { $repoArgs = @($Repo) }
$targetRepo = gh repo view @repoArgs --json nameWithOwner --jq '.nameWithOwner' 2>$null
if ($LASTEXITCODE -ne 0 -or -not $targetRepo) { Fail 'could not resolve the target repository' }
$targetRepo = $targetRepo.Trim()
$repoArgs = @('--repo', $targetRepo)

# Check before promotion so missing protection leaves the reviewed draft untouched.
$target = gh pr view $Pr @repoArgs --json baseRefName 2>$null | ConvertFrom-Json
if ($LASTEXITCODE -ne 0 -or -not $target.baseRefName) { Fail 'could not read the PR target branch' }
try { Assert-AutoMergeProtection -Repo $targetRepo -Branch $target.baseRefName }
catch { Fail $_.Exception.Message }

# Arm with the base branch's rules, not a stale or PR-modified local copy of these scripts.
$selfArgs = @('-Pr', $Pr, '-Repo', $targetRepo)
if ($MarkReady) { $selfArgs += '-MarkReady' }
try { $pinnedExit = Invoke-GateFromBase -ScriptPath $PSCommandPath -Branch $target.baseRefName -Arguments $selfArgs }
catch { Fail $_.Exception.Message }
if ($null -ne $pinnedExit) { exit $pinnedExit }

if ($MarkReady) {
    $before = gh pr view $Pr @repoArgs --json isDraft,headRefOid,statusCheckRollup 2>$null | ConvertFrom-Json
    if ($LASTEXITCODE -ne 0 -or -not $before) { Fail "could not read PR state (exit $LASTEXITCODE)" }
    if ($before.isDraft) {
        gh pr ready $Pr @repoArgs
        if ($LASTEXITCODE -ne 0) { Fail "gh pr ready failed (exit $LASTEXITCODE)" }
    }
    $after = gh pr view $Pr @repoArgs --json isDraft,headRefOid 2>$null | ConvertFrom-Json
    if ($LASTEXITCODE -ne 0 -or -not $after -or $after.isDraft) { Fail 'PR is still a draft after gh pr ready' }
    if ($after.headRefOid -ne $before.headRefOid) {
        gh pr ready $Pr @repoArgs --undo
        Fail "head moved from $($before.headRefOid) to $($after.headRefOid) during promotion; restored the draft, review the new head"
    }
    # An earlier ready run on the same head can still have a successful Detect Changes.
    # Only a fresh promotion needs to wait for a newer run.
    $previousRun = if ($before.isDraft) { (Get-LatestWorkflowRunIds $before.statusCheckRollup)['CI'] }
    $deadline = [DateTimeOffset]::UtcNow.AddMinutes(3)
    while ($true) {
        $view = gh pr view $Pr @repoArgs --json statusCheckRollup 2>$null | ConvertFrom-Json
        if ($LASTEXITCODE -eq 0 -and $view) {
            $ready = Select-CurrentCheck $view.statusCheckRollup | Where-Object {
                $_.workflowName -ceq 'CI' -and $_.name -ceq 'Detect Changes' -and
                ($_.status -ne 'COMPLETED' -or $_.conclusion -eq 'SUCCESS') -and
                (-not $previousRun -or (Get-WorkflowRunId $_) -gt $previousRun)
            }
            if ($ready) { break }
        }
        if ([DateTimeOffset]::UtcNow -ge $deadline) { Fail 'CI did not start on the ready head within 3 minutes; re-run this script without -MarkReady once it does' }
        Start-Sleep -Seconds 10
    }
}

# Capture the head before the gate so a push racing the gate cannot be armed unreviewed:
# --match-head-commit makes GitHub refuse if the head moved since.
$head = gh pr view $Pr @repoArgs --json headRefOid --jq '.headRefOid' 2>$null
if ($LASTEXITCODE -ne 0 -or -not $head) { Fail "could not read PR head (exit $LASTEXITCODE)" }
$head = $head.Trim()

$gateArgs = @('-Pr', $Pr, '-ForAutoMerge', '-Repo', $targetRepo)
& pwsh -NoProfile -File (Join-Path $PSScriptRoot 'Assert-PrGreen.ps1') @gateArgs
if ($LASTEXITCODE -ne 0) { Fail "auto-merge gate denied (see above)" }

# The gate and ready-CI registration may take time. Verify protection again immediately
# before invoking --auto, which otherwise acts as an immediate merge on an unprotected base.
$currentTarget = gh pr view $Pr @repoArgs --json baseRefName 2>$null | ConvertFrom-Json
if ($LASTEXITCODE -ne 0 -or $currentTarget.baseRefName -cne $target.baseRefName) {
    Fail 'PR target changed during arming; retry after reviewing its new base'
}
try { Assert-AutoMergeProtection -Repo $targetRepo -Branch $target.baseRefName }
catch { Fail $_.Exception.Message }

# The caller's credential may bypass the ruleset, so GitHub can treat the PR as mergeable now;
# gh then merges immediately instead of arming. Refuse that unless CI Passed already succeeded.
$state = gh pr view $Pr @repoArgs --json mergeStateStatus,statusCheckRollup 2>$null | ConvertFrom-Json
if ($LASTEXITCODE -ne 0 -or -not $state) { Fail 'could not read the merge state before arming' }
if (-not (Test-ImmediateMergeSafe -State $state.mergeStateStatus -Checks @($state.statusCheckRollup))) {
    Fail "GitHub reports $($state.mergeStateStatus), so gh would merge now, but CI Passed has not succeeded on $head; re-run once it does"
}

gh pr merge $Pr @repoArgs --auto --squash --match-head-commit $head
if ($LASTEXITCODE -ne 0) { Fail "gh pr merge --auto failed (exit $LASTEXITCODE)" }

Write-Host "Armed auto-merge for #${Pr} at $head."
exit 0
