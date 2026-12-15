"""Choose the commit and version of main's draft release.

The draft only points at a commit of main that verify_release.py accepts, and only moves forward. Its
version is one patch above the latest released version.

Released versions are the version tags on that commit's history: a published GitHub release
creates its tag, and versions released before drafts were introduced are plain tags. Tags that are
not release versions (see verify_release.py) are ignored.
"""

import json
import os
import re
import subprocess
import sys

from verify_release import check_run_pages, release_version, require_ci

# MinVerMinimumMajorMinor in Directory.Build.props: the version before any release.
FIRST_VERSION = "0.1.0"


def precedence(version):
    """Sort key implementing SemVer 2.0.0 precedence for versions verify_release accepts."""
    core, _, prerelease = version.partition("-")
    major, minor, patch = (int(part) for part in core.split("."))
    if not prerelease:
        # A release sorts above every prerelease of the same version.
        return (major, minor, patch, 1, ())
    identifiers = tuple((0, int(part), "") if part.isdigit() else (1, 0, part)
                        for part in prerelease.split("."))
    return (major, minor, patch, 0, identifiers)


def suggest(tags):
    """Return (suggested version, latest release tag or None) for the given tag names.

    After a release X.Y.Z the suggestion is X.Y.(Z+1). After a prerelease X.Y.Z-id it is X.Y.Z,
    the release that prerelease leads to. The maintainer chooses any other version by editing the
    draft's tag before publishing.
    """
    versions = {}
    for tag in tags:
        try:
            versions[release_version(tag)] = tag
        except ValueError:
            continue
    if not versions:
        return FIRST_VERSION, None
    latest = max(versions, key=precedence)
    core, _, prerelease = latest.partition("-")
    if prerelease:
        return core, versions[latest]
    major, minor, patch = core.split(".")
    return f"{major}.{minor}.{int(patch) + 1}", versions[latest]


def is_greater(version, other):
    """Whether one version accepted by verify_release has higher SemVer precedence than another."""
    return precedence(version) > precedence(other)


def kept_override(draft_tag, suggested):
    """The draft's tag when the maintainer set it to a valid version above the suggestion, else None.

    Later pushes then keep that version; setting the tag back to the suggestion or lower returns
    the draft to the default.
    """
    try:
        version = release_version(draft_tag)
    except ValueError:
        return None
    return draft_tag if is_greater(version, suggested) else None


def owned_drafts(pages, marker):
    """The ids of the drafts carrying the marker, newest first, from `gh api --paginate --slurp`."""
    drafts = [release for page in pages for release in page
              if release.get("draft") and marker in (release.get("body") or "")]
    drafts.sort(key=lambda release: (release.get("created_at") or "", release["id"]), reverse=True)
    return [release["id"] for release in drafts]


def git(*args):
    return subprocess.check_output(["git", *args], text=True)


def is_ancestor(commit, other):
    """Whether a commit is the other one or in its history. An unknown commit is an error."""
    result = subprocess.run(["git", "merge-base", "--is-ancestor", commit, other])
    if result.returncode > 1:
        result.check_returncode()
    return result.returncode == 0


def ineligible(commit, pages):
    """Why the draft must not point at the commit, or None. `pages` are its check runs."""
    if not is_ancestor(commit, "origin/main"):
        return f"{commit} is not on main"
    try:
        require_ci(pages, commit)
    except ValueError:
        return f"CI Passed has not succeeded on {commit}"
    # CI can be repeated on a commit that is already released. A tag on another branch does not count.
    for tag in git("tag", "--contains", commit, "--merged", "origin/main", "--list", "v*").split():
        try:
            release_version(tag)
        except ValueError:
            continue
        return f"{commit} is already released in {tag}"
    return None


def moves_back(draft_target, commit):
    """Whether retargeting the draft at the commit would move it back in main's history.

    CI runs can finish out of order or be repeated. A draft target that is not a commit of main, such
    as a branch name the maintainer picked, has no position to protect.
    """
    if draft_target == commit or not re.fullmatch(r"[0-9a-f]{40}", draft_target):
        return False
    known = subprocess.run(["git", "cat-file", "-e", f"{draft_target}^{{commit}}"], stderr=subprocess.DEVNULL)
    return (known.returncode == 0 and is_ancestor(draft_target, "origin/main")
            and is_ancestor(commit, draft_target))


def main():
    if len(sys.argv) == 3 and sys.argv[1] == "drafts":
        # Reads the release pages on stdin and prints the owned drafts' ids, newest first.
        print(" ".join(str(draft) for draft in owned_drafts(json.load(sys.stdin), sys.argv[2])))
        return
    if len(sys.argv) == 4 and sys.argv[1] == "keep":
        # Prints the draft's tag when it should be kept, or nothing.
        print(kept_override(sys.argv[2], sys.argv[3]) or "")
        return
    if len(sys.argv) == 4 and sys.argv[1] == "moves-back":
        # Prints true or false for a draft target and the commit to move the draft to.
        print(str(moves_back(sys.argv[2], sys.argv[3])).lower())
        return
    commit = os.environ["TARGET_SHA"]
    reason = ineligible(commit, check_run_pages(commit))
    if reason:
        # Without a version output the workflow skips the update.
        message = f"{reason}. Leaving the draft unchanged."
        print(message)
        with open(os.environ["GITHUB_STEP_SUMMARY"], "a", encoding="utf-8") as summary:
            summary.write(message + "\n")
        return
    version, previous = suggest(git("tag", "--merged", commit, "--list", "v*").split())
    print(f"Suggested version {version} (latest release tag: {previous or 'none'})")
    with open(os.environ["GITHUB_OUTPUT"], "a", encoding="utf-8") as output:
        output.write(f"version={version}\nprevious_tag={previous or ''}\n")


if __name__ == "__main__":
    main()
