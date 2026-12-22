"""Post the review Claude returned, retain proof of the posting and explain a failed run.

The workflow runs from the trusted default branch and reviews untrusted pull
requests. The model has no command that writes, and the pull request number
comes from the environment, so an injected instruction cannot retarget it.
"""
from datetime import datetime
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import sys


VERDICTS = ('CLEAR', 'BLOCKING')
MARKER_LINE = re.compile(r'<!-- REVIEW_VERDICT: .* -->')
# Enough to recognise a denied command without printing the model's full output.
MAX_DENIALS, MAX_DETAIL = 20, 200


def verdict(body):
    lines = body.rstrip().splitlines()
    marker = re.fullmatch(r'<!-- REVIEW_VERDICT: (CLEAR|BLOCKING) -->', lines[-1]) if lines else None
    marker_lines = [line for line in lines if MARKER_LINE.fullmatch(line)]
    if marker is None or len(marker_lines) != 1:
        raise ValueError('review must end with exactly one CLEAR or BLOCKING verdict marker')
    if not '\n'.join(lines[:-1]).strip():
        raise ValueError('review must contain an explanation before its verdict')
    if open_fence(lines[:-1]) is not None:
        raise ValueError('review verdict must be outside a code fence')
    return marker[1]


def open_fence(lines):
    """Return the delimiter of a code fence the lines leave open, or None."""
    fence = None
    for line in lines:
        match = re.match(r' {0,3}(`{3,}|~{3,})(.*)$', line)
        if match:
            delimiter, suffix = match.groups()
            if fence is None:
                fence = delimiter
            elif delimiter[0] == fence[0] and len(delimiter) >= len(fence) and not suffix.strip():
                fence = None
    return fence


def review_body(output):
    """Build the comment from the model's structured output, with one final verdict marker."""
    try:
        data = json.loads(output)
    except ValueError:
        data = None
    if (not isinstance(data, dict) or not isinstance(data.get('review'), str)
            or data.get('verdict') not in VERDICTS):
        raise ValueError('Claude returned no review with a CLEAR or BLOCKING verdict')
    # The verdict field decides. Drop markers the model wrote into its Markdown.
    lines = [line for line in data['review'].splitlines() if not MARKER_LINE.fullmatch(line)]
    fence = open_fence(lines)
    if fence is not None:
        lines.append(fence)
    return '\n'.join(lines).strip('\n') + f'\n\n<!-- REVIEW_VERDICT: {data["verdict"]} -->'


def verify_receipt(receipt, repo, pr):
    try:
        data = json.loads(receipt.read_text(encoding='utf-8'))
    except FileNotFoundError:
        raise ValueError('no review was posted: the posting step left no receipt') from None
    if (not isinstance(data, dict) or data.get('repository') != repo or data.get('pr') != pr
            or data.get('verdict') not in VERDICTS
            or data.get('head_sha') != os.environ['REVIEW_HEAD_SHA']):
        raise ValueError('no validated review was posted to this pull request')
    identity = comment_identity(data.get('comment_url', ''), repo, pr)
    comment = github_json(f'repos/{repo}/issues/comments/{identity}')
    api_url = os.environ.get('GITHUB_API_URL', 'https://api.github.com').rstrip('/')
    if (comment['issue_url'] != f'{api_url}/repos/{repo}/issues/{pr}'
            or comment['user']['login'] != 'github-actions[bot]'):
        raise ValueError('review comment has the wrong pull request or author')
    created = datetime.fromisoformat(comment['created_at'].replace('Z', '+00:00'))
    started = datetime.fromisoformat(os.environ['REVIEW_STARTED_AT'].replace('Z', '+00:00'))
    if created < started:
        raise ValueError('review comment predates this invocation')
    body = comment['body']
    if not body.startswith(review_binding() + '\n\n'):
        raise ValueError('review comment belongs to another invocation or head')
    if verdict(body) != data['verdict'] or hashlib.sha256(body.encode()).hexdigest() != data.get('body_sha256'):
        raise ValueError('posted review body differs from the receipt')
    if github_json(f'repos/{repo}/pulls/{pr}')['head']['sha'] != os.environ['REVIEW_HEAD_SHA']:
        raise ValueError('pull request head changed after review started')


def github_json(endpoint):
    result = subprocess.run(['gh', 'api', endpoint], check=True, capture_output=True, text=True)
    return json.loads(result.stdout)


def review_binding():
    return (f'<!-- REVIEW_RUN: {os.environ["GITHUB_RUN_ID"]}/{os.environ["GITHUB_RUN_ATTEMPT"]}; '
            f'HEAD: {os.environ["REVIEW_HEAD_SHA"]} -->')


def comment_identity(url, repo, pr):
    match = re.fullmatch(r'https://[^/\s]+/' + re.escape(repo) + r'/pull/' + re.escape(pr) + r'#issuecomment-(\d+)', url)
    if match is None:
        raise ValueError('GitHub did not return the posted review comment URL')
    return match[1]


def shorten(value):
    # JSON escapes line breaks, so the text cannot start a workflow command.
    text = json.dumps(value)
    return text if len(text) <= MAX_DETAIL else text[:MAX_DETAIL] + '...'


def report_denials(execution_file):
    try:
        messages = json.loads(execution_file.read_text(encoding='utf-8'))
    except (OSError, ValueError) as error:
        print(f'denied tool calls unknown: cannot read the execution file ({type(error).__name__})')
        return
    denials = [denial for message in messages if message.get('type') == 'result'
               for denial in message.get('permission_denials') or []]
    # The reason is in the error result that answered the denied call.
    reasons = {}
    for message in messages:
        content = (message.get('message') or {}).get('content') if message.get('type') == 'user' else None
        for block in content if isinstance(content, list) else []:
            if block.get('type') == 'tool_result' and block.get('is_error'):
                reasons[block.get('tool_use_id')] = block.get('content')
    print(f'denied tool calls: {len(denials)}')
    for denial in denials[:MAX_DENIALS]:
        tool_input = denial.get('tool_input') or {}
        print(f'- {shorten(denial.get("tool_name"))}: {shorten(tool_input.get("command", tool_input))}')
        if denial.get('tool_use_id') in reasons:
            print(f'  reason: {shorten(reasons[denial["tool_use_id"]])}')


def main():
    if sys.argv[1:] == ['--report-denials']:
        report_denials(Path(os.environ['EXECUTION_FILE']))
        return
    if sys.argv[1:] not in (['--post'], ['--verify-receipt']):
        raise ValueError('expected --post, --verify-receipt or --report-denials')
    repo, pr = os.environ['GH_REPO'], os.environ['PR_NUMBER']
    receipt = Path(os.environ['REVIEW_RECEIPT'])
    if sys.argv[1:] == ['--verify-receipt']:
        verify_receipt(receipt, repo, pr)
        return
    # A failed post must not leave an earlier receipt behind.
    receipt.unlink(missing_ok=True)
    body = review_body(os.environ['REVIEW_OUTPUT'])
    result = verdict(body)
    # Keep the original Markdown intact and bind the public evidence to this run.
    body = review_binding() + '\n\n' + body
    posted = subprocess.run(['gh', 'pr', 'comment', pr, '--repo', repo, '--body', body],
                            check=True, capture_output=True, text=True)
    url = posted.stdout.strip()
    comment_identity(url, repo, pr)
    receipt.write_text(json.dumps(dict(repository=repo, pr=pr, verdict=result, comment_url=url,
                                      head_sha=os.environ['REVIEW_HEAD_SHA'],
                                      body_sha256=hashlib.sha256(body.encode()).hexdigest())), encoding='utf-8')
    print(url)


if __name__ == '__main__':
    try:
        main()
    except ValueError as error:
        print(f'review posting failed: {error}', file=sys.stderr)
        sys.exit(1)
    except subprocess.CalledProcessError as error:
        # Do not echo the command: it includes the entire review body.
        print(f'review posting failed: gh exited with {error.returncode}: {shorten(error.stderr)}', file=sys.stderr)
        sys.exit(1)
    except (KeyError, OSError) as error:
        print(f'review posting failed: {type(error).__name__}', file=sys.stderr)
        sys.exit(1)
