"""Bind a review request to an open PR and its immutable head before granting write access."""
import json
import os
from pathlib import Path
import re

from pr_review_comment import github_json


def resolve_target(event, fetch=github_json):
    run = event.get('workflow_run')
    # Fork runs can have an empty pull_requests array. The signal's run-name
    # supplies a candidate PR number, never authority over the review target.
    number = str(run['display_title'] if run else event['inputs']['pr_number'])
    if not re.fullmatch(r'[1-9][0-9]*', number):
        raise ValueError('Expected a positive PR number')

    repo = event['repository']
    pr = fetch(f"repos/{repo['full_name']}/pulls/{number}")
    head = pr['head']
    if pr['state'] != 'open' or pr['base']['repo']['id'] != repo['id']:
        return None
    if run:
        if run['pull_requests'] and not any(str(link['number']) == number for link in run['pull_requests']):
            return None
        if (head['sha'] != run['head_sha'] or head['ref'] != run['head_branch']
                or not head['repo'] or head['repo']['id'] != run['head_repository']['id']):
            return None
    if not re.fullmatch(r'[0-9a-f]{40}', head['sha']):
        raise ValueError('GitHub returned an invalid PR head SHA')
    return number, head['sha']


if __name__ == '__main__':
    target = resolve_target(json.loads(Path(os.environ['GITHUB_EVENT_PATH']).read_text()))
    if target:
        with open(os.environ['GITHUB_OUTPUT'], 'a') as output:
            print(f'pr={target[0]}', f'sha={target[1]}', sep='\n', file=output)
    else:
        print('The request no longer matches an open pull request head.')
