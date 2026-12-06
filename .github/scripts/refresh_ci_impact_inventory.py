#!/usr/bin/env python3
"""Refresh source bindings in the reviewed advisory manifest; never accept policy.

Stage intended source/workflow edits and the executing helper/generator first, then run:
  uv run --with pyyaml python .github/scripts/refresh_ci_impact_inventory.py
Review the resulting manifest and ownership rules before committing it.
PyYAML is only needed by this maintenance command, not the workflow planner.
"""
import argparse
import json
import os
from pathlib import Path
import re
import subprocess
import sys

import yaml
import ci_impact

GHA_EXPR_RE = re.compile(r'\$\{\{.*?\}\}', re.DOTALL)
LOCAL_REUSABLE_WF_RE = re.compile(r'^\./\.github/workflows/[^/]+\.ya?ml$')
REMOTE_REUSABLE_WF_RE = re.compile(r'^[^/@\s]+/[^/@\s]+/\.github/workflows/[^/@\s]+\.ya?ml@[^@\s]+$')
RACE_SCOPE_RE = re.compile(r'ci_scope\.py\b[\s\S]*--kind(?:=|\s+)race\b')


def mapping(node):
    return {key.value: value for key, value in node.value}


def has_balanced_gha_expression(value):
    if not isinstance(value, str) or '${{' not in value:
        return False
    stripped = GHA_EXPR_RE.sub('', value)
    return '${{' not in stripped and '}}' not in stripped


def is_valid_static_matrix_scalar(value):
    return type(value) in (str, int, float, bool) and not (isinstance(value, str) and '${{' in value)


def validate_and_classify_matrix(raw_matrix):
    """Validate matrix shape/axes fail-closed and separate dynamic matrices.

    Returns (static_matrix, dynamic_matrix). Dynamic matrices stay source-bound
    at the job contract level (dynamic_matrix) while matrix is None so
    ci_impact.expected_members keeps stable /single member identity.
    """
    if raw_matrix is None:
        return None, None
    if isinstance(raw_matrix, str):
        if has_balanced_gha_expression(raw_matrix):
            return None, raw_matrix
        raise ci_impact.ContractError('malformed-source-matrix')
    if not isinstance(raw_matrix, dict) or not raw_matrix or 'exclude' in raw_matrix:
        raise ci_impact.ContractError('malformed-source-matrix')
    dynamic = False
    for key, value in raw_matrix.items():
        if not isinstance(key, str) or not key:
            raise ci_impact.ContractError('malformed-source-matrix')
        if key == 'include':
            if has_balanced_gha_expression(value):
                dynamic = True
                continue
            if not isinstance(value, list) or not value:
                raise ci_impact.ContractError('malformed-source-matrix')
            for item in value:
                if has_balanced_gha_expression(item):
                    dynamic = True
                    continue
                if not isinstance(item, dict) or not item:
                    raise ci_impact.ContractError('malformed-source-matrix')
                for ik, iv in item.items():
                    if not isinstance(ik, str) or not ik:
                        raise ci_impact.ContractError('malformed-source-matrix')
                    if has_balanced_gha_expression(iv):
                        dynamic = True
                    elif not is_valid_static_matrix_scalar(iv):
                        raise ci_impact.ContractError('malformed-source-matrix')
        else:
            if has_balanced_gha_expression(value):
                dynamic = True
                continue
            if not isinstance(value, list) or not value:
                raise ci_impact.ContractError('malformed-source-matrix')
            for item in value:
                if has_balanced_gha_expression(item):
                    dynamic = True
                elif not is_valid_static_matrix_scalar(item):
                    raise ci_impact.ContractError('malformed-source-matrix')
    if dynamic:
        return None, raw_matrix
    return raw_matrix, None


def validate_reusable_workflow_uses(uses, inputs):
    if not isinstance(uses, str) or not uses:
        raise ci_impact.ContractError('malformed-source-runner')
    if LOCAL_REUSABLE_WF_RE.fullmatch(uses):
        if uses[2:] not in inputs:
            raise ci_impact.ContractError('malformed-source-runner')
        return uses
    if REMOTE_REUSABLE_WF_RE.fullmatch(uses):
        return uses
    raise ci_impact.ContractError('malformed-source-runner')


def is_race_job(name, steps):
    if name == 'race':
        return True
    for step in steps:
        run = step.get('run', '')
        if ' -race ' in run or RACE_SCOPE_RE.search(run):
            return True
    return False


def source_workflows(root, inputs):
    """Extract contracts from immutable blobs, using PyYAML only in maintenance."""
    workflows = {}
    for filename, full_path in sorted(ci_impact.workflow_paths(inputs).items()):
        path = Path(filename)
        raw = ci_impact.git(root, 'cat-file', 'blob', inputs[full_path]['git_blob'])
        source = yaml.safe_load(raw)
        nodes = mapping(mapping(yaml.compose(raw))['jobs'])
        workflows[path.name] = {'sha256': ci_impact.digest(raw),
                                'git_blob': inputs[full_path]['git_blob'],
                                'events': source.get('on', source.get(True)),
                                'coverage': 'source workflow owns actual event eligibility; forecast never changes execution', 'jobs': {}}
        for name, job in source['jobs'].items():
            if (filename, name) == ci_impact.CONTROL_JOB:
                continue  # Control job is not part of the original execution universe.
            strategy = job.get('strategy', {})
            if not isinstance(strategy, dict) or 'matrix' in strategy and strategy['matrix'] is None:
                raise ci_impact.ContractError('malformed-source-matrix')
            raw_matrix = strategy.get('matrix')
            matrix, dynamic_matrix = validate_and_classify_matrix(raw_matrix)
            reusable_uses = None
            if 'runs-on' in job:
                runs_on = job['runs-on']
            elif 'uses' in job:
                reusable_uses = validate_reusable_workflow_uses(job.get('uses'), inputs)
                runs_on = 'reusable-workflow:' + reusable_uses
            else:
                raise ci_impact.ContractError('malformed-source-runner')
            node_steps = mapping(nodes[name]).get('steps')
            commands = []
            for step, node in zip(job.get('steps', []), node_steps.value if node_steps else []):
                if 'run' not in step:
                    continue
                record = {key: step[key] for key in ('name', 'working-directory', 'if', 'env') if key in step}
                record['entrypoint'] = f'.github/workflows/{path.name}:{mapping(node)["run"].start_mark.line + 1}'
                record['command_sha256'] = ci_impact.digest(step['run'].encode())
                record['invocation'] = step['run'] if '\n' not in step['run'] else 'shell block at source entrypoint; source workflow owns exact commands'
                commands.append(record)
            job_contract = {'commands': commands, 'runs_on': runs_on,
                            'matrix': matrix,
                            'race': is_race_job(name, job.get('steps', [])),
                            'checkout': [s.get('with', {}) for s in job.get('steps', []) if s.get('uses', '').startswith('actions/checkout@')],
                            'environment': job.get('env', {}),
                            'module': 'root go.mod (GOWORK per entry command; no nested module qualification)'}
            if reusable_uses is not None:
                job_contract['uses'] = reusable_uses
            if dynamic_matrix is not None:
                job_contract['dynamic_matrix'] = dynamic_matrix
            workflows[path.name]['jobs'][name] = job_contract
    return workflows


def snapshot_inputs(root):
    # Bootstrap this binding with Git bytes, not unverified helper algorithms.
    # Both commands must execute the code in the same intended source snapshot.
    env = dict(os.environ, GIT_OPTIONAL_LOCKS='0')
    try:
        snapshot = subprocess.check_output(['git', '-C', str(root), 'write-tree'],
                                           stderr=subprocess.PIPE, env=env).decode().strip()
    except (OSError, subprocess.CalledProcessError, UnicodeError) as error:
        raise ci_impact.ContractError('maintenance-snapshot-error') from error
    for path, loaded in (('.github/scripts/ci_impact.py', ci_impact.__file__),
                         ('.github/scripts/refresh_ci_impact_inventory.py', __file__)):
        try:
            staged = subprocess.check_output(['git', '-C', str(root), 'cat-file', 'blob', snapshot + ':' + path],
                                             stderr=subprocess.PIPE, env=env)
            actual = Path(loaded).read_bytes()
        except (OSError, subprocess.CalledProcessError) as error:
            raise ci_impact.ContractError('maintenance-source-unavailable: ' + path) from error
        if actual != staged:
            raise ci_impact.ContractError('maintenance-source-mismatch: ' + path)
    return ci_impact.tree_inventory(root, snapshot)[0]


def check_source_contracts(root, policy, inputs, *, allow_unreviewed=False):
    """Corroborate policy metadata against staged YAML, not against itself."""
    ci_impact.check_policy(policy, allow_unreviewed=allow_unreviewed)
    if ci_impact.typed_json(policy['workflows']) != ci_impact.typed_json(source_workflows(root, inputs)):
        raise ci_impact.ContractError('workflow-source-contract-mismatch')
    if policy['discovery_source_sha256'] != ci_impact.discovery_digest(inputs):
        raise ci_impact.ContractError('consumer-discovery-drift')
    if any(inputs.get(path) != descriptor for path, descriptor in policy['harness_inputs'].items()):
        raise ci_impact.ContractError('harness-contract-drift')


def refresh(root):
    # One immutable intended commit snapshot for sources, YAML and harnesses.
    # Untracked/unstaged bytes are excluded; errors precede any manifest write.
    inputs = snapshot_inputs(root)
    manifest = root / ci_impact.POLICY
    # Reviewed owners/rules and harness paths remain explicit policy inputs.
    policy = json.loads(manifest.read_text())
    previous = {m['id']: m for m in policy['members']}
    policy['workflows'] = source_workflows(root, inputs)
    policy['members'] = [dict(m, owner=previous.get(m['id'], {}).get('owner', 'UNREVIEWED: assign affected owner'))
                         for m in ci_impact.expected_members(policy['workflows'])]
    paths = policy['harness_inputs']
    # Reviewed older policies can be upgraded here; runtime never trusts their
    # blob-only bindings. Removed nonplanner paths stay a policy review choice.
    if not isinstance(paths, (list, dict)) or len(paths) != len(set(paths)) or ci_impact.PLANNER not in paths:
        raise ci_impact.ContractError('malformed-harness-binding')
    if any(path not in inputs for path in paths):
        raise ci_impact.ContractError('missing-harness-input')
    policy['harness_inputs'] = {path: inputs[path] for path in paths}
    policy['schema_version'] = ci_impact.SCHEMA
    policy['discovery_source_sha256'] = ci_impact.discovery_digest(inputs)
    # Newly discovered members remain visibly unresolved in the output. Runtime
    # qualification rejects this marker until a reviewer assigns an owner.
    check_source_contracts(root, policy, inputs, allow_unreviewed=True)
    manifest.write_text(json.dumps(policy, indent=2, sort_keys=True) + '\n')
    print(f"Refreshed {len(policy['workflows'])} workflows / {len(policy['members'])} original members; ownership review still required.")


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--check', action='store_true', help='validate reviewed manifest against the intended staged source tree without writing')
    args = parser.parse_args()
    root = Path(__file__).resolve().parents[2]
    try:
        if args.check:
            check_source_contracts(root, json.loads((root / ci_impact.POLICY).read_text()), snapshot_inputs(root))
            print('Validated reviewed manifest against intended staged sources; no authority enabled.')
        else:
            refresh(root)
    except (ci_impact.ContractError, OSError, ValueError, KeyError, TypeError, yaml.YAMLError) as error:
        print(f'Inventory error; manifest not written: {error}', file=sys.stderr)
        sys.exit(2)
