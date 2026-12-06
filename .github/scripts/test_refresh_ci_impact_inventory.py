#!/usr/bin/env python3
"""Maintenance snapshot contracts; run with uv run --with pyyaml python <file>."""
import contextlib
import copy
import importlib.util
import io
import json
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest

import ci_impact

HAS_YAML = importlib.util.find_spec('yaml') is not None
if HAS_YAML:
    import yaml
    import refresh_ci_impact_inventory

ROOT = Path(__file__).resolve().parents[2]


@unittest.skipUnless(HAS_YAML, 'maintenance tests require PyYAML (uv run --with pyyaml)')
class RefreshSnapshotContract(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.repo = Path(self.temp.name)
        shutil.copytree(ROOT / '.github', self.repo / '.github',
                        ignore=shutil.ignore_patterns('__pycache__'))
        self.write('source.go', 'package original\n')
        self.write('old.py', '# old source\n')
        self.write('go.mod', 'module fixture\n')
        self.write('go.sum', '')
        # Preserve declared harness inputs outside .github in this Git fixture.
        # Refresh validates their presence before replacing source bindings.
        for path in json.loads((ROOT / ci_impact.POLICY).read_text())['harness_inputs']:
            if not (self.repo / path).exists():
                self.write(path, (ROOT / path).read_text())
        self.git('init', '-q')
        self.git('config', 'user.email', 'fixture@example.invalid')
        self.git('config', 'user.name', 'Fixture')
        self.git('add', '.')
        self.git('commit', '-qm', 'initial fixture')
        self.manifest = self.repo / ci_impact.POLICY

    def git(self, *args):
        return ci_impact.git(self.repo, *args).decode().strip()

    def write(self, name, contents):
        path = self.repo / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(contents)

    def refresh(self):
        with contextlib.redirect_stdout(io.StringIO()):
            refresh_ci_impact_inventory.refresh(self.repo)
        return json.loads(self.manifest.read_text())

    def cli(self, *args):
        return subprocess.run([sys.executable, str(self.repo / '.github/scripts/refresh_ci_impact_inventory.py'), *args],
                              cwd=self.repo, capture_output=True, text=True)

    def prepare_cli_policy(self):
        result = self.cli()
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.git('add', ci_impact.POLICY)
        self.git('commit', '-qm', 'reviewed CLI policy')

    def assert_cli_source_rejected(self, path):
        before = self.manifest.read_bytes()
        for args in ((), ('--check',)):
            with self.subTest(path=path, args=args):
                result = self.cli(*args)
                self.assertEqual(result.returncode, 2, result.stdout + result.stderr)
                self.assertIn('maintenance-source-mismatch: ' + path, result.stderr)
                self.assertEqual(self.manifest.read_bytes(), before)

    def test_unstaged_helper_and_generator_algorithms_reject_both_cli_commands(self):
        self.prepare_cli_policy()
        paths = ('.github/scripts/ci_impact.py', '.github/scripts/refresh_ci_impact_inventory.py')
        for path in paths:
            original = (self.repo / path).read_text()
            fingerprint = json.loads(self.manifest.read_text())['discovery_source_sha256']
            if path == ci_impact.PLANNER:
                altered = original.replace('def discovery_digest(inventory):',
                                           'def discovery_digest(inventory):\n    return ' + repr(fingerprint))
            else:
                altered = original.replace("policy['discovery_source_sha256'] = ci_impact.discovery_digest(inputs)",
                                           "policy['discovery_source_sha256'] = " + repr(fingerprint))
            self.assertNotEqual(altered, original)
            self.write(path, altered)
            self.assert_cli_source_rejected(path)
            self.write(path, original)

    def test_partially_staged_maintenance_algorithms_require_matching_executing_bytes(self):
        for path in ('.github/scripts/ci_impact.py', '.github/scripts/refresh_ci_impact_inventory.py'):
            original = (self.repo / path).read_text()
            if path == ci_impact.PLANNER:
                staged = original.replace('hasher = hashlib.sha256()', "hasher = hashlib.new('sha256')")
                working = staged.replace("hasher.update(b'\\0')", 'hasher.update(bytes([0]))')
            else:
                staged = original.replace('sorted(ci_impact.workflow_paths(inputs).items())',
                                          'sorted(ci_impact.workflow_paths(inputs).items(), key=lambda item: item[0])')
                working = staged.replace("ci_impact.expected_members(policy['workflows'])",
                                         "ci_impact.expected_members(dict(policy['workflows']))")
            self.assertNotEqual(staged, original)
            self.assertNotEqual(working, staged)
            self.write(path, staged)
            self.git('add', path)
            self.prepare_cli_policy()
            self.write(path, working)
            self.assert_cli_source_rejected(path)
            # Fully staged, identical executing bytes are allowed; these
            # equivalent algorithms still produce the actual committed binding.
            self.git('add', path)
            self.prepare_cli_policy()
            result = self.cli('--check')
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            policy = json.loads(self.manifest.read_text())
            inventory, _ = ci_impact.tree_inventory(self.repo, self.git('rev-parse', 'HEAD'))
            self.assertEqual(policy['discovery_source_sha256'], ci_impact.discovery_digest(inventory))
            self.assertTrue(all(inventory[p] == value for p, value in policy['harness_inputs'].items()))

    def assertCommittedSnapshot(self, policy):
        # Only the generated manifest is staged here. Untracked/unstaged inputs
        # must survive untouched and must not enter the commit's source binding.
        self.git('add', ci_impact.POLICY)
        self.git('commit', '-qm', 'reviewed manifest')
        inventory, _ = ci_impact.tree_inventory(self.repo, self.git('rev-parse', 'HEAD'))
        self.assertEqual(policy['discovery_source_sha256'], ci_impact.discovery_digest(inventory))
        names = {Path(p).name for p in inventory
                 if Path(p).parent == Path('.github/workflows') and Path(p).suffix in ('.yml', '.yaml')}
        self.assertEqual(set(policy['workflows']), names)
        for name, workflow in policy['workflows'].items():
            blob = inventory['.github/workflows/' + name]['git_blob']
            self.assertEqual(workflow['git_blob'], blob)
            self.assertEqual(workflow['sha256'], ci_impact.digest(ci_impact.git(self.repo, 'cat-file', 'blob', blob)))

    def test_untracked_sources_do_not_enter_snapshot(self):
        self.write('scratch.go', 'package untracked\n')
        policy = self.refresh()
        self.assertCommittedSnapshot(policy)
        self.assertEqual((self.repo / 'scratch.go').read_text(), 'package untracked\n')
        self.assertIn('?? scratch.go', self.git('status', '--short'))

    def test_untracked_workflows_do_not_enter_snapshot(self):
        self.write('.github/workflows/scratch.yaml', 'untracked invalid YAML: [')
        policy = self.refresh()
        self.assertNotIn('scratch.yaml', set(policy['workflows']))
        self.assertCommittedSnapshot(policy)

    def test_partially_staged_source_uses_index_bytes(self):
        self.write('source.go', 'package intended\n')
        self.git('add', 'source.go')
        self.write('source.go', 'package unstaged\n')
        policy = self.refresh()
        self.assertCommittedSnapshot(policy)
        self.assertEqual((self.repo / 'source.go').read_text(), 'package unstaged\n')

    def test_partially_staged_source_and_workflow_use_index_bytes(self):
        workflow = '.github/workflows/ci-full-sweep.yml'
        staged = (self.repo / workflow).read_text().replace('go vet -trimpath ./...', 'go vet -trimpath -printf ./...')
        self.assertTrue(staged != (self.repo / workflow).read_text())
        self.write(workflow, staged)
        self.write('source.go', 'package intended\n')
        self.git('add', 'source.go', workflow)
        self.write('source.go', 'package unstaged\n')
        self.write(workflow, 'unstaged invalid YAML: [')
        policy = self.refresh()
        self.assertEqual(policy['workflows']['ci-full-sweep.yml']['sha256'], ci_impact.digest(staged.encode()))
        staged_yaml = yaml.safe_load(staged)
        edited_run = next(
            step['run']
            for step in staged_yaml['jobs']['unified-bench-linux']['steps']
            if 'run' in step and 'go vet -trimpath -printf ./...' in step['run']
        )
        expected_sha = ci_impact.digest(edited_run.encode())
        commands = policy['workflows']['ci-full-sweep.yml']['jobs']['unified-bench-linux']['commands']
        self.assertIn(expected_sha, [c['command_sha256'] for c in commands])
        self.assertCommittedSnapshot(policy)
        self.assertEqual((self.repo / 'source.go').read_text(), 'package unstaged\n')
        self.assertEqual((self.repo / workflow).read_text(), 'unstaged invalid YAML: [')

    def test_staged_source_and_workflow_additions_and_deletions(self):
        old = 'race.yml'
        new = 'race-renamed.yaml'
        self.write('.github/workflows/' + new, (self.repo / '.github/workflows' / old).read_text())
        self.write('added.go', 'package added\n')
        self.git('rm', '--cached', 'old.py', '.github/workflows/' + old)
        self.git('add', 'added.go', '.github/workflows/' + new)
        # Reviewed ownership/rules remain an explicit working-manifest input.
        policy = json.loads(self.manifest.read_text())
        for rule in policy['rules']:
            rule['consumers'] = [new + c[len(old):] if c.split('/')[0] == old else c for c in rule['consumers']]
        self.manifest.write_text(json.dumps(policy))
        policy = self.refresh()
        self.assertNotIn(old, set(policy['workflows']))
        self.assertIn(new, set(policy['workflows']))
        with self.assertRaisesRegex(ci_impact.ContractError, 'unreviewed-member-owner'):
            ci_impact.check_policy(policy)
        self.assertCommittedSnapshot(policy)
        self.assertTrue((self.repo / 'old.py').exists())
        self.assertTrue((self.repo / '.github/workflows' / old).exists())

    def test_unstaged_workflow_deletion_does_not_change_snapshot(self):
        (self.repo / '.github/workflows/ci-full-sweep.yml').unlink()
        policy = self.refresh()
        self.assertIn('ci-full-sweep.yml', policy['workflows'])
        self.assertCommittedSnapshot(policy)
        self.assertFalse((self.repo / '.github/workflows/ci-full-sweep.yml').exists())

    def test_unmerged_index_rejected_without_manifest_write(self):
        before = self.manifest.read_bytes()
        oid = self.git('rev-parse', 'HEAD:source.go')
        subprocess.run(['git', '-C', str(self.repo), 'update-index', '--index-info'],
                       input=f'0 {"0" * 40}\tsource.go\n100644 {oid} 1\tsource.go\n100644 {oid} 2\tsource.go\n'.encode(),
                       check=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        with self.assertRaises(ci_impact.ContractError):
            self.refresh()
        self.assertEqual(self.manifest.read_bytes(), before)

    def test_partially_staged_harness_bindings_use_same_snapshot(self):
        path = '.github/ci/treedb_unix_weighted_shards.tsv'
        self.write(path, '# intended staged weights\n')
        self.git('add', path)
        expected = self.git('rev-parse', ':' + path)
        self.write(path, '# unrelated unstaged weights\n')
        policy = self.refresh()
        self.assertIsInstance(policy['harness_inputs'], dict)
        self.assertEqual(policy['harness_inputs'][path], {'git_blob': expected, 'mode': '100644'})
        self.assertCommittedSnapshot(policy)
        self.assertEqual(self.git('rev-parse', 'HEAD:' + path), expected)
        self.assertEqual((self.repo / path).read_text(), '# unrelated unstaged weights\n')

    def test_missing_staged_harness_rejects_before_manifest_write(self):
        before = self.manifest.read_bytes()
        self.git('rm', '--cached', '.github/ci/treedb_race_weighted_shards.tsv')
        with self.assertRaises(ci_impact.ContractError):
            self.refresh()
        self.assertEqual(self.manifest.read_bytes(), before)

    def test_staged_harness_chmod_ignores_worktree_permissions(self):
        path = '.github/ci/treedb_unix_weighted_shards.tsv'
        blob = self.git('rev-parse', ':' + path)
        self.git('update-index', '--chmod=+x', path)
        (self.repo / path).chmod(0o644)
        policy = self.refresh()
        self.assertEqual(policy['harness_inputs'][path], {'git_blob': blob, 'mode': '100755'})
        self.assertCommittedSnapshot(policy)
        self.git('update-index', '--chmod=-x', path)
        (self.repo / path).chmod(0o755)
        policy = self.refresh()
        self.assertEqual(policy['harness_inputs'][path], {'git_blob': blob, 'mode': '100644'})
        self.assertCommittedSnapshot(policy)

    def test_refresh_upgrades_blob_only_policy_and_restores_later_docs_qualification(self):
        path = '.github/ci/treedb_windows_caching_heavy_tests.txt'
        self.write('docs/retained/RESULTS.json', '{}\n')
        self.git('add', 'docs/retained/RESULTS.json')
        policy = json.loads(self.manifest.read_text())
        policy['schema_version'] = 1
        policy['harness_inputs'] = {p: self.git('rev-parse', ':' + p) for p in policy['harness_inputs']}
        self.manifest.write_text(json.dumps(policy))
        policy = self.refresh()
        self.assertEqual(policy['schema_version'], ci_impact.SCHEMA)
        self.assertIsInstance(policy['harness_inputs'][path], dict)
        self.assertCommittedSnapshot(policy)
        (self.repo / path).chmod(0o755)
        self.git('add', path)
        self.git('commit', '-qm', 'unreviewed executable mode change')

        def forecast():
            base = self.git('rev-parse', 'HEAD')
            self.write('docs/retained/RESULTS.json', base + '\n')
            self.git('add', 'docs/retained/RESULTS.json')
            self.git('commit', '-qm', 'docs candidate')
            head = self.git('rev-parse', 'HEAD')
            candidate = self.git('commit-tree', self.git('write-tree'), '-p', base, '-p', head, '-m', 'merge')
            event = dict(event_name='pull_request', base=base, head=head, candidate=candidate,
                         run_id='123', run_attempt='1', repository='snissn/gomap', workflow_ref='fixture',
                         pr_number=1, event_sha256='fixture')
            environment = dict(runner_image='fixture', python='fixture', platform='linux', gowork='off', runner_os='Linux')
            receipt = ci_impact.plan(self.repo, event, environment)
            self.git('checkout', '-q', '--detach', base)
            return receipt

        stale = forecast()
        self.assertFalse(stale['forecast_qualified'])
        self.assertIn('harness-contract-drift', stale['fallback'])
        policy = self.refresh()
        self.assertCommittedSnapshot(policy)
        fresh = forecast()
        self.assertTrue(fresh['forecast_qualified'], fresh['fallback'])

    def test_coordinated_matrix_metadata_and_members_cannot_pass_source_check(self):
        original = self.refresh()
        target = 'ci-full-sweep/treedb-race/8'
        for field in ('matrix', 'runs_on', 'race'):
            with self.subTest(coordinated_field=field):
                policy = copy.deepcopy(original)
                contract = policy['workflows']['ci-full-sweep.yml']['jobs']['treedb-race']
                for member in policy['members']:
                    if member['workflow'] == 'ci-full-sweep.yml' and member['job'] == 'treedb-race':
                        if field == 'matrix' and member['id'] == target:
                            member['variant']['matrix']['shard_index'] = 99
                        elif field != 'matrix':
                            member['variant'][field] = 'macos-latest' if field == 'runs_on' else False
                if field == 'matrix':
                    for variant in contract['matrix']['include']:
                        if variant['shard'] == 8:
                            variant['shard_index'] = 99
                else:
                    contract[field] = 'macos-latest' if field == 'runs_on' else False
                # Internal consistency alone must not corroborate source truth.
                ci_impact.check_policy(policy)
                self.manifest.write_text(json.dumps(policy))
                before = self.manifest.read_bytes()
                result = subprocess.run([sys.executable, str(self.repo / '.github/scripts/refresh_ci_impact_inventory.py'), '--check'],
                                        stdout=subprocess.PIPE, stderr=subprocess.PIPE)
                self.assertNotEqual(result.returncode, 0)
                self.assertIn(b'workflow-source-contract-mismatch', result.stderr)
                self.assertEqual(self.manifest.read_bytes(), before)

    def test_impact_shadow_is_excluded_only_from_treedb_control_workflow(self):
        path = '.github/workflows/race.yml'
        source = (self.repo / path).read_text()
        source += '\n  impact-shadow:\n    runs-on: ubuntu-latest\n    steps:\n      - run: echo original execution\n'
        self.write(path, source)
        self.git('add', path)
        policy = self.refresh()
        self.assertIn('race/impact-shadow/single', {m['id'] for m in policy['members']})
        self.assertNotIn('treedb-tests/impact-shadow/single', {m['id'] for m in policy['members']})
        self.assertCommittedSnapshot(policy)

    def test_reusable_workflow_caller_without_runs_on_and_missing_runner_fail_closed(self):
        policy = self.refresh()
        full_sweep = policy['workflows']['ci.yml']['jobs']['full-sweep']
        self.assertEqual(full_sweep['uses'], './.github/workflows/ci-full-sweep.yml')
        self.assertEqual(full_sweep['runs_on'], 'reusable-workflow:./.github/workflows/ci-full-sweep.yml')
        self.assertEqual(full_sweep['commands'], [])
        self.assertIsNone(full_sweep['matrix'])
        self.assertFalse(full_sweep['race'])
        member = next(m for m in policy['members'] if m['id'] == 'ci/full-sweep/single')
        self.assertEqual(member['variant']['runs_on'], 'reusable-workflow:./.github/workflows/ci-full-sweep.yml')

        # Adding a reusable workflow caller job without runs-on refreshes cleanly.
        path = '.github/workflows/race.yml'
        original_wf = (self.repo / path).read_text()
        self.write(path, original_wf + '\n  reusable-caller:\n    uses: ./.github/workflows/ci-full-sweep.yml\n')
        self.git('add', path)
        updated = self.refresh()
        caller = updated['workflows']['race.yml']['jobs']['reusable-caller']
        self.assertEqual(caller['runs_on'], 'reusable-workflow:./.github/workflows/ci-full-sweep.yml')
        self.assertEqual(caller['uses'], './.github/workflows/ci-full-sweep.yml')
        self.assertIn('race/reusable-caller/single', {m['id'] for m in updated['members']})

        # Adding a remote reusable workflow caller job refreshes cleanly.
        self.write(path, original_wf + '\n  remote-reusable:\n    uses: snissn/gomap/.github/workflows/ci-full-sweep.yml@v1\n')
        self.git('add', path)
        remote_updated = self.refresh()
        remote_caller = remote_updated['workflows']['race.yml']['jobs']['remote-reusable']
        self.assertEqual(remote_caller['runs_on'], 'reusable-workflow:snissn/gomap/.github/workflows/ci-full-sweep.yml@v1')
        self.assertEqual(remote_caller['uses'], 'snissn/gomap/.github/workflows/ci-full-sweep.yml@v1')

        # Action refs and nonexistent local workflow paths must fail closed.
        for bad_uses in ('actions/checkout@v4', './.github/workflows/does-not-exist.yml'):
            with self.subTest(bad_uses=bad_uses):
                before = self.manifest.read_bytes()
                self.write(path, original_wf + f'\n  bad-caller:\n    uses: {bad_uses}\n')
                self.git('add', path)
                with self.assertRaisesRegex(ci_impact.ContractError, 'malformed-source-runner'):
                    self.refresh()
                self.assertEqual(self.manifest.read_bytes(), before)

        # A job with neither runs-on nor uses must fail closed without writing.
        before = self.manifest.read_bytes()
        self.write(path, original_wf + '\n  broken-job:\n    steps:\n      - run: echo missing runner\n')
        self.git('add', path)
        with self.assertRaisesRegex(ci_impact.ContractError, 'malformed-source-runner'):
            self.refresh()
        self.assertEqual(self.manifest.read_bytes(), before)

    def test_dynamic_matrix_is_normalized_and_source_bound(self):
        policy = self.refresh()
        vet_job = policy['workflows']['ci.yml']['jobs']['vet']
        self.assertIsNone(vet_job['matrix'])
        self.assertIn('dynamic_matrix', vet_job)
        self.assertIn('fromJSON', str(vet_job['dynamic_matrix']))
        self.assertIn('ci/vet/single', {m['id'] for m in policy['members']})
        # Mutating dynamic_matrix in the manifest must fail --check.
        mutated = copy.deepcopy(policy)
        mutated['workflows']['ci.yml']['jobs']['vet']['dynamic_matrix'] = {'shard': '${{ fromJSON(needs.preflight.outputs.other) }}'}
        self.manifest.write_text(json.dumps(mutated))
        result = self.cli('--check')
        self.assertEqual(result.returncode, 2, result.stdout + result.stderr)
        self.assertIn('workflow-source-contract-mismatch', result.stderr)

    def test_dynamic_matrix_rejects_unbalanced_expressions_and_invalid_static_sibling_axes(self):
        path = '.github/workflows/race.yml'
        original_wf = (self.repo / path).read_text()
        invalid_matrices = [
            '    strategy:\n      matrix:\n        shard: "${{ fromJSON(needs.preflight.outputs.shards)"\n',
            '    strategy:\n      matrix:\n        shard: "${{ fromJSON(needs.preflight.outputs.shards) }}"\n        os: 42\n',
            '    strategy:\n      matrix: "${{ unclosed"\n',
        ]
        for snippet in invalid_matrices:
            with self.subTest(snippet=snippet):
                before = self.manifest.read_bytes()
                self.write(path, original_wf + '\n  bad-matrix:\n    runs-on: ubuntu-latest\n' + snippet + '    steps:\n      - run: echo bad\n')
                self.git('add', path)
                with self.assertRaisesRegex(ci_impact.ContractError, 'malformed-source-matrix'):
                    self.refresh()
                self.assertEqual(self.manifest.read_bytes(), before)

    def test_race_linux_ci_scope_kind_race_sets_race_true(self):
        policy = self.refresh()
        race_job = policy['workflows']['ci.yml']['jobs']['race-linux']
        self.assertTrue(race_job['race'])
        race_member = next(m for m in policy['members'] if m['id'] == 'ci/race-linux/single')
        self.assertTrue(race_member['variant']['race'])


if __name__ == '__main__':
    unittest.main()
