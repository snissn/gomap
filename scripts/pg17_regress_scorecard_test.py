#!/usr/bin/env python3
"""Unit tests for scripts/pg17_regress_scorecard.sh and its workflow contract."""
from __future__ import annotations

import json
import os
from pathlib import Path
import re
import subprocess
import tempfile
import unittest

REPO_ROOT = Path(__file__).resolve().parents[1]
SCRIPT = REPO_ROOT / "scripts" / "pg17_regress_scorecard.sh"
WORKFLOW = REPO_ROOT / ".github" / "workflows" / "pg17-regress-scorecard.yml"


def run_script(*args: str, env_overrides: dict[str, str] | None = None) -> subprocess.CompletedProcess[str]:
    env = os.environ.copy()
    if env_overrides:
        env.update(env_overrides)
    return subprocess.run(
        ["bash", str(SCRIPT), *args],
        cwd=str(REPO_ROOT),
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )


class TestPG17RegressScorecard(unittest.TestCase):
    def test_bash_syntax_valid(self) -> None:
        res = subprocess.run(["bash", "-n", str(SCRIPT)], capture_output=True, text=True, check=False)
        self.assertEqual(res.returncode, 0, res.stderr)

    def test_write_json_emits_expected_schema_and_top_errors(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            td_path = Path(td)
            top_errors_txt = td_path / "top_errors.txt"
            top_errors_txt.write_text(
                '  42 syntax error at or near "X"\n'
                "   7 unsupported | operator `foo`\n"
                "\n",
                encoding="utf-8",
            )
            out_json = td_path / "nested" / "scorecard.json"
            res = run_script(
                "--write-json",
                str(out_json),
                str(top_errors_txt),
                env_overrides={
                    "PG_TAG": "REL_17_12",
                    "GITHUB_SHA": "1234567890abcdef1234567890abcdef12345678",
                    "GITHUB_RUN_ID": "99887766",
                    "TOTAL": "225",
                    "MISSING": "1",
                    "PASSED": "15",
                    "RESULT_SETS": "1450",
                    "ERROR_LINES": "3200",
                    "SERVER_PANICS": "0",
                },
            )
            self.assertEqual(res.returncode, 0, res.stderr)
            self.assertTrue(out_json.is_file())
            doc = json.loads(out_json.read_text(encoding="utf-8"))
            self.assertEqual(doc["schema_version"], 1)
            self.assertEqual(doc["pg_tag"], "REL_17_12")
            self.assertEqual(doc["commit_sha"], "1234567890abcdef1234567890abcdef12345678")
            self.assertEqual(doc["run_id"], "99887766")
            self.assertRegex(doc["generated_at"], r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z$")
            self.assertEqual(
                doc["metrics"],
                {
                    "tests_in_schedule": 225,
                    "missing_sql_files": 1,
                    "full_passes": 15,
                    "select_result_sets": 1450,
                    "error_lines": 3200,
                    "server_panics": 0,
                },
            )
            self.assertEqual(
                doc["top_errors"],
                [
                    {"pattern": 'syntax error at or near "X"', "count": 42},
                    {"pattern": "unsupported | operator `foo`", "count": 7},
                ],
            )
            self.assertEqual(
                doc["error_counts"],
                {
                    'syntax error at or near "X"': 42,
                    "unsupported | operator `foo`": 7,
                },
            )

    def test_write_json_persists_full_error_counts_beyond_top_20_and_diff_avoids_cutoff_artifacts(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            td_path = Path(td)
            prev_txt = td_path / "prev_errors.txt"
            curr_txt = td_path / "curr_errors.txt"
            # 22 distinct patterns: pattern_20 drops from 81 -> 80 (rank 20 -> 21),
            # pattern_21 rises from 80 -> 81 (rank 21 -> 20).
            prev_lines = [f"  {200 - i} pattern_{i:02d}" for i in range(1, 20)]
            prev_lines.append("   81 pattern_20")
            prev_lines.append("   80 pattern_21")
            prev_lines.append("   10 pattern_22")
            prev_txt.write_text("\n".join(prev_lines) + "\n", encoding="utf-8")

            curr_lines = [f"  {200 - i} pattern_{i:02d}" for i in range(1, 20)]
            curr_lines.append("   80 pattern_20")
            curr_lines.append("   81 pattern_21")
            curr_lines.append("   10 pattern_22")
            curr_txt.write_text("\n".join(curr_lines) + "\n", encoding="utf-8")

            prev_json = td_path / "prev.json"
            curr_json = td_path / "curr.json"
            self.assertEqual(run_script("--write-json", str(prev_json), str(prev_txt)).returncode, 0)
            self.assertEqual(run_script("--write-json", str(curr_json), str(curr_txt)).returncode, 0)

            prev_doc = json.loads(prev_json.read_text(encoding="utf-8"))
            self.assertEqual(len(prev_doc["top_errors"]), 20)
            self.assertEqual(len(prev_doc["error_counts"]), 22)
            self.assertEqual(prev_doc["error_counts"]["pattern_21"], 80)

            diff_res = run_script("--diff", str(prev_json), str(curr_json))
            self.assertEqual(diff_res.returncode, 0, diff_res.stderr)
            self.assertIn("| `pattern_20` | 81 | 80 | -1 |", diff_res.stdout)
            self.assertIn("| `pattern_21` | 80 | 81 | +1 |", diff_res.stdout)
            self.assertNotIn("-81", diff_res.stdout)
            self.assertNotIn("+80", diff_res.stdout)

    def test_diff_legacy_truncated_artifact_marks_missing_as_na(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            td_path = Path(td)
            prev = td_path / "prev_legacy.json"
            curr = td_path / "curr_legacy.json"
            prev.write_text(
                json.dumps(
                    {
                        "metrics": {"full_passes": 1, "select_result_sets": 10, "error_lines": 100, "server_panics": 0},
                        "top_errors": [
                            {"pattern": "shared_err", "count": 50},
                            {"pattern": "dropped_out_of_top20", "count": 81},
                        ],
                    }
                ),
                encoding="utf-8",
            )
            curr.write_text(
                json.dumps(
                    {
                        "metrics": {"full_passes": 1, "select_result_sets": 10, "error_lines": 100, "server_panics": 0},
                        "top_errors": [
                            {"pattern": "shared_err", "count": 45},
                            {"pattern": "entered_top20", "count": 80},
                        ],
                    }
                ),
                encoding="utf-8",
            )
            res = run_script("--diff", str(prev), str(curr))
            self.assertEqual(res.returncode, 0, res.stderr)
            self.assertIn("| `shared_err` | 50 | 45 | -5 |", res.stdout)
            self.assertIn("| `dropped_out_of_top20` | 81 | n/a | n/a |", res.stdout)
            self.assertIn("| `entered_top20` | n/a | 80 | n/a |", res.stdout)
            self.assertNotIn("-81", res.stdout)
            self.assertNotIn("+80", res.stdout)

    def test_diff_renders_signed_deltas_and_top_error_deltas(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            td_path = Path(td)
            prev = td_path / "prev.json"
            curr = td_path / "curr.json"
            prev.write_text(
                json.dumps(
                    {
                        "schema_version": 1,
                        "pg_tag": "REL_17_12",
                        "commit_sha": "abcdef1234567890",
                        "run_id": "111222",
                        "metrics": {
                            "tests_in_schedule": 225,
                            "missing_sql_files": 0,
                            "full_passes": 10,
                            "select_result_sets": 1400,
                            "error_lines": 3300,
                            "server_panics": 0,
                        },
                        "top_errors": [
                            {"pattern": 'syntax error at "X"', "count": 100},
                            {"pattern": "pipe|and`tick`", "count": 20},
                            {"pattern": "unchanged error", "count": 5},
                        ],
                    }
                ),
                encoding="utf-8",
            )
            curr.write_text(
                json.dumps(
                    {
                        "schema_version": 1,
                        "pg_tag": "REL_17_12",
                        "commit_sha": "fedcba0987654321",
                        "run_id": "111223",
                        "metrics": {
                            "tests_in_schedule": 225,
                            "missing_sql_files": 0,
                            "full_passes": 12,
                            "select_result_sets": 1450,
                            "error_lines": 3200,
                            "server_panics": 0,
                        },
                        "top_errors": [
                            {"pattern": 'syntax error at "X"', "count": 70},
                            {"pattern": "pipe|and`tick`", "count": 25},
                            {"pattern": "unchanged error", "count": 5},
                        ],
                    }
                ),
                encoding="utf-8",
            )
            res = run_script("--diff", str(prev), str(curr))
            self.assertEqual(res.returncode, 0, res.stderr)
            out = res.stdout
            self.assertIn("### Delta vs Previous Run", out)
            self.assertIn("Baseline: run `111222`, `abcdef1`, `REL_17_12`", out)
            self.assertIn("| Full passes | 10 | 12 | +2 |", out)
            self.assertIn("| SELECT result sets | 1400 | 1450 | +50 |", out)
            self.assertIn("| ERROR lines | 3300 | 3200 | -100 |", out)
            self.assertIn("| Server panics | 0 | 0 | 0 |", out)
            self.assertIn("#### Top error pattern deltas", out)
            self.assertIn('| `syntax error at "X"` | 100 | 70 | -30 |', out)
            self.assertIn("| `` pipe\\|and`tick` `` | 20 | 25 | +5 |", out)
            self.assertNotIn("unchanged error", out)

    def test_diff_handles_missing_and_corrupt_previous_without_failing(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            td_path = Path(td)
            curr = td_path / "curr.json"
            curr.write_text(json.dumps({"metrics": {"full_passes": 1}}), encoding="utf-8")

            missing_res = run_script("--diff", str(td_path / "nope.json"), str(curr))
            self.assertEqual(missing_res.returncode, 0)
            self.assertIn("No previous baseline `scorecard.json` artifact available.", missing_res.stdout)

            corrupt = td_path / "corrupt.json"
            corrupt.write_text("{not valid json", encoding="utf-8")
            corrupt_res = run_script("--diff", str(corrupt), str(curr))
            self.assertEqual(corrupt_res.returncode, 0)
            self.assertIn("could not be parsed; skipping delta", corrupt_res.stdout)

    def test_write_json_emits_top_raw_diagnostics_and_render_raw(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            td_path = Path(td)
            all_errors_txt = td_path / "all_errors.txt"
            all_errors_txt.write_text(
                '  5 unsupported plan: unsupported function "X"\n'
                '  3 unsupported SQL: unsupported table function "X"\n'
                '  4 unsupported SQL: unsupported cast target type "X"\n',
                encoding="utf-8",
            )
            raw_errors_txt = td_path / "raw_errors.txt"
            raw_lines = [
                'ERROR:  unsupported plan: unsupported function "pg_typeof"',
                'unsupported plan: unsupported function "pg_typeof"',
                'unsupported plan: unsupported function "generate_subscripts"',
                'unsupported SQL: unsupported window function nth_value()',
                'function custom_fn(integer) does not exist',
                'unsupported SQL: unsupported table function "jsonb_each"',
                'unsupported SQL: unsupported table function "jsonb_each"',
                'unsupported SQL: unsupported table function "regexp_matches"',
                'unsupported SQL: unsupported cast target type "regclass"',
                'unsupported SQL: unsupported cast target type "regclass"',
                'unsupported SQL: unsupported cast type "interval" in partition bound',
                'cannot cast type text to bytea',
            ]
            # Add >20 distinct raw functions to verify top-20 cap.
            for i in range(1, 23):
                raw_lines.append(f'unsupported plan: unsupported function "z_extra_fn_{i:02d}"')
            raw_errors_txt.write_text("\n".join(raw_lines) + "\n", encoding="utf-8")

            out_json = td_path / "scorecard.json"
            res = run_script("--write-json", str(out_json), str(all_errors_txt), str(raw_errors_txt))
            self.assertEqual(res.returncode, 0, res.stderr)
            doc = json.loads(out_json.read_text(encoding="utf-8"))

            self.assertEqual(len(doc["top_raw_functions"]), 20)
            self.assertEqual(doc["top_raw_functions"][0], {"name": "pg_typeof", "count": 2})
            func_names = {item["name"] for item in doc["top_raw_functions"]}
            self.assertIn("custom_fn", func_names)
            self.assertIn("generate_subscripts", func_names)
            self.assertIn("nth_value", func_names)
            self.assertNotIn("jsonb_each", func_names)

            self.assertEqual(
                doc["top_raw_table_functions"],
                [
                    {"name": "jsonb_each", "count": 2},
                    {"name": "regexp_matches", "count": 1},
                ],
            )
            self.assertEqual(
                doc["top_raw_casts"],
                [
                    {"name": "regclass", "count": 2},
                    {"name": "interval", "count": 1},
                    {"name": "text -> bytea", "count": 1},
                ],
            )

            md_res = run_script("--render-raw", str(out_json))
            self.assertEqual(md_res.returncode, 0, md_res.stderr)
            self.assertIn("### Top 20 raw unsupported functions", md_res.stdout)
            self.assertIn("| `pg_typeof` | 2 |", md_res.stdout)
            self.assertIn("### Top 20 raw unsupported table functions", md_res.stdout)
            self.assertIn("| `jsonb_each` | 2 |", md_res.stdout)
            self.assertIn("### Top 20 raw unsupported casts", md_res.stdout)
            self.assertIn("| `regclass` | 2 |", md_res.stdout)
            self.assertIn("| `text -> bytea` | 1 |", md_res.stdout)

    def test_workflow_preserves_workflow_dispatch_only_and_artifact_contract(self) -> None:
        raw = WORKFLOW.read_text(encoding="utf-8")
        # Extract the top-level `on:` block and verify only `workflow_dispatch` is configured.
        m = re.search(r"^on:\n((?:[ \t]+.*\n)+)", raw, flags=re.MULTILINE)
        self.assertIsNotNone(m, "missing on: block")
        on_lines = [line.strip() for line in m.group(1).splitlines() if line.strip() and not line.strip().startswith("#")]
        self.assertEqual(on_lines, ["workflow_dispatch:"])
        self.assertIn("actions: read", raw)
        self.assertIn("contents: read", raw)
        self.assertIn("continue-on-error: true", raw)
        self.assertIn("runs?status=success", raw)
        self.assertIn("uses: actions/upload-artifact@v4", raw)
        self.assertIn("name: pg17-regress-scorecard", raw)
        self.assertIn("path: scorecard.json", raw)


if __name__ == "__main__":
    unittest.main()
