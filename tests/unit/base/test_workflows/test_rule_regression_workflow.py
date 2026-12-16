"""Tests the rule-regression workflow's shell steps against a fake `gh`: a slip here auto-passes engine PRs."""

import os
import re
import shutil
import subprocess
from pathlib import Path

import pytest
import yaml

WORKFLOW = Path(__file__).parents[4] / ".github" / "workflows" / "rule-regression.yml"

FAKE_GH = r"""#!/bin/sh
printf '%s\n' "$*" >> "$GH_LOG"
case "$*" in
  *"/statuses/"*) [ -z "$FAIL_STATUS_POST" ] || exit 1 ;;
  *"/pulls/"*"/files"*) printf '%s\n' "$FAKE_FILES" ;;
  *"/status "*) [ -z "$FAIL_STATUS_READ" ] || exit 1; printf '%s\n' "$FAKE_STATUS" ;;
  *"actions/runs/"*) printf '%s\n' "- [run (base)](u) failure" ;;
esac
"""


def _find_bash(min_major):
    for candidate in ("bash", "/opt/homebrew/bin/bash", "/usr/local/bin/bash"):
        path = shutil.which(candidate)
        if path:
            out = subprocess.run([path, "-c", "echo ${BASH_VERSINFO[0]}"], capture_output=True, text=True)
            if out.stdout.strip().isdigit() and int(out.stdout) >= min_major:
                return path
    return None


BASH = _find_bash(3)
BASH4 = _find_bash(4)  # report-failure uses ${VAR^^}

pytestmark = pytest.mark.skipif(BASH is None, reason="needs bash")


@pytest.fixture(scope="module")
def workflow():
    return yaml.safe_load(WORKFLOW.read_text())


def _step(workflow, job, name):
    return next(s for s in workflow["jobs"][job]["steps"] if s.get("name") == name)


@pytest.fixture
def run_step(workflow, tmp_path):
    """Runs a step's script as Actions does (bash -eo pipefail) and returns (exit code, gh calls)."""
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    gh = bin_dir / "gh"
    gh.write_text(FAKE_GH)
    gh.chmod(0o755)

    def run(job, name, bash=BASH, **env):
        log = tmp_path / "gh.log"
        log.write_text("")
        script = tmp_path / "step.sh"
        script.write_text(_step(workflow, job, name)["run"])
        full_env = {
            "PATH": f"{bin_dir}{os.pathsep}{os.environ['PATH']}",
            "GH_LOG": str(log),
            "GH_REPO": "org/repo",
            "PR_NUMBER": "7",
            "HEAD_SHA": "abc123",
            "BASE_REF": "main",
            "DRAFT": "false",
            "GITHUB_SERVER_URL": "https://github.com",
            "GITHUB_REPOSITORY": "org/repo",
            "GITHUB_RUN_ID": "1",
            "GITHUB_RUN_ATTEMPT": "1",
            **{k: str(v) for k, v in workflow["env"].items()},
            **env,
        }
        proc = subprocess.run(
            [bash, "--noprofile", "--norc", "-eo", "pipefail", str(script)],
            env=full_env,
            capture_output=True,
            text=True,
        )
        return proc.returncode, log.read_text().splitlines()

    return run


def _posted(calls):
    return [re.search(r"state=(\w+)", c).group(1) for c in calls if "/statuses/" in c]


def _commented(calls):
    return any(c.startswith("pr comment") for c in calls)


@pytest.mark.parametrize(
    "path, engine",
    [
        ("cdisc_rules_engine/operations/x.py", True),
        ("resources/schema/a.json", True),
        ("scripts/run_sql_validation.py", True),
        ("core.py", True),
        ("requirements.txt", True),
        ("requirements-dev.txt", True),
        ("tests/core.py", False),
        ("core.pyc", False),
        ("docs/resources/a.md", False),
        ("rules/sdtmig/master_ruleset/CORE-000001/rule.yml", False),
        ("requirements-docs.txt", False),
        (".github/workflows/rule-regression.yml", False),
    ],
)
def test_engine_paths(workflow, path, engine):
    assert bool(re.search(workflow["env"]["ENGINE_PATHS"], path)) is engine


def test_retarget_reevaluates_but_other_edits_do_not(workflow):
    assert "edited" in workflow[True]["pull_request_target"]["types"]
    condition = " ".join(workflow["jobs"]["prompt"]["if"].split())
    assert condition == (
        "github.event_name == 'pull_request_target' && (github.event.action != 'edited' || github.event.changes.base)"
    )


PROMPT = ("prompt", "Set required status and ask which suite to run")
COMPLETED = "SDTM regression completed, see PR comment for diffs"


@pytest.mark.parametrize("action", ["opened", "synchronize", "reopened", "ready_for_review", "edited"])
def test_non_engine_pr_passes_without_comment(run_step, action):
    code, calls = run_step(*PROMPT, ACTION=action, FAKE_FILES="README.md\ndocs/a.md")
    assert code == 0
    assert _posted(calls) == ["success"]
    assert not _commented(calls)


def test_renamed_out_of_engine_counts_as_engine(run_step):
    code, calls = run_step(*PROMPT, ACTION="synchronize", FAKE_FILES="moved/x.py\ncdisc_rules_engine/x.py")
    assert (code, _posted(calls)) == (0, ["pending"])


@pytest.mark.parametrize(
    "action, draft, comment",
    [
        ("opened", "false", True),
        ("opened", "true", False),
        ("ready_for_review", "false", True),
        ("synchronize", "false", False),
        ("reopened", "false", False),
        ("edited", "false", False),
    ],
)
def test_engine_pr_goes_pending(run_step, action, draft, comment):
    code, calls = run_step(*PROMPT, ACTION=action, DRAFT=draft, FAKE_FILES="core.py")
    assert code == 0
    assert _posted(calls) == ["pending"]
    assert _commented(calls) is comment


@pytest.mark.parametrize("action", ["reopened", "ready_for_review"])
def test_reopen_or_ready_keeps_completed_success(run_step, action):
    code, calls = run_step(*PROMPT, ACTION=action, FAKE_FILES="core.py", FAKE_STATUS=COMPLETED)
    assert code == 0
    assert _posted(calls) == []
    assert not _commented(calls)


@pytest.mark.parametrize(
    "status, action",
    [
        ("No engine changes, regression not needed", "reopened"),  # earned against old files, not a run
        ("", "ready_for_review"),
        (COMPLETED, "edited"),  # retarget: the base changed, so a run must be redone
        (COMPLETED, "synchronize"),  # never true on a new SHA, but the check must not apply
    ],
)
def test_pending_when_no_completed_run_applies(run_step, status, action):
    code, calls = run_step(*PROMPT, ACTION=action, FAKE_FILES="core.py", FAKE_STATUS=status)
    assert (code, _posted(calls)) == (0, ["pending"])


def test_failed_status_read_falls_back_to_pending(run_step):
    code, calls = run_step(*PROMPT, ACTION="reopened", FAKE_FILES="core.py", FAIL_STATUS_READ="1")
    assert (code, _posted(calls)) == (0, ["pending"])


def test_failure_status_runs_after_comment_even_if_comment_fails(workflow):
    names = [s["name"] for s in workflow["jobs"]["report-failure"]["steps"]]
    assert names == ["Comment failure", "Mark regression check failed"]
    assert _step(workflow, "report-failure", "Mark regression check failed")["if"] == "always()"


@pytest.mark.skipif(BASH4 is None, reason="needs bash >= 4")
def test_failure_comment_does_not_depend_on_status_post(run_step):
    code, calls = run_step("report-failure", "Comment failure", bash=BASH4, STANDARD="sdtm", FAIL_STATUS_POST="1")
    assert code == 0
    assert _commented(calls)
    assert _posted(calls) == []


@pytest.mark.skipif(BASH4 is None, reason="needs bash >= 4")
def test_failure_status_posted(run_step):
    code, calls = run_step("report-failure", "Mark regression check failed", bash=BASH4, STANDARD="adam")
    assert code == 0
    assert _posted(calls) == ["failure"]
    assert any("ADAM regression run did not complete" in c for c in calls)


def test_skip_matches_compare_success_text(workflow):
    # The reopen/ready skip greps for this phrase; if compare's wording changes, the skip fails closed.
    run = _step(workflow, "compare", "Mark regression check complete")["run"]
    assert "regression completed" in run
    assert "regression completed" in _step(workflow, *PROMPT)["run"]
