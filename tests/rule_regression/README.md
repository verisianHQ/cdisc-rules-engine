# Rule regression tests

`regression.py` holds helpers that core-contributor's `test.py` uses to load and process test case data, so it must be kept working. Its tests are in `tests/unit/test_rule_regression.py`.

Rule regression testing is done with `regression_results.py` in [core-contributor](https://github.com/verisianHQ/core-contributor): see its [`.regression/README.md`](https://github.com/verisianHQ/core-contributor/blob/main/.regression/README.md).

On a pull request in this repository that changes the engine (`cdisc_rules_engine/`, `resources/`, `scripts/`, `core.py` or the requirements files), the Rule Regression GitHub Action (`.github/workflows/rule-regression.yml`) runs it on request and a completed run is required to merge:

1. When the pull request is opened, or marked ready for review, the action posts a comment asking which rules to run.
2. After reviewing the pull request's code, someone with write access replies `/regression sdtm <commit sha>` or `/regression adam <commit sha>`, where `<commit sha>` is the last commit they reviewed. The run is refused if the pull request has newer commits.
3. The action runs all SDTM or ADaM rules of core-contributor's `main` branch twice, with the engine before the pull request's changes (the point where the pull request branched off its base branch) and with the engine of the pull request, compares the results, and posts the regression summary as a comment. The full summary is attached to the action run.

The action reports a `rule-regression` commit status on the pull request's latest commit which the `main` ruleset requires. Every new push or change of base branch needs a new run and the check stays pending until the run's completion. A run that does not complete sets it to failed. Either standard satisfies it, and differences in the results do not fail it. The legitimacy of the regression result is up to the reviewers to judge. Pull requests that do not change the engine get a passing status straight away.
