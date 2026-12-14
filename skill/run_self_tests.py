#!/usr/bin/env python3
"""Self-test runner for the dagster-geocodio Claude Code skill.

Two modes:

- **Replay (default).** Reads each scenario's `cassette.txt`
  (recorded output of `claude --print`) and runs the scenario's
  assertions against it. No Anthropic API call. CI runs this.

- **Record (`--record`).** Shells out to `claude --print` against
  the installed skill in a temp directory, writes stdout to
  `cassette.txt`, then runs assertions. Costs API budget. Use
  this locally when you add or change a scenario, then commit
  the cassette.

Pure stdlib — no anthropic / claude-agent-sdk dependency.
"""

from __future__ import annotations

import argparse
import re
import shutil
import subprocess
import sys
import tempfile
from dataclasses import dataclass
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
SKILL_SRC = REPO_ROOT / "skills" / "dagster-geocodio"
SELF_TESTS = REPO_ROOT / "skill" / "self_tests"

DEFAULT_TIMEOUT = 180
DEFAULT_BUDGET_USD = "1.00"
CASSETTE_NAME = "cassette.txt"


def _claude_flags(budget_usd: str) -> list[str]:
    return [
        "--print",
        "--setting-sources",
        "project,local",
        "--permission-mode",
        "bypassPermissions",
        "--max-budget-usd",
        budget_usd,
    ]


@dataclass
class Assertion:
    kind: str  # "contains" | "regex" | "not_contains"
    value: str
    raw_block: str

    def check(self, output: str) -> bool:
        if self.kind == "contains":
            return self.value in output
        if self.kind == "regex":
            return re.search(self.value, output, re.MULTILINE | re.DOTALL) is not None
        if self.kind == "not_contains":
            for line in self.value.splitlines():
                term = line.strip()
                if term and term in output:
                    return False
            return True
        raise ValueError(f"unknown assertion kind: {self.kind}")


_FENCE = re.compile(r"```(contains|regex|not_contains)\n(.*?)```", re.DOTALL)


def parse_expectations(path: Path) -> list[Assertion]:
    text = path.read_text()
    assertions: list[Assertion] = []
    for m in _FENCE.finditer(text):
        kind = m.group(1)
        value = m.group(2).strip()
        assertions.append(Assertion(kind=kind, value=value, raw_block=m.group(0)))
    if not assertions:
        raise ValueError(
            f"no assertions in {path} — expected fenced "
            "```contains, ```regex, or ```not_contains blocks"
        )
    return assertions


def invoke_claude(
    scenario_dir: Path, *, timeout: int, budget_usd: str
) -> tuple[str, str, int | None]:
    """Run `claude --print` for a scenario in a temp cwd with the skill copied in.

    Returns (stdout, stderr, returncode). returncode is None on timeout.
    Raises FileNotFoundError if `claude` is not on PATH.
    """
    prompt = (scenario_dir / "prompt.md").read_text()

    with tempfile.TemporaryDirectory(prefix=f"selftest-{scenario_dir.name}-") as tmp:
        tmp_path = Path(tmp)
        dest = tmp_path / ".claude" / "skills" / "dagster-geocodio"
        dest.parent.mkdir(parents=True, exist_ok=True)
        shutil.copytree(SKILL_SRC, dest)

        try:
            result = subprocess.run(
                ["claude", *_claude_flags(budget_usd), prompt],
                cwd=tmp_path,
                capture_output=True,
                text=True,
                timeout=timeout,
            )
        except subprocess.TimeoutExpired as e:
            partial = e.stdout.decode() if isinstance(e.stdout, bytes) else (e.stdout or "")
            return partial[:8000], f"TIMEOUT after {timeout}s", None

        return result.stdout, result.stderr, result.returncode


def assert_against(
    scenario_dir: Path,
    output: str,
    *,
    stderr: str = "",
    rc: int | None = 0,
) -> tuple[bool, str]:
    """Run a scenario's assertions against captured output. Returns (passed, msg)."""
    if rc is None:
        return False, f"TIMEOUT\n--- stdout (partial) ---\n{output}\n--- stderr ---\n{stderr}\n"

    prompt = (scenario_dir / "prompt.md").read_text()
    expectations = parse_expectations(scenario_dir / "expectations.md")

    for a in expectations:
        if not a.check(output):
            return False, (
                f"FAILED assertion:\n{a.raw_block}\n\n"
                f"--- prompt ---\n{prompt}\n\n"
                f"--- output ---\n{output}\n\n"
                f"--- stderr ---\n{stderr}\n"
            )

    return True, ""


def run_scenario_replay(scenario_dir: Path) -> tuple[bool, str]:
    cassette = scenario_dir / CASSETTE_NAME
    if not cassette.exists():
        return False, (
            f"FAILED: no cassette at {cassette}.\n"
            f"Record it locally with:\n"
            f"  python skill/run_self_tests.py --record --scenario {scenario_dir.name}\n"
            f"then commit the cassette."
        )
    return assert_against(scenario_dir, cassette.read_text())


def run_scenario_record(
    scenario_dir: Path, *, timeout: int, force: bool, budget_usd: str
) -> tuple[bool, str]:
    cassette = scenario_dir / CASSETTE_NAME
    if cassette.exists() and not force:
        return False, (
            f"FAILED: cassette already exists at {cassette}.\n"
            f"Re-record with `--force`, or delete it first."
        )

    try:
        stdout, stderr, rc = invoke_claude(scenario_dir, timeout=timeout, budget_usd=budget_usd)
    except FileNotFoundError:
        return False, "FAILED: `claude` CLI not found on PATH. Install Claude Code and re-run."

    if rc is None:
        return False, f"TIMEOUT after {timeout}s\n--- stdout (partial) ---\n{stdout}\n"

    cassette.write_text(stdout)
    print(f"  recorded → {cassette.relative_to(REPO_ROOT)}")

    return assert_against(scenario_dir, stdout, stderr=stderr, rc=rc)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--record",
        action="store_true",
        help="Re-record cassettes from `claude --print` instead of replaying. "
        "Costs Anthropic API budget.",
    )
    parser.add_argument(
        "--force",
        action="store_true",
        help="With --record, overwrite existing cassettes. Default refuses to clobber.",
    )
    parser.add_argument(
        "--timeout",
        type=int,
        default=DEFAULT_TIMEOUT,
        help=f"Per-scenario timeout in seconds (default: {DEFAULT_TIMEOUT}). "
        "Only meaningful with --record.",
    )
    parser.add_argument(
        "--budget",
        default=DEFAULT_BUDGET_USD,
        help=(
            f"Per-scenario --max-budget-usd cap passed to `claude --print` "
            f"(default: {DEFAULT_BUDGET_USD}). Only meaningful with --record. "
            f"Scenarios that fire the skill's interview flow need at least "
            f"~$1 to print the fork question; trigger-stays-silent costs cents."
        ),
    )
    parser.add_argument(
        "--scenario",
        action="append",
        default=[],
        help="Run only the named scenario (repeatable). Defaults to all.",
    )
    args = parser.parse_args()

    if not SKILL_SRC.is_dir():
        print(f"skill source not found: {SKILL_SRC}", file=sys.stderr)
        return 1
    if not SELF_TESTS.is_dir():
        print(f"no scenarios directory at {SELF_TESTS}", file=sys.stderr)
        return 1

    # A scenario is a directory with a prompt.md; skip data dirs like fixtures/.
    scenarios = sorted(d for d in SELF_TESTS.iterdir() if d.is_dir() and (d / "prompt.md").exists())
    if args.scenario:
        wanted = set(args.scenario)
        scenarios = [s for s in scenarios if s.name in wanted]
    if not scenarios:
        print("no scenarios matched", file=sys.stderr)
        return 1

    mode = "record" if args.record else "replay"
    print(f"mode: {mode}\n")

    failures: list[tuple[str, str]] = []
    for s in scenarios:
        print(f"running: {s.name} ... ", end="", flush=True)
        if args.record:
            passed, msg = run_scenario_record(
                s, timeout=args.timeout, force=args.force, budget_usd=args.budget
            )
        else:
            passed, msg = run_scenario_replay(s)
        if passed:
            print("PASS")
        else:
            print("FAIL")
            failures.append((s.name, msg))

    if failures:
        print(f"\n{len(failures)} scenario(s) failed:\n")
        for name, msg in failures:
            print(f"## {name}\n{msg}\n")
        return 1

    print(f"\nall {len(scenarios)} scenario(s) passed")
    return 0


if __name__ == "__main__":
    sys.exit(main())
