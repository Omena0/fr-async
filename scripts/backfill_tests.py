#!/usr/bin/env python3
"""Back-populate .test_data.json with metrics from the last N commits.

Uses temporary Git worktrees, leaving the current working tree untouched.
Results are saved after each commit.
"""

import json
import os
import re
import subprocess
import sys
import tempfile
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parent.parent
TEST_FILE = REPO_ROOT / "fr_async" / "test.py"
DATA_FILE = REPO_ROOT / ".test_data.json"

NUM_COMMITS = 20

ANSI_RE = re.compile(r"\x1b\[[0-?]*[ -/]*[@-~]")
SCORE_RE = re.compile(r"General score:\s*([\d.]+)%")
SUMMARY_RE = re.compile(r"Completed\s+(\d+)/(\d+)\s+test groups")
METRIC_RE = re.compile(
    r"^\s*(.+?):\s*[\d.]+%\s+.*?"
    r"overhead=([\d.]+)\s*ms.*?"
    r"scale=([\d.]+)\s*ms"
)


def run(
    cmd: list[str],
    *,
    cwd: Path = REPO_ROOT,
    check: bool = True,
) -> subprocess.CompletedProcess[str]:
    result = subprocess.run(
        cmd,
        cwd=cwd,
        capture_output=True,
        text=True,
        check=False,
    )

    if check and result.returncode:
        message = (
            f"Command failed ({result.returncode}): {' '.join(cmd)}\n"
            f"{result.stderr}"
        )
        raise RuntimeError(message)

    return result


def get_last_commits(count: int) -> list[str]:
    result = run([
        "git", "log",
        f"-n{count}",
        "--format=%H",
    ])

    return result.stdout.strip().splitlines()


def load_data() -> dict[str, Any]:
    if not DATA_FILE.exists():
        return {"commits": {}}

    with DATA_FILE.open() as file:
        data = json.load(file)

    data.setdefault("commits", {})
    return data


def save_data(data: dict[str, Any]) -> None:
    temporary = DATA_FILE.with_suffix(f"{DATA_FILE.suffix}.tmp")

    try:
        with temporary.open("w") as file:
            json.dump(data, file, indent=2)
            file.write("\n")

        os.replace(temporary, DATA_FILE)
    finally:
        temporary.unlink(missing_ok=True)


def parse_output(
    output: str,
) -> tuple[float | None, dict[str, Any], bool, int, int]:
    output = ANSI_RE.sub("", output)

    score_match = SCORE_RE.search(output)
    summary_match = SUMMARY_RE.search(output)

    score = float(score_match.group(1)) if score_match else None

    tests_passed = int(summary_match.group(1)) if summary_match else 0
    total_tests = int(summary_match.group(2)) if summary_match else 0

    passed = (
        "OVERALL: PASSED" in output
        and total_tests > 0
        and tests_passed == total_tests
    )

    metrics: dict[str, Any] = {}

    for line in output.splitlines():
        match = METRIC_RE.match(line)
        if not match:
            continue

        name, overhead, scale = match.groups()

        metrics[name.strip()] = {
            "value": float(overhead),
            "target": 0.0,
            "scale": float(scale),
            "weight": 1.0,
        }

    return score, metrics, passed, tests_passed, total_tests


def run_tests(worktree: Path) -> dict[str, Any]:
    result = run(
        [sys.executable, "-m", "fr_async.test"],
        cwd=worktree,
        check=False,
    )

    output = result.stdout + "\n" + result.stderr

    score, metrics, passed, tests_passed, total_tests = parse_output(output)

    entry = {
        "timestamp": datetime.now(UTC).isoformat(),
        "score": score,
        "passed": passed and result.returncode == 0,
        "tests_passed": tests_passed,
        "total_tests": total_tests,
        "metrics": metrics,
    }

    if result.returncode != 0:
        entry["error"] = f"Test process exited with code {result.returncode}"

    if score is None:
        entry["error"] = entry.get("error", "Could not parse general score")

    if not total_tests:
        entry["error"] = entry.get("error", "Could not parse test summary")

    if entry.get("error"):
        print(output)

    return entry


def main() -> None:
    if not TEST_FILE.is_file():
        raise FileNotFoundError(TEST_FILE)

    commits = get_last_commits(NUM_COMMITS)
    if not commits:
        raise RuntimeError("No commits found")

    data = load_data()

    # Capture the current test suite before touching any worktrees.
    current_test = TEST_FILE.read_bytes()

    with tempfile.TemporaryDirectory(prefix="fr-async-backfill-") as temp:
        worktree = Path(temp) / "worktree"
        worktree_added = False

        try:
            for index, commit in enumerate(commits, 1):
                print(
                    f"\n[{index}/{len(commits)}] Processing {commit[:12]}...",
                    flush=True,
                )

                run([
                    "git", "worktree", "add",
                    "--detach", str(worktree), commit,
                ])
                worktree_added = True

                # Use the current test suite, not the historical one.
                destination = worktree / "fr_async" / "test.py"
                destination.write_bytes(current_test)

                try:
                    entry = run_tests(worktree)
                finally:
                    run([
                        "git", "worktree", "remove",
                        "--force", str(worktree),
                    ])
                    worktree_added = False

                entry["commit"] = commit
                data["commits"].setdefault(
                    commit,
                    {"local": None, "gh_actions": None},
                )["local"] = entry

                # Persist every completed commit immediately.
                save_data(data)

                print(
                    f"  score={entry['score']} "
                    f"passed={entry['passed']} "
                    f"metrics={len(entry['metrics'])}"
                )

            print(
                f"\nBackfilled {len(commits)} commits into {DATA_FILE}"
            )

        finally:
            # Also clean up if interrupted during a test run.
            if worktree_added:
                run(
                    [
                        "git", "worktree", "remove",
                        "--force", str(worktree),
                    ],
                    check=False,
                )


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        print("\nInterrupted. Temporary worktree cleaned up.")
        raise SystemExit(130) from None
