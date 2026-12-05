"""Report line and branch coverage and enforce the line coverage target."""
import json
from pathlib import Path


MINIMUM_LINE_PERCENT = 85


def main():
    totals = json.loads(Path("coverage.json").read_text(encoding="utf-8"))["totals"]
    statements = totals["num_statements"]
    branches = totals.get("num_branches", 0)
    if not statements or not branches:
        raise SystemExit("Coverage report must include statements and branches.")

    covered_lines = totals["covered_lines"]
    line_percent = 100 * covered_lines / statements
    branch_percent = 100 * totals["covered_branches"] / branches
    print(f"Lines: {line_percent:.2f}% (minimum {MINIMUM_LINE_PERCENT}%)")
    print(f"Branches: {branch_percent:.2f}%")
    return int(100 * covered_lines < MINIMUM_LINE_PERCENT * statements)


if __name__ == "__main__":
    raise SystemExit(main())
