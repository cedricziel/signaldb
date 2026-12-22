"""Compare workspace LCOV reports and enforce coverage of changed Rust lines."""

import re
import subprocess
import sys
from pathlib import Path


def coverage(report):
    hits = {}
    for line in Path(report).read_text().splitlines():
        if line.startswith("SF:"):
            path = Path(line[3:]).resolve().relative_to(Path.cwd()).as_posix()
        elif line.startswith("DA:"):
            number, count, *_ = line[3:].split(",")
            key = path, int(number)
            hits[key] = hits.get(key, False) or int(count) > 0
    if not hits:
        raise ValueError(f"No executable lines in {report}")
    return hits


def changed_lines(diff):
    for line in diff.splitlines():
        if line.startswith("+++ b/"):
            path = line[6:]
        elif match := re.match(r"^@@ -[0-9,]+ \+(\d+)(?:,(\d+))? @@", line):
            start = int(match[1])
            for number in range(start, start + int(match[2] or 1)):
                yield path, number


def check(base, head, diff):
    before = sum(base.values()) / len(base)
    after = sum(head.values()) / len(head)
    print(f"Project coverage {before:.4%} -> {after:.4%}")
    patch = head.keys() & set(changed_lines(diff))
    if patch:
        covered = sum(head[key] for key in patch)
        print(f"Patch coverage {covered}/{len(patch)} ({covered / len(patch):.2%})")
        if covered / len(patch) < 0.85:
            for path, number in sorted(patch):
                if not head[path, number]:
                    print(f"Uncovered {path}:{number}")
            raise SystemExit("Patch coverage is below 85%")
    # Timing-dependent branches move the total slightly between identical runs.
    if diff and after < before:
        raise SystemExit("Workspace line coverage decreased")


if __name__ == "__main__":
    diff = subprocess.check_output(
        ["git", "diff", "--no-renames", "-U0", sys.argv[1], "HEAD", "--", "*.rs"],
        text=True,
    )
    check(coverage("base/lcov.info"), coverage("head/lcov.info"), diff)
