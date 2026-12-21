"""Find copied tests among conventionally formatted Rust and TypeScript siblings."""

import re
import subprocess
import sys
from pathlib import Path

# Only compare plain tests. Attributes, parameterized cases and different
# fixtures can give identical bodies different meanings.
RUST = re.compile(
    r"^( *)#\[(test|tokio::test)\]\n\1(?:async )?fn \w+\(\)([^\n{]*)\{\n"
    r"(.*?)^\1\}$",
    re.MULTILINE | re.DOTALL,
)
TS = re.compile(
    r"""^( *)(it|test)\(["'][^\n]+?["'], ((?:async )?\([^()]*\)) => \{\n"""
    r"(.*?)^\1\}\);$",
    re.MULTILINE | re.DOTALL,
)


def duplicates(path, source):
    pattern = RUST if path.suffix == ".rs" else TS
    seen = {}
    previous_end = 0
    for match in pattern.finditer(source):
        indent, runner, signature, body = match.groups()
        gap = source[previous_end : match.start()]
        previous_end = match.end()
        # A closing module or describe block changes the setup in scope.
        if re.search(r"^ *}", gap, re.MULTILINE):
            seen.clear()
        if pattern is RUST and re.search(r"#\[.*\]\s*\Z", gap):
            continue
        body = re.sub(r"\A(?: *//[^\n]*\n)+", "", body)
        key = (indent, runner, signature, body)
        line = source.count("\n", 0, match.start()) + 1
        first = seen.setdefault(key, line)
        if first != line:
            yield f"{path}:{line} repeats the test at line {first}"


if __name__ == "__main__":
    files = subprocess.check_output(
        [
            "git", "ls-files", "-z", "--cached", "--others", "--exclude-standard",
            "--", "src", "tests-integration",
        ],
        text=True,
    )
    failures = []
    for name in files.split("\0"):
        if name.endswith((".rs", ".test.ts", ".test.tsx", ".spec.ts", ".spec.tsx")):
            path = Path(name)
            if path.is_file():
                failures.extend(duplicates(path, path.read_text()))
    if failures:
        sys.exit("\n".join(failures))
