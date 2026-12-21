"""Reject incompatible changes to released SignalDB telemetry attributes."""

import json
import sys
from pathlib import Path


def attribute_types(registry):
    return {
        attr["name"]: attr["type"]
        for group in registry["groups"]
        for attr in group.get("attributes", [])
        if attr["name"].startswith("signaldb.")
    }


def breaking_changes(diff, baseline, head):
    removed = {
        change["name"]
        for change in diff["changes"]["registry_attributes"]
        if change["type"] == "removed" and change["name"].startswith("signaldb.")
    }
    # Weaver 0.26.1 omits type changes from diff. Compare resolved types
    # and catch missing names even when Weaver classifies a rename separately.
    before, after = attribute_types(baseline), attribute_types(head)
    if not before:
        raise ValueError("No released signaldb.* attributes in baseline")
    errors = [f"{name} removed" for name in sorted(removed | (before.keys() - after.keys()))]
    for name in sorted(before.keys() & after.keys()):
        if before[name] != after[name]:
            errors.append(f"{name} changed from {before[name]} to {after[name]}")
    return errors


if __name__ == "__main__":
    errors = breaking_changes(*(json.loads(Path(arg).read_text()) for arg in sys.argv[1:]))
    if errors:
        sys.exit("Incompatible SignalDB registry changes:\n" + "\n".join(errors))
