import unittest

from weaver_evolution import breaking_changes


def registry(**attributes):
    fields = [
        {"name": f"signaldb.{name}", "type": field_type}
        for name, field_type in attributes.items()
    ]
    return {"groups": [{"attributes": fields}]}


def diff(*changes):
    return {"changes": {"registry_attributes": list(changes)}}


class EvolutionTest(unittest.TestCase):
    def test_additive(self):
        changes = diff({"type": "added", "name": "signaldb.scan"})
        before = registry(rows="int")
        after = registry(rows="int", scan="int")
        self.assertEqual(breaking_changes(changes, before, after), [])

    def test_removal_and_silent_retype(self):
        changes = diff({"type": "removed", "name": "signaldb.rows"})
        before = registry(rows="int", scan="int")
        after = registry(scan="string")
        self.assertEqual(
            breaking_changes(changes, before, after),
            ["signaldb.rows removed", "signaldb.scan changed from int to string"],
        )

    def test_missing_baseline_fails_closed(self):
        with self.assertRaises(ValueError):
            breaking_changes(diff(), registry(), registry(rows="int"))


if __name__ == "__main__":
    unittest.main()
