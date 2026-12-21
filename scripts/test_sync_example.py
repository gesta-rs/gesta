import unittest

from sync_example import pin_example


class ExampleTests(unittest.TestCase):
    def test_pin_only_workspace_gesta_dependencies(self):
        manifest = '''[workspace.dependencies]
first-domain = { path = "domain" }
gesta-core = "=0.1.0"  # keep the comment
gesta-memory = "=0.1.1"
other = "=0.1.0"
'''
        pinned = pin_example(manifest, "0.2.0")
        self.assertEqual(pinned, '''[workspace.dependencies]
first-domain = { path = "domain" }
gesta-core = "=0.2.0"  # keep the comment
gesta-memory = "=0.2.0"
other = "=0.1.0"
''')
        self.assertEqual(pin_example(pinned, "0.2.0"), pinned)

    def test_never_commit_a_partial_update_or_change_another_table(self):
        for extra in ('gesta-memory = { path = "../memory" }',
                      '[workspace.metadata]\ngesta-extra = "=0.1.0"'):
            with self.subTest(extra=extra), self.assertRaises(ValueError):
                pin_example('[workspace.dependencies]\ngesta-core = "=0.1.0"\n' + extra, "0.2.0")
