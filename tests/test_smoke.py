import importlib
import unittest


class ScaffoldTests(unittest.TestCase):
    def test_package_is_importable(self):
        self.assertEqual(importlib.import_module("evidence_store").__name__, "evidence_store")
