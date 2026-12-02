"""Every Python block of README and docs compiles, and uses only names that the same page shows."""
import ast
import builtins
import os
import re
import sys
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if not os.environ.get("MRPC_TEST_INSTALLED"):
    sys.path.insert(0, os.path.join(ROOT, "package"))


def pages():
    names = ["README.md", os.path.join("package", "README.md")] + [os.path.join("docs", n) for n in sorted(os.listdir(os.path.join(ROOT, "docs"))) if n.endswith(".md")]
    for name in names:
        with open(os.path.join(ROOT, name), encoding="utf-8") as f:
            yield name, [re.sub(r"^    ", "", b, flags=re.M) if b.startswith("    ") else b for b in re.findall(r"^ *```python\n(.*?)^ *```", f.read(), re.S | re.M)]


def unknown_names(tree, known):
    """Names that are read but never made, on this page or in Python itself."""
    for node in ast.walk(tree):
        if isinstance(node, ast.Name) and isinstance(node.ctx, (ast.Store, ast.Del)):
            known.add(node.id)
        elif isinstance(node, ast.AnnAssign) and isinstance(node.target, ast.Name):
            known.add(node.target.id)
        elif isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
            known.add(node.name)
        elif isinstance(node, ast.arg):
            known.add(node.arg)
        elif isinstance(node, ast.ExceptHandler) and node.name:
            known.add(node.name)
        elif isinstance(node, ast.alias):
            known.add(node.asname or node.name.split(".")[0])
    return {n.id for n in ast.walk(tree) if isinstance(n, ast.Name) and isinstance(n.ctx, ast.Load)} - known - set(dir(builtins))


class DocsTests(unittest.TestCase):
    def test_every_python_block_builds(self):
        blocks = 0
        for name, found in pages():
            known = set()
            for number, text in enumerate(found, 1):
                with self.subTest(page=name, block=number):
                    blocks += 1
                    tree = ast.parse(text, name)
                    compile(text, name, "exec", flags=ast.PyCF_ALLOW_TOP_LEVEL_AWAIT, dont_inherit=True)
                    self.assertEqual(set(), unknown_names(tree, known))
        self.assertGreater(blocks, 12)

    def test_every_import_of_the_blocks_works(self):
        for name, found in pages():
            for text in found:
                for node in ast.walk(ast.parse(text)):
                    if isinstance(node, (ast.Import, ast.ImportFrom)):
                        with self.subTest(page=name, line=ast.unparse(node)):
                            exec(ast.unparse(node), {})


if __name__ == "__main__":
    unittest.main()
