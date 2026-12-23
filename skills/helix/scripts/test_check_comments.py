import importlib.util
import unittest
from pathlib import Path

spec = importlib.util.spec_from_file_location('check_comments', Path(__file__).with_name('check-comments.py'))
checker = importlib.util.module_from_spec(spec)
spec.loader.exec_module(checker)


def rejected(text: str, kind: str = 'rs', public: bool = True) -> set[int]:
    return {span.start for span in checker.failures(text, kind, public)}


class PublicDocs(unittest.TestCase):
    def test_doc_on_pub_item_is_allowed(self):
        self.assertEqual(rejected('/// Docs.\n#[derive(Debug)]\npub struct A {\n    /// Field.\n    pub x: u8,\n}\n'), set())

    def test_doc_on_private_item_is_rejected(self):
        self.assertEqual(rejected('/// Docs.\nfn a() {}\n/// Docs.\npub(crate) fn b() {}\n'), {1, 3})

    def test_doc_outside_a_published_crate_is_rejected(self):
        self.assertEqual(rejected('/// Docs.\npub fn a() {}\n', public=False), {1})

    def test_line_comment_is_rejected_on_pub_item(self):
        self.assertEqual(rejected('// Docs.\npub fn a() {}\n'), {1})


class StringContent(unittest.TestCase):
    def test_hash_inside_triple_quoted_string_is_content(self):
        self.assertEqual(rejected('deps = """[dependencies]\nfireweed = "0.45"  # facade\n"""\n', 'py'), set())

    def test_hash_after_triple_quoted_string_is_rejected(self):
        self.assertEqual(rejected('deps = """a"""  # note\n', 'py'), {1})


if __name__ == '__main__':
    unittest.main()
