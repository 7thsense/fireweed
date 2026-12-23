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

    def test_doc_on_spaced_restricted_pub_is_rejected(self):
        for item in ('pub (crate) fn b() {}', 'pub  (super) fn b() {}', 'pub (in crate::a) fn b() {}'):
            self.assertEqual(rejected(f'/// Docs.\n{item}\n'), {1}, item)

    def test_multiline_attribute_with_bracket_in_string(self):
        self.assertEqual(rejected('/// Docs.\n#[cfg_attr(\n    a,\n    doc = "x]"\n)]\npub fn a() {}\n'), set())
        self.assertEqual(rejected('/// Docs.\n#[cfg_attr(\n    doc = "x]"\n)]\npub (crate) fn a() {}\n'), {1})

    def test_bracket_in_line_comment_inside_multiline_attribute_is_ignored(self):
        self.assertEqual(rejected('/// Docs.\n#[cfg_attr(\n    a, // https://example.com/a] more\n    b\n)]\npub fn a() {}\n'), set())

    def test_bracket_in_raw_string_inside_attribute_is_ignored(self):
        self.assertEqual(rejected('/// Docs.\n#[doc = r#" say " ] "#]\npub fn a() {}\n'), set())
        self.assertEqual(rejected('/// Docs.\n#[cfg_attr(\n    a,\n    doc = br#"x]"#\n)]\npub fn a() {}\n'), set())


class StringContent(unittest.TestCase):
    def test_hash_inside_triple_quoted_string_is_content(self):
        self.assertEqual(rejected('deps = """[dependencies]\nfireweed = "0.45"  # facade\n"""\n', 'py'), set())

    def test_hash_after_triple_quoted_string_is_rejected(self):
        self.assertEqual(rejected('deps = """a"""  # note\n', 'py'), {1})

    def test_triple_quote_in_a_trailing_comment_is_not_a_string(self):
        self.assertEqual(rejected('x = 1  # say \"\"\"\ny = 2  # note\n', 'py'), {1, 2})

    def test_triple_quote_after_a_string_with_hash_opens(self):
        self.assertEqual(rejected('x = "#" + \"\"\"a\n# b\n\"\"\"\n', 'py'), set())


if __name__ == '__main__':
    unittest.main()
