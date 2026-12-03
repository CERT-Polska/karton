import unittest

from karton.core import Task


class TestTaskFilters(unittest.TestCase):
    def test_basic_filter(self):
        filters = [{"foo": "bar", "bar": "baz"}, {"foo": "bar", "bar": "bar"}]
        task_without_bar = Task(headers={"foo": "bar"})
        self.assertFalse(task_without_bar.matches_filters(filters))

        task_without_foo = Task(headers={"bar": "bar"})
        self.assertFalse(task_without_foo.matches_filters(filters))

        task_bar_bar = Task(headers={"foo": "bar", "bar": "bar"})
        self.assertTrue(task_bar_bar.matches_filters(filters))

        task_bar_baz = Task(headers={"foo": "bar", "bar": "baz"})
        self.assertTrue(task_bar_baz.matches_filters(filters))

        task_bar_qux = Task(headers={"foo": "bar", "bar": "qux"})
        self.assertFalse(task_bar_qux.matches_filters(filters))

    def test_single_letter_patterns(self):
        filters = [
            {
                "foo": "ba?",
                "bar": "ba[rz]",
            }
        ]
        task_bar_bar = Task(headers={"foo": "bar", "bar": "bar"})
        self.assertTrue(task_bar_bar.matches_filters(filters))

        task_barz_bar = Task(headers={"foo": "barz", "bar": "bar"})
        self.assertFalse(task_barz_bar.matches_filters(filters))

        task_bar_barz = Task(headers={"foo": "bar", "bar": "barz"})
        self.assertFalse(task_bar_barz.matches_filters(filters))

        task_baz_baz = Task(headers={"foo": "baz", "bar": "baz"})
        self.assertTrue(task_baz_baz.matches_filters(filters))

    def test_catch_all_filter(self):
        filters = [{}]

        task_with_headers = Task(headers={"foo": "bar", "bar": "baz"})
        self.assertTrue(task_with_headers.matches_filters(filters))

        task_without_headers = Task(headers={})
        self.assertTrue(task_without_headers.matches_filters(filters))

    def test_catch_none_filter(self):
        filters = []
        task_with_headers = Task(headers={"foo": "bar", "bar": "baz"})
        self.assertFalse(task_with_headers.matches_filters(filters))

        task_without_headers = Task(headers={})
        self.assertFalse(task_without_headers.matches_filters(filters))

    def test_negated_filter(self):
        filters = [
            {"type": "sample", "platform": "!macos"},
            {"type": "sample", "platform": "!win*"},
        ]
        task_win32 = Task(
            headers={"type": "sample", "kind": "runnable", "platform": "win32"}
        )
        self.assertFalse(task_win32.matches_filters(filters))

        task_win64 = Task(
            headers={"type": "sample", "kind": "runnable", "platform": "win64"}
        )
        self.assertFalse(task_win64.matches_filters(filters))

        task_win = Task(
            headers={"type": "sample", "kind": "runnable", "platform": "win"}
        )
        self.assertFalse(task_win.matches_filters(filters))

        task_linux = Task(
            headers={"type": "sample", "kind": "runnable", "platform": "linux"}
        )
        self.assertTrue(task_linux.matches_filters(filters))

        task_noplatform = Task(
            headers={
                "type": "sample",
                "kind": "runnable",
            }
        )
        self.assertTrue(task_noplatform.matches_filters(filters))

    def test_negate_header_existence(self):
        filters = [{"type": "sample", "platform": "!*"}]
        task_linux = Task(
            headers={"type": "sample", "kind": "runnable", "platform": "linux"}
        )
        self.assertFalse(task_linux.matches_filters(filters))

        task_empty_string = Task(
            headers={"type": "sample", "kind": "runnable", "platform": ""}
        )
        self.assertFalse(task_empty_string.matches_filters(filters))

        task_noplatform = Task(
            headers={
                "type": "sample",
                "kind": "runnable",
            }
        )
        self.assertTrue(task_noplatform.matches_filters(filters))

    def test_negate_header_existence_but_catch_all(self):
        filters = [{"type": "sample", "platform": "!*"}, {}]
        task_linux = Task(
            headers={"type": "sample", "kind": "runnable", "platform": "linux"}
        )
        self.assertFalse(task_linux.matches_filters(filters))

        task_empty_string = Task(
            headers={"type": "sample", "kind": "runnable", "platform": ""}
        )
        self.assertFalse(task_empty_string.matches_filters(filters))

        task_noplatform = Task(
            headers={
                "type": "sample",
                "kind": "runnable",
            }
        )
        self.assertTrue(task_noplatform.matches_filters(filters))

        # Platform requirement is defined for type=sample
        task_different_type = Task(
            headers={
                "type": "different",
                "platform": "hehe",
            }
        )
        self.assertTrue(task_different_type.matches_filters(filters))

    def test_require_header_existence(self):
        filters = [{"type": "sample", "platform": "*"}]
        task_linux = Task(
            headers={"type": "sample", "kind": "runnable", "platform": "linux"}
        )
        self.assertTrue(task_linux.matches_filters(filters))

        task_empty_string = Task(
            headers={"type": "sample", "kind": "runnable", "platform": ""}
        )
        self.assertTrue(task_empty_string.matches_filters(filters))

        task_noplatform = Task(
            headers={
                "type": "sample",
                "kind": "runnable",
            }
        )
        self.assertFalse(task_noplatform.matches_filters(filters))

    def test_non_string_headers(self):
        # It's not recommended but was allowed by earlier versions
        filters = [{"block": True, "value": 20}]

        task_block = Task(headers={"block": True, "value": 20})
        self.assertTrue(task_block.matches_filters(filters))

        task_non_block = Task(headers={"block": False, "value": 20})
        self.assertFalse(task_non_block.matches_filters(filters))

        task_different_value = Task(headers={"block": True, "value": 10})
        self.assertFalse(task_different_value.matches_filters(filters))

    def test_negated_non_string_headers(self):
        filters = [{"block": True, "execute": "!False"}]

        task_non_block = Task(
            headers={
                "block": False,
                "execute": False,
            }
        )
        self.assertFalse(task_non_block.matches_filters(filters))

        task_non_block_execute = Task(
            headers={
                "block": False,
                "execute": True,
            }
        )
        self.assertFalse(task_non_block_execute.matches_filters(filters))

        task_block_non_execute = Task(
            headers={
                "block": True,
                "execute": False,
            }
        )
        self.assertFalse(task_block_non_execute.matches_filters(filters))

        task_block_execute = Task(
            headers={
                "block": True,
                "execute": True,
            }
        )
        self.assertTrue(task_block_execute.matches_filters(filters))

    def test_negated_filter_for_different_type(self):
        filters = [
            {"type": "sample", "platform": "win32"},
            {"type": "different", "platform": "!win32"},
        ]

        task_sample = Task(headers={"type": "sample", "platform": "win32"})
        self.assertTrue(task_sample.matches_filters(filters))

        task_different_win32 = Task(headers={"type": "different", "platform": "win32"})
        self.assertFalse(task_different_win32.matches_filters(filters))

        task_different_win64 = Task(headers={"type": "different", "platform": "win64"})
        self.assertTrue(task_different_win64.matches_filters(filters))

        task_sample_win64 = Task(headers={"type": "sample", "platform": "win64"})
        self.assertFalse(task_sample_win64.matches_filters(filters))

    def test_list_contains(self):
        filters = [
            {
                "type": "sample",
                "platform": {"$in": ["win32", "linux"]},
            },
        ]

        task_sample = Task(headers={"type": "sample", "platform": "win32"})
        self.assertTrue(task_sample.matches_filters(filters))

        task_different_win32 = Task(headers={"type": "sample", "platform": "linux"})
        self.assertTrue(task_different_win32.matches_filters(filters))

        task_different_win64 = Task(headers={"type": "different", "platform": "win32"})
        self.assertFalse(task_different_win64.matches_filters(filters))

    def test_element_is_contained(self):
        filters = [
            {
                "type": "sample",
                "tags": "emotet",
            },
        ]

        task_sample = Task(
            headers={
                "type": "sample",
                "tags": ["emotet"],
            }
        )
        self.assertTrue(task_sample.matches_filters(filters))

        task_sample = Task(
            headers={
                "type": "sample",
                "tags": ["emotet", "dump"],
            }
        )
        self.assertTrue(task_sample.matches_filters(filters))

        task_sample = Task(
            headers={
                "type": "sample",
                "tags": ["nymaim", "dump"],
            }
        )
        self.assertFalse(task_sample.matches_filters(filters))

    def test_multiple_elements_are_contained(self):
        filters = [
            {
                "type": "sample",
                "tags": {"$all": ["emotet", "dump"]},
            },
        ]

        task_sample = Task(
            headers={
                "type": "sample",
                "tags": ["emotet"],
            }
        )
        self.assertFalse(task_sample.matches_filters(filters))

        task_sample = Task(
            headers={
                "type": "sample",
                "tags": ["emotet", "dump"],
            }
        )
        self.assertTrue(task_sample.matches_filters(filters))

        task_sample = Task(
            headers={
                "type": "sample",
                "tags": ["emotet", "dump", "needs-inspection"],
            }
        )
        self.assertTrue(task_sample.matches_filters(filters))

        task_sample = Task(
            headers={
                "type": "sample",
                "tags": ["nymaim", "dump"],
            }
        )
        self.assertFalse(task_sample.matches_filters(filters))

    def test_comparison(self):
        filters = [
            {
                "type": "sample",
                "version": {"$gt": 3},
            },
        ]

        task_sample = Task(
            headers={
                "type": "sample",
                "version": 2,
            }
        )
        self.assertFalse(task_sample.matches_filters(filters))

        task_sample = Task(
            headers={
                "type": "sample",
                "version": 4,
            }
        )
        self.assertTrue(task_sample.matches_filters(filters))

    def test_basic_wildcard(self):
        filters = [
            {
                "type": "sample",
                "platform": "win*",
            },
        ]

        task_sample = Task(
            headers={
                "type": "sample",
                "platform": "linux",
            }
        )
        self.assertFalse(task_sample.matches_filters(filters))

        task_sample = Task(
            headers={
                "type": "sample",
                "platform": "win32",
            }
        )
        self.assertTrue(task_sample.matches_filters(filters))

        task_sample = Task(
            headers={
                "type": "sample",
                "platform": "win",
            }
        )
        self.assertTrue(task_sample.matches_filters(filters))

    def test_regex_match(self):
        filters = [
            {"type": "sample", "platform": {"$regex": "win.*"}},
        ]

        task_sample = Task(
            headers={
                "type": "sample",
                "platform": "linux",
            }
        )
        self.assertFalse(task_sample.matches_filters(filters))

        task_sample = Task(
            headers={
                "type": "sample",
                "platform": "win32",
            }
        )
        self.assertTrue(task_sample.matches_filters(filters))

        task_sample = Task(
            headers={
                "type": "sample",
                "platform": "win",
            }
        )
        self.assertTrue(task_sample.matches_filters(filters))

        task_sample = Task(
            headers={
                "type": "sample",
                "platform": "karton keeps on winning",
            }
        )
        # no anchors in the regex, so this should actually match
        self.assertTrue(task_sample.matches_filters(filters))

    def test_example_from_convert(self):
        # Test for a literal example used in the convert method documentation
        oldstyle = [{"platform": "!win32"}, {"platform": "!linux"}]
        wrong = [{"platform": {"$not": "win32"}}, {"platform": {"$not": "linux"}}]
        good = [{"platform": {"$not": {"$or": ["win32", "linux"]}}}]

        task_linux = Task(
            headers={
                "type": "sample",
                "platform": "linux",
            }
        )
        task_win32 = Task(
            headers={
                "type": "sample",
                "platform": "win32",
            }
        )
        task_macos = Task(
            headers={
                "type": "sample",
                "platform": "macos",
            }
        )
        tasks = [task_linux, task_win32, task_macos]

        def assertExpect(tasks, filters, results):
            for task, result in zip(tasks, results):
                self.assertEqual(task.matches_filters(filters), result)

        assertExpect(tasks, oldstyle, [False, False, True])
        assertExpect(tasks, wrong, [True, True, True])
        assertExpect(tasks, good, [False, False, True])

    def test_nested_oldstyle(self):
        # Old-style wildcards, except negative filters, don't mix
        filters = [
            {"platform": {"$or": ["win*", "linux*"]}},
        ]

        task_sample = Task(
            headers={
                "platform": "linux",
            }
        )
        self.assertFalse(task_sample.matches_filters(filters))

        task_sample = Task(
            headers={
                "platform": "linux*",
            }
        )
        self.assertTrue(task_sample.matches_filters(filters))

    def test_newstyle_flip(self):
        # It's not recommended, but mongo syntax is allowed at the top level too
        # Pointless example: match platform:win32 or kind:runnable
        filters = [
            {
                "$or": [{"platform": "win32"}, {"kind": "runnable"}],
            },
        ]

        task_sample = Task(headers={"platform": "linux", "kind": "runnable"})
        self.assertTrue(task_sample.matches_filters(filters))

        task_sample = Task(headers={"platform": "win32"})
        self.assertTrue(task_sample.matches_filters(filters))

        task_sample = Task(headers={"platform": "linux"})
        self.assertFalse(task_sample.matches_filters(filters))

    def test_oldstyle_wildcards(self):
        # Old-style wildcards, except negative filters, don't mix
        filters = [{"foo": "ba[!rz]"}]

        task_sample = Task(
            headers={
                "foo": "bar",
            }
        )
        self.assertFalse(task_sample.matches_filters(filters))

        task_sample = Task(
            headers={
                "foo": "bat",
            }
        )
        self.assertTrue(task_sample.matches_filters(filters))

    def test_wildcards_anchored(self):
        # Just to make sure matching is anchored at ^ and $.
        filters = [{"foo": "bar"}]

        task_sample = Task(
            headers={
                "foo": "rabarbar",
            }
        )
        self.assertFalse(task_sample.matches_filters(filters))

        task_sample = Task(
            headers={
                "foo": "bar",
            }
        )
        self.assertTrue(task_sample.matches_filters(filters))

    def test_document_condition_distributes_over_list(self):
        # Old-style binds relied on document conditions matching list
        # headers element-wise (auto-distribute). Restored behaviour.
        filters = [
            {
                "type": "sample",
                "aux": {"kind": "installer"},
            },
        ]

        task_matching_elem = Task(
            headers={"type": "sample", "aux": [{"kind": "installer"}, {"x": 1}]},
        )
        self.assertTrue(task_matching_elem.matches_filters(filters))

        task_no_match = Task(
            headers={"type": "sample", "aux": [{"x": 1}]},
        )
        self.assertFalse(task_no_match.matches_filters(filters))

        task_empty_list = Task(headers={"type": "sample", "aux": []})
        self.assertFalse(task_empty_list.matches_filters(filters))

        task_plain_dict = Task(
            headers={"type": "sample", "aux": {"kind": "installer"}},
        )
        self.assertTrue(task_plain_dict.matches_filters(filters))

    def test_document_condition_keys_spread_across_elements(self):
        # Old-karton quirk kept for compatibility: each key of a document
        # condition may be satisfied by a DIFFERENT element of the list.
        # (MongoDB would require a single element to match the whole
        # sub-document - use $elemMatch for that.)
        filters = [{"aux": {"kind": "installer", "arch": "x86"}}]

        task_spread = Task(
            headers={"aux": [{"kind": "installer"}, {"arch": "x86"}]},
        )
        self.assertTrue(task_spread.matches_filters(filters))

        task_same_elem = Task(
            headers={"aux": [{"kind": "installer", "arch": "x86"}]},
        )
        self.assertTrue(task_same_elem.matches_filters(filters))

        task_one_key_missing = Task(
            headers={"aux": [{"kind": "installer"}, {"other": "x"}]},
        )
        self.assertFalse(task_one_key_missing.matches_filters(filters))

    def test_operators_are_not_distributed_over_list(self):
        # Operator conditions are matched in place (against the whole list),
        # never element-wise: that's what $elemMatch is for.
        filters = [{"aux": {"$gt": 0}}]

        # List itself is not > 0, even though elements are
        task_gt = Task(headers={"aux": [1, 2]})
        self.assertFalse(task_gt.matches_filters(filters))

        # $elemMatch is the explicit way to match elements
        filters = [{"aux": {"$elemMatch": {"$gt": 0}}}]
        self.assertTrue(task_gt.matches_filters(filters))

    def test_dotted_path_over_list_elements(self):
        # Dotted paths traverse into list elements (MongoDB-style)
        filters = [{"aux.kind": "installer"}]

        task_match = Task(headers={"aux": [{"kind": "installer"}, {"x": 1}]})
        self.assertTrue(task_match.matches_filters(filters))

        task_no_match = Task(headers={"aux": [{"x": 1}]})
        self.assertFalse(task_no_match.matches_filters(filters))

        # Numeric segments index the list itself
        filters_indexed = [{"aux.0.kind": "installer"}]
        self.assertTrue(task_match.matches_filters(filters_indexed))

        filters_wrong_index = [{"aux.1.kind": "installer"}]
        self.assertFalse(task_match.matches_filters(filters_wrong_index))

        # $exists works through dotted paths over lists as well
        filters_exists = [{"aux.kind": {"$exists": True}}]
        self.assertTrue(task_match.matches_filters(filters_exists))
        self.assertFalse(task_no_match.matches_filters(filters_exists))

        # Plain nested dicts still work
        task_nested = Task(headers={"aux": {"kind": "installer"}})
        self.assertTrue(task_nested.matches_filters(filters))

    def test_dotted_path_exists_on_missing(self):
        # Regression: {"a.b": {"$exists": True}} used to return True for
        # {"a": {"c": 1}} because only "a" was resolved
        filters = [{"a.b": {"$exists": True}}]

        task_absent = Task(headers={"a": {"c": 1}})
        self.assertFalse(task_absent.matches_filters(filters))

        task_present = Task(headers={"a": {"b": 1}})
        self.assertTrue(task_present.matches_filters(filters))

        task_no_a = Task(headers={"x": 1})
        self.assertFalse(task_no_a.matches_filters(filters))

    def test_document_condition_operators_match_elements(self):
        # Operator subconditions inside a document condition are evaluated
        # per element (element-wise), not against the extracted values list.
        # Note: this intentionally diverges from pre-6.0 karton, where such
        # conditions leaked into list-vs-scalar comparison quirks or were
        # broken outright ($exists was a no-op returning None).
        filters = [{"aux": {"depth": {"$gt": 0}}}]

        task_some = Task(headers={"aux": [{"depth": -1}, {"depth": 5}]})
        self.assertTrue(task_some.matches_filters(filters))

        task_none = Task(headers={"aux": [{"depth": -1}, {"depth": -5}]})
        self.assertFalse(task_none.matches_filters(filters))

        filters_ne = [{"aux": {"kind": {"$ne": "installer"}}}]
        task_all_match_ne = Task(headers={"aux": [{"kind": "script"}]})
        self.assertTrue(task_all_match_ne.matches_filters(filters_ne))

        task_none_match_ne = Task(headers={"aux": [{"kind": "installer"}]})
        self.assertFalse(task_none_match_ne.matches_filters(filters_ne))

    def test_document_condition_exists_over_elements(self):
        # $exists inside distributed document conditions is evaluated
        # against each element separately
        filters = [{"aux": {"kind": {"$exists": False}}}]

        # Some elements lack the key -> matches
        task_mixed = Task(headers={"aux": [{"kind": "installer"}, {"x": 1}]})
        self.assertTrue(task_mixed.matches_filters(filters))

        # All elements have the key -> no match
        task_all_have = Task(headers={"aux": [{"kind": "a"}, {"kind": "b"}]})
        self.assertFalse(task_all_have.matches_filters(filters))
