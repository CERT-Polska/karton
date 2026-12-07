import unittest

from karton.core import Task
from karton.core import query as karton_query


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

    def test_comparison_direction(self):
        def matches(filters, headers):
            return Task(headers=headers).matches_filters(filters)

        self.assertTrue(matches([{"h": {"$lt": 3}}], {"h": 2}))
        self.assertFalse(matches([{"h": {"$lt": 3}}], {"h": 5}))
        self.assertTrue(matches([{"h": {"$gt": 3}}], {"h": 4}))
        self.assertFalse(matches([{"h": {"$gt": 3}}], {"h": 2}))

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

    def test_or_single_member(self):
        # Regression for the OrOp inversion: a lone matching member
        # was negated into False, and non-matching entries returned True
        filters = [{"$or": [{"a": 1}]}]

        task_matching = Task(headers={"a": 1})
        self.assertTrue(task_matching.matches_filters(filters))

        task_non_matching = Task(headers={"x": 9})
        self.assertFalse(task_non_matching.matches_filters(filters))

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

    def test_filter_condition_distributes_over_list(self):
        # Old-style binds relied on filter conditions matching list
        # headers element-wise (as "any of" rather than "equals").
        # This is deprecated behavior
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

    def test_filter_condition_keys_spread_across_elements(self):
        # Old-karton quirk kept for compatibility: each key of a filter
        # condition may be satisfied by a DIFFERENT element of the list.
        # (MongoDB would require a single element to match the whole
        # sub-filter - use $elemMatch for that.)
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

        # "installer" doesn't index "elem", so the whole dotted path is
        # considered missing and {"$exists": False} matches
        filters_not_exists = [{"aux.kind.elem": {"$exists": False}}]
        self.assertTrue(task_match.matches_filters(filters_not_exists))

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

    def test_filter_condition_operators_match_elements(self):
        # Operator subconditions inside a document filter are evaluated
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

    def test_filter_condition_exists_over_elements(self):
        # $exists inside distributed filter conditions is evaluated
        # against each element separately
        filters = [{"aux": {"kind": {"$exists": False}}}]

        # Some elements lack the key -> matches
        task_mixed = Task(headers={"aux": [{"kind": "installer"}, {"x": 1}]})
        self.assertTrue(task_mixed.matches_filters(filters))

        # All elements have the key -> no match
        task_all_have = Task(headers={"aux": [{"kind": "a"}, {"kind": "b"}]})
        self.assertFalse(task_all_have.matches_filters(filters))


class TestEgressFilterMatching(unittest.TestCase):
    """
    Egress matching is strict: the deprecated distribution of filter
    conditions over list header values is turned off. This prevents
    bypassing an egress filter by e.g. sending {"type": ["sample", "config"]}
    headers against the {"type": "sample"} egress filter, which would
    effectively route the task also to consumers matching only "config".
    """

    def test_scalar_condition_not_distributed(self):
        # The bypass scenario: a list header value must not satisfy
        # a plain filter condition
        filters = [{"type": "sample"}]
        task = Task(headers={"type": ["sample", "config"]})

        self.assertFalse(task.matches_filters(filters, _egress=True))
        # Consume-side matching still distributes over list elements
        self.assertTrue(task.matches_filters(filters))

    def test_single_element_list_not_distributed(self):
        # Even a list containing only the filter value is not equal to it
        filters = [{"type": "sample"}]
        task = Task(headers={"type": ["sample"]})

        self.assertFalse(task.matches_filters(filters, _egress=True))
        self.assertTrue(task.matches_filters(filters))

    def test_empty_list_doesnt_match(self):
        filters = [{"type": "sample"}]
        task = Task(headers={"type": []})

        self.assertFalse(task.matches_filters(filters, _egress=True))
        self.assertFalse(task.matches_filters(filters))

    def test_document_condition_not_distributed(self):
        filters = [{"aux": {"kind": "installer"}}]
        task = Task(headers={"aux": [{"kind": "installer"}, {"x": 1}]})

        self.assertFalse(task.matches_filters(filters, _egress=True))
        self.assertTrue(task.matches_filters(filters))

    def test_dotted_path_not_distributed(self):
        # Dotted paths don't traverse into list elements
        filters = [{"aux.kind": "installer"}]
        task = Task(headers={"aux": [{"kind": "installer"}]})

        self.assertFalse(task.matches_filters(filters, _egress=True))
        self.assertTrue(task.matches_filters(filters))

    def test_explicit_operators_still_allowed(self):
        # Plain conditions are not distributed, but intentional list
        # semantics via explicit operators keep working
        task = Task(headers={"type": ["sample", "config"], "tags": ["emotet"]})

        filters_in = [{"type": {"$in": ["sample", "config"]}}]
        self.assertTrue(task.matches_filters(filters_in, _egress=True))

        filters_elemmatch = [{"tags": {"$elemMatch": {"$eq": "emotet"}}}]
        self.assertTrue(task.matches_filters(filters_elemmatch, _egress=True))

        filters_elemmatch = [{"tags": {"$elemMatch": {"$eq": "nymaim"}}}]
        self.assertFalse(task.matches_filters(filters_elemmatch, _egress=True))

    def test_plain_headers_not_affected(self):
        filters = [
            {"type": "sample", "kind": "raw"},
            {"type": "sample", "kind": "file", "extension": "txt"},
        ]
        task_matching = Task(
            headers={"type": "sample", "kind": "file", "extension": "txt"}
        )
        self.assertTrue(task_matching.matches_filters(filters, _egress=True))

        task_non_matching = Task(headers={"type": "sample", "kind": "processed"})
        self.assertFalse(task_non_matching.matches_filters(filters, _egress=True))


class TestQueryCompileTimeValidation(unittest.TestCase):
    """
    Query definitions are compiled (and validated) eagerly at
    Query construction time: unknown operators, malformed operator
    conditions and illegal nesting raise QueryError immediately,
    regardless of how a match evaluation would short-circuit.
    """

    def test_valid_definitions_compile(self):
        valid_definitions = [
            {},
            {"type": "sample", "platform": "win*"},
            {"a.b": 1},
            {"tags": {"$in": ["a", "b"]}},
            {"tags": {"$nin": ["a"]}},
            {"h": {"$gt": 1, "$lt": 5}},
            {"h": {"$not": "win32"}},
            {"h": {"$not": {"$or": ["win32", "linux"]}}},
            {"h": {"$exists": True}},
            {"h": {"$size": 2}},
            {"h": {"$mod": [4, 0]}},
            {"h": {"$regex": "win.*"}},
            {"h": {"$regex": "/win.*/i"}},
            {"h": {"$type": "int"}},
            {"h": {"$type": 16}},
            {"h": {"$type": "number"}},
            {"h": {"$all": [{"a": 1}, "b"]}},
            {"h": {"$elemMatch": {"a": 1}}},
            {"h": {"$elemMatch": "x"}},
            {"$or": []},
            {"$and": []},
            # Literal operator conditions: dict-shaped literals in
            # $eq/$in/$ne are compared as values, never compiled
            {"h": {"$eq": {"$gt": 5}}},
            {"h": {"$in": [{"x": {"$hehe": 1}}]}},
        ]
        for definition in valid_definitions:
            with self.subTest(definition=definition):
                karton_query.Query(definition)

    def test_short_circuit_masks_nothing(self):
        # Match short-circuits would hide these; compilation must not
        invalid_definitions = [
            # $or with truthy first member hides the second member's error
            {"$or": [{"h": {}}, {"j": {"$hehe": 1}}]},
            # $and with failing first member hides the second member's error
            {"$and": [{"h": {"j": 1}}, {"j": {"$hehe": 1}}]},
            # Selector error hides the operator error in the same dict
            {"platform": "win32", "$hehe": 1},
            # Operator error hides the selector error in the same dict
            {"$hehe": 1, "platform": {1: "x"}},
            # $all member with unknown operator
            {"c": {"$all": ["a", {"$hehe": 1}]}},
            # $not wrapping an invalid nested condition
            {"h": {"$not": {"$or": [{"b": {"$hehe": 1}}]}}},
        ]
        for definition in invalid_definitions:
            with (
                self.subTest(definition=definition),
                self.assertRaises(karton_query.QueryError),
            ):
                karton_query.Query(definition)

    def test_malformed_operator_conditions_rejected(self):
        invalid_definitions = [
            {"h": {"$in": "not-a-list"}},
            {"h": {"$nin": "not-a-list"}},
            {"h": {"$and": "not-a-list"}},
            {"h": {"$or": "not-a-list"}},
            {"h": {"$nor": "not-a-list"}},
            {"h": {"$all": "not-a-list"}},
            {"h": {"$exists": "yes"}},
            {"h": {"$size": "2"}},
            {"h": {"$size": True}},
            {"h": {"$mod": [1]}},
            {"h": {"$mod": [0, 0]}},
            {"h": {"$mod": [True, 0]}},
            {"h": {"$mod": [1, "0"]}},
            {"h": {"$regex": 5}},
            {"h": {"$regex": "*"}},
            {"h": {"$type": "hehe"}},
            {"h": {"$type": ["int"]}},
            {"h": {"$type": True}},
            {"h": {"$type": 100}},
        ]
        for definition in invalid_definitions:
            with (
                self.subTest(definition=definition),
                self.assertRaises(karton_query.QueryError),
            ):
                karton_query.Query(definition)

    def test_operator_error_messages(self):
        # Negated operator classes must report their own name in errors
        with (
            self.subTest(operator="$nin"),
            self.assertRaises(karton_query.QueryError) as nin_ctx,
        ):
            karton_query.Query({"h": {"$nin": "abc"}})
        self.assertIn("$nin", str(nin_ctx.exception))

        with (
            self.subTest(operator="$in"),
            self.assertRaises(karton_query.QueryError) as in_ctx,
        ):
            karton_query.Query({"h": {"$in": "abc"}})
        self.assertIn("$in", str(in_ctx.exception))

    def test_non_string_keys_rejected_at_compile(self):
        for definition in [{1: "x"}, {"h": {2: "y"}}, {"$or": [{3: "z"}]}]:
            with (
                self.subTest(definition=definition),
                self.assertRaises(karton_query.QueryError),
            ):
                karton_query.Query(definition)

    def test_excessive_nesting_rejected(self):
        definition = {"h": 1}
        for _ in range(2000):
            definition = {"$or": [definition]}
        with self.assertRaises(karton_query.QueryError):
            karton_query.Query(definition)

        # 100 levels of nesting are fine
        definition = {"h": 1}
        for _ in range(90):
            definition = {"$or": [definition]}
        karton_query.Query(definition)

    def test_convert_compiles_and_validates(self):
        # convert() ends with Query construction: bad bind filters are
        # rejected before reaching a consumer or the system router
        bad_filters = [
            [{"haha": {"$in": 1}}],  # the simple_consumer.py case
            [{"h": {"$hehe": 1}}],
            [["not-a-dict"]],
            [None],
            [{"h": {"$regex": "*"}}],
            [{"h": {"$mod": [0, 0]}}],
        ]
        for filters in bad_filters:
            with (
                self.subTest(filters=filters),
                self.assertRaises(karton_query.QueryError),
            ):
                karton_query.convert(filters)

    def test_convert_output_always_compiles(self):
        # Internal check: every definition shape convert() emits must
        # compile, including empty negative/positive check lists
        for filters in [
            [],
            [{}],
            [{"type": "sample"}],
            [{"platform": "!win32"}],
            [{"platform": "!win*"}],
            [{"type": "sample", "platform": "!*", "kind": "runnable"}],
            [{"h": 1}, {"j": None}],
        ]:
            with self.subTest(filters=filters):
                karton_query.convert(filters)


class TestQueryDeepEntrySafety(unittest.TestCase):
    """
    Distribution over list entries must not recurse on entry depth:
    task headers come from untrusted producers and may be nested far
    deeper than the interpreter stack limit (orjson accepts up to 2048
    levels). Over-deep traversal is treated as a missing value rather
    than crashing the router with RecursionError (which is not caught
    by karton-system's except QueryError).
    """

    @staticmethod
    def _deep_list(bottom, depth=1500):
        entry = bottom
        for _ in range(depth):
            entry = [entry]
        return entry

    def test_deep_list_dotted_key_no_recursion_error(self):
        # 1500-nested list under a 1500-segment dotted key: the
        # _get_from_path fan-out must stop at _MAX_LIST_TRAVERSAL_DEPTH
        # instead of recursing to RecursionError
        definition = {".".join(["a"] * 1500) + ".b": 1}
        self.assertFalse(
            karton_query.Query(definition).match({"a": self._deep_list({"b": 1})})
        )

    def test_deep_list_distribute_branch_is_iterative(self):
        # Document conditions are distributed by flattening list layers
        # iteratively: matching must keep working at any entry depth
        headers = {"f": self._deep_list({"a": 1})}
        self.assertTrue(karton_query.Query({"f": {"a": 1}}).match(headers))

        not_matching = {"f": self._deep_list({"a": 2})}
        self.assertFalse(karton_query.Query({"f": {"a": 1}}).match(not_matching))

    def test_deep_list_exists_distributed(self):
        # $exists inside a distributed document condition, over an
        # arbitrarily deep list-of-lists
        headers = {"f": self._deep_list({"kind": "installer"}, depth=500)}
        self.assertFalse(
            karton_query.Query({"f": {"kind": {"$exists": False}}}).match(headers)
        )
        self.assertTrue(
            karton_query.Query({"f": {"kind": {"$exists": True}}}).match(headers)
        )

    def test_deep_list_elemmatch(self):
        headers = {"f": self._deep_list({"a": 1})}
        self.assertTrue(
            karton_query.Query({"f": {"$elemMatch": {"a": 1}}}).match(headers)
        )
        self.assertFalse(
            karton_query.Query({"f": {"$elemMatch": {"a": 2}}}).match(headers)
        )

    def test_shallow_lists_still_work(self):
        # Regular-depth list structures keep the distributed semantics
        self.assertTrue(
            karton_query.Query({"f": {"a": 1, "b": 2}}).match(
                {"f": [{"a": 1}, {"b": 2}]}
            )
        )
        self.assertTrue(karton_query.Query({"a.0.b": 1}).match({"a": [{"b": 1}]}))
        self.assertTrue(
            karton_query.Query({"a.b": {"$exists": True}}).match(
                {"a": [{"b": 1}, {"c": 2}]}
            )
        )
        self.assertTrue(
            karton_query.Query({"tags": "emotet"}).match({"tags": ["emotet", "/deep/"]})
        )
        self.assertFalse(karton_query.Query({"f": {"a": 1}}).match({"f": []}))
