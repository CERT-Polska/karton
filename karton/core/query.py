import abc
import fnmatch
import re
from collections import deque
from collections.abc import Callable
from typing import Any, ClassVar, NamedTuple

# Source code originally based on https://github.com/kapouille/mongoquery
# Original licenced under "The Unlicense" license.

#: How many consecutive list levels a dotted path may traverse when
#: distributing the path over list elements (e.g. "a.b" over
#: [{"b": 1}]). Bounds the recursion for deeply nested entries
_MAX_LIST_TRAVERSAL_DEPTH = 100
_MAX_FILTER_DEPTH = 100


class QueryError(Exception):
    """Query error exception"""


class _Undefined:
    """Singleton class for undefined value"""


_UNDEFINED = _Undefined()


def _value_eq(condition: Any, entry: Any, _type_coercion: bool) -> bool:
    """
    Checks if values are equal. When type coercion is turned on
    and condition is string-typed, entry is converted to string.
    """
    if entry is _UNDEFINED:
        return False
    try:
        if _type_coercion and type(condition) is str and type(entry) is not str:
            return str(entry) == condition
        return entry == condition
    except TypeError:
        return False


def _get_from_path(entry, path: list[str], depth: int = 0):
    """
    Resolves value from provided object path. If path doesn't
    exist, returns _UNDEFINED.
    """
    try:
        for index, key in enumerate(path):
            if isinstance(entry, list):
                if key.isdigit():
                    entry = entry[int(key)]
                else:
                    if depth >= _MAX_LIST_TRAVERSAL_DEPTH:
                        # Absurdly nested entry: treat as missing
                        return _UNDEFINED
                    # Non-digit key on a list: traverse into each element,
                    # like MongoDB dotted paths (e.g. "a.b" over a: [{"b": 1}]).
                    values = [
                        _get_from_path(element, path[index:], depth + 1)
                        for element in entry
                    ]
                    # Path exists if at least one element resolves it
                    if all(value is _UNDEFINED for value in values):
                        return _UNDEFINED
                    return values
            else:
                entry = entry[key]
        return entry
    except (IndexError, KeyError, ValueError, TypeError):
        return _UNDEFINED


def _resolve_bson_type(bson_type: int | str) -> type | tuple[type, ...]:
    bson_type_mapping: dict[int, type] = {
        1: float,
        2: str,
        3: dict,
        4: list,
        5: bytearray,
        7: str,  # object id (uuid)
        8: bool,
        9: str,  # date (UTC datetime)
        10: type(None),
        11: re.Pattern,  # regex,
        13: str,  # Javascript
        15: str,  # JavaScript (with scope)
        16: int,  # 32-bit integer
        17: int,  # Timestamp
        18: int,  # 64-bit integer
    }
    bson_alias: dict[str, int] = {
        "double": 1,
        "string": 2,
        "object": 3,
        "array": 4,
        "binData": 5,
        "objectId": 7,
        "bool": 8,
        "date": 9,
        "null": 10,
        "regex": 11,
        "javascript": 13,
        "javascriptWithScope": 15,
        "int": 16,
        "timestamp": 17,
        "long": 18,
    }

    if not isinstance(bson_type, (int, str)) or isinstance(bson_type, bool):
        # bool passes isinstance(int), but is never a valid BSON type code
        raise QueryError(f"$type has been used with unknown type {bson_type!r}")

    if bson_type == "number":
        return int, float

    # resolves bson alias, or keeps original condition value
    if isinstance(bson_type, str) and bson_type in bson_alias:
        bson_type = bson_alias[bson_type]

    if bson_type not in bson_type_mapping:
        raise QueryError(f"$type has been used with unknown type {bson_type}")

    return bson_type_mapping[bson_type]


class QueryOpContext(NamedTuple):
    match: Callable[[Any, Any], bool]
    type_coercion: bool


class QueryOp(abc.ABC):
    #: Whether the condition is a sub-query that must be compiled
    #: ($and/$or/$not/... hold conditions), or a literal value compared
    #: against the entry ($in items, $eq values, ... are taken as-is)
    condition_is_query: ClassVar[bool] = False

    def __init__(self, condition: Any, context: QueryOpContext) -> None:
        self.condition = condition
        self._match = context.match
        self._type_coercion = context.type_coercion

    def __call__(self, entry: Any) -> bool:
        raise NotImplementedError

    def __repr__(self):
        return f"{type(self).__name__}({self.condition!r})"


class EqOp(QueryOp):
    def __call__(self, entry: Any) -> bool:
        return _value_eq(self.condition, entry, self._type_coercion)


class NeOp(EqOp):
    def __call__(self, entry: Any) -> bool:
        return not super().__call__(entry)


class GtOp(QueryOp):
    def __call__(self, entry: Any) -> bool:
        try:
            return entry > self.condition
        except TypeError:
            return False


class GteOp(QueryOp):
    def __call__(self, entry: Any) -> bool:
        try:
            return entry >= self.condition
        except TypeError:
            return False


class InOp(QueryOp):
    def __init__(self, condition: Any, context: QueryOpContext) -> None:
        if not isinstance(condition, list):
            raise QueryError("$in condition must be a list")
        super().__init__(condition, context)

    def __call__(self, entry: Any) -> bool:
        for elem in self.condition:
            try:
                if isinstance(entry, list):
                    if elem in entry:
                        return True
                elif elem == entry:
                    return True
            except TypeError:
                pass
        return False


class NinOp(InOp):
    def __init__(self, condition: Any, context: QueryOpContext) -> None:
        if not isinstance(condition, list):
            raise QueryError("$nin condition must be a list")
        super().__init__(condition, context)

    def __call__(self, entry: Any) -> bool:
        return not super().__call__(entry)


class LtOp(QueryOp):
    def __call__(self, entry: Any) -> bool:
        try:
            return entry < self.condition
        except TypeError:
            return False


class LteOp(QueryOp):
    def __call__(self, entry: Any) -> bool:
        try:
            return entry <= self.condition
        except TypeError:
            return False


class AndOp(QueryOp):
    condition_is_query = True

    def __init__(self, condition: Any, context: QueryOpContext):
        if not isinstance(condition, list):
            raise QueryError("$and condition must be a list")
        super().__init__(condition, context)

    def __call__(self, entry: Any) -> bool:
        return all(
            self._match(sub_condition, entry) for sub_condition in self.condition
        )


class NorOp(QueryOp):
    condition_is_query = True

    def __init__(self, condition: Any, context: QueryOpContext):
        if not isinstance(condition, list):
            raise QueryError("$nor condition must be a list")
        super().__init__(condition, context)

    def __call__(self, entry: Any) -> bool:
        return all(
            not self._match(sub_condition, entry) for sub_condition in self.condition
        )


class NotOp(QueryOp):
    condition_is_query = True

    def __call__(self, entry: Any) -> bool:
        return not self._match(self.condition, entry)


class OrOp(QueryOp):
    condition_is_query = True

    def __init__(self, condition: Any, context: QueryOpContext):
        if not isinstance(condition, list):
            raise QueryError("$or condition must be a list")
        super().__init__(condition, context)

    def __call__(self, entry: Any) -> bool:
        return any(
            self._match(sub_condition, entry) for sub_condition in self.condition
        )


class ExistsOp(QueryOp):
    def __init__(self, condition: Any, context: QueryOpContext):
        if not isinstance(condition, bool):
            raise QueryError("$exists condition must be a boolean")
        super().__init__(condition, context)

    def __call__(self, entry: Any) -> bool:
        return self.condition is (entry is not _UNDEFINED)


class TypeOp(QueryOp):
    def __init__(self, condition: Any, context: QueryOpContext):
        self.expected_type = _resolve_bson_type(condition)
        super().__init__(condition, context)

    def __call__(self, entry: Any) -> bool:
        return isinstance(entry, self.expected_type)

    def __repr__(self):
        return f"TypeOp({self.expected_type!r})"


class ModOp(QueryOp):
    def __init__(self, condition: Any, context: QueryOpContext):
        if (
            not isinstance(condition, list)
            or len(condition) != 2
            or any(not isinstance(el, int) or isinstance(el, bool) for el in condition)
        ):
            raise QueryError("$mod condition must be a list of two ints")
        self.divisor, self.remainder = condition
        if self.divisor == 0:
            raise QueryError("$mod divisor can't be zero")
        super().__init__(condition, context)

    def __call__(self, entry: Any) -> bool:
        if not isinstance(entry, int) or isinstance(entry, bool):
            return False
        return entry % self.divisor == self.remainder


class RegexOp(QueryOp):
    def __init__(self, condition: Any, context: QueryOpContext):
        if not isinstance(condition, str):
            raise QueryError("$regex condition must be a string")

        match = re.fullmatch(r"/(.+)/([imsx]{,4})", condition, flags=re.DOTALL)
        flags = 0
        if match:
            for option in match.group(2):
                flags |= getattr(re, option.upper())
            expression = match.group(1)
        else:
            expression = condition

        try:
            self.regex = re.compile(expression, flags)
        except Exception as error:
            raise QueryError(f"{condition} failed to compile with error {error!r}")

        super().__init__(condition, context)

    def __call__(self, entry: Any) -> bool:
        if not isinstance(entry, str):
            return False

        return bool(self.regex.search(entry))


class AllOp(QueryOp):
    condition_is_query = True

    def __init__(self, condition: Any, context: QueryOpContext):
        if not isinstance(condition, list):
            raise QueryError("$all condition must be a list")
        super().__init__(condition, context)

    def __call__(self, entry: Any) -> bool:
        return all(self._match(item, entry) for item in self.condition)


class ElemMatchOp(QueryOp):
    condition_is_query = True

    def __call__(self, entry: Any) -> bool:
        if not isinstance(entry, list):
            return False
        return any(self._match(self.condition, element) for element in entry)


class SizeOp(QueryOp):
    def __init__(self, condition: Any, context: QueryOpContext):
        if not isinstance(condition, int) or isinstance(condition, bool):
            raise QueryError(f"$size condition '{condition}' is not an integer")
        super().__init__(condition, context)

    def __call__(self, entry: Any) -> bool:
        if not isinstance(entry, list):
            return False
        return len(entry) == self.condition


_query_operators: dict[str, type[QueryOp]] = {
    "eq": EqOp,
    "ne": NeOp,
    "gt": GtOp,
    "gte": GteOp,
    "lt": LtOp,
    "lte": LteOp,
    "in": InOp,
    "nin": NinOp,
    "and": AndOp,
    "nor": NorOp,
    "not": NotOp,
    "or": OrOp,
    "exists": ExistsOp,
    "type": TypeOp,
    "mod": ModOp,
    "regex": RegexOp,
    "all": AllOp,
    "elemMatch": ElemMatchOp,
    "size": SizeOp,
}


class Query:
    """The Query class is used to match an object against a MongoDB-like query.

    The definition is compiled at construction time: every operator is
    resolved and its condition type-checked, so malformed definitions
    (unknown operators, wrong condition types, too deep nesting) raise
    :class:`QueryError` immediately, and matching is a plain evaluation
    of the compiled condition tree.
    """

    def __init__(
        self,
        definition: dict[str, Any],
        _type_coercion: bool = False,
        _enable_list_match: bool = True,
    ) -> None:
        """
        If _type_coercion is enabled: header values are coerced to string
        when condition is also a string. It's implemented for compatibility
        with old syntax e.g. {"execute": "!False"} filter vs {"execute": False}
        header value.

        If _enable_list_match is disabled: the deprecated distribution of
        filter conditions over list header values is turned off and list
        values are matched as whole values. Used for egress filtering.
        """
        self._type_coercion = _type_coercion
        self._enable_list_match = _enable_list_match
        self._query_op_context = QueryOpContext(self._match, self._type_coercion)
        self._condition = self._compile(definition)

    def _compile(self, definition: Any, depth: int = 0) -> Any:
        """
        Compiles the condition tree: turns operator dicts into QueryOp
        instances, validating everything eagerly. depth counts condition
        tree levels, capping the recursion for absurdly nested input.
        """
        if depth > _MAX_FILTER_DEPTH:
            raise QueryError(
                f"Condition is nested more than {_MAX_FILTER_DEPTH} levels deep"
            )
        if isinstance(definition, dict):
            for key in definition:
                if not isinstance(key, str):
                    raise QueryError(f"{key} filter key is not a string")
            return {
                key: (
                    self._compile_op(key, value, depth + 1)
                    if key.startswith("$")
                    else self._compile(value, depth + 1)
                )
                for key, value in definition.items()
            }
        elif isinstance(definition, list):
            return [self._compile(value, depth) for value in definition]
        else:
            return definition

    def _compile_op(self, operator: str, condition: Any, depth: int) -> QueryOp:
        operator_name = operator[1:]
        if operator_name not in _query_operators:
            raise QueryError(f"Unknown operator '{operator}'")
        operator_class = _query_operators[operator_name]
        if operator_class.condition_is_query:
            # Container operator: the condition is a sub-query
            # (or a list/scalar terminal handled inside the op itself)
            condition = self._compile(condition, depth)
        return operator_class(condition, self._query_op_context)

    def match(self, entry: dict[str, Any]) -> bool:
        """Matches the entry object against the query specified on instantiation"""
        return self._match(self._condition, entry)

    def _match(self, condition: Any, entry: Any) -> bool:

        if not isinstance(condition, dict):
            # Filter conditions are distributed over list header values:
            # a condition is satisfied if any element of the list satisfies
            # it e.g. filter {"tags": "document"} matches header
            # {"tags": ["document", "runnable"]}. This legacy behavior is
            # deprecated and planned for removal in Karton v7.0.0.
            if self._enable_list_match and isinstance(entry, list):
                return any(
                    _value_eq(condition, element, self._type_coercion)
                    for element in entry
                )
            return _value_eq(condition, entry, self._type_coercion)

        # Document conditions are distributed element-wise as well,
        # but per key: each key may be satisfied by a different element
        # of the list. Operator conditions like {"$gt": 1} are matched
        # in place, not distributed. Non-string keys are handled by the
        # loop below.
        if (
            isinstance(entry, list)
            and self._enable_list_match
            and condition
            and not any(
                not isinstance(selector, str) or selector.startswith("$")
                for selector in condition
            )
        ):
            return self._match_list_entry(condition, entry)

        for selector, subcondition in condition.items():
            if not isinstance(selector, str):
                raise QueryError(f"{selector} filter key is not a string")

            if isinstance(subcondition, QueryOp):
                if not subcondition(entry):
                    return False
            else:
                value = _get_from_path(entry, selector.split("."))
                if not self._match(subcondition, value):
                    return False
        return True

    def _match_list_entry(self, condition: dict[Any, Any], entry: list[Any]) -> bool:
        """
        Check if a plain (non-operator) condition matches a list entry.

        Distribution happens per key: each key of the condition may be
        satisfied by a different element of the (flattened) list.
        """
        # Flatten nested lists iteratively: the per-element match
        # below only ever distributes through list layers, so
        # flattening first is equivalent to the recursive form
        # and stays safe for arbitrarily deep entries
        elements: list[Any] = []
        queue = deque(entry)
        while queue:
            element = queue.popleft()
            if isinstance(element, list):
                queue.extend(element)
            else:
                elements.append(element)
        return all(
            any(self._match({selector: subcondition}, element) for element in elements)
            for selector, subcondition in condition.items()
        )

    def __repr__(self) -> str:
        return f"<Query({self._condition})>"


def toregex(wildcard: str) -> str | dict[str, str]:
    if not isinstance(wildcard, str):
        raise QueryError(f"Unexpected value in the regex conversion: {wildcard}")
    # If is not necessary, but we avoid unnecessary regular expressions.
    if any(c in wildcard for c in "?*[]!"):
        return {"$regex": fnmatch.translate(wildcard)}
    return wildcard


def convert(filters: list[dict[str, Any]], _enable_list_match: bool = True) -> Query:
    """Convert filters to the mongo query syntax.
    A special care is taken to handle old-style negative filters correctly

    :param _enable_list_match: if False, turn off the deprecated distribution
        of filter conditions over list header values. Used for egress
        filtering.
    """
    # Negative_filters are old-style negative assertions, and behave differently.
    # See issue #246 for the original bug report.
    #
    # For a short example:
    # [{"platform": "!win32"}, {"platform": "!linux"}]
    # will match all non-linux non-windows samples, but:
    # [{"platform": {"$not": "win32"}}, {"platform": {"$not": "linux"}}]
    # means `platform != "win32" or "platform != "linux"` and will match everything.
    # To get equivalent behaviour with mongo syntax, you should use:
    # [{"platform": {"$not": {"$or": ["win32", "linux"]}}}]
    regular_filter, negative_filter = [], []
    if not isinstance(filters, list):
        raise QueryError("Filters must be a list")
    for rule in filters:
        if not isinstance(rule, dict):
            raise QueryError("Filter must be a dict")
        positive_checks, negative_checks = [], []
        for key, value in rule.items():
            if isinstance(value, str):
                if value and value[0] == "!":  # negative check
                    negative_checks.append({key: toregex(value[1:])})
                else:
                    positive_checks.append({key: toregex(value)})
            else:
                positive_checks.append({key: value})
        regular_filter.append({"$and": positive_checks})
        negative_filter.append({"$and": positive_checks + [{"$or": negative_checks}]})
    return Query(
        {
            "$and": [
                {"$not": {"$or": negative_filter}},
                {"$or": regular_filter},
            ]
        },
        _type_coercion=True,
        _enable_list_match=_enable_list_match,
    )
