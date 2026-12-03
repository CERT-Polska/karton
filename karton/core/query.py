import fnmatch
import re
from collections.abc import Callable
from typing import Any

# Source code adopted from https://github.com/kapouille/mongoquery
# Original licenced under "The Unlicense" license.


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


def _get_from_path(entry, path: list[str]):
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
                    # Non-digit key on a list: traverse into each element,
                    # like MongoDB dotted paths (e.g. "a.b" over a: [{"b": 1}]).
                    values = [
                        _get_from_path(element, path[index:]) for element in entry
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


type QueryOperatorMethod = Callable[["Query", Any, Any], bool]
_query_operators: dict[str, QueryOperatorMethod] = {}


class Query:
    """The Query class is used to match an object against a MongoDB-like query"""

    @staticmethod
    def operator(
        operator_key: str,
    ) -> Callable[[QueryOperatorMethod], QueryOperatorMethod]:
        if not operator_key.startswith("$"):
            raise ValueError(f"{operator_key} doesn't start with $")

        def op_wrapper(method: QueryOperatorMethod) -> QueryOperatorMethod:
            _query_operators[operator_key] = method
            return method

        return op_wrapper

    def __init__(
        self, definition: dict[str, Any], _type_coercion: bool = False
    ) -> None:
        """
        If _type_coercion is enabled: header values are coerced to string
        when condition is also a string. It's implemented for compatibility
        with old syntax e.g. {"execute": "!False"} filter vs {"execute": False}
        header value.
        """
        self._definition = definition
        self._type_coercion = _type_coercion

    def validate(self):
        """
        Validates the query object by making a match against empty dictionary.

        Condition is always traversed and validated first, so any match should
        bubble up possible definition errors. In that case, QueryError is returned.
        """
        return self.match({})

    def match(self, entry: dict[str, Any]) -> bool:
        """Matches the entry object against the query specified on instantiation"""
        return self._match(self._definition, entry)

    def _match(self, condition: Any, entry: Any) -> bool:
        if not isinstance(condition, dict):
            if isinstance(entry, list):
                return any(
                    _value_eq(condition, element, self._type_coercion)
                    for element in entry
                )
            return _value_eq(condition, entry, self._type_coercion)

        # Document conditions are matched against each element of a list
        # value, per key: each key may be satisfied by a different element
        # (old-style auto-distribute behaviour, kept for compatibility
        # with binds written for the pre-6.0 query engine).
        # Operator conditions like {"$gt": 1} are matched in place, not
        # distributed. Non-string keys are handled by the loop below.
        if (
            isinstance(entry, list)
            and condition
            and not any(
                not isinstance(selector, str) or selector.startswith("$")
                for selector in condition
            )
        ):
            return all(
                any(self._match({selector: subcondition}, element) for element in entry)
                for selector, subcondition in condition.items()
            )

        for selector, subcondition in condition.items():
            if not isinstance(selector, str):
                raise QueryError(f"{selector} filter key is not a string")

            if selector.startswith("$"):
                if selector not in _query_operators:
                    raise QueryError(f"{selector} operator isn't supported")
                if not _query_operators[selector](self, subcondition, entry):
                    return False
            else:
                value = _get_from_path(entry, selector.split("."))
                if not self._match(subcondition, value):
                    return False
        return True

    @operator("$eq")
    def _eq(self, condition: Any, entry: Any) -> bool:
        return _value_eq(condition, entry, self._type_coercion)

    @operator("$gt")
    def _gt(self, condition: Any, entry: Any) -> bool:
        try:
            return entry > condition
        except TypeError:
            return False

    @operator("$gte")
    def _gte(self, condition: Any, entry: Any) -> bool:
        try:
            return entry >= condition
        except TypeError:
            return False

    @operator("$in")
    def _in(self, condition: Any, entry: Any) -> bool:
        if not isinstance(condition, list):
            raise QueryError("$in condition must be a list")

        for elem in condition:
            if isinstance(entry, list):
                if elem in entry:
                    return True
            elif elem == entry:
                return True
        return False

    @operator("$lt")
    def _lt(self, condition: Any, entry: Any) -> bool:
        try:
            return entry < condition
        except TypeError:
            return False

    @operator("$lte")
    def _lte(self, condition: Any, entry: Any) -> bool:
        try:
            return entry <= condition
        except TypeError:
            return False

    @operator("$ne")
    def _ne(self, condition: Any, entry: Any) -> bool:
        return not self._eq(condition, entry)

    @operator("$nin")
    def _nin(self, condition: Any, entry: Any) -> bool:
        return not self._in(condition, entry)

    @operator("$and")
    def _and(self, condition: Any, entry: Any) -> bool:
        if not isinstance(condition, list):
            raise QueryError("$and condition must be a list")

        return all(self._match(sub_condition, entry) for sub_condition in condition)

    @operator("$nor")
    def _nor(self, condition: Any, entry: Any) -> bool:
        if not isinstance(condition, list):
            raise QueryError("$nor condition must be a list")
        return all(not self._match(sub_condition, entry) for sub_condition in condition)

    @operator("$not")
    def _not(self, condition: Any, entry: Any) -> bool:
        return not self._match(condition, entry)

    @operator("$or")
    def _or(self, condition: Any, entry: Any) -> bool:
        if not isinstance(condition, list):
            raise QueryError("$or condition must be a list")
        return any(self._match(sub_condition, entry) for sub_condition in condition)

    @operator("$exists")
    def _exists(self, condition: Any, entry: Any) -> bool:
        if not isinstance(condition, bool):
            raise QueryError("$exists condition must be a bool")
        return condition is (entry is not _UNDEFINED)

    @operator("$type")
    def _type(self, condition: Any, entry: Any) -> bool:
        return isinstance(entry, _resolve_bson_type(condition))

    @operator("$mod")
    def _mod(self, condition: Any, entry: Any) -> bool:
        if (
            not isinstance(condition, list)
            or len(condition) != 2
            or any(not isinstance(el, int) for el in condition)
        ):
            raise QueryError("$mod condition must be a list of two ints")
        if condition[0] == 0:
            raise QueryError("$mod divisor can't be zero")
        if not isinstance(entry, int):
            return False
        return entry % condition[0] == condition[1]

    @operator("$regex")
    def _regex(self, condition: Any, entry: Any) -> bool:
        if not isinstance(condition, str):
            raise QueryError("$regex condition must be a string")

        try:
            regex = re.fullmatch(r"/(.+)/([imsx]{,4})", condition, flags=re.DOTALL)
        except TypeError:
            raise QueryError(
                f"$regex condition '{condition}' is not a regular expression"
            )

        flags = 0
        if regex:
            options = regex.group(2)
            for option in options:
                flags |= getattr(re, option.upper())
            exp = regex.group(1)
        else:
            exp = condition

        try:
            compiled = re.compile(exp, flags)
        except Exception as error:
            raise QueryError(f"{condition} failed to compile with error {error!r}")

        if not isinstance(entry, str):
            return False

        return bool(compiled.search(entry))

    @operator("$all")
    def _all(self, condition: Any, entry: Any) -> bool:
        if not isinstance(condition, list):
            raise QueryError("$all condition must be a list")
        return all(self._match(item, entry) for item in condition)

    @operator("$elemMatch")
    def _elem_match(self, condition: Any, entry: Any) -> bool:
        if not isinstance(entry, list):
            return False
        return any(self._match(condition, element) for element in entry)

    @operator("$size")
    def _size(self, condition: Any, entry: Any) -> bool:
        if not isinstance(condition, int):
            raise QueryError(f"$size condition '{condition}' is not an integer")
        if not isinstance(entry, list):
            return False
        return len(entry) == condition

    def __repr__(self) -> str:
        return f"<Query({self._definition})>"


def toregex(wildcard: str) -> str | dict[str, str]:
    if not isinstance(wildcard, str):
        raise QueryError(f"Unexpected value in the regex conversion: {wildcard}")
    # If is not neessary, but we avoid unnecessary regular expressions.
    if any(c in wildcard for c in "?*[]!"):
        return {"$regex": fnmatch.translate(wildcard)}
    return wildcard


def convert(filters: list[dict[str, Any]]) -> Query:
    """Convert filters to the mongo query syntax.
    A special care is taken to handle old-style negative filters correctly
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
    )
