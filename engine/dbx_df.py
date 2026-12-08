# API PySpark do simulador: SparkSession, DataFrame, Column, functions, types, Window, leitura/escrita, streaming, DeltaTable.
import re, json, datetime, time, uuid, os, math, copy, csv, io, sys, random, fnmatch
from dbx_core import *
from dbx_sql import SqlEngine, Rewriter, Conf
import dbx_funcs

# ================================================================ Row
class Row(tuple):
    def __new__(cls, *args, **kwargs):
        if args and kwargs:
            raise ValueError("Can not use both args and kwargs to create Row")
        if kwargs:
            r = tuple.__new__(cls, list(kwargs.values()))
            r.__fields__ = list(kwargs.keys())
            return r
        r = tuple.__new__(cls, args)
        r.__fields__ = None
        return r

    @classmethod
    def _make(cls, names, values):
        r = tuple.__new__(cls, values)
        r.__fields__ = list(names)
        return r

    def __call__(self, *args):
        return Row._make([str(x) for x in self], args)

    def asDict(self, recursive=False):
        if self.__fields__ is None:
            raise TypeError("Cannot convert a Row class into dict")
        d = {}
        for k, v in zip(self.__fields__, self):
            if recursive:
                if isinstance(v, Row):
                    v = v.asDict(True)
                elif isinstance(v, list):
                    v = [x.asDict(True) if isinstance(x, Row) else x for x in v]
            d[k] = v
        return d

    def __getitem__(self, item):
        if isinstance(item, (int, slice)):
            return tuple.__getitem__(self, item)
        try:
            return tuple.__getitem__(self, self.__fields__.index(item))
        except (ValueError, AttributeError):
            raise ValueError(item)

    def __getattr__(self, item):
        if item.startswith("__"):
            raise AttributeError(item)
        try:
            return tuple.__getitem__(self, self.__fields__.index(item))
        except (ValueError, AttributeError, TypeError):
            raise AttributeError(item)

    def __contains__(self, item):
        if self.__fields__ is not None:
            return item in self.__fields__
        return tuple.__contains__(self, item)

    def __repr__(self):
        if self.__fields__ is not None:
            return "Row(" + ", ".join(f"{k}={v!r}" for k, v in zip(self.__fields__, self)) + ")"
        return "<Row(" + ", ".join(repr(x) for x in self) + ")>"

    def __reduce__(self):
        return (Row._make, (self.__fields__, tuple(self)))

# ================================================================ types
class DataType:
    _s = "string"
    def simpleString(self):
        return self._s
    def typeName(self):
        return long_type(self._s)
    def __repr__(self):
        return type(self).__name__ + "()"
    def __eq__(self, o):
        return isinstance(o, DataType) and o.simpleString() == self.simpleString()
    def __hash__(self):
        return hash(self.simpleString())
    def jsonValue(self):
        return self.typeName()

class StringType(DataType): _s = "string"
class IntegerType(DataType): _s = "int"
class LongType(DataType): _s = "bigint"
class ShortType(DataType): _s = "smallint"
class ByteType(DataType): _s = "tinyint"
class DoubleType(DataType): _s = "double"
class FloatType(DataType): _s = "float"
class BooleanType(DataType): _s = "boolean"
class DateType(DataType): _s = "date"
class TimestampType(DataType): _s = "timestamp"
class TimestampNTZType(DataType): _s = "timestamp"
class BinaryType(DataType): _s = "binary"
class NullType(DataType): _s = "void"
class VariantType(DataType): _s = "variant"

class DecimalType(DataType):
    def __init__(self, precision=10, scale=0):
        self.precision, self.scale = precision, scale
        self._s = f"decimal({precision},{scale})"
    def __repr__(self):
        return f"DecimalType({self.precision},{self.scale})"

class ArrayType(DataType):
    def __init__(self, elementType, containsNull=True):
        self.elementType = elementType
        self.containsNull = containsNull
        self._s = f"array<{elementType.simpleString()}>"
    def __repr__(self):
        return f"ArrayType({self.elementType!r}, {self.containsNull})"

class MapType(DataType):
    def __init__(self, keyType, valueType, valueContainsNull=True):
        self.keyType, self.valueType = keyType, valueType
        self._s = f"map<{keyType.simpleString()},{valueType.simpleString()}>"

class StructField:
    def __init__(self, name, dataType, nullable=True, metadata=None):
        self.name, self.dataType, self.nullable, self.metadata = name, dataType, nullable, metadata or {}
    def simpleString(self):
        return f"{self.name}:{self.dataType.simpleString()}"
    def __repr__(self):
        return f"StructField('{self.name}', {self.dataType!r}, {self.nullable})"
    def __eq__(self, o):
        return isinstance(o, StructField) and (o.name, o.dataType, o.nullable) == (self.name, self.dataType, self.nullable)

class StructType(DataType):
    def __init__(self, fields=None):
        self.fields = list(fields or [])
    @property
    def _s(self):
        return "struct<" + ",".join(f.simpleString() for f in self.fields) + ">"
    def simpleString(self):
        return self._s
    def add(self, field, data_type=None, nullable=True, metadata=None):
        if isinstance(field, StructField):
            self.fields.append(field)
        else:
            if isinstance(data_type, str):
                data_type = type_from_string(data_type)
            self.fields.append(StructField(field, data_type, nullable, metadata))
        return self
    def fieldNames(self):
        return [f.name for f in self.fields]
    @property
    def names(self):
        return self.fieldNames()
    def __iter__(self):
        return iter(self.fields)
    def __len__(self):
        return len(self.fields)
    def __getitem__(self, k):
        if isinstance(k, int):
            return self.fields[k]
        for f in self.fields:
            if f.name == k:
                return f
        raise KeyError(f"No StructField named {k}")
    def __repr__(self):
        return "StructType([" + ", ".join(repr(f) for f in self.fields) + "])"
    def json(self):
        return json.dumps({"type": "struct", "fields": [{"name": f.name, "type": f.dataType.typeName(), "nullable": f.nullable, "metadata": f.metadata} for f in self.fields]})
    def treeString(self):
        return _tree([(f.name, f.dataType.simpleString(), f.nullable) for f in self.fields])
    def simpleString_ddl(self):
        return ", ".join(f"{f.name} {f.dataType.simpleString()}" for f in self.fields)

_SIMPLE = {"string": StringType, "int": IntegerType, "bigint": LongType, "smallint": ShortType, "tinyint": ByteType,
           "double": DoubleType, "float": FloatType, "boolean": BooleanType, "date": DateType, "timestamp": TimestampType,
           "binary": BinaryType, "void": NullType, "variant": VariantType}

def type_from_string(t):
    t = norm_type(t)
    if t in _SIMPLE:
        return _SIMPLE[t]()
    if t.startswith("decimal"):
        p, s = re.findall(r"\d+", t)
        return DecimalType(int(p), int(s))
    if t.startswith("array<"):
        return ArrayType(type_from_string(array_elem(t)))
    if t.startswith("struct<"):
        return StructType([StructField(n, type_from_string(ft)) for n, ft in struct_fields(t)])
    if t.startswith("map<"):
        k, v = split_top(t[4:-1])
        return MapType(type_from_string(k), type_from_string(v))
    return StringType()

def to_type_str(dt):
    if dt is None:
        return None
    if isinstance(dt, str):
        return norm_type(dt)
    if isinstance(dt, type) and issubclass(dt, DataType):
        dt = dt()
    return norm_type(dt.simpleString())

def parse_ddl_schema(s):
    """'id INT, nome STRING' -> [(nome, tipo)]"""
    if isinstance(s, StructType):
        return [(f.name, to_type_str(f.dataType)) for f in s.fields]
    out = []
    for part in split_top(s):
        part = part.strip()
        if not part:
            continue
        m = re.match(r"`?([^`\s:]+)`?\s*:?\s+(.+?)(\s+NOT\s+NULL)?(\s+COMMENT\s+'.*')?$", part, re.I)
        if not m:
            raise ParseException(f"Esquema DDL inválido: {part}", "PARSE_SYNTAX_ERROR")
        out.append((m.group(1), norm_type(m.group(2).strip())))
    return out

def _tree(fields, indent=" |-- "):
    lines = ["root"]
    def rec(name, t, nullable, prefix):
        lt = long_type(t)
        lines.append(f"{prefix}{name}: {lt} (nullable = {'true' if nullable else 'false'})")
        sub = prefix.replace("|-- ", "|    |-- ")
        if t and t.startswith("struct<"):
            for n, ft in struct_fields(t):
                rec(n, ft, True, sub)
        elif t and t.startswith("array<"):
            et = array_elem(t)
            lines.append(f"{sub}element: {long_type(et)} (containsNull = true)")
            if et.startswith("struct<"):
                for n, ft in struct_fields(et):
                    rec(n, ft, True, sub.replace("|-- ", "|    |-- "))
    for n, t, nl in fields:
        rec(n, t or "string", nl, indent)
    return "\n".join(lines)

class _TypesModule:
    pass

# ================================================================ Column
class Field:
    __slots__ = ("name", "iname", "dtype", "origins", "hidden", "nullable")
    def __init__(self, name, iname, dtype, origins=frozenset(), hidden=False, nullable=True):
        self.name, self.iname, self.dtype, self.origins, self.hidden, self.nullable = name, iname, dtype, frozenset(origins), hidden, nullable

    def copy(self, **kw):
        f = Field(self.name, self.iname, self.dtype, self.origins, self.hidden, self.nullable)
        for k, v in kw.items():
            setattr(f, k, v)
        return f

class Column:
    def __init__(self, f, name, agg=False, kind=None, meta=None, ref=None):
        self._f = f
        self._name = name
        self._agg = agg
        self._kind = kind
        self._meta = meta or {}
        self._ref = ref

    def _c(self, ctx):
        return self._f(ctx)

    def __repr__(self):
        return f"Column<'{self._name}'>"

    def __bool__(self):
        raise ValueError("Cannot convert column into bool: please use '&' for 'and', '|' for 'or', '~' for 'not' when building DataFrame boolean expressions.")
    __nonzero__ = __bool__

    def __iter__(self):
        raise TypeError("Column is not iterable")

    def __hash__(self):
        return id(self)

    # ---------------- operadores
    def _bin(self, other, op, name_op, rtype=None, swap=False):
        o = _to_col(other, lit_strings=True)
        a, b = (o, self) if swap else (self, o)
        def f(ctx):
            sa, ta = a._c(ctx)
            sb, tb = b._c(ctx)
            if rtype == "num":
                if op == "/":
                    return f"({sa} * 1.0 / {sb})", "double"
                if "double" in (ta, tb) or "float" in (ta, tb) or (ta or "").startswith("decimal") or (tb or "").startswith("decimal"):
                    t = "double"
                elif ta in ("date",) and op in ("+", "-"):
                    t = "date"
                else:
                    t = "bigint" if ("bigint" in (ta, tb)) else (ta if ta in ("int", "smallint", "tinyint") else ("int" if ta else None))
                    if ta is None or tb is None:
                        t = ta or tb
                if op == "%":
                    return f"({sa} % {sb})", t
                return f"({sa} {op} {sb})", t
            return f"({sa} {op} {sb})", rtype
        return Column(f, f"({a._name} {name_op} {b._name})", agg=self._agg or o._agg)

    def __add__(self, o): return self._bin(o, "+", "+", "num")
    def __radd__(self, o): return self._bin(o, "+", "+", "num", swap=True)
    def __sub__(self, o): return self._bin(o, "-", "-", "num")
    def __rsub__(self, o): return self._bin(o, "-", "-", "num", swap=True)
    def __mul__(self, o): return self._bin(o, "*", "*", "num")
    def __rmul__(self, o): return self._bin(o, "*", "*", "num", swap=True)
    def __truediv__(self, o): return self._bin(o, "/", "/", "num")
    def __rtruediv__(self, o): return self._bin(o, "/", "/", "num", swap=True)
    def __mod__(self, o): return self._bin(o, "%", "%", "num")
    def __pow__(self, o):
        return _fn("pow", [self, o], "double", name=f"POWER({self._name}, {_to_col(o)._name})")
    def __eq__(self, o): return self._bin(o, "=", "=", "boolean")
    def __ne__(self, o):
        c = self._bin(o, "!=", "=", "boolean")
        c._name = f"(NOT ({self._name} = {_to_col(o)._name}))"
        return c
    def __lt__(self, o): return self._bin(o, "<", "<", "boolean")
    def __le__(self, o): return self._bin(o, "<=", "<=", "boolean")
    def __gt__(self, o): return self._bin(o, ">", ">", "boolean")
    def __ge__(self, o): return self._bin(o, ">=", ">=", "boolean")
    def __and__(self, o): return self._bin(o, "AND", "AND", "boolean")
    def __rand__(self, o): return self._bin(o, "AND", "AND", "boolean", swap=True)
    def __or__(self, o): return self._bin(o, "OR", "OR", "boolean")
    def __ror__(self, o): return self._bin(o, "OR", "OR", "boolean", swap=True)
    def __invert__(self):
        return Column(lambda ctx: (f"(NOT {self._c(ctx)[0]})", "boolean"), f"(NOT {self._name})", agg=self._agg)
    def __neg__(self):
        return Column(lambda ctx: (f"(- {self._c(ctx)[0]})", self._c(ctx)[1]), f"negative({self._name})", agg=self._agg)

    def eqNullSafe(self, o):
        c = self._bin(o, "IS", "<=>", "boolean")
        return c

    def bitwiseAND(self, o): return self._bin(o, "&", "&", "bigint")
    def bitwiseOR(self, o): return self._bin(o, "|", "|", "bigint")

    # ---------------- métodos
    def alias(self, *names, **kw):
        name = names[0]
        c = Column(self._f, name, agg=self._agg, kind=self._kind, meta=dict(self._meta), ref=self._ref)
        c._meta["aliased"] = True
        return c
    name = alias
    def __getattr__(self, item):
        if item.startswith("_"):
            raise AttributeError(item)
        return self.getField(item)

    def cast(self, t):
        ts = to_type_str(t)
        return Column(lambda ctx: (type_cast_sql(self._c(ctx)[0], ts), ts), self._name if self._ref else f"CAST({self._name} AS {ts.upper()})", agg=self._agg, ref=None, meta={"castof": self._name})
    astype = cast
    def try_cast(self, t):
        return self.cast(t)

    def isNull(self):
        return Column(lambda ctx: (f"({self._c(ctx)[0]} IS NULL)", "boolean"), f"({self._name} IS NULL)", agg=self._agg)
    def isNotNull(self):
        return Column(lambda ctx: (f"({self._c(ctx)[0]} IS NOT NULL)", "boolean"), f"({self._name} IS NOT NULL)", agg=self._agg)
    def isNaN(self):
        return _fn("isnan", [self], "boolean")

    def isin(self, *vals):
        if len(vals) == 1 and isinstance(vals[0], (list, tuple, set)):
            vals = list(vals[0])
        cols = [_to_col(v, lit_strings=True) for v in vals]
        def f(ctx):
            s = self._c(ctx)[0]
            if not cols:
                return "0", "boolean"
            return f"({s} IN ({', '.join(c._c(ctx)[0] for c in cols)}))", "boolean"
        return Column(f, f"({self._name} IN ({', '.join(c._name for c in cols)}))")

    def between(self, lo, hi):
        return (self >= lo) & (self <= hi)

    def like(self, p):
        return Column(lambda ctx: (f"({self._c(ctx)[0]} LIKE {sql_str(p)})", "boolean"), f"{self._name} LIKE {p}")
    def ilike(self, p):
        return Column(lambda ctx: (f"ilike_fn({self._c(ctx)[0]}, {sql_str(p)})", "boolean"), f"ilike({self._name}, {p})")
    def rlike(self, p):
        return Column(lambda ctx: (f"regexp({sql_str(p)}, {self._c(ctx)[0]})", "boolean"), f"RLIKE({self._name}, {p})")
    def contains(self, o):
        return _fn("contains", [self, o], "boolean")
    def startswith(self, o):
        return _fn("startswith", [self, o], "boolean")
    def endswith(self, o):
        return _fn("endswith", [self, o], "boolean")
    def substr(self, start, length):
        return _fn("substr", [self, start, length], "string", name=f"substr({self._name}, {start}, {length})")

    def getItem(self, key):
        def f(ctx):
            s, t = self._c(ctx)
            if t and t.startswith("array<"):
                return f"element_at({s}, {int(key) + 1})", array_elem(t)
            if t and t.startswith("struct<"):
                ft = dict(struct_fields(t)).get(key)
                return f"get_json_object({s}, '$.{key}')", ft
            return f"element_at({s}, {sql_str(key) if isinstance(key, str) else int(key) + 1})", None
        return Column(f, f"{self._name}[{key}]")
    def __getitem__(self, k):
        if isinstance(k, slice):
            return self.substr(k.start, k.stop)
        return self.getItem(k)
    def getField(self, name):
        def f(ctx):
            s, t = self._c(ctx)
            ft = dict(struct_fields(t)).get(name) if t and t.startswith("struct<") else None
            return f"get_json_object({s}, '$.{name}')", ft
        return Column(f, name)
    def withField(self, name, col):
        raise AnalysisException("withField não é suportado no simulador.", "UNSUPPORTED_IN_SIMULATOR")

    def _sort(self, d, nulls):
        c = Column(self._f, self._name, agg=self._agg, kind="sort", meta={"dir": d, "nulls": nulls, "base": self})
        return c
    def asc(self): return self._sort("ASC", None)
    def desc(self): return self._sort("DESC", None)
    def asc_nulls_first(self): return self._sort("ASC", "FIRST")
    def asc_nulls_last(self): return self._sort("ASC", "LAST")
    def desc_nulls_first(self): return self._sort("DESC", "FIRST")
    def desc_nulls_last(self): return self._sort("DESC", "LAST")

    def when(self, cond, value):
        if self._kind != "case":
            raise AnalysisException("when() só pode ser aplicado em uma coluna criada por F.when().", "INVALID_WHEN")
        br = self._meta["branches"] + [(_to_col(cond), _to_col(value, lit_strings=True))]
        return _case(br, None)
    def otherwise(self, value):
        if self._kind != "case":
            raise AnalysisException("otherwise() só pode ser aplicado em uma coluna criada por F.when().", "INVALID_WHEN")
        if self._meta.get("else") is not None:
            raise AnalysisException("otherwise() já foi chamado.", "INVALID_WHEN")
        return _case(self._meta["branches"], _to_col(value, lit_strings=True))

    def over(self, window=None):
        w = window or WindowSpec()
        fn = self._meta.get("fn")
        if fn in ("collect_list", "collect_set"):
            def f(ctx):
                raise AnalysisException(f"{fn} sobre janela não é suportado no simulador.", "UNSUPPORTED_IN_SIMULATOR")
            return Column(f, self._name)
        def f(ctx):
            s, t = self._c(ctx)
            if fn in ("first", "last"):
                inner = self._meta["arg"]._c(ctx)[0]
                s = f"{'first_value' if fn == 'first' else 'last_value'}({inner})"
            return f"{s} OVER ({w._sql(ctx)})", t
        return Column(f, f"{self._name} OVER ({w._desc()})", agg=False, kind="window")

    def dropFields(self, *names):
        raise AnalysisException("dropFields não é suportado no simulador.", "UNSUPPORTED_IN_SIMULATOR")

def _case(branches, els):
    def f(ctx):
        parts, t = [], None
        for c, v in branches:
            vs, vt = v._c(ctx)
            t = t or vt
            parts.append(f"WHEN {c._c(ctx)[0]} THEN {vs}")
        e = ""
        if els is not None:
            es, et = els._c(ctx)
            t = t or et
            e = f" ELSE {es}"
        return f"(CASE {' '.join(parts)}{e} END)", t
    name = "CASE " + " ".join(f"WHEN {c._name} THEN {v._name}" for c, v in branches) + (f" ELSE {els._name}" if els is not None else "") + " END"
    agg = any(c._agg or v._agg for c, v in branches) or (els is not None and els._agg)
    return Column(f, name, agg=agg, kind="case", meta={"branches": branches, "else": els})

def _lit_sql(v):
    if v is None:
        return "NULL", "void", "NULL"
    if isinstance(v, bool):
        return ("1" if v else "0"), "boolean", ("true" if v else "false")
    if isinstance(v, int):
        return str(v), ("int" if -2**31 <= v < 2**31 else "bigint"), str(v)
    if isinstance(v, float):
        if math.isnan(v):
            return "NULL", "double", "NaN"
        return repr(v), "double", repr(v)
    if isinstance(v, datetime.datetime):
        s = v.strftime("%Y-%m-%d %H:%M:%S")
        return sql_str(s), "timestamp", f"TIMESTAMP '{s}'"
    if isinstance(v, datetime.date):
        return sql_str(v.isoformat()), "date", f"DATE '{v.isoformat()}'"
    if isinstance(v, (list, tuple)):
        return sql_str(json.dumps(list(v))), py_type_of(list(v)), "array(" + ", ".join(str(x) for x in v) + ")"
    if isinstance(v, dict):
        return sql_str(json.dumps(v)), py_type_of(v), "map(...)"
    try:
        import decimal
        if isinstance(v, decimal.Decimal):
            return str(v), "decimal(38,18)", str(v)
    except Exception:
        pass
    return sql_str(str(v)), "string", str(v)

def lit(v):
    if isinstance(v, Column):
        return v
    s, t, n = _lit_sql(v)
    return Column(lambda ctx: (s, t), n, kind="lit")

def col(name):
    if isinstance(name, Column):
        return name
    if name == "*":
        return Column(lambda ctx: ("*", None), "*", kind="star")
    if name.endswith(".*"):
        return Column(lambda ctx: ("*", None), name, kind="star", meta={"qual": name[:-2]})
    nm = name
    def f(ctx):
        return ctx._resolve(nm)
    disp = name[1:-1] if name.startswith("`") and name.endswith("`") else name.split(".")[-1] if "." in name and not name.startswith("`") else name
    return Column(f, disp, kind="ref", ref=(name, None))
column = col

def _to_col(x, lit_strings=False):
    if isinstance(x, Column):
        return x
    if isinstance(x, str) and not lit_strings:
        return col(x)
    return lit(x)

def _fn(fname, args, rtype=None, name=None):
    cols = [a if isinstance(a, Column) else lit(a) for a in args]
    def f(ctx):
        parts = [c._c(ctx) for c in cols]
        return f"{_SQLNAME.get(fname, fname)}({', '.join(p[0] for p in parts)})", rtype
    return Column(f, name or f"{fname}({', '.join(c._name for c in cols)})", agg=any(c._agg for c in cols))

_SQLNAME = {"concat": "spark_concat", "round": "spark_round", "left": "spark_left", "right": "spark_right", "first": "spark_first", "last": "spark_last"}

def _fc(fname, cols, rtype=None, keep_type=False, disp=None, agg=False, sqlname=None):
    """função com colunas (strings viram referências de coluna)."""
    cs = [_to_col(c) for c in cols]
    def f(ctx):
        parts = [c._c(ctx) for c in cs]
        t = rtype(parts) if callable(rtype) else rtype
        if keep_type and parts:
            t = parts[0][1]
        return f"{sqlname or _SQLNAME.get(fname, fname)}({', '.join(p[0] for p in parts)})", t
    name = disp or f"{fname}({', '.join(c._name for c in cs)})"
    return Column(f, name, agg=agg or any(c._agg for c in cs), meta={"fn": fname, "arg": cs[0] if cs else None})

def _fca(fname, colx, extra, rtype=None, keep_type=False, disp=None, sqlname=None):
    """função com 1 coluna + argumentos literais."""
    c = _to_col(colx)
    ex = [lit(e) if not isinstance(e, Column) else e for e in extra]
    def f(ctx):
        s, t = c._c(ctx)
        args = [s] + [e._c(ctx)[0] for e in ex]
        rt = rtype(t) if callable(rtype) else rtype
        return f"{sqlname or _SQLNAME.get(fname, fname)}({', '.join(args)})", (t if keep_type else rt)
    name = disp or f"{fname}({', '.join([c._name] + [e._name for e in ex])})"
    return Column(f, name, agg=c._agg)

def _agg(fname, colx, rtype=None, keep_type=False, disp=None, sqlname=None, distinct=False):
    c = _to_col(colx) if not (isinstance(colx, str) and colx == "*") else lit(1)
    def f(ctx):
        s, t = c._c(ctx)
        rt = rtype(t) if callable(rtype) else rtype
        return f"{sqlname or fname}({'DISTINCT ' if distinct else ''}{s})", (t if keep_type else rt)
    name = disp or f"{fname}({'DISTINCT ' if distinct else ''}{c._name})"
    return Column(f, name, agg=True, meta={"fn": fname, "arg": c, "distinct": distinct})

def _sum_type(t):
    if t in ("double", "float"):
        return "double"
    if t and t.startswith("decimal"):
        return t
    return "bigint"

class WindowSpec:
    def __init__(self, part=None, order=None, frame=None):
        self.part, self.order, self.frame = part or [], order or [], frame
    def partitionBy(self, *cols):
        cols = _flat(cols)
        return WindowSpec([_to_col(c) for c in cols], self.order, self.frame)
    def orderBy(self, *cols):
        cols = _flat(cols)
        return WindowSpec(self.part, [_to_col(c) for c in cols], self.frame)
    def rowsBetween(self, a, b):
        return WindowSpec(self.part, self.order, ("ROWS", a, b))
    def rangeBetween(self, a, b):
        return WindowSpec(self.part, self.order, ("RANGE", a, b))
    def _b(self, v, start):
        if v <= -sys.maxsize or v <= Window.unboundedPreceding:
            return "UNBOUNDED PRECEDING"
        if v >= sys.maxsize or v >= Window.unboundedFollowing:
            return "UNBOUNDED FOLLOWING"
        if v == 0:
            return "CURRENT ROW"
        return f"{abs(v)} {'PRECEDING' if v < 0 else 'FOLLOWING'}"
    def _sql(self, ctx):
        out = []
        if self.part:
            out.append("PARTITION BY " + ", ".join(c._c(ctx)[0] for c in self.part))
        if self.order:
            out.append("ORDER BY " + ", ".join(_sort_sql(c, ctx) for c in self.order))
        if self.frame:
            k, a, b = self.frame
            out.append(f"{k} BETWEEN {self._b(a, True)} AND {self._b(b, False)}")
        return " ".join(out)
    def _desc(self):
        out = []
        if self.part:
            out.append("PARTITION BY " + ", ".join(c._name for c in self.part))
        if self.order:
            out.append("ORDER BY " + ", ".join(c._name + (" DESC" if c._meta.get("dir") == "DESC" else " ASC") for c in self.order))
        return " ".join(out)

class Window:
    unboundedPreceding = -(1 << 63)
    unboundedFollowing = (1 << 63) - 1
    currentRow = 0
    @staticmethod
    def partitionBy(*cols):
        return WindowSpec().partitionBy(*cols)
    @staticmethod
    def orderBy(*cols):
        return WindowSpec().orderBy(*cols)
    @staticmethod
    def rowsBetween(a, b):
        return WindowSpec().rowsBetween(a, b)
    @staticmethod
    def rangeBetween(a, b):
        return WindowSpec().rangeBetween(a, b)

def _sort_sql(c, ctx):
    c = _to_col(c)
    s = c._c(ctx)[0]
    d = c._meta.get("dir", "ASC") if c._kind == "sort" else "ASC"
    n = c._meta.get("nulls") if c._kind == "sort" else None
    return f"{s} {d}" + (f" NULLS {n}" if n else "")

def _flat(cols):
    out = []
    for c in cols:
        if isinstance(c, (list, tuple)):
            out.extend(c)
        else:
            out.append(c)
    return out

# ================================================================ functions (F)
class F_:
    pass

F = F_()
def _reg(name):
    def deco(fn):
        setattr(F, name, staticmethod(fn) if False else fn)
        return fn
    return deco

def _expr(text):
    toks = tokenize(text)
    sig = [t for t in toks if t.k not in ("ws", "comment")]
    alias = None
    if len(sig) >= 3 and sig[-2].u == "AS" and sig[-1].k in ("id", "qid"):
        alias = ident_value(sig[-1])
        idx = toks.index(sig[-2])
        toks = toks[:idx]
    elif len(sig) >= 2 and sig[-1].k in ("id", "qid") and sig[-2].k in ("id", "qid", "num") and sig[-2].u not in KEYWORDS and sig[-1].u not in KEYWORDS and len(sig) > 2 and sig[-2].v == ")":
        pass
    body = "".join(t.v for t in toks).strip()
    is_agg = bool(re.search(r"(?i)\b(sum|avg|mean|count|min|max|collect_list|collect_set|first|last|stddev|variance|count_if|approx_count_distinct|any_value|max_by|min_by|percentile_approx|percentile|median|bool_and|bool_or|every|array_agg|string_agg|listagg|corr|covar_pop|covar_samp|stddev_samp|stddev_pop|var_samp|var_pop|mode)\s*\(", body)) and not re.search(r"(?i)\bover\s*\(", body)
    plain = re.fullmatch(r"`?[A-Za-z_][\w]*`?", body)
    def f(ctx):
        if plain:
            return ctx._resolve(body)
        cc = {fl.name.lower(): fl.dtype for fl in ctx._fields}
        sql = Rewriter(ctx._s, cc).rw(tokenize(body))
        return f"({sql})", None
    c = Column(f, alias or body.strip("`"), agg=is_agg, kind="ref" if plain else "expr", ref=(body.strip("`"), None) if plain else None)
    if alias:
        c._meta["aliased"] = True
    return c

def _install_functions():
    G = {}
    G["col"] = col
    G["column"] = col
    G["lit"] = lit
    G["expr"] = _expr
    G["when"] = lambda cond, value: _case([(_to_col(cond), _to_col(value, lit_strings=True))], None)
    G["coalesce"] = lambda *cs: _fc("coalesce", cs, lambda p: next((x[1] for x in p if x[1]), None))
    G["isnull"] = lambda c: _to_col(c).isNull()
    G["isnan"] = lambda c: _fc("isnan", [c], "boolean")
    G["nanvl"] = lambda a, b: _fc("nanvl", [a, b], "double")
    G["ifnull"] = G["nvl"] = lambda a, b: _fc("coalesce", [a, b], lambda p: p[0][1], disp=None)
    G["nullif"] = lambda a, b: _fc("nullif", [a, b], lambda p: p[0][1])
    G["greatest"] = lambda *cs: _fc("greatest", cs, lambda p: p[0][1])
    G["least"] = lambda *cs: _fc("least", cs, lambda p: p[0][1])
    # strings
    for n in ("upper", "lower", "trim", "ltrim", "rtrim", "initcap", "reverse", "md5", "sha1", "base64"):
        G[n] = (lambda nn: lambda c: _fc(nn, [c], "string"))(n)
    G["length"] = lambda c: _fc("length", [c], "int")
    G["char_length"] = G["length"]
    G["ascii"] = lambda c: _fc("ascii", [c], "int")
    G["sha2"] = lambda c, bits: _fca("sha2", c, [bits], "string")
    G["hash"] = lambda *cs: _fc("hash", cs, "int")
    G["xxhash64"] = lambda *cs: _fc("xxhash64", cs, "bigint")
    G["crc32"] = lambda c: _fc("hash", [c], "bigint")
    G["substring"] = lambda c, pos, ln: _fca("substr", c, [pos, ln], "string", disp=f"substring({_to_col(c)._name}, {pos}, {ln})")
    G["substr"] = G["substring"]
    G["concat"] = lambda *cs: _fc("concat", cs, lambda p: "array<string>" if p and (p[0][1] or "").startswith("array") else "string")
    G["concat_ws"] = lambda sep, *cs: Column(lambda ctx: (f"concat_ws({sql_str(sep)}, {', '.join(_to_col(c)._c(ctx)[0] for c in cs)})", "string"), f"concat_ws({sep}, {', '.join(_to_col(c)._name for c in cs)})")
    G["lpad"] = lambda c, n, p: _fca("lpad", c, [n, p], "string")
    G["rpad"] = lambda c, n, p: _fca("rpad", c, [n, p], "string")
    G["repeat"] = lambda c, n: _fca("repeat", c, [n], "string")
    G["regexp_replace"] = lambda c, p, r: _fca("regexp_replace", c, [p, r], "string")
    G["regexp_extract"] = lambda c, p, i: _fca("regexp_extract", c, [p, i], "string")
    G["regexp_like"] = lambda c, p: _to_col(c).rlike(p if isinstance(p, str) else p)
    G["split"] = lambda c, p, limit=-1: _fca("split", c, [p, limit], "array<string>", disp=f"split({_to_col(c)._name}, {p}, {limit})")
    G["split_part"] = lambda c, d, n: _fc("split_part", [c, d, n], "string")
    G["translate"] = lambda c, a, b: _fca("translate", c, [a, b], "string")
    G["instr"] = lambda c, s: _fca("instr", c, [s], "int")
    G["locate"] = lambda s, c, pos=1: Column(lambda ctx: (f"locate({sql_str(s)}, {_to_col(c)._c(ctx)[0]}, {pos})", "int"), f"locate({s}, {_to_col(c)._name}, {pos})")
    G["format_number"] = lambda c, d: _fca("format_number", c, [d], "string")
    G["format_string"] = lambda fmt, *cs: Column(lambda ctx: (f"printf({sql_str(fmt)}, {', '.join(_to_col(c)._c(ctx)[0] for c in cs)})", "string"), f"format_string({fmt}, ...)")
    G["left"] = lambda c, n: _fc("left", [c, n], "string")
    G["right"] = lambda c, n: _fc("right", [c, n], "string")
    G["mask"] = lambda c, *a: _fca("mask", c, list(a), "string")
    G["startswith"] = lambda c, p: _fc("startswith", [c, p], "boolean")
    G["endswith"] = lambda c, p: _fc("endswith", [c, p], "boolean")
    G["contains"] = lambda c, p: _fc("contains", [c, p], "boolean")
    # números
    G["round"] = lambda c, scale=0: _fca("round", c, [scale], keep_type=True, disp=f"round({_to_col(c)._name}, {scale})")
    G["bround"] = lambda c, scale=0: _fca("bround", c, [scale], keep_type=True)
    G["abs"] = lambda c: _fc("abs", [c], keep_type=True)
    G["ceil"] = G["ceiling"] = lambda c: _fc("ceil", [c], "bigint", disp=f"CEIL({_to_col(c)._name})")
    G["floor"] = lambda c: _fc("floor", [c], "bigint", disp=f"FLOOR({_to_col(c)._name})")
    for n in ("sqrt", "exp", "log10", "log2", "signum"):
        G[n] = (lambda nn: lambda c: _fc(nn, [c], "double"))(n)
    G["log"] = lambda a, b=None: _fc("ln", [a], "double") if b is None else _fc("log", [a, b], "double")
    G["ln"] = lambda c: _fc("ln", [c], "double")
    G["pow"] = G["power"] = lambda a, b: _fc("pow", [a, b], "double", disp=f"POWER({_to_col(a)._name}, {_to_col(b, True)._name})")
    G["rand"] = lambda seed=None: Column(lambda ctx: ("rand()", "double"), "rand()")
    G["randn"] = lambda seed=None: Column(lambda ctx: ("randn()", "double"), "randn()")
    G["monotonically_increasing_id"] = lambda: Column(lambda ctx: ("((SELECT 0) + row_number() OVER () - 1)", "bigint"), "monotonically_increasing_id()", kind="window")
    def _pid(ctx):
        fs = getattr(ctx, "_fields", [])
        if any(getattr(f, "iname", None) == "__pid" for f in fs):
            return ('"__pid"', "int")
        vis = [f for f in fs if not getattr(f, "hidden", False)]
        try:
            np_ = ctx.rdd.getNumPartitions()
        except Exception:
            np_ = 1
        if vis and np_ > 1:
            return (f"(abs(hash({qi(vis[0].iname)})) % {np_})", "int")
        return ("abs(0)", "int")
    G["spark_partition_id"] = lambda: Column(_pid, "SPARK_PARTITION_ID()")
    G["input_file_name"] = lambda: Column(lambda ctx: _input_file(ctx), "input_file_name()")
    G["uuid"] = lambda: Column(lambda ctx: ("uuid()", "string"), "uuid()")
    G["try_divide"] = lambda a, b: _fc("try_divide", [a, b], "double")
    # datas
    G["current_date"] = lambda: Column(lambda ctx: ("spark_today()", "date"), "current_date()")
    G["current_timestamp"] = G["now"] = lambda: Column(lambda ctx: ("spark_now()", "timestamp"), "current_timestamp()")
    G["current_user"] = lambda: Column(lambda ctx: ("spark_current_user()", "string"), "current_user()")
    G["to_date"] = lambda c, fmt=None: _fca("to_date", c, [fmt] if fmt else [], "date", disp=f"to_date({_to_col(c)._name})")
    G["to_timestamp"] = lambda c, fmt=None: _fca("to_timestamp", c, [fmt] if fmt else [], "timestamp", disp=f"to_timestamp({_to_col(c)._name})")
    G["date_format"] = lambda c, fmt: _fca("date_format", c, [fmt], "string")
    for n in ("year", "month", "dayofmonth", "dayofweek", "dayofyear", "hour", "minute", "second", "quarter", "weekofyear"):
        G[n] = (lambda nn: lambda c: _fc(nn, [c], "int"))(n)
    G["day"] = G["dayofmonth"]
    G["date_add"] = lambda c, n: _fca("date_add", c, [n], "date")
    G["date_sub"] = lambda c, n: _fca("date_sub", c, [n], "date")
    G["datediff"] = lambda a, b: _fc("datediff", [a, b], "int")
    G["add_months"] = lambda c, n: _fca("add_months", c, [n], "date")
    G["months_between"] = lambda a, b, r=True: _fc("months_between", [a, b], "double")
    G["last_day"] = lambda c: _fc("last_day", [c], "date")
    G["date_trunc"] = lambda fmt, c: Column(lambda ctx: (f"date_trunc({sql_str(fmt)}, {_to_col(c)._c(ctx)[0]})", "timestamp"), f"date_trunc({fmt}, {_to_col(c)._name})")
    G["trunc"] = lambda c, fmt: _fca("trunc", c, [fmt], "date")
    G["unix_timestamp"] = lambda c=None, fmt=None: (Column(lambda ctx: ("unix_timestamp()", "bigint"), "unix_timestamp()") if c is None else _fca("unix_timestamp", c, [fmt] if fmt else [], "bigint"))
    G["from_unixtime"] = lambda c, fmt="yyyy-MM-dd HH:mm:ss": _fca("from_unixtime", c, [fmt], "string")
    G["window"] = _time_window
    # arrays / json
    G["array"] = lambda *cs: _fc("array", _flat(cs), lambda p: f"array<{(p[0][1] if p and p[0][1] else 'string')}>")
    G["array_contains"] = lambda c, v: Column(lambda ctx: (f"array_contains({_to_col(c)._c(ctx)[0]}, {_lit_sql(v)[0] if not isinstance(v, Column) else v._c(ctx)[0]})", "boolean"), f"array_contains({_to_col(c)._name}, {v})")
    G["array_distinct"] = lambda c: _fc("array_distinct", [c], keep_type=True)

    def _hof(kind, c, fn, *extra):
        src = _to_col(c)
        nargs = fn.__code__.co_argcount if hasattr(fn, "__code__") else 1
        def build(ctx):
            ssql, st = src._c(ctx)
            et = array_elem(st) if st and st.startswith("array<") else "string"
            v = f"__hv{_nid()}"
            val = f"(CASE WHEN {v}.type IN ('object','array') THEN json({v}.value) WHEN {v}.type = 'true' THEN 1 WHEN {v}.type = 'false' THEN 0 ELSE {v}.value END)"
            xs = Column(lambda cx: (val, et), "x")
            args = [xs] + ([Column(lambda cx: (f"{v}.key", "int"), "i")] if nargs > 1 else [])
            body = _to_col(fn(*args))
            bsql, bt = body._c(ctx)
            je = f"json_each(CASE WHEN json_valid({ssql}) THEN {ssql} ELSE '[]' END) AS {v}"
            if kind == "transform":
                return (f"(CASE WHEN {ssql} IS NULL THEN NULL ELSE (SELECT json_group_array({bsql}) FROM {je}) END)", f"array<{bt or 'string'}>")
            if kind == "filter":
                return (f"(CASE WHEN {ssql} IS NULL THEN NULL ELSE (SELECT json_group_array({val}) FROM {je} WHERE {bsql}) END)", st)
            if kind == "exists":
                return (f"(CASE WHEN {ssql} IS NULL THEN NULL ELSE EXISTS (SELECT 1 FROM {je} WHERE {bsql}) END)", "boolean")
            return (f"(CASE WHEN {ssql} IS NULL THEN NULL ELSE NOT EXISTS (SELECT 1 FROM {je} WHERE NOT ({bsql})) END)", "boolean")
        nm = f"{kind}({src._name}, lambdafunction(...))"
        return Column(build, nm)
    G["transform"] = lambda c, f: _hof("transform", c, f)
    G["filter"] = lambda c, f: _hof("filter", c, f)
    G["exists"] = lambda c, f: _hof("exists", c, f)
    G["forall"] = lambda c, f: _hof("forall", c, f)

    def _aggregate(c, initialValue, merge, finish=None):
        src = _to_col(c)
        def build(ctx):
            ssql, st = src._c(ctx)
            et = array_elem(st) if st and st.startswith("array<") else "string"
            zsql, zt = _to_col(initialValue)._c(ctx)
            v = f"__ha{_nid()}"
            acc = Column(lambda cx: (f"{v}.acc", zt), "acc")
            x = Column(lambda cx: (f"{v}e.value", et), "x")
            msql, _ = _to_col(merge(acc, x))._c(ctx)
            je = f"json_each(CASE WHEN json_valid({ssql}) THEN {ssql} ELSE '[]' END)"
            rec = (f"(WITH RECURSIVE {v}(n, acc) AS (SELECT 0, {zsql} UNION ALL SELECT {v}.n + 1, {msql} FROM {v} JOIN (SELECT key, value FROM {je}) AS {v}e ON {v}e.key = {v}.n) "
                   f"SELECT acc FROM {v} ORDER BY n DESC LIMIT 1)")
            rec = f"(CASE WHEN {ssql} IS NULL THEN NULL ELSE {rec} END)"
            if finish is not None:
                fsql, ft = _to_col(finish(Column(lambda cx: (rec, zt), "acc")))._c(ctx)
                return fsql, ft
            return rec, zt
        return Column(build, f"aggregate({src._name}, ...)")
    G["aggregate"] = G["reduce"] = _aggregate
    G["array_join"] = lambda c, d, nr=None: _fca("array_join", c, [d] + ([nr] if nr else []), "string")
    G["array_sort"] = G["sort_array"] = lambda c, asc=True: _fc("array_sort", [c], keep_type=True)
    G["array_union"] = lambda a, b: _fc("array_union", [a, b], keep_type=True)
    G["array_max"] = lambda c: _fc("array_max", [c], lambda p: array_elem(p[0][1]) if p[0][1] else None)
    G["array_min"] = lambda c: _fc("array_min", [c], lambda p: array_elem(p[0][1]) if p[0][1] else None)
    G["array_position"] = lambda c, v: _fca("array_position", c, [v], "bigint")
    G["array_remove"] = lambda c, v: _fca("array_remove", c, [v], keep_type=True)
    G["slice"] = lambda c, s, n: _fca("slice", c, [s, n], keep_type=True)
    G["flatten"] = lambda c: _fc("flatten", [c], lambda p: array_elem(p[0][1]) if p[0][1] else None)
    G["size"] = G["array_size"] = lambda c: _fc("size", [c], "int")
    G["element_at"] = lambda c, i: _to_col(c).getItem(i - 1 if isinstance(i, int) else i)
    G["explode"] = lambda c: _explode(c, False)
    G["explode_outer"] = lambda c: _explode(c, True)
    G["posexplode"] = lambda c: _explode(c, False, pos=True)
    G["struct"] = _struct
    G["named_struct"] = lambda *a: _struct(*[a[i + 1].alias(a[i]._name if isinstance(a[i], Column) else a[i]) for i in range(0, len(a), 2)])
    G["create_map"] = lambda *a: _fc("named_struct", a, "map<string,string>")
    G["get_json_object"] = lambda c, p: _fca("get_json_object", c, [p], "string")
    G["json_tuple"] = None
    G["from_json"] = _from_json
    G["to_json"] = lambda c, options=None: _fc("to_json", [c], "string")
    G["schema_of_json"] = lambda s: lit(_schema_of_json(s))
    G["map_keys"] = lambda c: _fc("map_keys", [c], "array<string>")
    G["map_values"] = lambda c: _fc("map_values", [c], "array<string>")
    G["try_cast"] = None
    G["typeof"] = lambda c: _fc("typeof_spark", [c], "string")
    G["broadcast"] = lambda df: df._with_hint("broadcast")
    G["asc"] = lambda c: _to_col(c).asc()
    G["desc"] = lambda c: _to_col(c).desc()
    G["asc_nulls_first"] = lambda c: _to_col(c).asc_nulls_first()
    G["asc_nulls_last"] = lambda c: _to_col(c).asc_nulls_last()
    G["desc_nulls_first"] = lambda c: _to_col(c).desc_nulls_first()
    G["desc_nulls_last"] = lambda c: _to_col(c).desc_nulls_last()
    # agregações
    G["sum"] = lambda c: _agg("sum", c, _sum_type)
    G["sum_distinct"] = G["sumDistinct"] = lambda c: _agg("sum", c, _sum_type, distinct=True)
    G["avg"] = lambda c: _agg("avg", c, "double")
    G["mean"] = lambda c: _agg("avg", c, "double", disp=f"avg({_to_col(c)._name})")
    G["max"] = lambda c: _agg("max", c, keep_type=True)
    G["min"] = lambda c: _agg("min", c, keep_type=True)
    G["count"] = lambda c: _agg("count", c, "bigint", disp="count(1)" if (isinstance(c, str) and c == "*") or (isinstance(c, int)) else None)
    G["count_distinct"] = G["countDistinct"] = lambda c, *cs: (_agg("count", c, "bigint", distinct=True) if not cs else Column(lambda ctx: (f"count(DISTINCT {_to_col(c)._c(ctx)[0]} || '|' || " + " || '|' || ".join(_to_col(x)._c(ctx)[0] for x in cs) + ")", "bigint"), f"count(DISTINCT {_to_col(c)._name}, {', '.join(_to_col(x)._name for x in cs)})", agg=True))
    G["approx_count_distinct"] = lambda c, rsd=None: _agg("approx_count_distinct", c, "bigint")
    G["first"] = lambda c, ignorenulls=False: _agg("first", c, keep_type=True, sqlname="spark_first")
    G["last"] = lambda c, ignorenulls=False: _agg("last", c, keep_type=True, sqlname="spark_last")
    G["any_value"] = lambda c: _agg("any_value", c, keep_type=True)
    G["collect_list"] = lambda c: _agg("collect_list", c, lambda t: f"array<{t or 'string'}>")
    G["collect_set"] = lambda c: _agg("collect_set", c, lambda t: f"array<{t or 'string'}>")
    G["array_agg"] = G["collect_list"]
    G["stddev"] = G["stddev_samp"] = G["std"] = lambda c: _agg("stddev", c, "double", disp=f"stddev({_to_col(c)._name})")
    G["stddev_pop"] = lambda c: _agg("stddev_pop", c, "double")
    G["variance"] = G["var_samp"] = lambda c: _agg("variance", c, "double")
    G["median"] = lambda c: _agg("median", c, "double")
    G["count_if"] = lambda c: _agg("count_if", c, "bigint")
    G["bool_and"] = G["every"] = lambda c: _agg("bool_and", c, "boolean")
    G["bool_or"] = G["some"] = lambda c: _agg("bool_or", c, "boolean")
    G["max_by"] = lambda c, o: Column(lambda ctx: (f"max_by({_to_col(c)._c(ctx)[0]}, {_to_col(o)._c(ctx)[0]})", _to_col(c)._c(ctx)[1]), f"max_by({_to_col(c)._name}, {_to_col(o)._name})", agg=True)
    G["min_by"] = lambda c, o: Column(lambda ctx: (f"min_by({_to_col(c)._c(ctx)[0]}, {_to_col(o)._c(ctx)[0]})", _to_col(c)._c(ctx)[1]), f"min_by({_to_col(c)._name}, {_to_col(o)._name})", agg=True)
    G["percentile_approx"] = lambda c, p, acc=10000: Column(lambda ctx: (f"percentile_approx({_to_col(c)._c(ctx)[0]}, {p})", _to_col(c)._c(ctx)[1]), f"percentile_approx({_to_col(c)._name}, {p}, {acc})", agg=True)
    # janela
    G["row_number"] = lambda: Column(lambda ctx: ("row_number()", "int"), "row_number()")
    G["rank"] = lambda: Column(lambda ctx: ("rank()", "int"), "RANK()")
    G["dense_rank"] = lambda: Column(lambda ctx: ("dense_rank()", "int"), "DENSE_RANK()")
    G["percent_rank"] = lambda: Column(lambda ctx: ("percent_rank()", "double"), "PERCENT_RANK()")
    G["cume_dist"] = lambda: Column(lambda ctx: ("cume_dist()", "double"), "CUME_DIST()")
    G["ntile"] = lambda n: Column(lambda ctx: (f"ntile({n})", "int"), f"ntile({n})")
    G["lag"] = lambda c, offset=1, default=None: Column(lambda ctx: (f"lag({_to_col(c)._c(ctx)[0]}, {offset}, {_lit_sql(default)[0]})", _to_col(c)._c(ctx)[1]), f"lag({_to_col(c)._name}, {offset}, {default})")
    G["lead"] = lambda c, offset=1, default=None: Column(lambda ctx: (f"lead({_to_col(c)._c(ctx)[0]}, {offset}, {_lit_sql(default)[0]})", _to_col(c)._c(ctx)[1]), f"lead({_to_col(c)._name}, {offset}, {default})")
    G["udf"] = udf
    G["pandas_udf"] = pandas_udf
    G["call_function"] = lambda name, *cs: _fc(name, cs)
    for k, v in G.items():
        if v is not None:
            setattr(F, k, v)
    return G

def _input_file(ctx):
    try:
        return ctx._resolve("_metadata.file_path")[0], "string"
    except Exception:
        return "''", "string"

def _struct(*cs):
    cs = [_to_col(c) for c in _flat(cs)]
    def f(ctx):
        parts = []
        types = []
        for c in cs:
            s, t = c._c(ctx)
            n = c._name
            if t and (t.startswith("struct<") or t.startswith("array<")):
                s = f"json({s})"
            elif t == "boolean":
                s = f"json(CASE WHEN {s} THEN 'true' WHEN NOT {s} THEN 'false' END)"
            parts.append(f"{sql_str(n)}, {s}")
            types.append(f"{n}:{t or 'string'}")
        return f"json_object({', '.join(parts)})", "struct<" + ",".join(types) + ">"
    return Column(f, "struct(" + ", ".join(c._name for c in cs) + ")")

def _explode(c, outer, pos=False):
    cc = _to_col(c)
    return Column(lambda ctx: cc._c(ctx), "col", kind="explode", meta={"src": cc, "outer": outer, "pos": pos})

def _time_window(c, dur, slide=None, start=None):
    cc = _to_col(c)
    m = re.match(r"(\d+)\s*(second|minute|hour|day|week)s?", dur.strip(), re.I)
    if not m:
        raise AnalysisException(f"Duração inválida: {dur}", "INVALID_INTERVAL")
    n = int(m.group(1)) * {"second": 1, "minute": 60, "hour": 3600, "day": 86400, "week": 604800}[m.group(2).lower()]
    def f(ctx):
        s = cc._c(ctx)[0]
        st = f"from_unixtime((unix_timestamp({s}) / {n}) * {n})"
        st = f"from_unixtime(CAST(unix_timestamp({s}) / {n} AS INTEGER) * {n})"
        en = f"from_unixtime(CAST(unix_timestamp({s}) / {n} AS INTEGER) * {n} + {n})"
        return f"json_object('start', {st}, 'end', {en})", "struct<start:timestamp,end:timestamp>"
    return Column(f, "window")

def _schema_of_json(s):
    try:
        return "STRUCT<" + ", ".join(f"{k}: {(py_type_of(v) or 'string').upper()}" for k, v in json.loads(s).items()) + ">"
    except Exception:
        return "STRING"

def _from_json(c, schema, options=None):
    cc = _to_col(c)
    if isinstance(schema, StructType):
        t = norm_type(schema.simpleString())
    elif isinstance(schema, str):
        if schema.strip().upper().startswith("STRUCT<"):
            t = norm_type(schema.replace(" ", ""))
        else:
            t = "struct<" + ",".join(f"{n}:{ty}" for n, ty in parse_ddl_schema(schema)) + ">"
    else:
        t = "struct<>"
    return Column(lambda ctx: (f"(CASE WHEN json_valid({cc._c(ctx)[0]}) THEN {cc._c(ctx)[0]} END)", t), f"from_json({cc._name})")

class _UDF:
    def __init__(self, fn, rtype):
        self.fn, self.rtype = fn, to_type_str(rtype or "string")
        self.name = getattr(fn, "__name__", "udf")
        _UDF.n = getattr(_UDF, "n", 0) + 1
        self.sqlname = f"pyudf_{self.name}_{_UDF.n}"
        self._regs = set()
    def __call__(self, *cols):
        cs = [_to_col(c) for c in cols]
        u = self
        def f(ctx):
            if len(cs) not in u._regs:
                def wrap(*a):
                    try:
                        r = u.fn(*a)
                    except Exception as e:
                        raise Exception(f"[PYTHON_UDF_ERROR] {type(e).__name__}: {e}")
                    return to_sql(r)
                ctx._s.db.register(u.sqlname, len(cs), wrap)
                u._regs.add(len(cs))
            return f"{u.sqlname}({', '.join(c._c(ctx)[0] for c in cs)})", u.rtype
        return Column(f, f"{self.name}({', '.join(c._name for c in cs)})")

def udf(f=None, returnType=None):
    if f is None or isinstance(f, (str, DataType)):
        rt = f if returnType is None else returnType
        return lambda fn: _UDF(fn, rt)
    return _UDF(f, returnType)

def pandas_udf(*a, **k):
    raise AnalysisException("pandas_udf exige pandas/pyarrow, que não existem no simulador local. Use udf() comum.", "UNSUPPORTED_IN_SIMULATOR")

FUNCTIONS = _install_functions()

# ================================================================ DataFrame
_SEQ = [0]

def _nid():
    _SEQ[0] += 1
    return _SEQ[0]

_BOOL_RE = re.compile(r"^(is_member|is_account_group_member|array_contains|startswith|endswith|contains|isnull|isnotnull|exists|forall|regexp_like|rlike|ilike|like|isnan|equal_null|arrays_overlap|bool_and|bool_or|every|some|any)\(", re.I)
_CMP_RE = re.compile(r"^\(?[\w.`\"]+\)?\s*(=|==|<|>|<=|>=|!=|<>|<=>)\s*[^,]+$|^[\w.`\"]+ (IS NOT NULL|IS NULL|IN \(.*\)|LIKE .*|BETWEEN .*)$", re.I)

def _spark_name(nm):
    """converte o texto SQLite da coluna de volta para o nome que o Spark mostraria."""
    n = re.sub(r"\bspark_(\w+)\(", r"\1(", nm)
    n = re.sub(r"\biif\(", "if(", n)
    for _ in range(3):
        n = re.sub(r"getitem\(([^,()]+(?:\([^()]*\))?), ([^()]+?)\)", lambda m: f"{m.group(1)}[{m.group(2)}]" if not m.group(2).startswith("'") or "[" in m.group(1) else (f"{m.group(1)}.{m.group(2)[1:-1]}" if "[" in m.group(1) else f"{m.group(1)}[{m.group(2)}]"), n)
    n = n.replace(" * 1.0 /", " /").replace("* 1.0 /", "/")
    n = re.sub(r"\bREGEXP\b", "RLIKE", n)
    return n

class DataFrame:
    def __init__(self, sess, sql, fields, plan=None, stream=None, parent=None):
        self._id = _nid()
        self._s = sess
        self.sparkSession = sess
        self._sql = sql
        self._fields = [f.copy(origins=f.origins | {self._id}) for f in fields]
        self._plan = list(plan or [])
        self._stream = stream
        self._hint = None
        self._watermark = parent._watermark if parent is not None else None
        self._cached = parent._cached if parent is not None else False
        self._nparts = parent._nparts if parent is not None else None

    # ---------- construção
    @staticmethod
    def _from_sql(sess, sql, metas=None, plan=None):
        cols = sess.q(f"SELECT * FROM ({sql}) LIMIT 0")[0]
        types = {}
        for m in metas or []:
            for c in m.cols:
                types.setdefault(c[0].lower(), c[1])
        fields = []
        dup = len(set(cols)) != len(cols)
        for c in cols:
            nm = re.sub(r":\d+$", "", c)
            mm = re.match(r"""^get_json_object\((?:"?\w+"?\.)?"?[\w]+"?, '\$\.(?:[\w.\[\]]+\.)?(\w+(?:\[[^\]]*\])*)'\)$""", nm)
            if mm:
                nm = mm.group(1)
            nm2 = _spark_name(nm)
            t_ = types.get(nm.lower())
            if t_ is None and nm2 != nm or t_ is None:
                if _BOOL_RE.match(nm2) or _CMP_RE.match(nm2):
                    t_ = "boolean"
            fields.append(Field(nm2, c, t_))
        if dup:
            sql = f"SELECT * FROM ({sql})"
        df = DataFrame(sess, sql, fields, plan or [])
        df._metas = metas or []
        return df

    @staticmethod
    def _from_rows(sess, cols, rows, types=None):
        if not cols:
            df = DataFrame(sess, "SELECT 1 AS _ok WHERE 0", [Field("_ok", "_ok", "int", hidden=True)])
            return df
        rows = [tuple(to_sql(v) for v in r) for r in rows]
        if types is None:
            types = []
            for i in range(len(cols)):
                t = None
                for r in rows:
                    if r[i] is not None:
                        t = "bigint" if isinstance(r[i], int) and not isinstance(r[i], bool) else ("double" if isinstance(r[i], float) else "string")
                        break
                types.append(t or "string")
        tn = f"r_{sess.cat.next_id()}"
        icols = [f"c{i}" for i in range(len(cols))]
        sess.x(f"CREATE TABLE {tn} ({', '.join(f'{c} {affinity(t)}' for c, t in zip(icols, types))})")
        sess._bulk_insert(tn, icols, rows)
        sql = f"SELECT {', '.join(f'{ic} AS {qi(c)}' for ic, c in zip(icols, cols))} FROM {tn}"
        return DataFrame(sess, sql, [Field(c, c, t) for c, t in zip(cols, types)], [("LocalTableScan", ", ".join(cols))])

    def _derive(self, sql, fields, op=None, stream=None):
        d = DataFrame(self._s, sql, fields, self._plan + ([op] if op else []), stream=self._stream if stream is None else stream, parent=self)
        return d

    def _visible(self):
        return [f for f in self._fields if not f.hidden]

    def _infer_types(self):
        unk = [f for f in self._fields if f.dtype is None]
        if not unk:
            return self
        sel = ", ".join(f"typeof({qi(f.iname)})" for f in unk)
        try:
            _, rows = self._s.q(f"SELECT {sel} FROM ({self._sql}) LIMIT 200")
        except Exception:
            rows = []
        samples = None
        for i, f in enumerate(unk):
            kinds = {r[i] for r in rows}
            if "text" in kinds:
                if samples is None:
                    _, samples = self._s.q(f"SELECT {', '.join(qi(x.iname) for x in unk)} FROM ({self._sql}) LIMIT 50")
                vals = [r[i] for r in samples if r[i] is not None]
                if vals and all(re.fullmatch(r"\d{4}-\d{2}-\d{2}", str(v)) for v in vals):
                    f.dtype = "date"
                elif vals and all(re.fullmatch(r"\d{4}-\d{2}-\d{2}[ T]\d{2}:\d{2}:\d{2}(\.\d+)?", str(v)) for v in vals):
                    f.dtype = "timestamp"
                else:
                    f.dtype = "string"
            elif "real" in kinds:
                f.dtype = "double"
            elif "integer" in kinds:
                f.dtype = "bigint"
            else:
                f.dtype = "string" if kinds - {"null"} else "void"
        return self

    # ---------- resolução de colunas
    def _resolve(self, name, df_id=None, alias=None):
        raw = name
        if name.startswith("`") and name.endswith("`"):
            name = name[1:-1]
            cands = [f for f in self._fields if f.name.lower() == name.lower()]
        else:
            cands = [f for f in self._fields if f.name.lower() == name.lower()]
        if df_id is not None:
            cands = [f for f in cands if df_id in f.origins]
        if alias is not None:
            cands = [f for f in cands if ("alias:" + alias.lower()) in f.origins]
        if len(cands) == 1:
            f = cands[0]
            return self._ref_sql(f), f.dtype
        if len(cands) > 1:
            raise AnalysisException(f"[AMBIGUOUS_REFERENCE] Reference `{name}` is ambiguous, could be: [{', '.join('`' + name + '`' for _ in cands)}].", None)
        if "." in name and not raw.startswith("`"):
            head, rest = name.split(".", 1)
            if any(("alias:" + head.lower()) in f.origins for f in self._fields):
                return self._resolve(rest, df_id, alias=head)
            hf = [f for f in self._fields if f.name.lower() == head.lower()]
            if hf and (hf[0].dtype or "").startswith("struct<"):
                t = hf[0].dtype
                path = rest.split(".")
                for p in path:
                    t = dict((k.lower(), v) for k, v in struct_fields(t)).get(p.lower()) if t and t.startswith("struct<") else None
                return f"get_json_object({self._ref_sql(hf[0])}, '$.{rest}')", t
            if hf and hf[0].dtype is None:
                return f"get_json_object({self._ref_sql(hf[0])}, '$.{rest}')", None
        raise unresolved_col(name, [f.name for f in self._visible()])

    def _ref_sql(self, f):
        q = getattr(self, "_qual", None)
        if q:
            return f"{q}.{qi(f.iname)}"
        return qi(f.iname)

    def _field_of(self, c):
        """se a coluna é referência simples, devolve o Field."""
        if c._ref is None:
            return None
        name, did = c._ref
        nm = name[1:-1] if name.startswith("`") else name
        cands = [f for f in self._fields if f.name.lower() == nm.lower() and (did is None or did in f.origins)]
        if len(cands) == 1:
            return cands[0]
        if "." in nm:
            head, rest = nm.split(".", 1)
            c2 = [f for f in self._fields if f.name.lower() == rest.lower() and ("alias:" + head.lower()) in f.origins]
            if len(c2) == 1:
                return c2[0]
        return None

    def _check(self):
        self._s.q(f"SELECT * FROM ({self._sql}) LIMIT 0")
        return self

    # ---------- propriedades
    @property
    def columns(self):
        return [f.name for f in self._visible()]

    @property
    def dtypes(self):
        self._infer_types()
        return [(f.name, f.dtype) for f in self._visible()]

    @property
    def schema(self):
        self._infer_types()
        return StructType([StructField(f.name, type_from_string(f.dtype or "string"), f.nullable) for f in self._visible()])

    @property
    def isStreaming(self):
        return self._stream is not None

    @property
    def write(self):
        if self._stream is not None:
            raise AnalysisException("'write' can not be called on streaming Dataset/DataFrame. Use writeStream.", "WRITE_STREAM_NOT_ALLOWED")
        return DataFrameWriter(self)

    @property
    def writeStream(self):
        if self._stream is None:
            raise AnalysisException("'writeStream' can be called only on streaming Dataset/DataFrame.", "WRITE_STREAM_NOT_ALLOWED")
        return DataStreamWriter(self)

    @property
    def na(self):
        return _NA(self)

    @property
    def rdd(self):
        return _RDD(self)

    def __repr__(self):
        self._infer_types()
        return "DataFrame[" + ", ".join(f"{f.name}: {f.dtype}" for f in self._visible()) + "]"

    def __getattr__(self, name):
        if name.startswith("_"):
            raise AttributeError(name)
        for f in self._fields:
            if f.name == name:
                return self[name]
        raise AttributeError(f"'DataFrame' object has no attribute '{name}'")

    def __getitem__(self, item):
        if isinstance(item, str):
            if item == "*":
                return col("*")
            me = self
            did = self._id
            def f(ctx):
                return ctx._resolve(item, df_id=did)
            disp = item
            return Column(f, disp, kind="ref", ref=(item, did))
        if isinstance(item, Column):
            return self.filter(item)
        if isinstance(item, (list, tuple)):
            return self.select(*item)
        if isinstance(item, int):
            return self[self.columns[item]]
        raise TypeError(f"Tipo de índice inválido: {type(item)}")

    # ---------- transformações
    def _proj(self, cols, op_desc="Project", where=None, allow_explode=True, extra_from=""):
        sel, fields, used = [], [], {}
        agg_flags = []
        explode = None
        for c in cols:
            if c._kind == "star":
                qual = c._meta.get("qual")
                for f in self._fields:
                    if f.hidden and not qual:
                        continue
                    if qual and ("alias:" + qual.lower()) not in f.origins:
                        hf = [x for x in self._fields if x.name.lower() == qual.lower() and (x.dtype or "").startswith("struct<")]
                        if hf:
                            for n, t in struct_fields(hf[0].dtype):
                                c2 = col(f"{qual}.{n}").alias(n)
                                s, _ = c2._c(self)
                                iname = self._uniq(n, used)
                                sel.append(f"{s} AS {qi(iname)}")
                                fields.append(Field(n, iname, t))
                            break
                        continue
                    if f.hidden:
                        continue
                    iname = self._uniq(f.name, used)
                    sel.append(f"{self._ref_sql(f)} AS {qi(iname)}")
                    fields.append(f.copy(iname=iname))
                    agg_flags.append(False)
                continue
            base = c
            if c._kind == "explode":
                if explode is not None:
                    raise AnalysisException("Only one generator allowed per select clause but found 2: explode, explode.", "UNSUPPORTED_GENERATOR.MULTI_GENERATOR")
                explode = c
                src_sql, st = c._meta["src"]._c(self)
                et = array_elem(st) if st and st.startswith("array<") else ("string" if not st or not st.startswith("map<") else None)
                if st and st.startswith("map<"):
                    k, v = split_top(st[4:-1])
                    n1, n2 = ("key", "value")
                    i1, i2 = self._uniq(n1, used), self._uniq(n2, used)
                    sel.append(f"_je.key AS {qi(i1)}")
                    sel.append(f"_je.value AS {qi(i2)}")
                    fields += [Field(n1, i1, k), Field(n2, i2, v)]
                else:
                    if c._meta.get("pos"):
                        ip = self._uniq("pos", used)
                        sel.append(f"_je.key AS {qi(ip)}")
                        fields.append(Field("pos", ip, "int"))
                    nm = c._name if c._meta.get("aliased") else "col"
                    iname = self._uniq(nm, used)
                    val = "_je.value"
                    if et and (et.startswith("struct<") or et.startswith("array<")):
                        val = "CASE WHEN _je.type IN ('object','array') THEN json(_je.value) ELSE _je.value END"
                    elif et == "boolean":
                        val = "CASE _je.type WHEN 'true' THEN 1 WHEN 'false' THEN 0 END"
                    sel.append(f"{val} AS {qi(iname)}")
                    fields.append(Field(nm, iname, et))
                explode_src = src_sql
                agg_flags.append(False)
                continue
            s, t = c._c(self)
            fsrc = self._field_of(c)
            nm = c._name
            iname = self._uniq(nm, used)
            sel.append(f"{s} AS {qi(iname)}")
            if fsrc is not None:
                fields.append(fsrc.copy(name=nm, iname=iname, dtype=t if t else fsrc.dtype, hidden=False))
            else:
                fields.append(Field(nm, iname, t))
            agg_flags.append(c._agg)
        if any(agg_flags):
            for c, a in zip([x for x in cols if x._kind != "star"], agg_flags):
                if not a and c._kind not in ("lit", "window"):
                    raise AnalysisException(f"The non-aggregating expression \"{c._name}\" is based on columns which are not participating in the GROUP BY clause.\nAdd the columns or the expression to the GROUP BY, aggregate the expression, or use \"any_value({c._name})\" if you do not care which of the values within a group is returned.", "MISSING_AGGREGATION")
        frm = f"({self._sql}) AS _q"
        if explode is not None:
            own = {f.iname for f in self._fields}
            def _qual(x):
                return re.sub(r'(?<![\w.])"((?:[^"]|"")+)"', lambda m: "_q." + m.group(0) if m.group(1).replace('""', '"') in own else m.group(0), x)
            sel = [(_qual(a) + ' AS "' + b) if not a.startswith(("_je.", "CASE WHEN _je", "CASE _je")) else (a + ' AS "' + b) for a, _, b in (x.rpartition(' AS "') for x in sel)]
            explode_src = _qual(explode_src)
            jt = "LEFT JOIN" if explode._meta["outer"] else "JOIN"
            frm = f"({self._sql}) AS _q {jt} json_each(CASE WHEN json_valid({explode_src}) THEN {explode_src} ELSE '[]' END) AS _je"
            if explode._meta["outer"]:
                frm += " ON 1"
        sql = f"SELECT {', '.join(sel) if sel else 'NULL AS _empty'} FROM {frm}" + (f" WHERE {where}" if where else "")
        if not sel:
            fields = [Field("_empty", "_empty", "void", hidden=True)]
        d = self._derive(sql, fields, (op_desc, ", ".join(c._name for c in cols)))
        if any(agg_flags):
            d._plan[-1] = ("Aggregate", ", ".join(c._name for c in cols))
        d._check()
        return d

    def _uniq(self, nm, used):
        k = nm.lower()
        if k in used:
            used[k] += 1
            return f"{nm}#{used[k]}"
        used[k] = 0
        return nm

    def _all_cols(self, include_hidden=True):
        out = []
        for f in self._fields:
            if f.hidden and not include_hidden:
                continue
            out.append(f)
        return out

    def _passthrough(self, fields_override=None, extra=None, where=None, op=None):
        """SELECT de todos os campos (inclusive ocultos) + extras."""
        sel, fields, used = [], [], {}
        for f in self._fields:
            iname = self._uniq(f.name, used)
            sel.append(f"{self._ref_sql(f)} AS {qi(iname)}")
            fields.append(f.copy(iname=iname))
        sql = f"SELECT {', '.join(sel)} FROM ({self._sql}) AS _q" + (f" WHERE {where}" if where else "")
        return self._derive(sql, fields, op)

    def select(self, *cols):
        cols = [_to_col(c) for c in _flat(cols)]
        if not cols:
            return self._derive(self._sql, self._fields, None)
        return self._proj(cols)

    def selectExpr(self, *exprs):
        return self.select(*[_expr(e) for e in _flat(exprs)])

    def filter(self, cond):
        c = _expr(cond) if isinstance(cond, str) else cond
        if not isinstance(c, Column):
            raise PySparkTypeError(f"[NOT_COLUMN_OR_STR] Argument `condition` should be a Column or str, got {type(cond).__name__}.")
        if c._agg:
            raise AnalysisException(f"Aggregate/Window/Generate expressions are not valid in where clause of the query.\nExpression in where clause: [{c._name}]", "INVALID_WHERE_CONDITION")
        s, t = c._c(self)
        d = self._passthrough(where=s, op=("Filter", c._name))
        d._check()
        return d
    where = filter

    def withColumn(self, name, c):
        if not isinstance(c, Column):
            raise PySparkTypeError(f"[NOT_COLUMN] Argument `col` should be a Column, got {type(c).__name__}.")
        return self.withColumns({name: c})

    def withColumns(self, mapping):
        sel, fields, used = [], [], {}
        done = set()
        explode = None
        for f in self._fields:
            rep = [k for k in mapping if k.lower() == f.name.lower()]
            if rep:
                c = mapping[rep[0]]
                if c._kind == "explode":
                    explode = (rep[0], c)
                    continue
                s, t = c._c(self)
                iname = self._uniq(rep[0], used)
                sel.append(f"{s} AS {qi(iname)}")
                fields.append(Field(rep[0], iname, t))
                done.add(rep[0].lower())
            else:
                iname = self._uniq(f.name, used)
                sel.append(f"{self._ref_sql(f)} AS {qi(iname)}")
                fields.append(f.copy(iname=iname))
        for k, c in mapping.items():
            if k.lower() in done or any(f.name.lower() == k.lower() for f in self._fields):
                continue
            if c._agg and c._kind != "window":
                raise AnalysisException(f"[MISSING_GROUP_BY] The query does not include a GROUP BY clause. Add GROUP BY or turn it into the window functions using OVER clauses. ({c._name})", None)
            if c._kind == "explode":
                explode = (k, c)
                continue
            s, t = c._c(self)
            iname = self._uniq(k, used)
            sel.append(f"{s} AS {qi(iname)}")
            fields.append(Field(k, iname, t))
        if explode is not None:
            k, c = explode
            base = self.drop(k) if k in self.columns else self
            return base.select("*", c.alias(k))
        d = self._derive(f"SELECT {', '.join(sel)} FROM ({self._sql}) AS _q", fields, ("Project", ", ".join(mapping)))
        d._check()
        return d

    def withColumnRenamed(self, old, new):
        return self.withColumnsRenamed({old: new})

    def withColumnsRenamed(self, mapping):
        lm = {k.lower(): v for k, v in mapping.items()}
        fields = []
        for f in self._fields:
            if f.name.lower() in lm:
                fields.append(f.copy(name=lm[f.name.lower()]))
            else:
                fields.append(f)
        sel, outf, used = [], [], {}
        for f in fields:
            iname = self._uniq(f.name, used)
            sel.append(f"{qi(f.iname)} AS {qi(iname)}")
            outf.append(f.copy(iname=iname))
        return self._derive(f"SELECT {', '.join(sel)} FROM ({self._sql}) AS _q", outf, ("Project", "rename"))

    def toDF(self, *names):
        vis = self._visible()
        if len(names) != len(vis):
            raise AnalysisException(f"Number of column names ({len(names)}) does not match number of columns ({len(vis)}).", "COLUMN_COUNT_MISMATCH")
        sel = [f"{qi(f.iname)} AS {qi(n)}" for f, n in zip(vis, names)]
        return self._derive(f"SELECT {', '.join(sel)} FROM ({self._sql}) AS _q", [f.copy(name=n, iname=n) for f, n in zip(vis, names)], ("Project", "toDF"))

    def drop(self, *cols):
        names = set()
        ids = []
        for c in _flat(cols):
            if isinstance(c, str):
                names.add(c.lower())
            else:
                f = self._field_of(c)
                if f is not None:
                    ids.append(f)
        keep = [f for f in self._fields if f.name.lower() not in names and f not in ids]
        sel = [f"{qi(f.iname)} AS {qi(f.iname)}" for f in keep]
        if not sel:
            sel = ["NULL AS _empty"]
            keep = [Field("_empty", "_empty", "void", hidden=True)]
        return self._derive(f"SELECT {', '.join(sel)} FROM ({self._sql}) AS _q", keep, ("Project", "drop " + ",".join(names)))

    def alias(self, name):
        d = self._derive(self._sql, [f.copy(origins=f.origins | {"alias:" + name.lower()}) for f in self._fields], None)
        d._hint = self._hint
        return d

    def _with_hint(self, h):
        d = self._derive(self._sql, self._fields, None)
        d._hint = h
        return d

    def hint(self, name, *a):
        return self._with_hint(name.lower())

    def limit(self, n):
        return self._derive(f"SELECT * FROM ({self._sql}) LIMIT {int(n)}", self._fields, ("GlobalLimit", str(n)))

    def offset(self, n):
        return self._derive(f"SELECT * FROM ({self._sql}) LIMIT -1 OFFSET {int(n)}", self._fields, ("Offset", str(n)))

    def distinct(self):
        d = self._derive(f"SELECT DISTINCT * FROM ({self._sql})", self._fields, ("Aggregate", "distinct"))
        return d

    def dropDuplicates(self, subset=None):
        if subset is None:
            return self.distinct()
        if isinstance(subset, str):
            subset = [subset]
        keys = ", ".join(self._resolve(c)[0] for c in subset)
        cols = ", ".join(qi(f.iname) for f in self._fields)
        sql = f"SELECT {cols} FROM (SELECT *, row_number() OVER (PARTITION BY {keys}) AS __rn FROM ({self._sql})) WHERE __rn = 1"
        return self._derive(sql, self._fields, ("Aggregate", "dropDuplicates " + ",".join(subset)))
    drop_duplicates = dropDuplicates

    def dropDuplicatesWithinWatermark(self, subset=None):
        return self.dropDuplicates(subset)

    def orderBy(self, *cols, ascending=None):
        cols = [_to_col(c) for c in _flat(cols)]
        if ascending is not None:
            asc = ascending if isinstance(ascending, (list, tuple)) else [ascending] * len(cols)
            cols = [c.asc() if a else c.desc() for c, a in zip(cols, asc)]
        order = ", ".join(_sort_sql(c, self) for c in cols)
        return self._derive(f"SELECT * FROM ({self._sql}) ORDER BY {order}", self._fields, ("Sort", ", ".join(c._name + (" DESC" if c._meta.get("dir") == "DESC" else " ASC") for c in cols)))
    sort = orderBy

    def sortWithinPartitions(self, *cols, **kw):
        return self.orderBy(*cols, **kw)

    def groupBy(self, *cols):
        return GroupedData(self, [_to_col(c) for c in _flat(cols)])
    groupby = groupBy

    def rollup(self, *cols):
        return GroupedData(self, [_to_col(c) for c in _flat(cols)], kind="rollup")

    def cube(self, *cols):
        return GroupedData(self, [_to_col(c) for c in _flat(cols)], kind="cube")

    def agg(self, *exprs):
        return GroupedData(self, []).agg(*exprs)

    def _join_side(self, df, q):
        return [(f, f"{q}.{qi(f.iname)}") for f in df._fields]

    def join(self, other, on=None, how=None):
        how = (how or "inner").lower().replace("_", "")
        aliases = {"inner": "inner", "cross": "cross", "outer": "full", "full": "full", "fullouter": "full", "left": "left",
                   "leftouter": "left", "right": "right", "rightouter": "right", "leftsemi": "semi", "semi": "semi",
                   "leftanti": "anti", "anti": "anti"}
        if how not in aliases:
            raise AnalysisException(f"Unsupported join type '{how}'. Supported join types include: 'inner', 'outer', 'full', 'fullouter', 'full_outer', 'leftouter', 'left', 'left_outer', 'rightouter', 'right', 'right_outer', 'leftsemi', 'left_semi', 'semi', 'leftanti', 'left_anti', 'anti', 'cross'.", "UNSUPPORTED_JOIN_TYPE")
        jt = aliases[how]
        if self._stream is not None and other._stream is not None:
            raise AnalysisException("Joins entre dois streams (stream-stream) não são suportados no simulador; use stream-static.", "UNSUPPORTED_IN_SIMULATOR")
        L, R = self, other
        ctx = _JoinCtx(self._s, L, R)
        using = None
        if on is None:
            cond = "1"
            if jt != "cross":
                jt = "cross" if jt == "inner" else jt
        elif isinstance(on, str) or (isinstance(on, (list, tuple)) and on and all(isinstance(x, str) for x in on)):
            using = [on] if isinstance(on, str) else list(on)
            for k in using:
                ctx.check_using(k)
            cond = " AND ".join(f"{ctx.side_ref('l', k)} = {ctx.side_ref('r', k)}" for k in using)
        else:
            cs = on if isinstance(on, (list, tuple)) else [on]
            cond = " AND ".join(c._c(ctx)[0] for c in cs)
        sel, fields, used = [], [], {}
        if jt in ("semi", "anti"):
            for f in L._fields:
                iname = self._uniq(f.name, used)
                sel.append(f"_l.{qi(f.iname)} AS {qi(iname)}")
                fields.append(f.copy(iname=iname))
            ex = "EXISTS" if jt == "semi" else "NOT EXISTS"
            sql = f"SELECT {', '.join(sel)} FROM ({L._sql}) AS _l WHERE {ex} (SELECT 1 FROM ({R._sql}) AS _r WHERE {cond})"
        else:
            if using:
                for k in using:
                    lf = [f for f in L._fields if f.name.lower() == k.lower()][0]
                    rf = [f for f in R._fields if f.name.lower() == k.lower()][0]
                    expr = {"right": f"_r.{qi(rf.iname)}", "full": f"coalesce(_l.{qi(lf.iname)}, _r.{qi(rf.iname)})"}.get(jt, f"_l.{qi(lf.iname)}")
                    iname = self._uniq(lf.name, used)
                    sel.append(f"{expr} AS {qi(iname)}")
                    fields.append(lf.copy(iname=iname, origins=lf.origins | rf.origins))
            for side, D in (("_l", L), ("_r", R)):
                for f in D._fields:
                    if using and f.name.lower() in [k.lower() for k in using]:
                        continue
                    iname = self._uniq(f.name, used)
                    sel.append(f"{side}.{qi(f.iname)} AS {qi(iname)}")
                    fields.append(f.copy(iname=iname))
            jsql = {"inner": "JOIN", "cross": "CROSS JOIN", "left": "LEFT JOIN", "right": "RIGHT JOIN", "full": "FULL OUTER JOIN"}[jt]
            on_sql = "" if jt == "cross" else f" ON {cond}"
            sql = f"SELECT {', '.join(sel)} FROM ({L._sql}) AS _l {jsql} ({R._sql}) AS _r{on_sql}"
        d = DataFrame(self._s, sql, fields, self._plan + [("Join", f"{jt.title()}, {cond[:60]}", {"right": R._plan, "hint": R._hint or L._hint, "lhint": L._hint})],
                      stream=self._stream or other._stream, parent=self)
        d._check()
        return d

    def crossJoin(self, other):
        return self.join(other, how="cross")

    def _setop(self, other, op, by_name=False, allow_missing=False):
        L, R = self._visible(), other._visible()
        if by_name:
            rmap = {f.name.lower(): f for f in R}
            lnames = [f.name.lower() for f in L]
            missing = [f.name for f in L if f.name.lower() not in rmap]
            extra = [f for f in R if f.name.lower() not in lnames]
            if (missing or extra) and not allow_missing:
                raise AnalysisException(f"Cannot resolve column name \"{(missing or [extra[0].name])[0]}\" among ({', '.join(f.name for f in R)}).", "UNRESOLVED_COLUMN.WITH_SUGGESTION")
            lsel = [qi(f.iname) for f in L] + ["NULL" for _ in extra]
            rsel = [qi(rmap[f.name.lower()].iname) if f.name.lower() in rmap else "NULL" for f in L] + [qi(f.iname) for f in extra]
            fields = list(L) + [f.copy() for f in extra]
        else:
            if len(L) != len(R):
                raise AnalysisException(f"{op.split()[0]} can only be performed on inputs with the same number of columns, but the first input has {len(L)} columns and the second input has {len(R)} columns.", "NUM_COLUMNS_MISMATCH")
            lsel = [qi(f.iname) for f in L]
            rsel = [qi(f.iname) for f in R]
            fields = list(L)
        names = [f.name for f in fields]
        a = f"SELECT {', '.join(f'{x} AS {qi(n)}' for x, n in zip(lsel, names))} FROM ({self._sql})"
        b = f"SELECT {', '.join(f'{x} AS {qi(n)}' for x, n in zip(rsel, names))} FROM ({other._sql})"
        sql = f"SELECT * FROM ({a} {op} {b})"
        return DataFrame(self._s, sql, [f.copy(iname=n) for f, n in zip(fields, names)], self._plan + [("Union" if "UNION" in op else op.title(), "")], stream=self._stream or other._stream, parent=self)

    def union(self, other):
        return self._setop(other, "UNION ALL")
    unionAll = union

    def unionByName(self, other, allowMissingColumns=False):
        return self._setop(other, "UNION ALL", True, allowMissingColumns)

    def intersect(self, other):
        return self._setop(other, "INTERSECT")

    def intersectAll(self, other):
        return self._setop(other, "INTERSECT")

    def subtract(self, other):
        return self._setop(other, "EXCEPT")

    def exceptAll(self, other):
        return self._setop(other, "EXCEPT")

    def fillna(self, value, subset=None):
        self._infer_types()
        if isinstance(subset, str):
            subset = [subset]
        m = {}
        if isinstance(value, dict):
            m = {k.lower(): v for k, v in value.items()}
        sel, used = [], {}
        for f in self._fields:
            expr = qi(f.iname)
            v = None
            if isinstance(value, dict):
                v = m.get(f.name.lower())
            elif subset is None or f.name in subset:
                v = value
            if v is not None and not f.hidden:
                num = f.dtype in ("int", "bigint", "double", "float", "smallint", "tinyint") or (f.dtype or "").startswith("decimal")
                ok = (isinstance(v, bool) and f.dtype == "boolean") or (isinstance(v, (int, float)) and not isinstance(v, bool) and num) or (isinstance(v, str) and f.dtype == "string")
                if ok:
                    expr = f"coalesce({expr}, {_lit_sql(v)[0]})"
            sel.append(f"{expr} AS {qi(f.iname)}")
        return self._derive(f"SELECT {', '.join(sel)} FROM ({self._sql})", self._fields, ("Project", "fillna"))

    def dropna(self, how="any", thresh=None, subset=None):
        if isinstance(subset, str):
            subset = [subset]
        fs = [f for f in self._visible() if subset is None or f.name in subset]
        nn = " + ".join(f"({qi(f.iname)} IS NOT NULL)" for f in fs) or "0"
        if thresh is not None:
            cond = f"({nn}) >= {int(thresh)}"
        elif how == "all":
            cond = f"({nn}) > 0"
        else:
            cond = f"({nn}) = {len(fs)}"
        return self._derive(f"SELECT * FROM ({self._sql}) WHERE {cond}", self._fields, ("Filter", "dropna"))

    def replace(self, to_replace, value=None, subset=None):
        if isinstance(to_replace, dict):
            pairs = list(to_replace.items())
        elif isinstance(to_replace, (list, tuple)):
            vals = value if isinstance(value, (list, tuple)) else [value] * len(to_replace)
            pairs = list(zip(to_replace, vals))
        else:
            pairs = [(to_replace, value)]
        if isinstance(subset, str):
            subset = [subset]
        sel = []
        for f in self._fields:
            expr = qi(f.iname)
            if subset is None or f.name in subset:
                cases = " ".join(f"WHEN {expr} = {_lit_sql(a)[0]} THEN {_lit_sql(b)[0]}" for a, b in pairs)
                expr = f"(CASE {cases} ELSE {expr} END)"
            sel.append(f"{expr} AS {qi(f.iname)}")
        return self._derive(f"SELECT {', '.join(sel)} FROM ({self._sql})", self._fields, ("Project", "replace"))

    def sample(self, withReplacement=None, fraction=None, seed=None):
        if isinstance(withReplacement, float):
            fraction, withReplacement = withReplacement, False
        n = int((fraction or 0) * 10000)
        return self._derive(f"SELECT * FROM ({self._sql}) WHERE abs(random()) % 10000 < {n}", self._fields, ("Sample", str(fraction)))

    def randomSplit(self, weights, seed=None):
        tot = sum(weights)
        cols = ", ".join(qi(f.iname) for f in self._fields)
        base = f"SELECT {cols}, (abs(xxhash64({cols})) % 1000) AS __b FROM ({self._sql})"
        out, acc = [], 0
        for w in weights:
            lo, hi = int(acc / tot * 1000), int((acc + w) / tot * 1000)
            acc += w
            out.append(self._derive(f"SELECT {cols} FROM ({base}) WHERE __b >= {lo} AND __b < {hi}", self._fields, ("Sample", f"{w}")))
        return out

    def withWatermark(self, eventTime, delayThreshold):
        d = self._derive(self._sql, self._fields, ("EventTimeWatermark", f"{eventTime}, {delayThreshold}"))
        d._watermark = (eventTime, delayThreshold)
        return d

    def repartition(self, n=None, *cols):
        if not isinstance(n, int):
            cols = ((n,) if n is not None else ()) + cols
            n = None
        np_ = n if n is not None else int(self._s.conf.get("spark.sql.shuffle.partitions"))
        keys = []
        for c in cols:
            if isinstance(c, (list, tuple)):
                keys += list(c)
            else:
                keys.append(c)
        if keys:
            exprs = [_to_col(k)._c(self)[0] for k in keys][:5]
            pid = f"(abs(hash({', '.join(exprs)})) % {np_})"
            desc = f"hashpartitioning({', '.join(str(getattr(k, '_name', k)) for k in keys)}, {np_})"
        else:
            pid = f"((row_number() OVER () - 1) % {np_})"
            desc = f"RoundRobinPartitioning({np_})"
        flds = [f for f in self._fields if f.iname != "__pid"]
        sel = ", ".join(qi(f.iname) for f in flds)
        d = self._derive(f"SELECT {sel}, {pid} AS __pid FROM ({self._sql})", flds + [Field("__pid", "__pid", "int", hidden=True)], ("Exchange", desc))
        d._nparts = np_
        return d

    def repartitionByRange(self, n=None, *cols):
        return self.repartition(n)

    def coalesce(self, n):
        if any(f.iname == "__pid" for f in self._fields):
            flds = [f for f in self._fields if f.iname != "__pid"]
            sel = ", ".join(qi(f.iname) for f in flds)
            d = self._derive(f"SELECT {sel}, (__pid % {int(n)}) AS __pid FROM ({self._sql})", flds + [Field("__pid", "__pid", "int", hidden=True)], ("Coalesce", str(n)))
            d._nparts = n
            return d
        d = self._derive(self._sql, self._fields, ("Coalesce", str(n)))
        d._nparts = n
        return d

    def cache(self):
        self._cached = True
        self._plan.append(("InMemoryRelation", "StorageLevel(disk, memory, deserialized, 1 replicas)"))
        return self

    @property
    def is_cached(self):
        return bool(getattr(self, "_cached", False))

    def persist(self, storageLevel=None):
        return self.cache()

    def unpersist(self, blocking=False):
        self._cached = False
        return self

    @property
    def storageLevel(self):
        return "StorageLevel(True, True, False, True, 1)" if self._cached else "StorageLevel(False, False, False, False, 1)"

    def transform(self, func, *args, **kwargs):
        return func(self, *args, **kwargs)

    def unpivot(self, ids, values, variableColumnName, valueColumnName):
        ids = [ids] if isinstance(ids, str) else list(ids)
        values = list(values) if values is not None else [c for c in self.columns if c not in ids]
        parts = []
        for v in values:
            parts.append(self.select(*ids, lit(v if isinstance(v, str) else v._name).alias(variableColumnName), _to_col(v).alias(valueColumnName)))
        out = parts[0]
        for p in parts[1:]:
            out = out.union(p)
        return out
    melt = unpivot

    def describe(self, *cols):
        self._infer_types()
        cols = _flat(cols) or [f.name for f in self._visible() if f.dtype in ("int", "bigint", "double", "float", "string") or (f.dtype or "").startswith("decimal")]
        return self._summary(cols, ["count", "mean", "stddev", "min", "max"])

    def summary(self, *stats):
        self._infer_types()
        cols = [f.name for f in self._visible() if f.dtype in ("int", "bigint", "double", "float", "string") or (f.dtype or "").startswith("decimal")]
        return self._summary(cols, list(stats) or ["count", "mean", "stddev", "min", "25%", "50%", "75%", "max"])

    def _summary(self, cols, stats):
        rows = []
        for st in stats:
            r = [st]
            for c in cols:
                f = [x for x in self._fields if x.name == c][0]
                ref = qi(f.iname)
                num = f.dtype != "string"
                if st == "count":
                    v = self._s.q(f"SELECT count({ref}) FROM ({self._sql})")[1][0][0]
                elif st == "mean":
                    v = self._s.q(f"SELECT avg({ref}) FROM ({self._sql})")[1][0][0] if num else None
                elif st == "stddev":
                    v = self._s.q(f"SELECT stddev({ref}) FROM ({self._sql})")[1][0][0] if num else None
                elif st in ("min", "max"):
                    v = self._s.q(f"SELECT {st}({ref}) FROM ({self._sql})")[1][0][0]
                elif st.endswith("%"):
                    p = float(st[:-1]) / 100
                    v = self._s.q(f"SELECT percentile_approx({ref}, {p}) FROM ({self._sql})")[1][0][0] if num else None
                else:
                    v = None
                r.append(None if v is None else (fmt_cell(v, f.dtype if st in ("min", "max") else "double") if not isinstance(v, str) else v))
            rows.append(tuple(r))
        return DataFrame._from_rows(self._s, ["summary"] + cols, rows, ["string"] * (len(cols) + 1))

    # ---------- ações
    def _rows(self, n=None):
        self._guard_action()
        self._infer_types()
        vis = self._visible()
        sql = f"SELECT {', '.join(qi(f.iname) for f in vis)} FROM ({self._sql})" + (f" LIMIT {int(n)}" if n is not None else "")
        t0 = time.time()
        cols, rows = self._s.q(sql)
        self._s._log_job(self, time.time() - t0, len(rows))
        return vis, rows

    def _guard_action(self):
        if self._stream is not None:
            raise AnalysisException("Queries with streaming sources must be executed with writeStream.start();", "STREAMING_QUERY_WITHOUT_WRITESTREAM")

    def collect(self):
        vis, rows = self._rows()
        names = [f.name for f in vis]
        return [Row._make(names, [from_sql(v, f.dtype) for v, f in zip(r, vis)]) for r in rows]

    def take(self, n):
        vis, rows = self._rows(n)
        names = [f.name for f in vis]
        return [Row._make(names, [from_sql(v, f.dtype) for v, f in zip(r, vis)]) for r in rows]

    def head(self, n=None):
        if n is None:
            r = self.take(1)
            return r[0] if r else None
        return self.take(n)

    def first(self):
        return self.head()

    def tail(self, n):
        return self.collect()[-n:]

    def isEmpty(self):
        return len(self.take(1)) == 0

    def count(self):
        self._guard_action()
        t0 = time.time()
        n = self._s.q(f"SELECT count(*) FROM ({self._sql})")[1][0][0]
        self._s._log_job(self, time.time() - t0, 1, "count")
        return int(n)

    def toLocalIterator(self):
        return iter(self.collect())

    def foreach(self, f):
        for r in self.collect():
            f(r)

    def toPandas(self):
        try:
            import pandas as pd
        except ImportError:
            raise AnalysisException("pandas não está disponível no simulador local. Use display(df), df.show() ou df.collect().", "PANDAS_NOT_AVAILABLE")
        return pd.DataFrame([r.asDict() for r in self.collect()])

    def show(self, n=20, truncate=True, vertical=False):
        vis, rows = self._rows(n + 1)
        more = len(rows) > n
        rows = rows[:n]
        cells = [[fmt_cell(v, f.dtype) for v, f in zip(r, vis)] for r in rows]
        tr = 20 if truncate is True else (0 if truncate is False else int(truncate))
        print(show_table([f.name for f in vis], cells, more, tr, vertical))

    def printSchema(self, level=None):
        self._infer_types()
        print(_tree([(f.name, f.dtype, f.nullable) for f in self._visible()]))

    def explain(self, extended=False, mode=None):
        print(self._explain_text(extended or mode in ("extended", "formatted")))

    def _explain_text(self, extended=False):
        return explain_plan(self, extended)

    def createOrReplaceTempView(self, name):
        m = TableMeta(name.lower(), "TEMP_VIEW")
        m.temp_df = self
        self._infer_types()
        m.cols = [[f.name, f.dtype, None, True, None, None, None] for f in self._visible()]
        self._s.temp_views[name.lower()] = m

    def createTempView(self, name):
        if name.lower() in self._s.temp_views:
            raise AnalysisException(f"Cannot create the temporary view `{name}` because it already exists.", "TEMP_TABLE_OR_VIEW_ALREADY_EXISTS")
        self.createOrReplaceTempView(name)

    def createOrReplaceGlobalTempView(self, name):
        self.createOrReplaceTempView(name)

    createGlobalTempView = createOrReplaceGlobalTempView
    registerTempTable = createOrReplaceTempView

    def checkpoint(self, eager=True):
        return self

    localCheckpoint = checkpoint

    def inputFiles(self):
        return []

    def observe(self, *a, **k):
        return self

    def to(self, schema):
        cols = parse_ddl_schema(schema)
        return self.select(*[col(n).cast(t).alias(n) for n, t in cols])

    def mapInPandas(self, *a, **k):
        raise AnalysisException("mapInPandas exige pandas; não disponível no simulador.", "UNSUPPORTED_IN_SIMULATOR")


class _JoinCtx:
    """contexto de resolução para condições de join (lado esquerdo _l e direito _r)."""
    def __init__(self, sess, L, R):
        self._s = sess
        self.L, self.R = L, R
        self._fields = L._fields + R._fields

    def side_ref(self, side, k):
        D = self.L if side == "l" else self.R
        f = [x for x in D._fields if x.name.lower() == k.lower()]
        return f"_{side}.{qi(f[0].iname)}"

    def check_using(self, k):
        for D, lab in ((self.L, "left"), (self.R, "right")):
            if not any(f.name.lower() == k.lower() for f in D._fields):
                raise AnalysisException(f"USING column `{k}` cannot be resolved on the {lab} side of the join. The {lab}-side columns: [{', '.join('`' + f.name + '`' for f in D._visible())}].", "UNRESOLVED_USING_COLUMN_FOR_JOIN")

    def _resolve(self, name, df_id=None, alias=None):
        nm = name[1:-1] if name.startswith("`") else name
        cands = []
        for side, D in (("_l", self.L), ("_r", self.R)):
            for f in D._fields:
                if f.name.lower() == nm.lower() and (df_id is None or df_id in f.origins) and (alias is None or ("alias:" + alias.lower()) in f.origins):
                    cands.append((side, f))
        if len(cands) == 1:
            side, f = cands[0]
            return f"{side}.{qi(f.iname)}", f.dtype
        if len(cands) > 1:
            raise AnalysisException(f"Reference `{nm}` is ambiguous, could be: [{', '.join('`' + nm + '`' for _ in cands)}].", "AMBIGUOUS_REFERENCE")
        if "." in nm:
            head, rest = nm.split(".", 1)
            if any(("alias:" + head.lower()) in f.origins for f in self._fields):
                return self._resolve(rest, df_id, alias=head)
        raise unresolved_col(nm, [f.name for f in self._fields if not f.hidden])


class GroupedData:
    def __init__(self, df, cols, kind=None):
        self._df, self._cols, self._kind = df, cols, kind
        self._pivot = None

    def pivot(self, pivot_col, values=None):
        pc = _to_col(pivot_col)
        if values is None:
            s = pc._c(self._df)[0]
            values = [r[0] for r in self._df._s.q(f"SELECT DISTINCT {s} FROM ({self._df._sql}) ORDER BY 1")[1]]
        self._pivot = (pc, list(values))
        return self

    def agg(self, *exprs):
        if len(exprs) == 1 and isinstance(exprs[0], dict):
            exprs = [FUNCTIONS[{"mean": "avg"}.get(v, v)](k).alias(f"{v}({k})") if False else FUNCTIONS[{"mean": "avg"}.get(v, v)](k) for k, v in exprs[0].items()]
        exprs = _flat(exprs)
        for e in exprs:
            if not isinstance(e, Column):
                raise PySparkTypeError("[NOT_COLUMN] agg() espera colunas de agregação, ex.: F.sum('valor').")
            if not e._agg:
                raise AnalysisException(f"[MISSING_AGGREGATION] A expressão \"{e._name}\" não é uma agregação. Use funções como F.sum, F.count, F.avg dentro de agg().", None)
        df = self._df
        gs = [(c, c._c(df)) for c in self._cols]
        sel, fields, used = [], [], {}
        for c, (s, t) in gs:
            iname = df._uniq(c._name, used)
            sel.append(f"{s} AS {qi(iname)}")
            fsrc = df._field_of(c)
            fields.append((fsrc.copy(name=c._name, iname=iname) if fsrc else Field(c._name, iname, t)))
        if self._pivot:
            pc, vals = self._pivot
            psql = pc._c(df)[0]
            for v in vals:
                for e in exprs:
                    fn = e._meta.get("fn")
                    arg = e._meta.get("arg")
                    if not fn or arg is None:
                        raise AnalysisException("pivot no simulador suporta agregações simples (sum, avg, count, max, min).", "UNSUPPORTED_IN_SIMULATOR")
                    a_sql, a_t = arg._c(df)
                    name = str(v) if len(exprs) == 1 else f"{v}_{e._name}"
                    iname = df._uniq(name, used)
                    fnm = {"count": "count"}.get(fn, fn)
                    sel.append(f"{fnm}(CASE WHEN {psql} = {_lit_sql(v)[0]} THEN {a_sql} END) AS {qi(iname)}")
                    fields.append(Field(name, iname, "bigint" if fn == "count" else (_sum_type(a_t) if fn == "sum" else ("double" if fn == "avg" else a_t))))
        else:
            for e in exprs:
                s, t = e._c(df)
                iname = df._uniq(e._name, used)
                sel.append(f"{s} AS {qi(iname)}")
                fields.append(Field(e._name, iname, t))
        gb = ""
        if gs:
            gb = " GROUP BY " + ", ".join(s for _, (s, _) in gs)
        sql = f"SELECT {', '.join(sel)} FROM ({df._sql}) AS _q{gb}"
        if self._kind in ("rollup", "cube") and gs:
            parts = []
            keys = [s for _, (s, _) in gs]
            n = len(keys)
            if self._kind == "rollup":
                sets = [keys[:i] for i in range(n, -1, -1)]
            else:
                import itertools
                sets = [list(c) for r in range(n, -1, -1) for c in itertools.combinations(keys, r)]
            for st in sets:
                ssel = []
                for (c, (s, t)), f in zip(gs, fields):
                    ssel.append(f"{s if s in st else 'NULL'} AS {qi(f.iname)}")
                ssel += [x for x in sel[len(gs):]]
                parts.append(f"SELECT {', '.join(ssel)} FROM ({df._sql}) AS _q" + (f" GROUP BY {', '.join(st)}" if st else ""))
            sql = " UNION ALL ".join(parts)
            sql = f"SELECT * FROM ({sql})"
        d = df._derive(sql, fields, ("Aggregate", f"keys=[{', '.join(c._name for c in self._cols)}], functions=[{', '.join(e._name for e in exprs)}]"))
        d._check()
        return d

    def _num_cols(self, cols):
        self._df._infer_types()
        if cols:
            return list(cols)
        return [f.name for f in self._df._visible() if f.dtype in ("int", "bigint", "double", "float", "smallint", "tinyint") or (f.dtype or "").startswith("decimal")]

    def count(self):
        return self.agg(_agg("count", "*", "bigint", disp="count"))
    def sum(self, *cols):
        return self.agg(*[FUNCTIONS["sum"](c) for c in self._num_cols(cols)])
    def avg(self, *cols):
        return self.agg(*[FUNCTIONS["avg"](c) for c in self._num_cols(cols)])
    mean = avg
    def max(self, *cols):
        return self.agg(*[FUNCTIONS["max"](c) for c in self._num_cols(cols)])
    def min(self, *cols):
        return self.agg(*[FUNCTIONS["min"](c) for c in self._num_cols(cols)])
    def applyInPandas(self, *a, **k):
        raise AnalysisException("applyInPandas exige pandas; não disponível no simulador.", "UNSUPPORTED_IN_SIMULATOR")


class _NA:
    def __init__(self, df):
        self.df = df
    def fill(self, value, subset=None):
        return self.df.fillna(value, subset)
    def drop(self, how="any", thresh=None, subset=None):
        return self.df.dropna(how, thresh, subset)
    def replace(self, to_replace, value=None, subset=None):
        return self.df.replace(to_replace, value, subset)


class _RDD:
    def __init__(self, df):
        self.df = df
    def getNumPartitions(self):
        if self.df._nparts:
            return self.df._nparts
        if any(p[0] in ("Aggregate", "Join", "Sort") for p in self.df._plan):
            return 1 if self.df._s.conf.get("spark.sql.adaptive.enabled") == "true" else int(self.df._s.conf.get("spark.sql.shuffle.partitions"))
        return 4
    def collect(self):
        return self.df.collect()
    def count(self):
        return self.df.count()
    def map(self, f):
        return _PyRDD([f(r) for r in self.df.collect()])
    def flatMap(self, f):
        return _PyRDD([x for r in self.df.collect() for x in f(r)])
    def take(self, n):
        return self.df.take(n)

class _PyRDD:
    def __init__(self, data):
        self.data = list(data)
    def collect(self):
        return list(self.data)
    def map(self, f):
        return _PyRDD([f(x) for x in self.data])
    def filter(self, f):
        return _PyRDD([x for x in self.data if f(x)])
    def flatMap(self, f):
        return _PyRDD([y for x in self.data for y in f(x)])
    def count(self):
        return len(self.data)
    def take(self, n):
        return self.data[:n]
    def reduce(self, f):
        import functools
        return functools.reduce(f, self.data)
    def getNumPartitions(self):
        return 4
    def toDF(self, schema=None):
        from dbx_df import _SESSION
        return _SESSION[0].createDataFrame(self.data, schema)


def explain_plan(df, extended=False):
    """gera um plano físico no estilo Spark a partir das operações registradas."""
    s = df._s
    aqe = s.conf.get("spark.sql.adaptive.enabled") == "true"
    thr = int(s.conf.get("spark.sql.autoBroadcastJoinThreshold"))
    parts = s.conf.get("spark.sql.shuffle.partitions")
    lines = []
    depth = 0
    nodes = list(reversed(df._plan))
    def add(txt):
        lines.append("   " * depth + ("+- " if depth else "") + txt)
    out = []
    ind = 0
    def emit(txt):
        nonlocal ind
        out.append(("   " * (ind - 1) + "+- " if ind else "") + txt)
        ind += 1
    if aqe:
        emit("AdaptiveSparkPlan isFinalPlan=false")
    for n in nodes:
        k, d = n[0], n[1]
        if k == "Project":
            emit(f"Project [{d}]")
        elif k == "Filter":
            emit(f"Filter {d}")
        elif k == "Aggregate":
            emit(f"HashAggregate({d})")
            emit(f"Exchange hashpartitioning(..., {parts}), ENSURE_REQUIREMENTS, [plan_id=1]")
            emit(f"HashAggregate(partial, {d})")
        elif k == "Sort":
            emit(f"Sort [{d}], true, 0")
            emit(f"Exchange rangepartitioning({d}, {parts}), ENSURE_REQUIREMENTS, [plan_id=2]")
        elif k == "Join":
            meta = n[2] if len(n) > 2 else {}
            hint = meta.get("hint")
            if hint == "broadcast" or (thr > 0 and not meta.get("smj")):
                emit(f"BroadcastHashJoin {d}, BuildRight, false")
                rscan = next((x[1] for x in (meta.get("right") or []) if x[0] in ("Scan", "SQL", "LocalTableScan")), None)
                out.append("   " * (ind - 1) + ":- BroadcastExchange HashedRelationBroadcastMode(...), [plan_id=3]  <- lado direito pequeno (< autoBroadcastJoinThreshold) ou hint broadcast")
                if rscan:
                    out.append("   " * (ind - 1) + ":     +- FileScan " + rscan)
            else:
                emit(f"SortMergeJoin {d}")
                rscan = next((x[1] for x in (meta.get("right") or []) if x[0] in ("Scan", "SQL", "LocalTableScan")), None)
                if rscan:
                    out.append("   " * (ind - 1) + ":- Sort [...], false, 0")
                    out.append("   " * (ind - 1) + ":  +- Exchange hashpartitioning(..., " + str(parts) + "), ENSURE_REQUIREMENTS, [plan_id=6]")
                    out.append("   " * (ind - 1) + ":     +- FileScan " + rscan)
                emit(f"Sort [...], false, 0")
                emit(f"Exchange hashpartitioning(..., {parts}), ENSURE_REQUIREMENTS, [plan_id=4]")
        elif k == "Window":
            emit(f"Window {d}")
            emit("Sort [...], false, 0")
            emit(f"Exchange hashpartitioning(..., {parts}), ENSURE_REQUIREMENTS, [plan_id=7]" if "nada" not in d else "Exchange SinglePartition, ENSURE_REQUIREMENTS, [plan_id=7]  <- sem PARTITION BY: tudo numa partição só")
        elif k == "TakeOrderedAndProject":
            emit(f"TakeOrderedAndProject{d}")
        elif k == "GlobalLimit":
            emit(f"CollectLimit {d}")
        elif k == "Exchange":
            emit(f"Exchange {d}, REPARTITION_BY_NUM, [plan_id=5]")
        elif k == "Coalesce":
            emit(f"Coalesce {d}")
        elif k == "InMemoryRelation":
            emit(f"InMemoryTableScan  [{d}]")
        elif k in ("Scan", "SQL"):
            emit(f"{'PhotonScan' if False else 'FileScan'} {d}")
        elif k == "LocalTableScan":
            emit(f"LocalTableScan [{d}]")
        elif k == "Union":
            emit("Union")
        elif k == "EventTimeWatermark":
            emit(f"EventTimeWatermark {d}")
        else:
            emit(f"{k} {d}")
    if not nodes:
        emit("LocalTableScan")
    txt = "== Physical Plan ==\n" + "\n".join(out)
    if extended:
        txt = ("== Parsed Logical Plan ==\n" + "\n".join(f"'{n[0]} {n[1]}" for n in reversed(df._plan)) +
               "\n\n== Analyzed Logical Plan ==\n" + ", ".join(f"{f.name}: {f.dtype}" for f in df._visible()) +
               "\n\n== Optimized Logical Plan ==\n(Catalyst: predicate pushdown, column pruning, constant folding)\n\n" + txt)
    return txt

# ================================================================ leitura de arquivos
CSV_BOOL = {"true": True, "false": False}

def _infer_scalar(v):
    if v is None or v == "":
        return None
    if re.fullmatch(r"[-+]?\d+", v):
        n = int(v)
        return "int" if -2**31 <= n < 2**31 else "bigint"
    if re.fullmatch(r"[-+]?(\d+\.\d*|\.\d+|\d+)([eE][-+]?\d+)?", v):
        return "double"
    if v.lower() in CSV_BOOL:
        return "boolean"
    if re.fullmatch(r"\d{4}-\d{2}-\d{2}", v):
        return "date"
    if re.fullmatch(r"\d{4}-\d{2}-\d{2}[ T]\d{2}:\d{2}(:\d{2}(\.\d+)?)?(Z|[+-]\d{2}:?\d{2})?", v):
        return "timestamp"
    return "string"

_ORDER = {"int": 1, "bigint": 2, "double": 3}

def _merge_t(a, b):
    if a is None:
        return b
    if b is None or a == b:
        return a
    if a in _ORDER and b in _ORDER:
        return a if _ORDER[a] > _ORDER[b] else b
    if {a, b} == {"date", "timestamp"}:
        return "timestamp"
    if a.startswith("struct<") and b.startswith("struct<"):
        fa, fb = dict(struct_fields(a)), dict(struct_fields(b))
        keys = sorted(set(fa) | set(fb))
        return "struct<" + ",".join(f"{k}:{_merge_t(fa.get(k), fb.get(k)) or 'string'}" for k in keys) + ">"
    if a.startswith("array<") and b.startswith("array<"):
        return f"array<{_merge_t(array_elem(a), array_elem(b)) or 'string'}>"
    return "string"

def _json_type(v, prim_str=False):
    if v is None:
        return None
    if isinstance(v, bool):
        return "string" if prim_str else "boolean"
    if isinstance(v, int):
        return "string" if prim_str else "bigint"
    if isinstance(v, float):
        return "string" if prim_str else "double"
    if isinstance(v, str):
        return "string"
    if isinstance(v, dict):
        return "struct<" + ",".join(f"{k}:{_json_type(x, prim_str) or 'string'}" for k, x in sorted(v.items())) + ">"
    if isinstance(v, list):
        et = None
        for x in v:
            et = _merge_t(et, _json_type(x, prim_str))
        return f"array<{et or 'string'}>"
    return "string"

def _conv(v, t, strict=False):
    """converte valor bruto (str/json) para o tipo de destino; levanta ValueError se inválido."""
    if v is None:
        return None
    if isinstance(v, str) and v == "" and t != "string":
        return None
    try:
        if t in ("int", "bigint", "smallint", "tinyint"):
            if isinstance(v, bool):
                raise ValueError()
            if isinstance(v, float):
                if v != int(v):
                    raise ValueError()
                return int(v)
            return int(str(v).strip())
        if t in ("double", "float") or (t or "").startswith("decimal"):
            if isinstance(v, bool):
                raise ValueError()
            return float(v)
        if t == "boolean":
            if isinstance(v, bool):
                return 1 if v else 0
            s = str(v).strip().lower()
            if s not in CSV_BOOL:
                raise ValueError()
            return 1 if CSV_BOOL[s] else 0
        if t == "date":
            d = dbx_funcs.to_date(str(v))
            if d is None:
                raise ValueError()
            return d
        if t == "timestamp":
            d = dbx_funcs.to_timestamp(str(v).replace("Z", ""))
            if d is None:
                raise ValueError()
            return d
        if t and (t.startswith("struct<") or t.startswith("array<") or t.startswith("map<")):
            if isinstance(v, str):
                json.loads(v)
                return v
            return json.dumps(v, ensure_ascii=False)
        if isinstance(v, (dict, list)):
            return json.dumps(v, ensure_ascii=False)
        if isinstance(v, bool):
            return "true" if v else "false"
        if isinstance(v, float) and v == int(v):
            return str(v)
        return str(v)
    except (ValueError, TypeError):
        raise ValueError(f"não converte {v!r} para {t}")

def _meta_of(path):
    st = os.stat(path)
    p = fs_to_cloud(path)
    if p == path:
        p = "dbfs:" + path
    return json.dumps({"file_path": p, "file_name": os.path.basename(path), "file_size": st.st_size,
                       "file_modification_time": datetime.datetime.fromtimestamp(st.st_mtime).strftime("%Y-%m-%d %H:%M:%S"),
                       "file_block_start": 0, "file_block_length": st.st_size})

META_T = "struct<file_path:string,file_name:string,file_size:bigint,file_modification_time:timestamp,file_block_start:bigint,file_block_length:bigint>"

def parse_files(files, fmt, opts, schema=None, all_strings=False):
    """lê arquivos -> (cols[(nome,tipo)], rows[list], corrupt_col?) com valores já convertidos."""
    o = {k.lower(): v for k, v in opts.items()}
    def ob(k, d=False):
        v = o.get(k.lower())
        if v is None:
            return d
        return str(v).lower() == "true"
    mode = str(o.get("mode", "PERMISSIVE")).upper()
    corrupt = o.get("columnnameofcorruptrecord", "_corrupt_record")
    records = []  # (dict or list, meta, raw)
    header_names = None
    if fmt == "csv":
        sep = o.get("sep", o.get("delimiter", ","))
        quote = o.get("quote", '"')
        header = ob("header")
        nullv = o.get("nullvalue", "")
        comment = o.get("comment")
        for p in files:
            with open(p, encoding="utf-8", errors="replace") as fh:
                text = fh.read()
            lines = list(csv.reader(io.StringIO(text), delimiter=sep, quotechar=quote, escapechar="\\"))
            raw_lines = text.splitlines()
            if comment:
                lines = [l for l in lines if not (l and l[0].startswith(comment))]
            lines = [l for l in lines if l != []]
            if header and lines:
                if header_names is None:
                    header_names = [h.strip() for h in lines[0]]
                lines = lines[1:]
                raw_lines = raw_lines[1:]
            mt = _meta_of(p)
            for k, l in enumerate(lines):
                records.append(([None if x == nullv else x for x in l], mt, raw_lines[k] if k < len(raw_lines) else sep.join(l)))
    elif fmt == "json":
        multi = ob("multiline")
        for p in files:
            mt = _meta_of(p)
            with open(p, encoding="utf-8", errors="replace") as fh:
                text = fh.read()
            if multi:
                try:
                    d = json.loads(text)
                    for x in (d if isinstance(d, list) else [d]):
                        records.append((x, mt, None))
                except Exception:
                    records.append((None, mt, text))
            else:
                for line in text.splitlines():
                    if not line.strip():
                        continue
                    try:
                        d = json.loads(line)
                        if not isinstance(d, dict):
                            raise ValueError()
                        records.append((d, mt, None))
                    except Exception:
                        records.append((None, mt, line))
    elif fmt == "parquet":
        for p in files:
            mt = _meta_of(p)
            with open(p, encoding="utf-8", errors="replace") as fh:
                text = fh.read()
            if not text.startswith("PAR1SIM"):
                continue
            d = json.loads(text[len("PAR1SIM"):])
            names = [c[0] for c in d["schema"]]
            if schema is None:
                schema = d["schema"]
            for r in d["rows"]:
                records.append((dict(zip(names, r)), mt, None))
    elif fmt == "text":
        whole = ob("wholetext")
        for p in files:
            mt = _meta_of(p)
            with open(p, encoding="utf-8", errors="replace") as fh:
                text = fh.read()
            if whole:
                records.append(({"value": text}, mt, None))
            else:
                for line in text.splitlines():
                    records.append(({"value": line}, mt, None))
        schema = schema or [("value", "string")]
    elif fmt == "binaryfile":
        for p in files:
            st = os.stat(p)
            records.append(({"path": "dbfs:" + p, "modificationTime": datetime.datetime.fromtimestamp(st.st_mtime).strftime("%Y-%m-%d %H:%M:%S"), "length": st.st_size, "content": "<binary>"}, _meta_of(p), None))
        schema = schema or [("path", "string"), ("modificationTime", "timestamp"), ("length", "bigint"), ("content", "binary")]
    else:
        raise AnalysisException(f"Formato de arquivo não suportado no simulador: {fmt}", "UNSUPPORTED_DATA_SOURCE")

    # ---- esquema
    has_corrupt = False
    if schema is None:
        if fmt == "csv":
            n = max([len(r[0]) for r in records if r[0] is not None] + [len(header_names or [])] + [0])
            names = header_names or [f"_c{i}" for i in range(n)]
            types = []
            for i in range(len(names)):
                t = None
                if ob("inferschema") and not all_strings:
                    for r, _, _ in records:
                        if r is not None and i < len(r):
                            t = _merge_t(t, _infer_scalar(r[i]))
                types.append(t or "string")
            schema = list(zip(names, types))
        else:
            prim = ob("primitivesasstring") or all_strings
            acc = {}
            for d, _, raw in records:
                if d is None:
                    has_corrupt = True
                    continue
                for k, v in d.items():
                    acc[k] = _merge_t(acc.get(k), _json_type(v, prim))
            schema = [(k, acc[k] or "string") for k in sorted(acc)]
            if all_strings:
                schema = [(k, "string" if not (t.startswith("struct<") or t.startswith("array<")) else "string") for k, t in schema]
            if has_corrupt and mode == "PERMISSIVE":
                schema.append((corrupt, "string"))
    else:
        schema = [tuple(x) for x in schema]
    names = [n for n, _ in schema]
    has_c = corrupt in names
    rows = []
    for rec, mt, raw in records:
        if rec is None:
            if mode == "FAILFAST":
                raise SparkError(f"Malformed records are detected in record parsing. Parse Mode: FAILFAST. To process malformed records as null result, try setting the option 'mode' as 'PERMISSIVE'.\nRegistro: {raw[:120]}", "MALFORMED_RECORD_IN_PARSING")
            if mode == "DROPMALFORMED":
                continue
            rows.append([raw if n == corrupt else None for n in names] + [mt])
            continue
        out = []
        bad = False
        for i, (n, t) in enumerate(schema):
            if n == corrupt:
                out.append(None)
                continue
            if isinstance(rec, list):
                v = rec[i] if i < len(rec) else None
                if fmt == "csv" and i == 0 and len(rec) != len([x for x in names if x != corrupt]) and header_names is not None:
                    bad = True
            else:
                v = rec.get(n)
                if v is None:
                    for k in rec:
                        if k.lower() == n.lower():
                            v = rec[k]
                            break
            try:
                out.append(_conv(v, t))
            except ValueError:
                bad = True
                out.append(None)
        if bad:
            if mode == "FAILFAST":
                raise SparkError(f"Malformed records are detected in record parsing. Parse Mode: FAILFAST.\nRegistro: {raw or rec}", "MALFORMED_RECORD_IN_PARSING")
            if mode == "DROPMALFORMED":
                continue
            if has_c:
                out[names.index(corrupt)] = raw if raw is not None else json.dumps(rec, ensure_ascii=False, default=str)
        rows.append(out + [mt])
    return schema, rows


class DataFrameReader:
    def __init__(self, sess, streaming=False):
        self._s = sess
        self._fmt = None
        self._opts = {}
        self._schema = None
        self._streaming = streaming

    def format(self, f):
        self._fmt = f.lower()
        return self

    def option(self, k, v):
        self._opts[k] = "true" if v is True else ("false" if v is False else str(v))
        return self

    def options(self, **kw):
        for k, v in kw.items():
            self.option(k, v)
        return self

    def schema(self, s):
        self._schema = None if s is None else parse_ddl_schema(s)
        return self

    def _opt(self, k, d=None):
        for kk, v in self._opts.items():
            if kk.lower() == k.lower():
                return v
        return d

    def table(self, name):
        if self._streaming:
            return _stream_table(self._s, name.split(".") if isinstance(name, str) else name, self._opts)
        return self._s.table(name)

    def load(self, path=None, format=None, schema=None, **opts):
        if format:
            self.format(format)
        if schema is not None:
            self.schema(schema)
        self.options(**opts)
        fmt = self._fmt or "delta"
        if path is None:
            path = self._opt("path")
        if path is None:
            raise AnalysisException("'path' não informado para load().", "MISSING_PATH")
        if self._streaming:
            return _stream_files(self._s, path, fmt, self._opts, self._schema)
        if fmt == "delta":
            return self._s._read_delta_path(path, self._opts)
        from dbx_nb import list_files
        pat = self._opt("pathGlobFilter")
        files = list_files(self._s, path, pat, recursive=str(self._opt("recursiveFileLookup", "false")).lower() == "true" or True)
        if not files and not os.path.exists(self._s._fs(path)):
            raise AnalysisException(f"Path does not exist: {path if '://' in path else 'dbfs:' + path}.", "PATH_NOT_FOUND")
        df = self._load_files(files, path, fmt)
        return df

    def _load_files(self, files, path=None, fmt=None):
        fmt = fmt or self._fmt or "parquet"
        schema, rows = parse_files(files, fmt, self._opts, self._schema)
        return self._s._files_df(schema, rows, fmt, path or (files[0] if files else ""))

    def csv(self, path, schema=None, sep=None, header=None, inferSchema=None, **kw):
        self.format("csv")
        if schema is not None:
            self.schema(schema)
        for k, v in (("sep", sep), ("header", header), ("inferSchema", inferSchema)):
            if v is not None:
                self.option(k, v)
        self.options(**kw)
        return self.load(path)

    def json(self, path, schema=None, multiLine=None, **kw):
        self.format("json")
        if schema is not None:
            self.schema(schema)
        if multiLine is not None:
            self.option("multiLine", multiLine)
        self.options(**kw)
        return self.load(path)

    def parquet(self, *paths, **kw):
        self.format("parquet")
        self.options(**kw)
        return self.load(paths[0])

    def text(self, path, wholetext=False, **kw):
        self.format("text")
        if wholetext:
            self.option("wholetext", True)
        return self.load(path)

    def orc(self, path):
        raise AnalysisException("ORC não é suportado no simulador.", "UNSUPPORTED_DATA_SOURCE")


# ================================================================ escrita
_MODES = {"error": "error", "errorifexists": "error", "default": "error", "append": "append", "overwrite": "overwrite", "ignore": "ignore"}

class DataFrameWriter:
    def __init__(self, df):
        self._df = df
        self._fmt = None
        self._mode = None
        self._opts = {}
        self._part = []
        self._cluster = []

    def format(self, f):
        self._fmt = f.lower()
        return self

    def mode(self, m):
        if m is None:
            return self
        mm = _MODES.get(str(m).lower())
        if mm is None:
            raise AnalysisException(f"Unknown save mode: {m}. Accepted save modes are 'overwrite', 'append', 'ignore', 'error', 'errorifexists', 'default'.", "INVALID_SAVE_MODE")
        self._mode = mm
        return self

    def option(self, k, v):
        self._opts[k] = "true" if v is True else ("false" if v is False else str(v))
        return self

    def options(self, **kw):
        for k, v in kw.items():
            self.option(k, v)
        return self

    def partitionBy(self, *cols):
        self._part = [c for c in _flat(cols)]
        return self

    def clusterBy(self, *cols):
        self._cluster = [c for c in _flat(cols)]
        return self

    def bucketBy(self, *a, **k):
        return self

    def sortBy(self, *a, **k):
        return self

    def _o(self, k):
        for kk, v in self._opts.items():
            if kk.lower() == k.lower():
                return str(v).lower() == "true"
        return False

    def saveAsTable(self, name, format=None, mode=None, partitionBy=None, **options):
        if format:
            self.format(format)
        self.mode(mode)
        if partitionBy:
            self.partitionBy(partitionBy)
        self.options(**options)
        s = self._df._s
        fmt = self._fmt or "delta"
        mode = self._mode or "error"
        if fmt != "delta" and "path" not in self._opts:
            raise AnalysisException(f"Tabelas gerenciadas no Unity Catalog são Delta. Para gravar {fmt}, use .save('/Volumes/...') ou uma tabela externa com option('path', ...).", "UC_MANAGED_TABLE_FORMAT")
        parts = name.split(".") if isinstance(name, str) else name
        fqn = s.cat.qualify([p.strip("`") for p in parts])
        m = s.cat.tables.get(fqn)
        df = self._df
        df._infer_types()
        if m is not None:
            if m.kind in ("VIEW", "TEMP_VIEW"):
                raise AnalysisException(f"`{fqn}` is a view.", "EXPECT_TABLE_NOT_VIEW")
            if mode == "error":
                c, sc, t = fqn.split(".")
                raise AnalysisException(f"Cannot create table or view `{c}`.`{sc}`.`{t}` because it already exists.\nChoose a different name, drop or replace the existing object, or use mode(\"append\") / mode(\"overwrite\").", "TABLE_OR_VIEW_ALREADY_EXISTS")
            if mode == "ignore":
                return
            s.require("MODIFY", "TABLE", fqn)
            if self._part and self._part != m.partition_cols and mode == "append":
                raise AnalysisException(f"Partition columns do not match the existing table: specified [{', '.join(self._part)}], existing [{', '.join(m.partition_cols)}].", "DELTA_PARTITION_COLUMNS_MISMATCH")
            s._write_df(m, df, mode, op="WRITE", params={"mode": mode.title(), "partitionBy": json.dumps(self._part or m.partition_cols)},
                        merge_schema=self._o("mergeSchema"), overwrite_schema=self._o("overwriteSchema"))
            if mode == "overwrite" and self._o("overwriteSchema") and self._part:
                m.partition_cols = self._part
            return
        c, sc, _ = fqn.split(".")
        s._check_schema(c, sc)
        s.require("CREATE TABLE", "SCHEMA", f"{c}.{sc}")
        loc = self._opts.get("path")
        cols = [[f.name, (f.dtype if f.dtype not in (None, "void") else "string"), None, True, None, None, None] for f in df._visible()]
        m = s.new_table(fqn, cols, "EXTERNAL" if loc else "MANAGED", loc)
        m.partition_cols = list(self._part)
        m.cluster_cols = list(self._cluster)
        s._write_df(m, df, "append", op="CREATE OR REPLACE TABLE AS SELECT" if mode == "overwrite" else "CREATE TABLE AS SELECT",
                    params={"partitionBy": json.dumps(self._part), "clusterBy": json.dumps(self._cluster), "isManaged": str(not loc).lower()}, create=True)

    def insertInto(self, tableName, overwrite=None):
        s = self._df._s
        m = s.find_table(tableName.split("."))
        vis = self._df._visible()
        tcols = [c for c in m.cols if not c[4]]
        if len(vis) != len(tcols):
            raise AnalysisException(f"Cannot write to `{m.fqn}`, the reason is the number of data columns ({len(vis)}) does not match the table columns ({len(tcols)}).", "INSERT_COLUMN_ARITY_MISMATCH")
        renamed = self._df.toDF(*[c[0] for c in tcols])
        s._write_df(m, renamed, "overwrite" if (overwrite or self._mode == "overwrite") else "append", op="WRITE", params={"mode": "Overwrite" if overwrite else "Append"})

    def save(self, path=None, format=None, mode=None, partitionBy=None, **options):
        if format:
            self.format(format)
        self.mode(mode)
        if partitionBy:
            self.partitionBy(partitionBy)
        self.options(**options)
        path = path or self._opts.get("path")
        if not path:
            raise AnalysisException("save() requer um caminho.", "MISSING_PATH")
        fmt = self._fmt or "delta"
        s = self._df._s
        mode = self._mode or "error"
        if fmt == "delta":
            return s._write_delta_path(path, self._df, mode, self._part, self._o("mergeSchema"), self._o("overwriteSchema"))
        return s._write_files(path, self._df, fmt, mode, self._part, self._opts)

    def csv(self, path, mode=None, header=None, sep=None, **kw):
        self.format("csv")
        if header is not None:
            self.option("header", header)
        if sep is not None:
            self.option("sep", sep)
        return self.save(path, mode=mode, **kw)

    def json(self, path, mode=None, **kw):
        self.format("json")
        return self.save(path, mode=mode, **kw)

    def parquet(self, path, mode=None, partitionBy=None, **kw):
        self.format("parquet")
        return self.save(path, mode=mode, partitionBy=partitionBy, **kw)

    def text(self, path, mode=None):
        self.format("text")
        return self.save(path, mode=mode)


# ================================================================ streaming
class StreamingQuery:
    def __init__(self, sess, df, w, sink):
        self._s = sess
        self.id = str(uuid.uuid4())
        self.runId = str(uuid.uuid4())
        self.name = w._name
        self._df = df
        self._w = w
        self._sink = sink
        self._batch = 0
        self.isActive = True
        self._exc = None
        self.recentProgress = []
        self._status = {"message": "Initializing sources", "isDataAvailable": False, "isTriggerActive": False}
        self.trigger = w._trigger

    @property
    def lastProgress(self):
        return self.recentProgress[-1] if self.recentProgress else None

    @property
    def status(self):
        return dict(self._status)

    def awaitTermination(self, timeout=None):
        if self._exc:
            raise self._exc
        if self.isActive and timeout is None:
            print(f"(simulador) A query '{self.name or self.id[:8]}' é contínua (trigger processingTime) e continua ativa em segundo plano.\n"
                  "Novos arquivos/linhas são processados automaticamente. Use query.stop() para parar.")
        return not self.isActive

    def processAllAvailable(self):
        while self.isActive and self._s._run_batch(self):
            pass
        if self._exc:
            raise self._exc

    def stop(self):
        self.isActive = False
        self._status = {"message": "Stopped", "isDataAvailable": False, "isTriggerActive": False}

    def exception(self):
        return self._exc

    def explain(self, extended=False):
        print(explain_plan(self._df, extended))

    def __repr__(self):
        return f"<pyspark.sql.streaming.query.StreamingQuery object; id={self.id}, active={self.isActive}>"


class StreamingQueryManager:
    def __init__(self, sess):
        self._s = sess
        self._all = []

    @property
    def active(self):
        return [q for q in self._all if q.isActive]

    def get(self, id):
        for q in self._all:
            if q.id == id:
                return q
        return None

    def awaitAnyTermination(self, timeout=None):
        for q in self._all:
            if q._exc:
                raise q._exc
        return True

    def resetTerminated(self):
        pass


class DataStreamWriter:
    def __init__(self, df):
        self._df = df
        self._fmt = "delta"
        self._mode = "append"
        self._opts = {}
        self._trigger = {"processingTime": "0 seconds"}
        self._name = None
        self._fb = None
        self._part = []

    def format(self, f):
        self._fmt = f.lower()
        return self

    def outputMode(self, m):
        m = m.lower()
        if m not in ("append", "complete", "update"):
            raise AnalysisException(f"Unknown output mode {m}. Accepted output modes are 'append', 'complete', 'update'.", "STREAMING_OUTPUT_MODE.INVALID")
        self._mode = m
        return self

    def option(self, k, v):
        self._opts[k] = "true" if v is True else ("false" if v is False else str(v))
        return self

    def options(self, **kw):
        for k, v in kw.items():
            self.option(k, v)
        return self

    def partitionBy(self, *cols):
        self._part = _flat(cols)
        return self

    def clusterBy(self, *cols):
        return self

    def queryName(self, n):
        self._name = n
        return self

    def trigger(self, processingTime=None, once=None, continuous=None, availableNow=None):
        if availableNow:
            self._trigger = {"availableNow": True}
        elif once:
            self._trigger = {"once": True}
        elif continuous:
            raise AnalysisException("Trigger contínuo (continuous processing) não é suportado para este sink no Databricks.", "UNSUPPORTED_TRIGGER")
        elif processingTime:
            self._trigger = {"processingTime": processingTime}
        return self

    def foreachBatch(self, fn):
        self._fb = fn
        self._fmt = "foreachBatch"
        return self

    def foreach(self, f):
        raise AnalysisException("foreach (ForeachWriter) não é suportado no simulador; use foreachBatch.", "UNSUPPORTED_IN_SIMULATOR")

    def _ckpt(self):
        cp = self._opts.get("checkpointLocation") or self._df._s.conf.d.get("spark.sql.streaming.checkpointLocation")
        if not cp and self._fmt not in ("memory", "console"):
            raise AnalysisException("checkpointLocation must be specified either through option(\"checkpointLocation\", ...) or SparkSession.conf.set(\"spark.sql.streaming.checkpointLocation\", ...).", "CHECKPOINT_LOCATION_NOT_SPECIFIED")
        return cp or f"/tmp/checkpoints/{uuid.uuid4()}"

    def _validate(self, sink_kind):
        plan = [p[0] for p in self._df._plan]
        stateful = "Aggregate" in plan
        if stateful and self._mode == "append" and self._df._watermark is None:
            raise AnalysisException("Append output mode not supported when there are streaming aggregations on streaming DataFrames/DataSets without watermark;", "STREAMING_OUTPUT_MODE.UNSUPPORTED_OPERATION")
        if self._mode == "complete" and not stateful:
            raise AnalysisException("Complete output mode not supported when there are no streaming aggregations on streaming DataFrames/Datasets;", "STREAMING_OUTPUT_MODE.UNSUPPORTED_OPERATION")
        if self._mode == "update" and sink_kind == "delta":
            raise AnalysisException("Data source com.databricks.sql.transaction.tahoe.sources.DeltaDataSource does not support Update output mode", "STREAMING_OUTPUT_MODE.UNSUPPORTED_DATASOURCE")

    def toTable(self, tableName, format=None, outputMode=None, partitionBy=None, queryName=None, **options):
        if outputMode:
            self.outputMode(outputMode)
        if queryName:
            self._name = queryName
        self.options(**options)
        self._validate("delta")
        sink = {"kind": "table", "name": tableName, "ckpt": self._ckpt()}
        return self._df._s._start_query(self._df, self, sink)

    def start(self, path=None, format=None, outputMode=None, partitionBy=None, queryName=None, **options):
        if format:
            self.format(format)
        if outputMode:
            self.outputMode(outputMode)
        if queryName:
            self._name = queryName
        self.options(**options)
        path = path or self._opts.get("path")
        if self._fmt == "foreachBatch":
            self._validate("foreachBatch")
            sink = {"kind": "foreachBatch", "ckpt": self._ckpt()}
        elif self._fmt == "memory":
            if not self._name:
                raise AnalysisException("queryName must be specified for memory sink", "STREAMING_QUERY_NAME_REQUIRED")
            self._validate("memory")
            sink = {"kind": "memory", "ckpt": self._ckpt()}
        elif self._fmt == "console":
            self._validate("console")
            sink = {"kind": "console", "ckpt": self._ckpt()}
        elif self._fmt == "delta":
            if not path:
                raise AnalysisException("start() com formato delta exige um path (ou use toTable()).", "MISSING_PATH")
            self._validate("delta")
            sink = {"kind": "path", "path": path, "ckpt": self._ckpt()}
        else:
            raise AnalysisException(f"Sink {self._fmt} não suportado no simulador (use delta, toTable, foreachBatch, memory ou console).", "UNSUPPORTED_DATA_SOURCE")
        return self._df._s._start_query(self._df, self, sink)


def _stream_table(sess, parts, opts):
    if sess.pipe_ctx is not None:
        r = sess.pipe_ctx.stream_df(parts, opts)
        if r is not None:
            return r
    m = sess.find_table(parts)
    sess.require("SELECT", "TABLE", m.fqn)
    if m.kind == "VIEW":
        raise AnalysisException("Não é possível fazer streaming de uma view comum; use uma tabela Delta.", "UNSUPPORTED_STREAMING_SOURCE")
    ph = f"ph_{sess.cat.next_id()}"
    fields = [Field(c[0], c[0], c[1]) for c in m.cols]
    sess.x(f"CREATE TABLE {ph} ({', '.join(qi(c[0]) + ' ' + affinity(c[1]) for c in m.cols)})")
    src = {"kind": "table", "fqn": m.fqn, "ph": ph, "opts": dict(opts), "cols": [c[0] for c in m.cols]}
    return DataFrame(sess, f"SELECT {', '.join(qi(f.iname) for f in fields)} FROM {ph}", fields, [("StreamingRelation", f"delta {m.fqn}")], stream=src)

def _stream_files(sess, path, fmt, opts, schema):
    o = {k.lower(): v for k, v in opts.items()}
    autoloader = fmt == "cloudfiles"
    real = (o.get("cloudfiles.format") if autoloader else fmt) or None
    if real is None:
        raise AnalysisException("Auto Loader exige a opção cloudFiles.format (json, csv, parquet, text...).", "CF_MISSING_FORMAT")
    real = real.lower()
    if fmt == "delta":
        m = sess._path_table(path)
        if m is None:
            raise AnalysisException(f"`{path}` is not a Delta table.", "DELTA_MISSING_DELTA_TABLE")
        return _stream_table(sess, ["delta", path], opts)
    from dbx_nb import list_files
    rescued = False
    schema_loc = o.get("cloudfiles.schemalocation")
    if not schema_loc and autoloader and getattr(sess, "pipe_ctx", None) is not None:
        schema_loc = f"{sess.pipe_ctx.root}/autoloader/{sess.pipe_ctx._cur_name()}/schema"
    if schema is None:
        if autoloader:
            if not schema_loc:
                raise AnalysisException("Você precisa informar a opção cloudFiles.schemaLocation (onde o Auto Loader guarda o schema inferido e sua evolução) quando o schema não é fornecido.", "CF_SCHEMA_LOCATION_MISSING")
            schema = _al_load_schema(sess, schema_loc)
            if schema is None:
                files = list_files(sess, path)
                if not files:
                    raise AnalysisException(f"Não foi possível inferir o schema: não há arquivos em {path}. Forneça um schema ou adicione arquivos.", "CF_EMPTY_DIR_FOR_SCHEMA_INFERENCE")
                infer_types = str(o.get("cloudfiles.infercolumntypes", "false")).lower() == "true"
                popts = dict(opts)
                if real == "csv":
                    popts["inferSchema"] = "true" if infer_types else "false"
                sch, _ = parse_files(files[:50], real, popts, None, all_strings=not infer_types and real != "parquet")
                sch = [(n, t) for n, t in sch if n != "_corrupt_record"]
                hints = o.get("cloudfiles.schemahints")
                if hints:
                    hd = dict((n.lower(), t) for n, t in parse_ddl_schema(hints))
                    sch = [(n, hd.get(n.lower(), t)) for n, t in sch] + [(n, t) for n, t in parse_ddl_schema(hints) if n.lower() not in [x.lower() for x, _ in sch]]
                schema = sch
                _al_save_schema(sess, schema_loc, schema, 0)
            mode = o.get("cloudfiles.schemaevolutionmode", "addNewColumns")
            rescued = mode != "none"
        else:
            raise AnalysisException("Schema must be specified when creating a streaming source DataFrame. If some files already exist in the directory, then depending on the file format you may be able to create a static DataFrame on that directory with 'spark.read.load(directory)' and infer schema from it.", "STREAMING_SCHEMA_REQUIRED")
    else:
        if autoloader:
            rescued = str(o.get("cloudfiles.schemaevolutionmode", "none" if True else "")).lower() == "rescue" or "rescueddatacolumn" in o
    cols = [tuple(x) for x in schema if x[0] != "_rescued_data"]
    if rescued:
        cols = cols + [("_rescued_data", "string")]
    ph = f"ph_{sess.cat.next_id()}"
    sess.x(f"CREATE TABLE {ph} ({', '.join(qi(n) + ' ' + affinity(t) for n, t in cols)}, _metadata TEXT)")
    fields = [Field(n, n, t) for n, t in cols] + [Field("_metadata", "_metadata", META_T, hidden=True)]
    src = {"kind": "files", "path": path, "fmt": real, "opts": dict(opts), "autoloader": autoloader, "ph": ph,
           "cols": cols, "schema_loc": schema_loc, "rescued": rescued}
    label = f"cloudFiles [{real}] {path}" if autoloader else f"FileStreamSource[{path}]"
    return DataFrame(sess, f"SELECT {', '.join(qi(n) for n, _ in cols)}, _metadata FROM {ph}", fields, [("StreamingRelation", label)], stream=src)

def _al_load_schema(sess, loc):
    d = sess._fs(loc) + "/_schemas"
    if not os.path.isdir(d):
        return None
    vs = sorted(int(x) for x in os.listdir(d) if x.isdigit())
    if not vs:
        return None
    with open(f"{d}/{vs[-1]}") as fh:
        lines = fh.read().splitlines()
    return [tuple(x) for x in json.loads(lines[-1])]

def _al_save_schema(sess, loc, schema, v=None):
    d = sess._fs(loc) + "/_schemas"
    os.makedirs(d, exist_ok=True)
    vs = sorted(int(x) for x in os.listdir(d) if x.isdigit())
    v = (vs[-1] + 1) if vs else 0
    with open(f"{d}/{v}", "w") as fh:
        fh.write("v1\n" + json.dumps([list(x) for x in schema]))


# ================================================================ DeltaTable
class DeltaMergeBuilder:
    def __init__(self, dt, source, cond):
        self.dt, self.source, self.cond = dt, source, cond
        self.clauses = []

    def _txt(self, c):
        if c is None:
            return None
        if isinstance(c, str):
            return c
        return _col_to_spark_sql(c)

    def _sets(self, d):
        return ", ".join(f"{k} = {self._txt(v) if not isinstance(v, str) else v}" for k, v in d.items())

    def whenMatchedUpdate(self, condition=None, set=None):
        self.clauses.append(("WHEN MATCHED", condition, "UPDATE SET " + self._sets(set or {})))
        return self

    def whenMatchedUpdateAll(self, condition=None):
        self.clauses.append(("WHEN MATCHED", condition, "UPDATE SET *"))
        return self

    def whenMatchedDelete(self, condition=None):
        self.clauses.append(("WHEN MATCHED", condition, "DELETE"))
        return self

    def whenNotMatchedInsert(self, condition=None, values=None):
        ks = list((values or {}).keys())
        self.clauses.append(("WHEN NOT MATCHED", condition, f"INSERT ({', '.join(ks)}) VALUES ({', '.join(self._txt(v) if not isinstance(v, str) else v for v in values.values())})"))
        return self

    def whenNotMatchedInsertAll(self, condition=None):
        self.clauses.append(("WHEN NOT MATCHED", condition, "INSERT *"))
        return self

    def whenNotMatchedBySourceDelete(self, condition=None):
        self.clauses.append(("WHEN NOT MATCHED BY SOURCE", condition, "DELETE"))
        return self

    def whenNotMatchedBySourceUpdate(self, condition=None, set=None):
        self.clauses.append(("WHEN NOT MATCHED BY SOURCE", condition, "UPDATE SET " + self._sets(set or {})))
        return self

    def withSchemaEvolution(self):
        return self

    def execute(self):
        s = self.dt._s
        view = f"__merge_src_{s.cat.next_id()}"
        self.source.createOrReplaceTempView(view)
        salias = getattr(self.source, "_alias_name", None) or self.source._alias_hint() or "source"
        talias = self.dt._alias or "target"
        sql = f"MERGE INTO {self.dt._ref()} AS {talias} USING {view} AS {salias} ON {self._txt(self.cond)} "
        for w, c, a in self.clauses:
            sql += f"{w}{' AND ' + self._txt(c) if c is not None else ''} THEN {a} "
        try:
            return s.sql(sql)
        finally:
            s.temp_views.pop(view, None)


def _col_to_spark_sql(c):
    class RawCtx:
        _fields = []
        def _resolve(self, name, df_id=None, alias=None):
            return ".".join("`" + p + "`" for p in name.strip("`").split(".")), None
    RawCtx._s = _SESSION[0]
    return c._c(RawCtx())[0].replace(" * 1.0 /", " /")

def _df_alias_hint(self):
    for f in self._fields:
        for o in f.origins:
            if isinstance(o, str) and o.startswith("alias:"):
                return o[6:]
    return None
DataFrame._alias_hint = _df_alias_hint


class DeltaTable:
    def __init__(self, sess, m, alias=None):
        self._s = sess
        self._m = m
        self._alias = alias

    def _ref(self):
        fq = self._m.fqn
        if fq.startswith("delta.`"):
            return fq
        return ".".join(f"`{p}`" for p in fq.split("."))

    @staticmethod
    def forName(sparkSession, tableOrViewName):
        m = sparkSession.find_table(tableOrViewName.split("."))
        if m.provider != "delta" or m.kind in ("VIEW", "TEMP_VIEW"):
            raise AnalysisException(f"{tableOrViewName} is not a Delta table.", "DELTA_MISSING_DELTA_TABLE")
        return DeltaTable(sparkSession, m)

    @staticmethod
    def forPath(sparkSession, path):
        m = sparkSession._path_table(path)
        if m is None:
            raise AnalysisException(f"`{path}` is not a Delta table.", "DELTA_MISSING_DELTA_TABLE")
        return DeltaTable(sparkSession, m)

    @staticmethod
    def isDeltaTable(sparkSession, identifier):
        if identifier.startswith("/") or "://" in identifier:
            return sparkSession._path_table(identifier) is not None
        m = sparkSession.find_table(identifier.split("."), must=False)
        return m is not None and m.provider == "delta"

    @staticmethod
    def createIfNotExists(sparkSession=None):
        return _DTBuilder(sparkSession or _SESSION[0], True)

    @staticmethod
    def create(sparkSession=None):
        return _DTBuilder(sparkSession or _SESSION[0], False)

    @staticmethod
    def createOrReplace(sparkSession=None):
        return _DTBuilder(sparkSession or _SESSION[0], False, replace=True)

    def alias(self, a):
        return DeltaTable(self._s, self._m, a)

    def toDF(self):
        d = self._s.table(self._m.fqn) if not self._m.fqn.startswith("delta.`") else self._s._read_delta_path(self._m.location, {})
        return d.alias(self._alias) if self._alias else d

    def history(self, limit=None):
        return self._s.sql(f"DESCRIBE HISTORY {self._ref()}" + (f" LIMIT {limit}" if limit else ""))

    def detail(self):
        return self._s.sql(f"DESCRIBE DETAIL {self._ref()}")

    def vacuum(self, retentionHours=None):
        return self._s.sql(f"VACUUM {self._ref()}" + (f" RETAIN {retentionHours} HOURS" if retentionHours is not None else ""))

    def optimize(self):
        dt = self
        class _O:
            def where(self, cond):
                self.cond = cond
                return self
            def executeCompaction(self):
                return dt._s.sql(f"OPTIMIZE {dt._ref()}")
            def executeZOrderBy(self, *cols):
                return dt._s.sql(f"OPTIMIZE {dt._ref()} ZORDER BY ({', '.join(_flat(cols))})")
        return _O()

    def restoreToVersion(self, v):
        return self._s.sql(f"RESTORE TABLE {self._ref()} TO VERSION AS OF {int(v)}")

    def restoreToTimestamp(self, ts):
        return self._s.sql(f"RESTORE TABLE {self._ref()} TO TIMESTAMP AS OF '{ts}'")

    def delete(self, condition=None):
        c = condition if isinstance(condition, str) or condition is None else _col_to_spark_sql(condition)
        self._s.sql(f"DELETE FROM {self._ref()}" + (f" WHERE {c}" if c else ""))

    def update(self, condition=None, set=None):
        if set is None and isinstance(condition, dict):
            set, condition = condition, None
        c = condition if isinstance(condition, str) or condition is None else _col_to_spark_sql(condition)
        sets = ", ".join(f"{k} = {v if isinstance(v, str) else _col_to_spark_sql(v)}" for k, v in (set or {}).items())
        self._s.sql(f"UPDATE {self._ref()} SET {sets}" + (f" WHERE {c}" if c else ""))

    def merge(self, source, condition):
        return DeltaMergeBuilder(self, source, condition)

    def upgradeTableProtocol(self, r, w):
        pass


class _DTBuilder:
    def __init__(self, s, ine, replace=False):
        self.s, self.ine, self.replace = s, ine, replace
        self.name = None
        self.cols = []
        self.part = []
        self.props = {}
        self.cm = None
        self.loc = None
    def tableName(self, n):
        self.name = n
        return self
    def addColumn(self, name, dataType, nullable=True, generatedAlwaysAs=None, comment=None):
        t = to_type_str(dataType) if not isinstance(dataType, str) else norm_type(dataType)
        d = f"{name} {t}" + ("" if nullable else " NOT NULL") + (f" GENERATED ALWAYS AS ({generatedAlwaysAs})" if generatedAlwaysAs else "") + (f" COMMENT '{comment}'" if comment else "")
        self.cols.append(d)
        return self
    def addColumns(self, schema):
        for f in schema.fields:
            self.addColumn(f.name, f.dataType, f.nullable)
        return self
    def partitionedBy(self, *c):
        self.part = _flat(c)
        return self
    def clusterBy(self, *c):
        self.cl = _flat(c)
        return self
    def property(self, k, v):
        self.props[k] = v
        return self
    def comment(self, c):
        self.cm = c
        return self
    def location(self, l):
        self.loc = l
        return self
    def execute(self):
        sql = f"CREATE {'OR REPLACE ' if self.replace else ''}TABLE {'IF NOT EXISTS ' if self.ine else ''}{self.name} ({', '.join(self.cols)}) USING DELTA"
        if self.part:
            sql += f" PARTITIONED BY ({', '.join(self.part)})"
        if getattr(self, "cl", None):
            sql += f" CLUSTER BY ({', '.join(self.cl)})"
        if self.loc:
            sql += f" LOCATION '{self.loc}'"
        if self.cm:
            sql += f" COMMENT '{self.cm}'"
        if self.props:
            sql += " TBLPROPERTIES (" + ", ".join(f"'{k}' = '{v}'" for k, v in self.props.items()) + ")"
        self.s.sql(sql)
        return DeltaTable.forName(self.s, self.name)

# ================================================================ SparkSession
_SESSION = [None]

class _SparkContext:
    def __init__(self, s):
        self._s = s
        self.defaultParallelism = 8
        self.version = "3.5.2"
        self.appName = "Databricks Shell"
        self.applicationId = "app-20261207000000-0000"
        self.master = "local[8]"
    def setLogLevel(self, lvl):
        pass
    def parallelize(self, data, numSlices=None):
        return _PyRDD(data)
    def getConf(self):
        return self._s.conf
    @property
    def uiWebUrl(self):
        return "(Spark UI simulada: aba 'Spark UI' do app)"


class CatalogAPI:
    def __init__(self, s):
        self._s = s
    def currentCatalog(self):
        return self._s.cat.current_catalog
    def setCurrentCatalog(self, n):
        self._s.sql(f"USE CATALOG {n}")
    def currentDatabase(self):
        return self._s.cat.current_schema
    def setCurrentDatabase(self, n):
        self._s.sql(f"USE SCHEMA {n}")
    def listCatalogs(self):
        return [Row(name=c, description=v.get("comment")) for c, v in sorted(self._s.cat.catalogs.items())]
    def listDatabases(self, pattern=None):
        c = self._s.cat.current_catalog
        return [Row(name=n, catalog=c, description=v.get("comment"), locationUri=v.get("location")) for n, v in sorted(self._s.cat.catalogs[c]["schemas"].items())]
    def listTables(self, dbName=None, pattern=None):
        c, sc = self._s.cat.current_catalog, self._s.cat.current_schema
        if dbName:
            p = dbName.split(".")
            c, sc = (p if len(p) == 2 else (c, p[0]))
        out = []
        for t in sorted(self._s.cat.tables.values(), key=lambda x: x.fqn):
            cc, ss, n = t.fqn.split(".")
            if cc == c and ss == sc:
                out.append(Row(name=n, catalog=c, namespace=[sc], description=t.comment, tableType=t.kind, isTemporary=False))
        for n in self._s.temp_views:
            out.append(Row(name=n, catalog=None, namespace=[], description=None, tableType="TEMPORARY", isTemporary=True))
        return out
    def listColumns(self, tableName, dbName=None):
        m = self._s.find_table(tableName.split("."))
        return [Row(name=c[0], description=c[2], dataType=c[1], nullable=c[3] is not False, isPartition=c[0] in m.partition_cols, isBucket=False) for c in m.cols]
    def tableExists(self, tableName, dbName=None):
        parts = tableName.split(".") if dbName is None else [dbName, tableName]
        return self._s.find_table(parts, must=False) is not None
    def databaseExists(self, dbName):
        p = dbName.split(".")
        c, sc = (p if len(p) == 2 else (self._s.cat.current_catalog, p[0]))
        return self._s.cat.schema_exists(c, sc)
    def dropTempView(self, n):
        return self._s.temp_views.pop(n.lower(), None) is not None
    def dropGlobalTempView(self, n):
        return self.dropTempView(n)
    def refreshTable(self, n):
        self._s.sql(f"REFRESH TABLE {n}")
    def clearCache(self):
        pass
    def isCached(self, n):
        return False
    def cacheTable(self, n):
        pass
    def uncacheTable(self, n):
        pass


class _Builder:
    def appName(self, n):
        return self
    def config(self, *a, **k):
        if len(a) == 2 and _SESSION[0]:
            _SESSION[0].conf.set(a[0], a[1])
        return self
    def master(self, m):
        return self
    def enableHiveSupport(self):
        return self
    def getOrCreate(self):
        return _SESSION[0]
    def remote(self, *a):
        return self


class SparkSession(SqlEngine):
    builder = _Builder()

    def __init__(self):
        self._init_sql()
        self.catalog = CatalogAPI(self)
        self.sparkContext = _SparkContext(self)
        self.version = "3.5.2"
        self.streams = StreamingQueryManager(self)
        self.jobs = []
        _SESSION[0] = self

    @staticmethod
    def getActiveSession():
        return _SESSION[0]

    @staticmethod
    def active():
        return _SESSION[0]

    def newSession(self):
        return self

    def stop(self):
        pass

    def __repr__(self):
        return "<pyspark.sql.connect.session.SparkSession object (simulador Databricks)>"

    @property
    def read(self):
        return DataFrameReader(self)

    @property
    def readStream(self):
        return DataFrameReader(self, streaming=True)

    @property
    def udf(self):
        sess = self
        class _U:
            def register(self, name, f, returnType=None):
                u = f if isinstance(f, _UDF) else _UDF(f, returnType)
                sess.db.register(name, f.__code__.co_argcount if hasattr(f, "__code__") else 1, lambda *a: to_sql(u.fn(*a)))
                return u
        return _U()

    # ---------- helpers
    def _fs(self, p):
        return cloud_to_fs(p)

    def _bulk_insert(self, tn, cols, rows):
        if not rows:
            return
        cl = ", ".join(qi(c) for c in cols)
        for i in range(0, len(rows), 200):
            chunk = rows[i:i + 200]
            vals = ", ".join("(" + ", ".join("NULL" if v is None else (str(v) if isinstance(v, (int, float)) and not isinstance(v, bool) and not (isinstance(v, float) and (math.isnan(v) or math.isinf(v))) else ("NULL" if isinstance(v, float) else sql_str(v))) for v in r) + ")" for r in chunk)
            self.x(f"INSERT INTO {tn} ({cl}) VALUES {vals}")

    def _log_job(self, df, secs, rows, kind="collect"):
        nshuffle = sum(1 for p in df._plan if p[0] in ("Aggregate", "Join", "Sort", "Exchange"))
        parts = int(self.conf.get("spark.sql.shuffle.partitions"))
        aqe = self.conf.get("spark.sql.adaptive.enabled") == "true"
        stages = []
        stages.append({"id": len(self.jobs) * 10, "name": "Scan + " + ", ".join(p[0] for p in df._plan[:3]), "tasks": 4, "shuffleWrite": 0})
        for k in range(nshuffle):
            stages.append({"id": len(self.jobs) * 10 + k + 1, "name": "Exchange (shuffle)", "tasks": (1 if aqe else parts), "shuffleRead": rows * 48, "skipped": False})
        self.jobs.append({"id": len(self.jobs), "desc": kind + ": " + (df._plan[-1][0] if df._plan else "Scan"), "secs": round(secs, 4), "rows": rows,
                          "stages": stages, "time": self.now_iso(), "aqe": aqe, "plan": [p[0] for p in df._plan]})
        self.jobs = self.jobs[-50:]

    def find_table(self, parts, must=True):
        if len(parts) == 2 and parts[0].lower() == "delta" and (parts[1].startswith("/") or "://" in parts[1]):
            m = self._path_table(parts[1])
            if m is None and must:
                raise AnalysisException(f"`{parts[1]}` is not a Delta table.", "DELTA_MISSING_DELTA_TABLE")
            return m
        return SqlEngine.find_table(self, parts, must)

    def _path_table(self, path):
        p = cloud_to_fs(path).rstrip("/")
        for m in self.cat.tables.values():
            if m.location and cloud_to_fs(m.location).rstrip("/") == p:
                return m
        return self.cat.orphans.get(p)

    def _read_delta_path(self, path, opts):
        m = self._path_table(path)
        if m is None:
            if os.path.isdir(cloud_to_fs(path)):
                raise AnalysisException(f"`{path}` is not a Delta table. (O diretório existe, mas não tem _delta_log.)", "DELTA_MISSING_DELTA_TABLE")
            raise AnalysisException(f"Path does not exist: {path}.", "PATH_NOT_FOUND")
        v = opts.get("versionAsOf")
        ts = opts.get("timestampAsOf")
        frag = self._snapshot_for(m, int(v) if v is not None else None, ts) if (v is not None or ts) else m.phys
        df = DataFrame._from_sql(self, f"SELECT * FROM {frag}", [m], [("Scan", f"parquet delta.`{path}`")])
        for f in df._fields:
            t = m.ctype(f.name)
            if t:
                f.dtype = t
        return df

    def table(self, name):
        parts = name.split(".") if isinstance(name, str) else name
        parts = [p.strip("`") for p in parts]
        if self.pipe_ctx is not None:
            r = self.pipe_ctx.table_df(parts)
            if r is not None:
                return r
        frag = self.resolve_read_sql(parts)
        m = self.find_table(parts)
        df = DataFrame._from_sql(self, f"SELECT * FROM {frag}", [m], [("Scan", f"parquet {m.fqn}")])
        return df

    def range(self, start, end=None, step=1, numPartitions=None):
        if end is None:
            start, end = 0, start
        n = max(0, (end - start + (step - (1 if step > 0 else -1))) // step)
        sql = f"WITH RECURSIVE _r(i) AS (SELECT 0 UNION ALL SELECT i + 1 FROM _r WHERE i + 1 < {n}) SELECT {start} + i * {step} AS id FROM _r" if n > 0 else "SELECT 0 AS id WHERE 0"
        d = DataFrame(self, f"SELECT * FROM ({sql})", [Field("id", "id", "bigint", nullable=False)], [("Range", f"({start}, {end}, step={step})")])
        return d

    def createDataFrame(self, data, schema=None, samplingRatio=None, verifySchema=True):
        if hasattr(data, "to_dict") and hasattr(data, "columns"):
            cols = list(data.columns)
            data = [tuple(r) for r in data.itertuples(index=False)]
            schema = schema or cols
        data = list(data)
        names, types = None, None
        if isinstance(schema, (StructType,)) or (isinstance(schema, str) and ("," in schema or " " in schema.strip() or ":" in schema)):
            sch = parse_ddl_schema(schema) if not isinstance(schema, StructType) else [(f.name, to_type_str(f.dataType)) for f in schema.fields]
            names = [n for n, _ in sch]
            types = [t for _, t in sch]
            nullable = {f.name: f.nullable for f in schema.fields} if isinstance(schema, StructType) else {}
        elif isinstance(schema, DataType) or (isinstance(schema, str)):
            t = to_type_str(schema)
            names, types = ["value"], [t]
            data = [(x,) for x in data]
            nullable = {}
        else:
            nullable = {}
            if isinstance(schema, (list, tuple)):
                names = list(schema)
        rows = []
        for r in data:
            if isinstance(r, Row) and r.__fields__ is not None:
                if names is None:
                    names = list(r.__fields__)
                rows.append([r[n] if n in r.__fields__ else None for n in names] if set(names) <= set(r.__fields__) else list(r))
            elif isinstance(r, dict):
                if names is None:
                    names = list(r.keys())
                rows.append([r.get(n) for n in names])
            elif isinstance(r, (list, tuple)):
                rows.append(list(r))
            else:
                if names is None:
                    names = ["value"]
                rows.append([r])
        if names is None:
            n = len(rows[0]) if rows else 0
            names = [f"_{i + 1}" for i in range(n)]
        for r in rows:
            if len(r) != len(names):
                raise PySparkTypeError(f"[LENGTH_SHOULD_BE_THE_SAME] obj and fields should be of the same length, got {len(r)} and {len(names)}.")
        if types is None:
            types = []
            for i in range(len(names)):
                t = None
                for r in rows:
                    tv = py_type_of(r[i])
                    if tv:
                        if t and t != tv:
                            if {t, tv} <= {"bigint", "double"}:
                                tv = "double"
                            elif t.startswith("array") or t.startswith("struct"):
                                tv = t
                            else:
                                raise PySparkTypeError(f"[CANNOT_MERGE_TYPE] Can not merge type `{long_type(t).title()}Type` and `{long_type(tv).title()}Type` (coluna '{names[i]}').")
                        t = tv
                if t is None:
                    raise PySparkTypeError(f"[CANNOT_DETERMINE_TYPE] Some of types cannot be determined after inferring (coluna '{names[i]}' só tem None). Informe um schema.")
                types.append(t)
        conv = []
        for r in rows:
            out = []
            for v, t in zip(r, types):
                if verifySchema and v is not None and schema is not None and not isinstance(schema, (list, tuple)):
                    pt = py_type_of(v)
                    ok = (pt == t) or (pt == "bigint" and t in ("int", "bigint", "smallint", "tinyint", "double", "float")) or (pt == "double" and (t in ("double", "float") or t.startswith("decimal"))) or (pt and pt.startswith("array") and t.startswith("array")) or (pt and pt.startswith("struct") and t.startswith("struct")) or (pt == "date" and t == "date") or (t.startswith("decimal") and pt in ("decimal(38,18)", "bigint")) or (t.startswith("map") and isinstance(v, dict)) or (t.startswith("struct") and isinstance(v, (tuple, dict)))
                    if not ok:
                        raise PySparkTypeError(f"[FIELD_DATA_TYPE_UNACCEPTABLE] {long_type(t).title()}Type() can not accept object {v!r} in type {type(v).__name__}.")
                if t and t.startswith("struct<") and isinstance(v, tuple) and not hasattr(v, "asDict"):
                    v = dict(zip([n for n, _ in struct_fields(t)], v))
                out.append(to_sql(v))
            conv.append(out)
        tn = f"r_{self.cat.next_id()}"
        icols = [f"c{i}" for i in range(len(names))]
        self.x(f"CREATE TABLE {tn} ({', '.join(f'{c} {affinity(t)}' for c, t in zip(icols, types))})" if names else f"CREATE TABLE {tn} (_x INTEGER)")
        self._bulk_insert(tn, icols, conv)
        sql = f"SELECT {', '.join(f'{ic} AS {qi(n)}' for ic, n in zip(icols, names))} FROM {tn}"
        return DataFrame(self, sql, [Field(n, n, t, nullable=nullable.get(n, True)) for n, t in zip(names, types)], [("LocalTableScan", ", ".join(names))])

    def _files_df(self, schema, rows, fmt, path):
        tn = f"f_{self.cat.next_id()}"
        cols = [n for n, _ in schema]
        defs = ", ".join(f"{qi(n)} {affinity(t)}" for n, t in schema)
        self.x(f"CREATE TABLE {tn} ({defs + ', ' if defs else ''}_metadata TEXT)")
        self._bulk_insert(tn, cols + ["_metadata"], rows)
        fields = [Field(n, n, t) for n, t in schema] + [Field("_metadata", "_metadata", META_T, hidden=True)]
        sel = ", ".join([qi(n) for n in cols] + ["_metadata"])
        return DataFrame(self, f"SELECT {sel} FROM {tn}", fields, [("Scan", f"{fmt} [{', '.join(cols)}] Location: InMemoryFileIndex[{path}]")])

    # ---------- escrita Delta
    @staticmethod
    def _cat_t(t):
        if t is None or t == "void":
            return "any"
        if t in ("int", "bigint", "smallint", "tinyint", "double", "float") or t.startswith("decimal"):
            return "num"
        if t in ("date", "timestamp"):
            return "time"
        if t.startswith("struct") or t.startswith("array") or t.startswith("map"):
            return "complex"
        return t

    def _schema_err(self, m, df, hint):
        tt = _tree([(c[0], c[1], c[3] is not False) for c in m.cols]).replace("root\n", "").replace(" |-- ", "-- ")
        dt = _tree([(f.name, f.dtype, True) for f in df._visible()]).replace("root\n", "").replace(" |-- ", "-- ")
        return AnalysisException(f"A schema mismatch detected when writing to the Delta table (Table ID: {getattr(m, 'id', '')[:8]}...).\n"
                                 f"To enable schema migration using DataFrameWriter or DataStreamWriter, please set:\n'{hint}'.\n"
                                 "For other operations, set the session configuration\nspark.databricks.delta.schema.autoMerge.enabled to \"true\". See the documentation\nspecific to the operation for details.\n\n"
                                 f"Table schema:\nroot\n{tt}\n\nData schema:\nroot\n{dt}", "_LEGACY_ERROR_TEMP_DELTA_0007")

    def _write_df(self, m, df, mode, op="WRITE", params=None, create=False, merge_schema=False, overwrite_schema=False, return_count=False, change=None):
        df._infer_types()
        vis = df._visible()
        auto = self.conf.get("spark.databricks.delta.schema.autoMerge.enabled") == "true"
        schema_change = False
        if mode == "overwrite" and overwrite_schema and not create:
            m.cols = [[f.name, (f.dtype if f.dtype not in (None, "void") else "string"), None, True, None, None, None] for f in vis]
            self._create_phys(m)
            m.removed_files += m.files
            m.files = []
            schema_change = True
        elif not create:
            tl = {c[0].lower(): c for c in m.cols}
            extra = [f for f in vis if f.name.lower() not in tl]
            if extra and not m.cols:
                if not (merge_schema or auto):
                    raise AnalysisException(f"A tabela {m.fqn} não tem schema (foi criada sem colunas). Use COPY_OPTIONS ('mergeSchema' = 'true') ou .option('mergeSchema', 'true') para definir o schema na primeira carga.", "DELTA_SCHEMA_NOT_SET")
                m.cols = [[f.name, f.dtype if f.dtype not in (None, "void") else "string", None, True, None, None, None] for f in vis]
                self._create_phys(m)
                extra = []
                schema_change = True
            if extra:
                if not (merge_schema or auto):
                    raise self._schema_err(m, df, '.option("mergeSchema", "true")' if mode != "overwrite" else '.option("overwriteSchema", "true")')
                for f in extra:
                    t = f.dtype if f.dtype not in (None, "void") else "string"
                    self.x(f"ALTER TABLE {m.phys} ADD COLUMN {qi(f.name)} {affinity(t)}")
                    m.cols.append([f.name, t, None, True, None, None, None])
                schema_change = True
            for f in vis:
                tc = tl.get(f.name.lower())
                if tc and self._cat_t(tc[1]) != self._cat_t(f.dtype) and "any" not in (self._cat_t(tc[1]), self._cat_t(f.dtype)):
                    raise AnalysisException(f"Failed to merge fields '{tc[0]}' and '{f.name}'. Failed to merge incompatible data types {long_type(tc[1]).title()}Type and {long_type(f.dtype).title()}Type", "DELTA_FAILED_TO_MERGE_FIELDS")
        names = [f.name for f in vis if not any(c[0].lower() == f.name.lower() and (c[4] or c[5]) for c in m.cols)]
        fmap = {f.name: f for f in vis}
        def run():
            before = self._maxrowid(m)
            removed = []
            if mode == "overwrite" and not create:
                self.x(f"DELETE FROM {m.phys}")
                removed = list(m.files)
                m.removed_files += removed
                m.files = []
            sel = ", ".join(type_cast_sql(qi(fmap[n].iname), m.ctype(n) or "string") if m.ctype(n) != fmap[n].dtype else qi(fmap[n].iname) for n in names)
            n = self.x(f"INSERT INTO {m.phys} ({', '.join(qi(x) for x in names)}) SELECT {sel} FROM ({df._sql})") if names else 0
            added = []
            if n:
                if m.partition_cols:
                    pc = ", ".join(qi(c) for c in m.partition_cols if c in m.colnames)
                    vals = self.q(f"SELECT {pc}, count(*) FROM {m.phys} WHERE rowid > {before} GROUP BY {pc}")[1] if pc else []
                    for v in vals:
                        part = "/".join(f"{c}={x}" for c, x in zip(m.partition_cols, v[:-1]))
                        f = self._mkfile(m, v[-1], part)
                        m.files.append(f)
                        added.append(f)
                else:
                    f = self._mkfile(m, n)
                    m.files.append(f)
                    added.append(f)
            p = dict(params or {})
            p.setdefault("mode", "Overwrite" if mode == "overwrite" else ("Append" if op == "WRITE" else "ErrorIfExists"))
            ch = change or ("create" if create else ("overwrite" if mode == "overwrite" else "append"))
            if schema_change and ch == "append":
                ch = "append"
            self.commit(m, op, p, {"numFiles": len(added), "numOutputRows": n, "numOutputBytes": sum(f["size"] for f in added)},
                        change=ch, added_rows_from=before if ch in ("append", "create") else None, files_added=added, files_removed=removed)
            return n
        n = self.guarded(m, run)
        return n

    def _write_delta_path(self, path, df, mode, part, merge_schema, overwrite_schema):
        m = self._path_table(path)
        fs = cloud_to_fs(path).rstrip("/")
        if m is None:
            if mode == "ignore" and os.path.exists(fs):
                return
            if os.path.isdir(fs) and os.listdir(fs) and mode != "overwrite":
                raise AnalysisException(f"Path {path} already exists and is not a Delta table.", "PATH_ALREADY_EXISTS")
            df._infer_types()
            m = TableMeta(f"delta.`{path}`", "PATH")
            m.phys = f"t_{self.cat.next_id()}"
            m.cols = [[f.name, f.dtype if f.dtype not in (None, "void") else "string", None, True, None, None, None] for f in df._visible()]
            m.owner = self.user
            m.id = str(uuid.uuid4())
            m.location = path
            m.partition_cols = list(part)
            self._create_phys(m)
            self.cat.orphans[fs] = m
            self._write_df(m, df, "append", op="WRITE", params={"mode": "ErrorIfExists", "partitionBy": json.dumps(part)}, create=True)
            return
        if mode == "error":
            raise AnalysisException(f"[DELTA_PATH_EXISTS] Cannot write to already existent path {path} without setting OVERWRITE = 'true'.", None)
        if mode == "ignore":
            return
        self._write_df(m, df, mode, op="WRITE", params={"mode": mode.title(), "partitionBy": json.dumps(part)}, merge_schema=merge_schema, overwrite_schema=overwrite_schema)

    def _write_files(self, path, df, fmt, mode, part, opts):
        import shutil
        fs = cloud_to_fs(path).rstrip("/")
        from dbx_nb import check_path_write
        check_path_write(self, path)
        if os.path.exists(fs) and os.listdir(fs) if os.path.isdir(fs) else os.path.exists(fs):
            if mode == "error":
                raise AnalysisException(f"Path {path if '://' in path else 'dbfs:' + path} already exists. Set mode as \"overwrite\" to overwrite the existing path.", "PATH_ALREADY_EXISTS")
            if mode == "ignore":
                return
            if mode == "overwrite":
                shutil.rmtree(fs, ignore_errors=True)
        os.makedirs(fs, exist_ok=True)
        df._infer_types()
        vis = df._visible()
        _, rows = self.q(f"SELECT {', '.join(qi(f.iname) for f in vis)} FROM ({df._sql})")
        names = [f.name for f in vis]
        groups = {}
        if part:
            idx = [names.index(p) for p in part]
            for r in rows:
                key = "/".join(f"{p}={r[i]}" for p, i in zip(part, idx))
                groups.setdefault(key, []).append([v for k, v in enumerate(r) if k not in idx])
            names_w = [n for n in names if n not in part]
            types_w = [f.dtype for f in vis if f.name not in part]
        else:
            groups[""] = rows
            names_w = names
            types_w = [f.dtype for f in vis]
        tid = f"{random.randint(10**17, 10**18 - 1)}"
        ext = {"csv": "csv", "json": "json", "parquet": "snappy.parquet", "text": "txt"}[fmt]
        header = str(opts.get("header", "false")).lower() == "true"
        sep = opts.get("sep", opts.get("delimiter", ","))
        for k, (key, grows) in enumerate(groups.items()):
            d = fs + ("/" + key if key else "")
            os.makedirs(d, exist_ok=True)
            fn = f"{d}/part-{k:05d}-tid-{tid}-{uuid.uuid4()}-c000.{ext}"
            with open(fn, "w", newline="") as fh:
                if fmt == "csv":
                    w = csv.writer(fh, delimiter=sep)
                    if header:
                        w.writerow(names_w)
                    for r in grows:
                        w.writerow(["" if v is None else fmt_cell(v, t, False) for v, t in zip(r, types_w)])
                elif fmt == "json":
                    for r in grows:
                        obj = {}
                        for n, v, t in zip(names_w, r, types_w):
                            if v is None:
                                continue
                            pv = from_sql(v, t)
                            obj[n] = _jsonable(pv.asDict(True) if isinstance(pv, Row) else pv)
                        fh.write(json.dumps(obj, ensure_ascii=False, default=str) + "\n")
                elif fmt == "parquet":
                    fh.write("PAR1SIM" + json.dumps({"schema": [[n, t] for n, t in zip(names_w, types_w)], "rows": [list(r) for r in grows]}))
                elif fmt == "text":
                    if len(names_w) != 1:
                        raise AnalysisException(f"Text data source supports only a single column, and you have {len(names_w)} columns.", "TEXT_DATA_SOURCE_ONLY_ONE_COLUMN")
                    for r in grows:
                        fh.write(("" if r[0] is None else str(r[0])) + "\n")
        open(f"{fs}/_SUCCESS", "w").close()
        open(f"{fs}/_committed_{tid}", "w").write('{"added":[],"removed":[]}')
        open(f"{fs}/_started_{tid}", "w").close()

    # ---------- streaming
    def _start_query(self, df, w, sink):
        q = StreamingQuery(self, df, w, sink)
        for o in self.streams.active:
            if o._sink.get("ckpt") == sink.get("ckpt"):
                raise AnalysisException(f"Cannot start query with id {o.id} as another query with same checkpoint location is already active.", "CONCURRENT_QUERY")
        self.streams._all.append(q)
        cp = self._fs(sink["ckpt"])
        os.makedirs(cp + "/offsets", exist_ok=True)
        os.makedirs(cp + "/commits", exist_ok=True)
        os.makedirs(cp + "/sources/0", exist_ok=True)
        if not os.path.exists(cp + "/metadata"):
            with open(cp + "/metadata", "w") as fh:
                fh.write(json.dumps({"id": q.id}))
        else:
            with open(cp + "/metadata") as fh:
                q.id = json.loads(fh.read()).get("id", q.id)
        st = self._ckpt_state(q)
        q._batch = st.get("nextBatch", 0)
        src = df._stream
        if src["kind"] == "files" and src.get("autoloader") and str({k.lower(): v for k, v in src["opts"].items()}.get("cloudfiles.includeexistingfiles", "true")).lower() == "false" and not st.get("init"):
            from dbx_nb import list_files
            st["files"] = list_files(self, src["path"])
            st["init"] = True
            self._save_ckpt(q, st)
        try:
            if w._trigger.get("availableNow") or w._trigger.get("once"):
                while self._run_batch(q, once=bool(w._trigger.get("once"))):
                    if w._trigger.get("once"):
                        break
                q.stop()
                q._status = {"message": "Stopped", "isDataAvailable": False, "isTriggerActive": False}
            else:
                self._run_batch(q)
                q._status = {"message": "Waiting for data to arrive", "isDataAvailable": False, "isTriggerActive": False}
        except SparkError as e:
            q.isActive = False
            q._exc = StreamingQueryException(f"[STREAM_FAILED] Query [id = {q.id}, runId = {q.runId}] terminated with exception: {e}", None)
            q._exc.errorClass = getattr(e, "errorClass", None)
            raise q._exc
        return q

    def _ckpt_state(self, q):
        p = self._fs(q._sink["ckpt"]) + "/sources/0/state.json"
        if os.path.exists(p):
            with open(p) as fh:
                return json.load(fh)
        return {}

    def _save_ckpt(self, q, st):
        p = self._fs(q._sink["ckpt"]) + "/sources/0/state.json"
        with open(p, "w") as fh:
            json.dump(st, fh)

    def tick(self):
        """processa dados novos para queries contínuas (chamado pela interface)."""
        n = 0
        for q in list(self.streams.active):
            if q.trigger.get("processingTime") is not None:
                try:
                    while self._run_batch(q):
                        n += 1
                except SparkError as e:
                    q.isActive = False
                    q._exc = StreamingQueryException(f"[STREAM_FAILED] Query [id = {q.id}] terminated with exception: {e}", None)
        return n

    def _run_batch(self, q, once=False):
        src = q._df._stream
        st = self._ckpt_state(q)
        t0 = time.time()
        stateful = any(p[0] == "Aggregate" for p in q._df._plan)
        new_rows = 0
        offsets = {}
        if src["kind"] == "files":
            from dbx_nb import list_files
            o = {k.lower(): v for k, v in src["opts"].items()}
            done = set(st.get("files", []))
            files = [f for f in list_files(self, src["path"], o.get("pathglobfilter")) if f not in done]
            mx = o.get("cloudfiles.maxfilespertrigger") or o.get("maxfilespertrigger")
            if mx and not once:
                files = files[:int(mx)]
            if not files:
                return False
            rows = self._read_stream_files(q, src, files)
            self.x(f"DELETE FROM {src['ph']}")
            cols = [n for n, _ in src["cols"]] + ["_metadata"]
            self._bulk_insert(src["ph"], cols, rows)
            new_rows = len(rows)
            st["files"] = sorted(done | set(files))
            offsets = {"logOffset": len(st["files"]), "files": [os.path.basename(f) for f in files]}
        elif src["kind"] == "table":
            m = self.find_table(src["fqn"].split(".") if not src["fqn"].startswith("delta.`") else ["delta", src["fqn"][7:-1]])
            last = st.get("version")
            cur = m.version
            cols = ", ".join(qi(c) for c in src["cols"] if c.lower() in [x.lower() for x in m.colnames])
            o = {k.lower(): v for k, v in src["opts"].items()}
            skip = str(o.get("skipchangecommits", o.get("ignorechanges", "false"))).lower() == "true"
            if last is None:
                sv = o.get("startingversion")
                if sv is not None and sv != "latest":
                    last = int(sv) - 1
                    parts = None
                else:
                    parts = [m.phys]
            if last is not None and last >= cur:
                return False
            if last is None:
                srcs = [m.phys]
            else:
                srcs = []
                for v in m.versions:
                    if v["version"] <= last:
                        continue
                    ch = v.get("change")
                    if ch in ("append", "create") and v.get("add"):
                        srcs.append(v["add"])
                    elif ch in ("meta", "optimize", "noop", "schema", "vacuum", "create"):
                        continue
                    elif not skip:
                        raise StreamingQueryException(f"[DELTA_SOURCE_TABLE_IGNORE_CHANGES] Detected a data update (for example {v['operation']}) in the source table at version {v['version']}. This is currently not supported. If this is going to happen regularly and you are okay to skip changes, set the option 'skipChangeCommits' to 'true'. If you would like the data update to be reflected, please restart this query with a fresh checkpoint directory or do a full refresh if you are using DLT. If you need to handle these changes, please switch to MVs. The source table can be found at path {m.location}.", None)
            self.x(f"DELETE FROM {src['ph']}")
            for s_ in srcs:
                scols = [c for c in self.q(f"SELECT * FROM {s_} LIMIT 0")[0]]
                cl = ", ".join(qi(c) for c in src["cols"] if c in scols)
                new_rows += self.x(f"INSERT INTO {src['ph']} ({cl}) SELECT {cl} FROM {s_}")
            st["version"] = cur
            offsets = {"sourceVersion": 1, "reservoirVersion": cur, "index": -1, "isStartingVersion": last is None}
            if not srcs:
                self._save_ckpt(q, st)
                return False
        # ---- estado para agregações
        if stateful:
            stt = f"st_{abs(hash(q.id)) % 10**8}"
            ph = src["ph"]
            exists = self.q(f"SELECT name FROM sqlite_master WHERE name = '{stt}'")[1]
            if not exists:
                self.x(f"CREATE TABLE {stt} AS SELECT * FROM {ph} WHERE 0")
            self.x(f"INSERT INTO {stt} SELECT * FROM {ph}")
            self.x(f"DELETE FROM {ph}")
            self.x(f"INSERT INTO {ph} SELECT * FROM {stt}")
        out = self._emit(q, stateful)
        # ---- checkpoint
        cp = self._fs(q._sink["ckpt"])
        with open(f"{cp}/offsets/{q._batch}", "w") as fh:
            fh.write("v1\n" + json.dumps({"batchWatermarkMs": 0, "batchTimestampMs": int(time.time() * 1000)}) + "\n" + json.dumps(offsets))
        with open(f"{cp}/commits/{q._batch}", "w") as fh:
            fh.write("v1\n{\"nextBatchWatermarkMs\":0}")
        st["nextBatch"] = q._batch + 1
        self._save_ckpt(q, st)
        dur = int((time.time() - t0) * 1000) + 1
        q.recentProgress.append({"id": q.id, "runId": q.runId, "name": q.name, "timestamp": self.now_iso(), "batchId": q._batch,
                                 "numInputRows": new_rows, "inputRowsPerSecond": 0.0, "processedRowsPerSecond": round(new_rows / (dur / 1000), 1),
                                 "durationMs": {"triggerExecution": dur, "addBatch": max(1, dur - 1)},
                                 "sources": [{"description": q._df._plan[0][1] if q._df._plan else "source", "endOffset": offsets, "numInputRows": new_rows}],
                                 "sink": {"description": self._sink_desc(q), "numOutputRows": out}})
        q.recentProgress = q.recentProgress[-20:]
        q._batch += 1
        return True

    def _sink_desc(self, q):
        k = q._sink["kind"]
        return {"table": f"DeltaSink[{q._sink.get('name')}]", "path": f"DeltaSink[{q._sink.get('path')}]", "foreachBatch": "ForeachBatchSink", "memory": "MemorySink", "console": "ConsoleSink"}[k]

    def _read_stream_files(self, q, src, files):
        o = {k.lower(): v for k, v in src["opts"].items()}
        cols = src["cols"]
        names = [n for n, _ in cols if n != "_rescued_data"]
        fmt = src["fmt"]
        popts = dict(src["opts"])
        if src.get("autoloader"):
            mode = o.get("cloudfiles.schemaevolutionmode", "addNewColumns" if src.get("schema_loc") else "none")
            infer = str(o.get("cloudfiles.infercolumntypes", "false")).lower() == "true"
            if fmt == "csv":
                popts["inferSchema"] = "true" if infer else "false"
            raw_schema, _ = parse_files(files, fmt, popts, None, all_strings=not infer and fmt != "parquet")
            newc = [(n, t) for n, t in raw_schema if n.lower() not in [x.lower() for x in names] and n not in ("_corrupt_record", "_rescued_data")]
            if newc and mode in ("addNewColumns", "failOnNewColumns") and src.get("schema_loc") is not None:
                if mode == "addNewColumns":
                    full = [c for c in cols if c[0] != "_rescued_data"] + newc
                    _al_save_schema(self, src["schema_loc"], full)
                q.isActive = False
                q._exc = StreamingQueryException(f"[UNKNOWN_FIELD_EXCEPTION.NEW_FIELDS_IN_RECORD_WITH_FILE_PATH] Encountered unknown fields during parsing: [{', '.join(n for n, _ in newc)}], which can be fixed by an automatic retry: {'true' if mode == 'addNewColumns' else 'false'}\n"
                                                  f"(Auto Loader) O schema evoluiu. {'O novo schema foi salvo em ' + src['schema_loc'] + '/_schemas; reinicie o stream (rode a célula de novo) para continuar com as novas colunas.' if mode == 'addNewColumns' else 'Modo failOnNewColumns: atualize o schema manualmente.'}", None)
                raise q._exc
            _, rows_raw = parse_files(files, fmt, popts, [(n, "string") for n, _ in raw_schema] if raw_schema else None, all_strings=True)
            raw_names = [n for n, _ in raw_schema]
            out = []
            ctypes = dict(cols)
            for r in rows_raw:
                vals = dict(zip(raw_names, r[:-1]))
                mt = r[-1]
                row = []
                rescued = {}
                for n in names:
                    v = None
                    for k in vals:
                        if k.lower() == n.lower():
                            v = vals[k]
                    try:
                        row.append(_conv(v, ctypes[n]))
                    except ValueError:
                        row.append(None)
                        rescued[n] = v
                for k, v in vals.items():
                    if k.lower() not in [x.lower() for x in names] and k not in ("_corrupt_record",) and v is not None:
                        rescued[k] = v
                if src.get("rescued"):
                    if rescued:
                        rescued["_file_path"] = json.loads(mt)["file_path"]
                    row.append(json.dumps(rescued, ensure_ascii=False) if rescued else None)
                out.append(row + [mt])
            return out
        _, rows = parse_files(files, fmt, popts, [c for c in cols])
        return rows

    def _emit(self, q, stateful):
        df = q._df
        sink = q._sink
        w = q._w
        tmp = f"b_{self.cat.next_id()}"
        vis = df._visible()
        self.x(f"CREATE TABLE {tmp} AS SELECT {', '.join(qi(f.iname) + ' AS ' + qi(f.name) for f in vis)} FROM ({df._sql})")
        df._infer_types()
        batch = DataFrame(self, f"SELECT * FROM {tmp}", [Field(f.name, f.name, f.dtype) for f in vis], [("LocalTableScan", "microBatch")])
        if stateful and w._mode == "append":
            prev = f"prev_{abs(hash(q.id)) % 10**8}"
            if not self.q(f"SELECT name FROM sqlite_master WHERE name = '{prev}'")[1]:
                self.x(f"CREATE TABLE {prev} AS SELECT * FROM {tmp} WHERE 0")
            self.x(f"CREATE TABLE {tmp}_n AS SELECT * FROM {tmp} EXCEPT SELECT * FROM {prev}")
            self.x(f"INSERT INTO {prev} SELECT * FROM {tmp}_n")
            batch = DataFrame(self, f"SELECT * FROM {tmp}_n", batch._fields, [("LocalTableScan", "microBatch")])
        n = self._count(f"({batch._sql})")
        kind = sink["kind"]
        if kind == "foreachBatch":
            w._fb(batch, q._batch)
        elif kind == "console":
            print(f"-------------------------------------------\nBatch: {q._batch}\n-------------------------------------------")
            batch.show(20, False)
        elif kind == "memory":
            if w._mode == "complete" or q._batch == 0:
                acc = batch
            else:
                old = self.temp_views.get(w._name.lower())
                acc = old.temp_df.union(batch) if old else batch
            mt = f"mem_{self.cat.next_id()}"
            self.x(f"CREATE TABLE {mt} AS SELECT * FROM ({acc._sql})")
            DataFrame(self, f"SELECT * FROM {mt}", batch._fields).createOrReplaceTempView(w._name)
        else:
            mode = "overwrite" if w._mode == "complete" else "append"
            if kind == "table":
                parts = sink["name"].split(".")
                m = self.find_table(parts, must=False)
                if m is None:
                    fqn = self.cat.qualify(parts)
                    c, sc, _ = fqn.split(".")
                    self._check_schema(c, sc)
                    m = self.new_table(fqn, [[f.name, f.dtype if f.dtype not in (None, "void") else "string", None, True, None, None, None] for f in batch._visible()])
                    self.commit(m, "CREATE TABLE", {"isManaged": "true"}, {}, change="create")
                    if self.pipe_ctx is None:
                        pass
                self._write_df(m, batch, mode, op="STREAMING UPDATE", params={"outputMode": w._mode.title(), "queryId": q.id, "epochId": str(q._batch)},
                               merge_schema=str(w._opts.get("mergeSchema", "false")).lower() == "true")
            else:
                self._write_delta_path(sink["path"], batch, mode, w._part, str(w._opts.get("mergeSchema", "false")).lower() == "true", False)
        return n


def _install_types(mod):
    for k, v in dict(StringType=StringType, IntegerType=IntegerType, LongType=LongType, ShortType=ShortType, ByteType=ByteType,
                     DoubleType=DoubleType, FloatType=FloatType, BooleanType=BooleanType, DateType=DateType, TimestampType=TimestampType,
                     TimestampNTZType=TimestampNTZType, BinaryType=BinaryType, NullType=NullType, DecimalType=DecimalType, ArrayType=ArrayType,
                     MapType=MapType, StructField=StructField, StructType=StructType, DataType=DataType, VariantType=VariantType, Row=Row).items():
        setattr(mod, k, v)
