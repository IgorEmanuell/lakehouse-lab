# Base do simulador: erros, tipos, tokenizer SQL, utilidades de formatação.
import re, json, datetime, math

# ---------------------------------------------------------------- erros
class SparkError(Exception):
    pyname = "SparkException"
    def __init__(self, msg, cls=None):
        self.errorClass = cls
        super().__init__(f"[{cls}] {msg}" if cls else msg)
    def getErrorClass(self):
        return self.errorClass

class AnalysisException(SparkError):
    pyname = "AnalysisException"

class ParseException(AnalysisException):
    pyname = "ParseException"

class StreamingQueryException(SparkError):
    pyname = "StreamingQueryException"

class PySparkTypeError(TypeError):
    pyname = "PySparkTypeError"

class DeltaError(SparkError):
    pyname = "DeltaAnalysisException"

class DLTError(SparkError):
    pyname = "PipelineException"

def not_found_table(name):
    return AnalysisException(
        f"The table or view `{name}` cannot be found. Verify the spelling and correctness of the schema and catalog.\n"
        "If you did not qualify the name with a schema, verify the current_schema() output, or qualify the name with the correct schema and catalog.",
        "TABLE_OR_VIEW_NOT_FOUND")

def unresolved_col(name, cands):
    s = ", ".join("`%s`" % c for c in cands[:8])
    return AnalysisException(
        f"A column, variable, or function parameter with name `{name}` cannot be resolved. Did you mean one of the following? [{s}].",
        "UNRESOLVED_COLUMN.WITH_SUGGESTION")

# ---------------------------------------------------------------- tipos
TYPE_ALIASES = {
    "string": "string", "varchar": "string", "char": "string", "text": "string",
    "int": "int", "integer": "int", "bigint": "bigint", "long": "bigint",
    "smallint": "smallint", "short": "smallint", "tinyint": "tinyint", "byte": "tinyint",
    "double": "double", "float": "float", "real": "float", "boolean": "boolean", "bool": "boolean",
    "date": "date", "timestamp": "timestamp", "timestamp_ntz": "timestamp", "binary": "binary",
    "void": "void", "variant": "variant",
}

def norm_type(t):
    t = (t or "").strip()
    tl = re.sub(r"\s+", " ", t.lower())
    if re.match(r"(array|struct|map)\s*<", tl):
        tl = re.sub(r"\s*:\s*", ":", tl)
        tl = re.sub(r"([<,])\s*(`?\w+`?)\s+(?=[a-z])", r"\1\2:", tl)
    tl = tl.replace(" ", "").replace("`", "")
    if tl.startswith("decimal") or tl.startswith("numeric") or tl.startswith("dec"):
        m = re.match(r"(?:decimal|numeric|dec)(?:\((\d+),(\d+)\))?", tl)
        if m and m.group(1):
            return f"decimal({m.group(1)},{m.group(2)})"
        return "decimal(10,0)"
    if tl.startswith("array<") or tl.startswith("struct<") or tl.startswith("map<"):
        return tl
    base = re.sub(r"\(.*\)", "", tl)
    if base in TYPE_ALIASES:
        return TYPE_ALIASES[base]
    raise ParseException(f"Unsupported data type \"{t.upper()}\".", "UNSUPPORTED_DATATYPE")

def affinity(t):
    t = t or ""
    if t in ("int", "bigint", "smallint", "tinyint", "boolean"):
        return "INTEGER"
    if t in ("double", "float") or t.startswith("decimal"):
        return "REAL"
    return "TEXT"

LONG_NAMES = {"string": "string", "int": "integer", "bigint": "long", "smallint": "short", "tinyint": "byte",
              "double": "double", "float": "float", "boolean": "boolean", "date": "date",
              "timestamp": "timestamp", "binary": "binary", "void": "void", "variant": "variant"}

def long_type(t):
    if t is None:
        return "string"
    if t.startswith("decimal"):
        return t
    if t.startswith("array<"):
        return "array"
    if t.startswith("struct<"):
        return "struct"
    if t.startswith("map<"):
        return "map"
    return LONG_NAMES.get(t, t)

def split_top(s, sep=","):
    out, depth, cur, q = [], 0, "", None
    for ch in s:
        if q:
            cur += ch
            if ch == q:
                q = None
            continue
        if ch in "'\"`":
            q = ch
        elif ch in "(<[":
            depth += 1
        elif ch in ")>]":
            depth -= 1
        if ch == sep and depth == 0:
            out.append(cur)
            cur = ""
        else:
            cur += ch
    if cur.strip():
        out.append(cur)
    return [x.strip() for x in out]

def struct_fields(t):
    inner = t[len("struct<"):-1]
    res = []
    for part in split_top(inner):
        n, _, ty = part.partition(":")
        res.append((n.strip().strip("`"), ty.strip()))
    return res

def array_elem(t):
    return t[len("array<"):-1]

# ---------------------------------------------------------------- conversão de valores
def is_int(t):
    return t in ("int", "bigint", "smallint", "tinyint")

def from_sql(v, t):
    """valor do SQLite -> valor Python no estilo PySpark (collect)."""
    if v is None:
        return None
    try:
        if t == "boolean":
            return bool(v)
        if t in ("double", "float"):
            return float(v)
        if t and t.startswith("decimal"):
            import decimal
            sc = int(re.findall(r"\d+", t)[1])
            return decimal.Decimal(str(round(float(v), sc)))
        if is_int(t):
            return int(v)
        if t == "date":
            return datetime.date.fromisoformat(str(v)[:10])
        if t == "timestamp":
            s = str(v).replace("T", " ")
            return datetime.datetime.fromisoformat(s[:26])
        if t and (t.startswith("array<") or t.startswith("struct<") or t.startswith("map<")):
            obj = json.loads(v) if isinstance(v, str) else v
            return to_rowish(obj, t)
    except Exception:
        return v
    return v

def to_rowish(obj, t):
    from dbx_df import Row
    if obj is None:
        return None
    if t.startswith("array<"):
        et = array_elem(t)
        return [to_rowish(x, et) for x in obj]
    if t.startswith("struct<") and isinstance(obj, dict):
        fs = struct_fields(t)
        return Row(**{n: to_rowish(obj.get(n), ft) for n, ft in fs})
    if t.startswith("map<"):
        return obj
    return from_sql(obj, t) if not isinstance(obj, (dict, list)) else obj

def to_sql(v):
    """valor Python -> valor armazenável no SQLite."""
    if v is None:
        return None
    if isinstance(v, bool):
        return 1 if v else 0
    if isinstance(v, datetime.datetime):
        return v.strftime("%Y-%m-%d %H:%M:%S")
    if isinstance(v, datetime.date):
        return v.isoformat()
    if isinstance(v, (list, tuple, dict)):
        return json.dumps(_jsonable(v), ensure_ascii=False)
    if hasattr(v, "asDict"):
        return json.dumps(_jsonable(v.asDict(True)), ensure_ascii=False)
    try:
        import decimal
        if isinstance(v, decimal.Decimal):
            return float(v)
    except Exception:
        pass
    return v

def _jsonable(v):
    if isinstance(v, dict):
        return {k: _jsonable(x) for k, x in v.items()}
    if isinstance(v, (list, tuple)):
        return [_jsonable(x) for x in v]
    if hasattr(v, "asDict"):
        return _jsonable(v.asDict(True))
    if isinstance(v, datetime.datetime):
        return v.strftime("%Y-%m-%d %H:%M:%S")
    if isinstance(v, datetime.date):
        return v.isoformat()
    return v

def py_type_of(v):
    if v is None:
        return None
    if isinstance(v, bool):
        return "boolean"
    if isinstance(v, int):
        return "bigint"
    if isinstance(v, float):
        return "double"
    if isinstance(v, datetime.datetime):
        return "timestamp"
    if isinstance(v, datetime.date):
        return "date"
    if isinstance(v, (list, tuple)):
        et = None
        for x in v:
            et = py_type_of(x)
            if et:
                break
        return f"array<{et or 'string'}>"
    if isinstance(v, dict) or hasattr(v, "asDict"):
        d = v if isinstance(v, dict) else v.asDict()
        return "struct<" + ",".join(f"{k}:{py_type_of(x) or 'string'}" for k, x in d.items()) + ">"
    try:
        import decimal
        if isinstance(v, decimal.Decimal):
            return "decimal(38,18)"
    except Exception:
        pass
    return "string"

def fmt_cell(v, t, for_show=True):
    """formata um valor do SQLite para exibição (show/display)."""
    if v is None:
        return "NULL" if for_show else None
    if t == "boolean":
        return "true" if v else "false"
    if t in ("double", "float"):
        try:
            f = float(v)
            if math.isnan(f):
                return "NaN"
            if f == int(f) and abs(f) < 1e16:
                return f"{int(f)}.0"
            r = repr(f)
            return r if "e" not in r else str(f).replace("e", "E")
        except Exception:
            return str(v)
    if t and t.startswith("decimal"):
        try:
            sc = int(re.findall(r"\d+", t)[1])
            return f"{float(v):.{sc}f}"
        except Exception:
            return str(v)
    if t and (t.startswith("array<") or t.startswith("struct<") or t.startswith("map<")):
        try:
            obj = json.loads(v) if isinstance(v, str) else v
            if t.startswith("map<") and isinstance(obj, dict):
                return "{" + ", ".join(f"{k} -> {_fmt_nested(x)}" for k, x in obj.items()) + "}"
            return _fmt_nested(obj)
        except Exception:
            return str(v)
    if isinstance(v, float) and v == int(v) and is_int(t):
        return str(int(v))
    return str(v)

def _fmt_nested(o):
    if o is None:
        return "NULL"
    if isinstance(o, list):
        return "[" + ", ".join(_fmt_nested(x) for x in o) + "]"
    if isinstance(o, dict):
        return "{" + ", ".join(_fmt_nested(x) for x in o.values()) + "}"
    if isinstance(o, bool):
        return "true" if o else "false"
    return str(o)

def show_table(cols, rows, n_total_more=False, truncate=20, vertical=False):
    def cut(s):
        if truncate and truncate > 0 and len(s) > truncate:
            return s[: max(truncate - 3, 0)] + "..." if truncate > 3 else s[:truncate]
        return s
    data = [[cut(c) for c in r] for r in rows]
    heads = [cut(c) for c in cols]
    if vertical:
        out = []
        w = max([len(h) for h in heads] + [0])
        for i, r in enumerate(data):
            out.append(f"-RECORD {i}" + "-" * 12)
            for h, c in zip(heads, r):
                out.append(f" {h.ljust(w)} | {c}")
        if not data:
            out.append("(0 rows)")
        return "\n".join(out)
    widths = [max([3, len(h)] + [len(r[i]) for r in data]) for i, h in enumerate(heads)]
    sep = "+" + "+".join("-" * w for w in widths) + "+"
    def line(cells):
        if truncate:
            return "|" + "|".join(c.rjust(w) for c, w in zip(cells, widths)) + "|"
        return "|" + "|".join(c.ljust(w) for c, w in zip(cells, widths)) + "|"
    out = [sep, line(heads), sep] + [line(r) for r in data] + [sep]
    s = "\n".join(out)
    if n_total_more:
        s += f"\nonly showing top {len(rows)} row" + ("s" if len(rows) != 1 else "")
    return s

# ---------------------------------------------------------------- tokenizer SQL
TOK_RE = re.compile(r"""
 (?P<ws>\s+)
|(?P<comment>--[^\n]*|/\*.*?\*/)
|(?P<str>'(?:[^'\\]|\\.|'')*'|"(?:[^"\\]|\\.|"")*")
|(?P<qid>`(?:[^`]|``)*`)
|(?P<num>\d+\.\d*(?:[eE][-+]?\d+)?[dDfFlL]?|\.\d+(?:[eE][-+]?\d+)?|\d+(?:[eE][-+]?\d+)?[lLdDfFsSyY]?)
|(?P<id>[A-Za-z_][A-Za-z0-9_$]*)
|(?P<op><=>|<=|>=|<>|!=|==|\|\||::|=>|->|[-+*/%=<>(),.;\[\]{}:@!&|^~?])
""", re.S | re.X)

class Tok:
    __slots__ = ("k", "v")
    def __init__(self, k, v):
        self.k, self.v = k, v
    @property
    def u(self):
        return self.v.upper() if self.k == "id" else self.v
    def __repr__(self):
        return f"{self.k}:{self.v}"

def tokenize(sql):
    toks, pos = [], 0
    while pos < len(sql):
        m = TOK_RE.match(sql, pos)
        if not m:
            raise ParseException(f"Syntax error at or near '{sql[pos:pos+12]}'.", "PARSE_SYNTAX_ERROR")
        k = m.lastgroup
        toks.append(Tok(k, m.group()))
        pos = m.end()
    return toks

def strip_ws(toks):
    return [t for t in toks if t.k not in ("ws", "comment")]

def split_statements(sql):
    toks = tokenize(sql)
    stmts, cur = [], []
    for t in toks:
        if t.k == "op" and t.v == ";":
            if strip_ws(cur):
                stmts.append(cur)
            cur = []
        else:
            cur.append(t)
    if strip_ws(cur):
        stmts.append(cur)
    return stmts

def str_value(tok):
    """conteúdo de um literal de string Spark."""
    s = tok.v
    q = s[0]
    body = s[1:-1]
    body = body.replace(q + q, q)
    body = re.sub(r"\\(.)", lambda m: {"n": "\n", "t": "\t"}.get(m.group(1), m.group(1)), body)
    return body

def sql_str(s):
    return "'" + str(s).replace("'", "''") + "'"

def qi(name):
    return '"' + str(name).replace('"', '""') + '"'

def ident_value(tok):
    if tok.k == "qid":
        return tok.v[1:-1].replace("``", "`")
    return tok.v

def detok(toks):
    return "".join(t.v for t in toks)

KEYWORDS = set("""SELECT FROM WHERE GROUP BY HAVING ORDER LIMIT OFFSET JOIN INNER LEFT RIGHT FULL OUTER CROSS ON USING
UNION ALL EXCEPT INTERSECT AS AND OR NOT IN IS NULL LIKE BETWEEN CASE WHEN THEN ELSE END WITH DISTINCT INTO VALUES SET
UPDATE DELETE INSERT TABLE CREATE DROP ALTER LATERAL VIEW WINDOW QUALIFY SEMI ANTI NATURAL VERSION TIMESTAMP
CLUSTER DISTRIBUTE SORT TABLESAMPLE PIVOT UNPIVOT MINUS RETURN""".split())
