# Núcleo do simulador Databricks: backend SQLite, Unity Catalog, Delta Lake e SQL.
import re, json, datetime, time, uuid, os, math, copy, random
from dbx_base import *
import dbx_funcs

# ---------------------------------------------------------------- backend
class Backend:
    RESTORE = "/home/pyodide/restore.db"

    def __init__(self):
        self.mode = None
        self.fns = []
        try:
            import sqlite3
            self.mode = "py"
            self.conn = sqlite3.connect(":memory:", isolation_level=None)
            if os.path.exists(self.RESTORE):
                try:
                    src = sqlite3.connect(self.RESTORE)
                    src.backup(self.conn)
                    src.close()
                finally:
                    os.remove(self.RESTORE)
        except ImportError:
            import js  # noqa
            self.mode = "js"
            self.js = js
            from pyodide.ffi import create_proxy
            self.create_proxy = create_proxy

    def dump(self, path):
        """copia o banco em memória para um arquivo (persistência no navegador)."""
        import sqlite3
        if os.path.exists(path):
            os.remove(path)
        dst = sqlite3.connect(path)
        self.conn.backup(dst)
        dst.close()
        return path

    def query(self, sql):
        if self.mode == "js":
            r = json.loads(self.js.sqlQuery(sql))
            if "e" in r:
                raise Exception(r["e"])
            return r["c"], [tuple(x) for x in r["v"]]
        cur = self.conn.execute(sql)
        cols = [d[0] for d in cur.description] if cur.description else []
        return cols, cur.fetchall()

    def execute(self, sql):
        if self.mode == "js":
            r = json.loads(self.js.sqlQuery(sql))
            if "e" in r:
                raise Exception(r["e"])
            return r.get("ch", 0)
        before = self.conn.total_changes
        self.conn.execute(sql)
        return self.conn.total_changes - before

    def register(self, name, n, f):
        self.fns.append(("f", name, n, f))
        self._reg(("f", name, n, f))

    def register_agg(self, name, n, step, fin):
        self.fns.append(("a", name, n, (step, fin)))
        self._reg(("a", name, n, (step, fin)))

    def _reg(self, item):
        kind, name, n, f = item
        if self.mode == "js":
            if kind == "f":
                self.js.regFn(name, n, self.create_proxy(f))
            else:
                self.js.regAgg(name, n, self.create_proxy(f[0]), self.create_proxy(f[1]))
        else:
            if kind == "f":
                self.conn.create_function(name, n, f)
            else:
                step, fin = f
                class A:
                    def __init__(s):
                        s.st = None
                    def step(s, *a):
                        s.st = step(s.st, *a)
                    def finalize(s):
                        return fin(s.st)
                self.conn.create_aggregate(name, n, A)

    def reregister(self):
        for it in self.fns:
            self._reg(it)

def map_sqlite_error(e, ctx=None):
    msg = str(e)
    msg = re.sub(r"^(Error|JsException|PythonError)[: ]+", "", msg).strip()
    m = re.search(r"no such column: ([\w\".]+)", msg)
    if m:
        name = m.group(1).strip('"')
        return unresolved_col(name, ctx or [])
    m = re.search(r"no such table: ([\w.]+)", msg)
    if m:
        return not_found_table(m.group(1))
    m = re.search(r"no such function: (\w+)", msg)
    if m:
        return AnalysisException(f"Cannot resolve function `{m.group(1)}` on search path [`system`.`builtin`, `system`.`session`].", "UNRESOLVED_ROUTINE")
    m = re.search(r"NOT NULL constraint failed: [\w]+\.(\w+)", msg)
    if m:
        return DeltaError(f"NOT NULL constraint violated for column: {m.group(1)}.", "DELTA_NOT_NULL_CONSTRAINT_VIOLATED")
    m = re.search(r"has (\d+) columns but (\d+) values were supplied", msg)
    if m:
        return AnalysisException(f"Cannot write to table, the reason is the number of data columns ({m.group(2)}) does not match the table columns ({m.group(1)}).", "INSERT_COLUMN_ARITY_MISMATCH")
    m = re.search(r"near \"(.*?)\": syntax error", msg)
    if m:
        return ParseException(f"Syntax error at or near '{m.group(1)}'.", "PARSE_SYNTAX_ERROR")
    m = re.search(r"\[(USER_RAISED_EXCEPTION|[A-Z_]+)\] (.*)", msg)
    if m:
        return SparkError(m.group(2), m.group(1))
    if "ambiguous column name" in msg:
        c = msg.split(":")[-1].strip()
        return AnalysisException(f"Reference `{c}` is ambiguous, could be: [{c}, {c}].", "AMBIGUOUS_REFERENCE")
    if "misuse of aggregate" in msg or "aggregate functions are not allowed" in msg:
        return AnalysisException("Aggregate functions are not allowed in this context. " + msg, "INVALID_AGGREGATE")
    if "a GROUP BY clause is required" in msg:
        return AnalysisException(msg, "MISSING_GROUP_BY")
    return AnalysisException(msg, "SQL_ERROR")

# ---------------------------------------------------------------- metadados
class TableMeta:
    def __init__(self, fqn, kind="MANAGED"):
        self.fqn = fqn
        self.kind = kind
        self.phys = None
        self.cols = []  # [name, type, comment, nullable, generated]
        self.provider = "delta"
        self.location = None
        self.partition_cols = []
        self.cluster_cols = []
        self.props = {}
        self.comment = None
        self.owner = None
        self.created = datetime.datetime.now().replace(microsecond=0)
        self.versions = []
        self.constraints = {}
        self.row_filter = None
        self.masks = {}
        self.tags = {}
        self.col_tags = {}
        self.view_sql = None
        self.files = []
        self.removed_files = []
        self.pipeline = None
        self.loaded_files = []
        self.vacuumed_before = -1
        self.identity = None
        self.mv_sql = None
        self.temp_df = None

    @property
    def is_view(self):
        return self.kind in ("VIEW", "TEMP_VIEW")

    @property
    def colnames(self):
        return [c[0] for c in self.cols]

    def ctype(self, name):
        for c in self.cols:
            if c[0].lower() == name.lower():
                return c[1]
        return None

    @property
    def version(self):
        return self.versions[-1]["version"] if self.versions else 0

    def to_state(self):
        d = dict(self.__dict__)
        d["created"] = self.created.isoformat()
        d["temp_df"] = None
        return d

    @staticmethod
    def from_state(d):
        t = TableMeta(d["fqn"])
        t.__dict__.update(d)
        t.created = datetime.datetime.fromisoformat(d["created"])
        return t

USERS = {
    "igor@estudo.dev": ["admins", "engenheiros"],
    "ana@estudo.dev": ["analistas"],
    "joao@estudo.dev": ["engenheiros"],
    "etl-sp@estudo.dev": ["service-principals"],
}

ALL_PRIVS = ["USE CATALOG", "USE SCHEMA", "SELECT", "MODIFY", "CREATE TABLE", "CREATE SCHEMA", "CREATE VOLUME",
             "READ VOLUME", "WRITE VOLUME", "EXECUTE", "CREATE FUNCTION", "BROWSE", "APPLY TAG", "MANAGE",
             "REFRESH", "CREATE MATERIALIZED VIEW", "ALL PRIVILEGES", "CREATE VIEW", "READ FILES", "WRITE FILES",
             "CREATE EXTERNAL TABLE", "CREATE EXTERNAL VOLUME", "CREATE CATALOG"]

def cloud_to_fs(path):
    """mapeia caminhos de nuvem simulados para o sistema de arquivos local."""
    if path is None:
        return None
    p = str(path)
    m = re.match(r"^(s3a?|abfss|gs|wasbs)://(.*)$", p)
    if m:
        return "/cloud/" + m.group(1).replace("s3a", "s3") + "/" + m.group(2).replace("@", "/")
    if p.startswith("dbfs:/"):
        p = p[5:]
    if p.startswith("file:"):
        p = p[5:]
    return p

def fs_to_cloud(path):
    m = re.match(r"^/cloud/(s3|abfss|gs|wasbs)/(.*)$", path or "")
    if m:
        return f"{m.group(1)}://{m.group(2)}"
    return path

class Catalog:
    def __init__(self):
        self.catalogs = {}
        self.tables = {}
        self.volumes = {}
        self.functions = {}
        self.grants = []  # (principal, priv, type, name)
        self.orphans = {}  # location -> TableMeta (tabelas externas dropadas / tabelas por caminho)
        self.current_catalog = "main"
        self.current_schema = "default"
        self.seq = 0
        self.locations = {"s3_datalake": {"url": "s3://empresa-datalake", "credential": "cred_datalake", "owner": "igor@estudo.dev"}}

    def next_id(self):
        self.seq += 1
        return self.seq

    def to_state(self):
        return {
            "catalogs": self.catalogs, "tables": {k: v.to_state() for k, v in self.tables.items() if v.kind != "TEMP_VIEW"},
            "volumes": self.volumes, "functions": self.functions, "grants": self.grants,
            "orphans": {k: v.to_state() for k, v in self.orphans.items()},
            "cc": self.current_catalog, "cs": self.current_schema, "seq": self.seq, "locations": self.locations,
        }

    def load_state(self, d):
        self.catalogs = d["catalogs"]
        self.tables = {k: TableMeta.from_state(v) for k, v in d["tables"].items()}
        self.volumes = d["volumes"]
        self.functions = d["functions"]
        self.grants = [tuple(g) for g in d["grants"]]
        self.orphans = {k: TableMeta.from_state(v) for k, v in d["orphans"].items()}
        self.current_catalog = d["cc"]
        self.current_schema = d["cs"]
        self.seq = d["seq"]
        self.locations = d.get("locations", self.locations)

    def qualify(self, parts):
        parts = [p.lower() for p in parts]
        if len(parts) == 1:
            return f"{self.current_catalog}.{self.current_schema}.{parts[0]}"
        if len(parts) == 2:
            return f"{self.current_catalog}.{parts[0]}.{parts[1]}"
        return ".".join(parts[-3:])

    def schema_exists(self, cat, sch):
        return cat in self.catalogs and sch in self.catalogs[cat]["schemas"]

# ---------------------------------------------------------------- utilidades de parsing por tokens
class TS:
    """cursor sobre tokens significativos (sem espaços)."""
    def __init__(self, toks):
        self.all = [t for t in toks if t.k != "comment"]
        self.t = strip_ws(self.all)
        self.i = 0

    def peek(self, k=0):
        j = self.i + k
        return self.t[j] if j < len(self.t) else None

    def pu(self, k=0):
        t = self.peek(k)
        return t.u if t else None

    def next(self):
        t = self.peek()
        self.i += 1
        return t

    def accept(self, *words):
        n = len(words)
        for k, w in enumerate(words):
            if self.pu(k) != w:
                return False
        self.i += n
        return True

    def expect(self, *words):
        if not self.accept(*words):
            got = self.peek().v if self.peek() else "fim do comando"
            raise ParseException(f"Syntax error at or near '{got}'. Esperado: {' '.join(words)}", "PARSE_SYNTAX_ERROR")

    def name(self):
        parts = []
        t = self.next()
        if t is None or t.k not in ("id", "qid"):
            raise ParseException(f"Syntax error at or near '{t.v if t else 'EOF'}'.", "PARSE_SYNTAX_ERROR")
        parts.append(ident_value(t))
        while self.peek() and self.peek().v == "." and self.peek(1) and self.peek(1).k in ("id", "qid"):
            self.i += 1
            parts.append(ident_value(self.next()))
        return parts

    def paren(self):
        """retorna os tokens (sem espaço) dentro do próximo par de parênteses."""
        if not self.peek() or self.peek().v != "(":
            raise ParseException("Esperado '('.", "PARSE_SYNTAX_ERROR")
        depth, start = 0, self.i
        while self.i < len(self.t):
            v = self.t[self.i].v
            if v == "(":
                depth += 1
            elif v == ")":
                depth -= 1
                if depth == 0:
                    inner = self.t[start + 1:self.i]
                    self.i += 1
                    return inner
            self.i += 1
        raise ParseException("Parênteses não fechados.", "PARSE_SYNTAX_ERROR")

    def paren_ws(self):
        """como paren(), mas preserva espaços (para reescrever subconsultas)."""
        start_tok = self.peek()
        inner = self.paren()
        if not inner:
            return []
        a = next(k for k, x in enumerate(self.all) if x is inner[0])
        b = next(k for k, x in enumerate(self.all) if x is inner[-1])
        return self.all[a:b + 1]

    def rest(self):
        """tokens restantes, preservando espaços, para reescrita."""
        if self.i >= len(self.t):
            return []
        first = self.t[self.i]
        idx = next(k for k, x in enumerate(self.all) if x is first)
        return self.all[idx:]

    def rest_from(self, tok):
        idx = next(k for k, x in enumerate(self.all) if x is tok)
        return self.all[idx:]

    def done(self):
        return self.i >= len(self.t)

def toks_text(toks):
    return " ".join(t.v for t in toks)

def split_commas(toks):
    out, cur, depth = [], [], 0
    for t in toks:
        if t.v in ("(", "["):
            depth += 1
        elif t.v in (")", "]"):
            depth -= 1
        if t.v == "," and depth == 0:
            out.append(cur)
            cur = []
        else:
            cur.append(t)
    if cur:
        out.append(cur)
    return out

def parse_kv_list(toks):
    """('a'='b', 'c' = 'd') ou (a = b) -> dict"""
    d = {}
    for part in split_commas(toks):
        if not part:
            continue
        k = part[0]
        key = str_value(k) if k.k == "str" else ".".join(ident_value(x) for x in part if x.k in ("id", "qid") and part.index(x) < next((j for j, y in enumerate(part) if y.v == "="), len(part)))
        rest = part[next((j for j, y in enumerate(part) if y.v == "="), len(part) - 1) + 1:] if any(y.v == "=" for y in part) else part[1:]
        if rest:
            v = rest[0]
            val = str_value(v) if v.k == "str" else v.v
            d[key] = val
    return d

FN_MAP = {
    "if": "iif", "concat": "spark_concat", "round": "spark_round", "left": "spark_left", "right": "spark_right",
    "first": "spark_first", "last": "spark_last", "current_date": "spark_today", "curdate": "spark_today",
    "current_timestamp": "spark_now", "now": "spark_now", "current_user": "spark_current_user",
    "user": "spark_current_user", "timestamp": "to_timestamp", "date": "to_date", "len": "length",
    "lcase": "lower", "ucase": "upper", "mean": "avg", "std": "stddev", "first_value": "first_value",
    "getdate": "spark_now", "substring": "substr", "rlike": "rlike_fn", "ilike": "ilike_fn", "try_cast": "cast",
    "count_distinct": "count_distinct_fn", "replace": "replace", "char": "char", "lag": "lag", "lead": "lead",
    "isnull": "isnull_fn", "isnotnull": "isnotnull_fn", "to_json": "to_json", "from_json": "from_json_raw",
    "ifnull": "ifnull", "nvl": "nvl", "struct": "struct", "map": "named_struct", "every": "bool_and",
    "some": "bool_or", "any": "bool_or", "regexp_like": "rlike_fn", "iff": "iif", "typeof": "typeof_spark",
    "date_diff": "datediff", "listagg": "string_agg", "dateadd": "date_add", "day_of_week": "dayofweek", "collect_list": "collect_list", "array_size": "size",
}

def type_cast_sql(expr_sql, t):
    t = norm_type(t)
    if t == "string":
        return f"spark_string({expr_sql})"
    if t in ("int", "bigint", "smallint", "tinyint"):
        return f"spark_int({expr_sql})"
    if t in ("double", "float"):
        return f"spark_double({expr_sql})"
    if t.startswith("decimal"):
        sc = int(re.findall(r"\d+", t)[1])
        return f"spark_round(spark_double({expr_sql}), {sc})"
    if t == "boolean":
        return f"spark_bool({expr_sql})"
    if t == "date":
        return f"to_date({expr_sql})"
    if t == "timestamp":
        return f"to_timestamp({expr_sql})"
    return f"({expr_sql})"
