# Notebook runtime do simulador: dbutils, display, magics (%sql, %run, %fs...), execução de células e Jobs.
import sys, os, re, io, json, ast, time, types, traceback, datetime, shutil, fnmatch, glob, uuid, copy
from dbx_base import *
from dbx_core import cloud_to_fs, fs_to_cloud
import dbx_funcs

OUT = []
SECRETS = {"estudo": {"jdbc-password": "S3nh@SuperSecreta!", "api-token": "tok_9f8e7d6c5b4a"}}
STATE = {"spark": None, "notebooks": {}, "widgets": {}, "ns": {}, "job": None, "cell": 0, "nb": None, "exit": None, "redact": set()}

# ---------------------------------------------------------------- saídas
def _redact(s):
    for v in STATE["redact"]:
        s = s.replace(v, "[REDACTED]")
    return s

def emit_text(s):
    s = _redact(str(s))
    if OUT and OUT[-1]["t"] == "text":
        OUT[-1]["v"] += s
    else:
        OUT.append({"t": "text", "v": s})

def emit(o):
    OUT.append(o)

class _Writer(io.TextIOBase):
    def write(self, s):
        emit_text(s)
        return len(s)
    def flush(self):
        pass

def table_output(df, limit=1000):
    from dbx_df import DataFrame
    df._infer_types()
    vis = df._visible()
    _, rows = df._s.q(f"SELECT {', '.join(qi(f.iname) for f in vis)} FROM ({df._sql}) LIMIT {limit + 1}")
    trunc = len(rows) > limit
    rows = rows[:limit]
    return {"t": "table", "cols": [f.name for f in vis], "types": [f.dtype or "string" for f in vis],
            "rows": [[None if v is None else _redact(fmt_cell(v, f.dtype, False)) for v, f in zip(r, vis)] for r in rows], "trunc": trunc}

def display(obj=None, *a, **k):
    from dbx_df import DataFrame, Row, StreamingQuery
    if isinstance(obj, DataFrame):
        if obj._stream is not None:
            s = obj._s
            name = f"display_query_{s.cat.next_id()}"
            q = obj.writeStream.format("memory").queryName(name).trigger(availableNow=True).option("checkpointLocation", f"/tmp/display/{name}").start()
            emit({"t": "note", "v": f"Stream de exibição '{name}' processou {sum(p['numInputRows'] for p in q.recentProgress)} linhas (no Databricks real o display de streaming fica atualizando ao vivo)."})
            obj = s.table(name) if False else s.temp_views[name].temp_df
        obj._s._log_job(obj, 0.0, 0, "display")
        OUT.append(table_output(obj))
        return
    if isinstance(obj, list) and obj and isinstance(obj[0], FileInfo):
        OUT.append({"t": "table", "cols": ["path", "name", "size", "modificationTime"], "types": ["string", "string", "bigint", "bigint"],
                    "rows": [[f.path, f.name, str(f.size), str(f.modificationTime)] for f in obj], "trunc": False})
        return
    if isinstance(obj, list) and obj and isinstance(obj[0], Row) and obj[0].__fields__:
        names = obj[0].__fields__
        OUT.append({"t": "table", "cols": names, "types": ["string"] * len(names), "rows": [[None if v is None else str(v) for v in r] for r in obj], "trunc": False})
        return
    emit_text(repr(obj) + "\n")

def displayHTML(html):
    OUT.append({"t": "html", "v": str(html)})

# ---------------------------------------------------------------- sistema de arquivos
class FileInfo(tuple):
    def __new__(cls, path, name, size, modificationTime):
        t = tuple.__new__(cls, (path, name, size, modificationTime))
        return t
    path = property(lambda s: s[0])
    name = property(lambda s: s[1])
    size = property(lambda s: s[2])
    modificationTime = property(lambda s: s[3])
    def isDir(self):
        return self.name.endswith("/")
    def isFile(self):
        return not self.isDir()
    def __repr__(self):
        return f"FileInfo(path='{self.path}', name='{self.name}', size={self.size}, modificationTime={self.modificationTime})"

def _vol_of(fs):
    m = re.match(r"^/Volumes/([^/]+)/([^/]+)/([^/]+)", fs)
    return ".".join(m.groups()).lower() if m else None

def check_path_read(sess, path):
    fs = cloud_to_fs(path)
    v = _vol_of(fs)
    if v:
        if v not in sess.cat.volumes:
            raise AnalysisException(f"Volume `{v}` does not exist. (caminho {path})", "UC_VOLUME_NOT_FOUND")
        if sess.user != "igor@estudo.dev":
            sess.require("READ VOLUME", "VOLUME", v)
    return fs

def check_path_write(sess, path):
    fs = cloud_to_fs(path)
    if fs.startswith("/databricks-datasets"):
        raise AnalysisException("/databricks-datasets é somente leitura.", "PERMISSION_DENIED")
    v = _vol_of(fs)
    if fs.startswith("/Volumes") and not v:
        raise AnalysisException(f"Caminho inválido em volumes: {path}. Use /Volumes/<catálogo>/<schema>/<volume>/...", "INVALID_VOLUME_PATH")
    if v:
        if v not in sess.cat.volumes:
            raise AnalysisException(f"Volume `{v}` does not exist. Crie com CREATE VOLUME {v}.", "UC_VOLUME_NOT_FOUND")
        if sess.user != "igor@estudo.dev":
            sess.require("WRITE VOLUME", "VOLUME", v)
    return fs

def _disp_path(fs):
    c = fs_to_cloud(fs)
    if c != fs:
        return c
    return "dbfs:" + fs

def fs_ls(sess, path):
    fs = check_path_read(sess, path).rstrip("/") or "/"
    if not os.path.exists(fs):
        raise SparkError(f"java.io.FileNotFoundException: {path} does not exist", None)
    if os.path.isfile(fs):
        st = os.stat(fs)
        return [FileInfo(_disp_path(fs), os.path.basename(fs), st.st_size, int(st.st_mtime * 1000))]
    out = []
    for n in sorted(os.listdir(fs)):
        p = os.path.join(fs, n)
        st = os.stat(p)
        if os.path.isdir(p):
            out.append(FileInfo(_disp_path(p) + "/", n + "/", 0, int(st.st_mtime * 1000)))
        else:
            out.append(FileInfo(_disp_path(p), n, st.st_size, int(st.st_mtime * 1000)))
    return out

def list_files(sess, path, pattern=None, recursive=True):
    fs = check_path_read(sess, path)
    if any(ch in fs for ch in "*?["):
        cands = sorted(glob.glob(fs))
        res = []
        for c in cands:
            if os.path.isdir(c):
                res += list_files(sess, c, pattern)
            else:
                res.append(c)
        return res
    if os.path.isfile(fs):
        return [fs]
    if not os.path.isdir(fs):
        return []
    res = []
    for root, dirs, files in os.walk(fs):
        dirs[:] = sorted(d for d in dirs if not d.startswith("_") and not d.startswith("."))
        for f in sorted(files):
            if f.startswith("_") or f.startswith("."):
                continue
            if pattern and not fnmatch.fnmatch(f, pattern):
                continue
            res.append(os.path.join(root, f))
    return res

class _FS:
    def __init__(self, sess):
        self._s = sess
    def ls(self, path):
        return fs_ls(self._s, path)
    def head(self, file, maxBytes=65536):
        fs = check_path_read(self._s, file)
        if os.path.isdir(fs):
            raise SparkError(f"java.io.FileNotFoundException: {file} is a directory", None)
        with open(fs, encoding="utf-8", errors="replace") as fh:
            data = fh.read()
        if len(data) > maxBytes:
            return f"[Truncated to first {maxBytes} bytes]\n" + data[:maxBytes]
        return data
    def put(self, file, contents, overwrite=False):
        fs = check_path_write(self._s, file)
        if os.path.exists(fs) and not overwrite:
            raise SparkError(f"java.nio.file.FileAlreadyExistsException: {file}. Use overwrite=True.", None)
        os.makedirs(os.path.dirname(fs), exist_ok=True)
        with open(fs, "w") as fh:
            fh.write(contents)
        print(f"Wrote {len(contents.encode())} bytes.")
        return True
    def mkdirs(self, path):
        os.makedirs(check_path_write(self._s, path), exist_ok=True)
        return True
    def rm(self, path, recurse=False):
        fs = check_path_write(self._s, path)
        if not os.path.exists(fs):
            return False
        if os.path.isdir(fs):
            if os.listdir(fs) and not recurse:
                raise SparkError(f"java.io.IOException: {path} is a non-empty directory. Use recurse=True.", None)
            shutil.rmtree(fs)
        else:
            os.remove(fs)
        return True
    def cp(self, src, dst, recurse=False):
        a = check_path_read(self._s, src)
        b = check_path_write(self._s, dst)
        if os.path.isdir(a):
            if not recurse:
                raise SparkError(f"{src} é um diretório: use recurse=True.", None)
            shutil.copytree(a, b, dirs_exist_ok=True)
        else:
            if dst.endswith("/") or os.path.isdir(b):
                b = os.path.join(b, os.path.basename(a))
            os.makedirs(os.path.dirname(b), exist_ok=True)
            shutil.copy(a, b)
        return True
    def mv(self, src, dst, recurse=False):
        self.cp(src, dst, recurse)
        self.rm(src, True)
        return True
    def mounts(self):
        return []
    def help(self, *a):
        print("dbutils.fs: ls, head, put, mkdirs, rm, cp, mv (no Unity Catalog use caminhos /Volumes/<catálogo>/<schema>/<volume>/...)")

class _Widgets:
    def _defs(self):
        return STATE["widgets"].setdefault(STATE["nb"] or "_", {})
    def _add(self, kind, name, default, choices=None, label=None):
        d = self._defs()
        cur = d.get(name, {}).get("value")
        d[name] = {"type": kind, "default": default, "choices": choices, "label": label or name, "value": cur if cur is not None else default}
    def text(self, name, defaultValue="", label=None):
        self._add("text", name, defaultValue, None, label)
    def dropdown(self, name, defaultValue, choices, label=None):
        if defaultValue not in choices:
            raise SparkError(f"Default value {defaultValue} is not in the list of choices.", "INVALID_WIDGET_DEFAULT")
        self._add("dropdown", name, defaultValue, list(choices), label)
    def combobox(self, name, defaultValue, choices, label=None):
        self._add("combobox", name, defaultValue, list(choices), label)
    def multiselect(self, name, defaultValue, choices, label=None):
        self._add("multiselect", name, defaultValue, list(choices), label)
    def get(self, name):
        job = STATE.get("job")
        if job and name in job.get("params", {}):
            return str(job["params"][name])
        d = self._defs()
        if name not in d:
            raise SparkError(f"com.databricks.dbutils_v1.InputWidgetNotDefined: No input widget named {name} is defined", "INPUT_WIDGET_NOT_DEFINED")
        return str(d[name]["value"])
    getArgument = get
    def getAll(self):
        out = {k: str(v["value"]) for k, v in self._defs().items()}
        job = STATE.get("job")
        if job:
            out.update({k: str(v) for k, v in job.get("params", {}).items()})
        return out
    def remove(self, name):
        self._defs().pop(name, None)
    def removeAll(self):
        self._defs().clear()
    def help(self, *a):
        print("dbutils.widgets: text, dropdown, combobox, multiselect, get, getAll, remove, removeAll")

class NotebookExit(Exception):
    def __init__(self, v):
        self.value = v

class _Notebook:
    def exit(self, value=""):
        raise NotebookExit(str(value))
    def run(self, path, timeout_seconds=0, arguments=None):
        nb = find_notebook(path)
        child_id = f"{nb['id']}#run{uuid.uuid4().hex[:6]}"
        saved = (STATE["nb"], STATE.get("job"))
        params = {k: str(v) for k, v in (arguments or {}).items()}
        STATE["job"] = {"params": params, "values": saved[1]["values"] if saved[1] else {}, "task": saved[1]["task"] if saved[1] else None}
        global OUT
        outer = OUT
        OUT = []
        try:
            res = run_notebook_cells(nb, child_id, stop_on_error=True)
        finally:
            OUT = outer
            STATE["nb"], STATE["job"] = saved
        if res["error"]:
            raise SparkError(f"Notebook {path} falhou: {res['error']}", "NOTEBOOK_RUN_FAILED")
        emit({"t": "note", "v": f"Notebook job #{abs(hash(child_id)) % 100000} (simulado): {nb['name']} executado — exit = {res['exit']!r}"})
        return res["exit"] or ""
    def getContext(self):
        return types.SimpleNamespace(notebookPath=lambda: types.SimpleNamespace(get=lambda: f"/Workspace/Users/igor@estudo.dev/{STATE['nb']}"))
    @property
    def entry_point(self):
        return types.SimpleNamespace(getDbutils=lambda: types.SimpleNamespace(notebook=lambda: types.SimpleNamespace(getContext=lambda: types.SimpleNamespace(notebookPath=lambda: types.SimpleNamespace(get=lambda: STATE["nb"])))))

class _TaskValues:
    def set(self, key, value):
        try:
            json.dumps(value)
        except Exception:
            raise SparkError("Task values must be JSON-serializable.", "INVALID_TASK_VALUE")
        job = STATE.get("job")
        if job and job.get("task"):
            job["values"].setdefault(job["task"], {})[key] = value
        else:
            print(f"(fora de um job: taskValues.set('{key}', {value!r}) é ignorado)")
    def get(self, taskKey, key, default=None, debugValue=None):
        job = STATE.get("job")
        if job and job.get("task") is not None:
            v = job["values"].get(taskKey, {})
            if key in v:
                return v[key]
            if default is not None:
                return default
            raise SparkError(f"Task value '{key}' not found for task '{taskKey}'.", "TASK_VALUE_NOT_FOUND")
        if debugValue is None:
            raise TypeError("Must pass debugValue when calling get outside of a job context. debugValue cannot be None.")
        return debugValue

class _Jobs:
    taskValues = _TaskValues()

class _Secrets:
    def get(self, scope, key):
        if scope not in SECRETS or key not in SECRETS[scope]:
            raise SparkError(f"Secret does not exist with scope: {scope} and key: {key}", "SECRET_NOT_FOUND")
        v = SECRETS[scope][key]
        STATE["redact"].add(v)
        return v
    def getBytes(self, scope, key):
        return self.get(scope, key).encode()
    def listScopes(self):
        return [types.SimpleNamespace(name=s) for s in SECRETS]
    def list(self, scope):
        return [types.SimpleNamespace(key=k) for k in SECRETS.get(scope, {})]
    def help(self, *a):
        print("dbutils.secrets: get, getBytes, list, listScopes (escopo de exemplo: 'estudo')")

class _Library:
    def restartPython(self):
        print("(simulador) Python reiniciado: variáveis do notebook foram mantidas neste ambiente local.")
    def help(self):
        print("Use %pip install no Databricks real. No simulador não há acesso à internet.")

class DBUtils:
    def __init__(self, sess):
        self.fs = _FS(sess)
        self.widgets = _Widgets()
        self.notebook = _Notebook()
        self.jobs = _Jobs()
        self.secrets = _Secrets()
        self.library = _Library()
    def help(self):
        print("dbutils: fs, widgets, notebook, jobs (taskValues), secrets, library\nExemplo: dbutils.fs.ls('/Volumes/main/default/raw')")

# ---------------------------------------------------------------- módulos pyspark falsos
def install_modules(sess):
    import dbx_df as D
    def mod(name, **attrs):
        m = types.ModuleType(name)
        for k, v in attrs.items():
            setattr(m, k, v)
        sys.modules[name] = m
        return m
    fnames = {k: v for k, v in D.FUNCTIONS.items() if v is not None}
    fmod = mod("pyspark.sql.functions", **fnames)
    fmod.__all__ = list(fnames)
    tmod = mod("pyspark.sql.types")
    D._install_types(tmod)
    tmod.__all__ = [k for k in dir(tmod) if not k.startswith("_")]
    wmod = mod("pyspark.sql.window", Window=D.Window, WindowSpec=D.WindowSpec)
    errs = dict(AnalysisException=AnalysisException, ParseException=ParseException, PySparkException=SparkError,
                StreamingQueryException=StreamingQueryException, PySparkTypeError=PySparkTypeError, SparkRuntimeException=SparkError,
                PySparkValueError=ValueError, IllegalArgumentException=SparkError)
    emod = mod("pyspark.errors", **errs)
    mod("pyspark.errors.exceptions", **errs)
    mod("pyspark.errors.exceptions.captured", **errs)
    mod("pyspark.errors.exceptions.connect", **errs)
    mod("pyspark.sql.utils", **errs)
    smod = mod("pyspark.sql.streaming", StreamingQuery=D.StreamingQuery, DataStreamWriter=D.DataStreamWriter, DataStreamReader=D.DataFrameReader)
    sqlmod = mod("pyspark.sql", SparkSession=D.SparkSession, DataFrame=D.DataFrame, Row=D.Row, Column=D.Column, Window=D.Window,
                 functions=fmod, types=tmod, window=wmod, streaming=smod, GroupedData=D.GroupedData, DataFrameReader=D.DataFrameReader,
                 DataFrameWriter=D.DataFrameWriter, utils=sys.modules["pyspark.sql.utils"])
    mod("pyspark.sql.dataframe", DataFrame=D.DataFrame)
    mod("pyspark.sql.column", Column=D.Column)
    mod("pyspark.sql.session", SparkSession=D.SparkSession)
    mod("pyspark.sql.connect")
    mod("pyspark.sql.connect.dataframe", DataFrame=D.DataFrame)
    import dbx_pipe
    pip = dbx_pipe.make_module("pyspark.pipelines")
    sys.modules["pyspark.pipelines"] = pip
    mod("pyspark", sql=sqlmod, SparkContext=D._SparkContext, errors=emod, pipelines=pip, __version__="3.5.2", Row=D.Row,
        StorageLevel=types.SimpleNamespace(MEMORY_ONLY="MEMORY_ONLY", MEMORY_AND_DISK="MEMORY_AND_DISK", DISK_ONLY="DISK_ONLY"))
    sys.modules["dlt"] = dbx_pipe.make_module("dlt")
    class PySparkAssertionError(AssertionError):
        pass
    def _rows(df):
        if isinstance(df, list):
            return [tuple(r) for r in df]
        return [tuple(r) for r in df.collect()]
    def assertSchemaEqual(actual, expected):
        a, e = actual.simpleString(), expected.simpleString()
        if a != e:
            raise PySparkAssertionError(f"[DIFFERENT_SCHEMA] Schemas do not match.\n--- actual\n{a}\n+++ expected\n{e}")
    def assertDataFrameEqual(actual, expected, checkRowOrder=False, rtol=1e-5, atol=1e-8, ignoreColumnOrder=False):
        if not isinstance(actual, list) and not isinstance(expected, list):
            if ignoreColumnOrder:
                expected = expected.select(*actual.columns)
            assertSchemaEqual(actual.schema, expected.schema)
        ra, re_ = _rows(actual), _rows(expected)
        key = lambda r: tuple((x is None, str(x)) for x in r)
        if not checkRowOrder:
            ra, re_ = sorted(ra, key=key), sorted(re_, key=key)
        def same(x, y):
            if isinstance(x, float) and isinstance(y, float):
                return abs(x - y) <= atol + rtol * abs(y)
            return x == y
        diff = len(ra) != len(re_) or any(len(x) != len(y) or not all(same(a, b) for a, b in zip(x, y)) for x, y in zip(ra, re_))
        if diff:
            pct = 100 * sum(1 for x, y in zip(ra, re_) if x != y) / max(len(ra), len(re_), 1)
            lines = "\n".join(f"{'!' if x != y else ' '} {x} | {y}" for x, y in zip(ra, re_))
            raise PySparkAssertionError(f"[DIFFERENT_ROWS] Results do not match: ( {pct:.2f} % )\n*** actual | expected ***\n{lines}" + (f"\n(actual: {len(ra)} linhas, expected: {len(re_)} linhas)" if len(ra) != len(re_) else ""))
    mod("pyspark.testing", assertDataFrameEqual=assertDataFrameEqual, assertSchemaEqual=assertSchemaEqual)
    mod("pyspark.testing.utils", assertDataFrameEqual=assertDataFrameEqual, assertSchemaEqual=assertSchemaEqual)
    sys.modules["pyspark.errors"].PySparkAssertionError = PySparkAssertionError
    mod("delta", tables=None)
    mod("delta.tables", DeltaTable=D.DeltaTable, DeltaMergeBuilder=D.DeltaMergeBuilder)
    sys.modules["delta"].tables = sys.modules["delta.tables"]
    sys.modules["delta"].DeltaTable = D.DeltaTable
    rt = mod("databricks.sdk.runtime", spark=sess, dbutils=STATE["dbutils"], display=display, displayHTML=displayHTML)
    mod("databricks.sdk", runtime=rt)
    mod("databricks", sdk=sys.modules["databricks.sdk"])

# ---------------------------------------------------------------- notebooks
def find_notebook(path):
    nbs = STATE["notebooks"]
    p = path.strip().strip("\"'")
    key = p.split("/")[-1].lower()
    for nid, nb in nbs.items():
        if nid == p or nb["name"].lower() == key or nb.get("path", "").lower() == p.lower():
            return dict(nb, id=nid)
    raise SparkError(f"Notebook not found: {path}. Notebooks disponíveis: {', '.join(nb['name'] for nb in nbs.values())}", "RESOURCE_DOES_NOT_EXIST")

def base_ns(sess):
    def sql(q):
        return sess.sql(q)
    def table(n):
        return sess.table(n)
    def getArgument(n, d=None):
        try:
            return STATE["dbutils"].widgets.get(n)
        except Exception:
            return d
    return {"spark": sess, "sc": sess.sparkContext, "sqlContext": sess, "dbutils": STATE["dbutils"], "display": display,
            "displayHTML": displayHTML, "sql": sql, "table": table, "getArgument": getArgument, "__name__": "__main__"}

def get_ns(nb_id):
    ns = STATE["ns"].get(nb_id)
    if ns is None:
        ns = base_ns(STATE["spark"])
        STATE["ns"][nb_id] = ns
    return ns

def _sql_subst(code):
    job = STATE.get("job")
    vals = {}
    try:
        vals = STATE["dbutils"].widgets.getAll()
    except Exception:
        pass
    def rep(m):
        k = m.group(1)
        if k in vals:
            return vals[k]
        return m.group(0)
    code = re.sub(r"\$\{(\w+)\}", rep, code)
    code = re.sub(r"\{\{\s*(\w+)\s*\}\}", rep, code)
    def rep2(m):
        k = m.group(1)
        if k in vals:
            return sql_str(vals[k])
        return m.group(0)
    code = re.sub(r"(?<![:\w]):(\w+)\b", rep2, code)
    return code

def run_sql_text(sess, code, ns):
    stmts = split_statements(_sql_subst(code))
    res = None
    for st in stmts:
        res = sess.exec_stmt(st)
    if res is None:
        return
    ns["_sqldf"] = res
    if getattr(res, "_is_ok", False):
        emit({"t": "ok", "v": "OK"})
        return
    if not res._visible() or (len(res._visible()) == 1 and res._visible()[0].name == "_ok"):
        emit({"t": "ok", "v": "OK"})
        return
    OUT.append(table_output(res))

def fmt_exc(e, code=None):
    from dbx_df import DataFrame
    if isinstance(e, NotebookExit):
        return None
    name = getattr(e, "pyname", None) or type(e).__name__
    msg = str(e)
    tb = traceback.extract_tb(e.__traceback__)
    lines = [f for f in tb if f.filename.startswith("<command")]
    where = ""
    if lines:
        f = lines[-1]
        src = code.splitlines()[f.lineno - 1] if code and f.lineno and f.lineno <= len(code.splitlines()) else ""
        where = f"File {f.filename}, line {f.lineno}\n    {src.strip()}\n"
    if isinstance(e, SyntaxError):
        where = f"File <command>, line {e.lineno}\n    {(e.text or '').rstrip()}\n    {' ' * max(0, (e.offset or 1) - 1)}^\n"
        msg = e.msg
    return {"t": "error", "ename": name, "msg": _redact(msg), "where": where}

def run_python(code, ns):
    tree = ast.parse(code, f"<command-{STATE['cell']}>")
    last = None
    if tree.body and isinstance(tree.body[-1], ast.Expr):
        last = tree.body.pop()
    exec(compile(tree, f"<command-{STATE['cell']}>", "exec"), ns)
    if last is not None:
        v = eval(compile(ast.Expression(last.value), f"<command-{STATE['cell']}>", "eval"), ns)
        if v is not None:
            from dbx_df import DataFrame, StreamingQuery
            if isinstance(v, DataFrame):
                emit({"t": "dfvar", "v": f"Out: {v!r}"})
            else:
                emit_text(repr(v) + "\n")
    return tree

def _assigned_names(code):
    try:
        t = ast.parse(code)
    except Exception:
        return []
    names = []
    for n in ast.walk(t):
        if isinstance(n, ast.Assign):
            for tg in n.targets:
                for x in ast.walk(tg):
                    if isinstance(x, ast.Name):
                        names.append(x.id)
        elif isinstance(n, (ast.AnnAssign, ast.AugAssign)) and isinstance(n.target, ast.Name):
            names.append(n.target.id)
    return names

def run_cell(code, lang="python", nb_id="scratch"):
    """executa uma célula e devolve as saídas."""
    global OUT
    OUT = []
    sess = STATE["spark"]
    STATE["cell"] += 1
    STATE["nb"] = nb_id
    ns = get_ns(nb_id)
    t0 = time.time()
    old_out, old_err = sys.stdout, sys.stderr
    sys.stdout = sys.stderr = _Writer()
    err = None
    try:
        sess.tick()
    except Exception:
        pass
    try:
        _exec_cell(code, lang, ns)
    except NotebookExit as e:
        emit({"t": "note", "v": f"Notebook exited: {e.value}"})
        STATE["exit"] = e.value
    except BaseException as e:
        err = fmt_exc(e, code)
        OUT.append(err)
    finally:
        sys.stdout, sys.stderr = old_out, old_err
    dfv = []
    try:
        from dbx_df import DataFrame
        for n in dict.fromkeys(_assigned_names(code)):
            v = ns.get(n)
            if isinstance(v, DataFrame):
                try:
                    dfv.append({"name": n, "schema": ", ".join(f"{f.name}: {f.dtype or '?'}" for f in v._infer_types()._visible())[:300], "stream": v.isStreaming})
                except Exception:
                    pass
    except Exception:
        pass
    return {"outputs": OUT, "error": err is not None, "secs": round(time.time() - t0, 3), "dfvars": dfv,
            "widgets": STATE["widgets"].get(nb_id, {}), "user": sess.user, "streams": streams_info(sess),
            "ctx": {"catalog": sess.cat.current_catalog, "schema": sess.cat.current_schema}}

def _exec_cell(code, lang, ns):
    sess = STATE["spark"]
    stripped = code.lstrip()
    first = stripped.split("\n", 1)[0].strip() if stripped else ""
    body = stripped.split("\n", 1)[1] if "\n" in stripped else ""
    if first.startswith("%"):
        magic = first.split()[0].lower()
        arg = first[len(magic):].strip()
        if magic == "%sql":
            return run_sql_text(sess, (arg + "\n" + body).strip(), ns)
        if magic == "%python":
            return run_python((arg + "\n" + body) if arg else body, ns)
        if magic == "%md":
            emit({"t": "md", "v": (arg + "\n" + body).strip()})
            return
        if magic == "%run":
            nb = find_notebook(arg)
            for c in nb["cells"]:
                if c.get("lang") == "md" or c["code"].lstrip().startswith("%md"):
                    continue
                _exec_cell(c["code"], c.get("lang", nb.get("lang", "python")), ns)
            emit({"t": "note", "v": f"%run {arg}: {len(nb['cells'])} células executadas neste contexto."})
            return
        if magic == "%fs":
            return run_fs_magic(arg, sess)
        if magic == "%sh":
            return run_sh(arg + ("\n" + body if body else ""), sess)
        if magic == "%pip":
            emit_text("(simulador) Sem internet: %pip não instala pacotes aqui. Já disponíveis: pyspark (simulado), delta, dlt, pyspark.pipelines, json, re, math, datetime, random, collections, itertools.\n")
            return
        if magic in ("%scala", "%r"):
            emit_text(f"(simulador) {magic} não é suportado: estude com Python e SQL (são as linguagens do exame).\n")
            return
        if magic == "%restart_python":
            STATE["ns"].pop(STATE["nb"], None)
            emit_text("Python reiniciado: o estado do notebook foi limpo.\n")
            return
        raise SparkError(f"Magic command {magic} não reconhecido. Use %python, %sql, %md, %run, %fs, %sh ou %pip.", "UNKNOWN_MAGIC")
    if lang == "sql":
        return run_sql_text(sess, code, ns)
    if lang == "md":
        emit({"t": "md", "v": code})
        return
    run_python(code, ns)

def run_fs_magic(arg, sess):
    parts = arg.split()
    if not parts:
        raise SparkError("Uso: %fs ls <caminho>", None)
    cmd, rest = parts[0], parts[1:]
    fs = STATE["dbutils"].fs
    if cmd == "ls":
        display(fs.ls(rest[0] if rest else "/Volumes"))
    elif cmd == "head":
        emit_text(fs.head(rest[0]) + "\n")
    elif cmd == "rm":
        r = "-r" in rest
        emit_text(str(fs.rm([x for x in rest if x != "-r"][0], r)) + "\n")
    elif cmd == "mkdirs":
        emit_text(str(fs.mkdirs(rest[0])) + "\n")
    elif cmd == "cp":
        r = "-r" in rest
        a = [x for x in rest if x != "-r"]
        emit_text(str(fs.cp(a[0], a[1], r)) + "\n")
    else:
        raise SparkError(f"%fs {cmd} não suportado (use ls, head, rm, mkdirs, cp).", None)

def run_sh(cmd, sess):
    for line in cmd.strip().splitlines():
        p = line.split()
        if not p:
            continue
        if p[0] == "ls":
            d = cloud_to_fs([x for x in p[1:] if not x.startswith("-")][0] if len([x for x in p[1:] if not x.startswith("-")]) else "/Volumes")
            for n in sorted(os.listdir(d)):
                emit_text(n + "\n")
        elif p[0] in ("cat", "head"):
            with open(cloud_to_fs(p[-1])) as fh:
                txt = fh.read()
            emit_text(("\n".join(txt.splitlines()[:10]) if p[0] == "head" else txt) + "\n")
        elif p[0] == "pwd":
            emit_text("/Workspace/Users/igor@estudo.dev\n")
        elif p[0] == "echo":
            emit_text(" ".join(p[1:]) + "\n")
        elif p[0] == "wc":
            with open(cloud_to_fs(p[-1])) as fh:
                emit_text(f"{len(fh.read().splitlines())} {p[-1]}\n")
        else:
            emit_text(f"(simulador) %sh suporta só ls, cat, head, wc, pwd, echo. '{p[0]}' não disponível.\n")

def run_notebook_cells(nb, nb_id, stop_on_error=True, params=None):
    """roda todas as células de um notebook em um namespace novo (para jobs e dbutils.notebook.run)."""
    global OUT
    STATE["ns"].pop(nb_id, None)
    ns = get_ns(nb_id)
    STATE["nb"] = nb_id
    STATE["widgets"].setdefault(nb_id, {})
    exitv, error = None, None
    old_out, old_err = sys.stdout, sys.stderr
    sys.stdout = sys.stderr = _Writer()
    try:
        for c in nb["cells"]:
            if c.get("lang") == "md":
                continue
            STATE["cell"] += 1
            try:
                _exec_cell(c["code"], c.get("lang", "python"), ns)
            except NotebookExit as e:
                exitv = e.value
                break
            except BaseException as e:
                error = fmt_exc(e, c["code"])
                OUT.append(error)
                if stop_on_error:
                    break
    finally:
        sys.stdout, sys.stderr = old_out, old_err
    return {"exit": exitv, "error": (f"{error['ename']}: {error['msg']}" if error else None), "outputs": OUT}

def streams_info(sess):
    out = []
    for q in sess.streams._all[-10:]:
        lp = q.lastProgress or {}
        out.append({"id": q.id[:8], "name": q.name, "active": q.isActive, "batches": q._batch, "lastRows": lp.get("numInputRows", 0),
                    "sink": sess._sink_desc(q), "error": str(q._exc)[:300] if q._exc else None})
    return out

# ---------------------------------------------------------------- Jobs (Lakeflow Jobs)
def _resolve_refs(v, ctx):
    if not isinstance(v, str):
        return v
    def rep(m):
        expr = m.group(1).strip()
        parts = expr.split(".")
        try:
            if parts[0] == "job" and parts[1] == "parameters":
                return str(ctx["params"][parts[2]])
            if parts[0] == "job" and parts[1] in ("run_id", "id"):
                return str(ctx["run_id"] if parts[1] == "run_id" else ctx["job_id"])
            if parts[0] == "job" and parts[1] == "name":
                return ctx["job_name"]
            if parts[0] == "job" and parts[1] == "start_time":
                st = ctx["start"]
                return {"iso_date": st[:10], "iso_datetime": st, "year": st[:4]}.get(parts[2] if len(parts) > 2 else "iso_datetime", st)
            if parts[0] == "job" and parts[1] == "trigger":
                return ctx.get("trigger", "manual")
            if parts[0] == "tasks" and parts[2] == "values":
                v = ctx["values"][parts[1]][parts[3]]
                return v if isinstance(v, str) else json.dumps(v)
            if parts[0] == "tasks" and parts[2] in ("result_state", "error_code"):
                return ctx["states"].get(parts[1], {}).get("state", "").lower()
            if parts[0] == "task" and parts[1] == "name":
                return ctx.get("task", "")
            if parts[0] == "input":
                v = ctx.get("input")
                if len(parts) > 1 and isinstance(v, dict):
                    v = v.get(parts[1])
                return v if isinstance(v, str) else json.dumps(v)
            if parts[0] == "workspace" and parts[1] == "id":
                return "1234567890123456"
        except (KeyError, IndexError):
            raise SparkError(f"Referência dinâmica inválida: {{{{{expr}}}}}", "INVALID_DYNAMIC_VALUE_REFERENCE")
        raise SparkError(f"Referência dinâmica desconhecida: {{{{{expr}}}}}", "INVALID_DYNAMIC_VALUE_REFERENCE")
    return re.sub(r"\{\{(.*?)\}\}", rep, v)

def _cmp(a, op, b):
    try:
        x, y = float(a), float(b)
    except (TypeError, ValueError):
        x, y = str(a), str(b)
    return {"EQUAL_TO": x == y, "NOT_EQUAL": x != y, "GREATER_THAN": x > y, "GREATER_THAN_OR_EQUAL": x >= y,
            "LESS_THAN": x < y, "LESS_THAN_OR_EQUAL": x <= y}[op]

def run_job(job, prev=None, trigger="manual"):
    """executa um job (lista de tarefas com dependências e condições). prev = execução anterior para 'repair run'."""
    global OUT
    sess = STATE["spark"]
    tasks = {t["task_key"]: t for t in job["tasks"]}
    order, seen, temp = [], set(), set()
    def visit(k):
        if k in seen:
            return
        if k in temp:
            raise SparkError(f"O job tem um ciclo de dependências envolvendo a tarefa '{k}'.", "INVALID_JOB_DAG")
        temp.add(k)
        for d in tasks[k].get("depends_on", []):
            if d["task_key"] not in tasks:
                raise SparkError(f"A tarefa '{k}' depende de '{d['task_key']}', que não existe.", "INVALID_JOB_DAG")
            visit(d["task_key"])
        temp.discard(k)
        seen.add(k)
        order.append(k)
    for k in tasks:
        visit(k)
    run_id = int(time.time() * 1000) % 10**9
    ctx = {"params": {p["name"]: p["default"] for p in job.get("parameters", [])}, "values": {}, "states": {}, "run_id": run_id,
           "job_id": job.get("id", 1), "job_name": job.get("name", "job"), "start": datetime.datetime.now().replace(microsecond=0).isoformat(), "trigger": trigger}
    if prev and job.get("_params_override") is None:
        ctx["params"].update(prev.get("parameters", {}))
    if job.get("_params_override"):
        ctx["params"].update(job["_params_override"])
    keep = set()
    if prev:
        for t in prev["tasks"]:
            if t["state"] in ("SUCCESS", "EXCLUDED"):
                keep.add(t["key"])
                ctx["states"][t["key"]] = {"state": t["state"], "outcome": t.get("outcome")}
                ctx["values"][t["key"]] = t.get("values", {})
    results = []
    for k in order:
        t = tasks[k]
        if k in keep:
            old = [x for x in prev["tasks"] if x["key"] == k][0]
            results.append(dict(old, reused=True))
            continue
        deps = t.get("depends_on", [])
        dstates = []
        excluded = False
        for d in deps:
            ds = ctx["states"].get(d["task_key"], {"state": "SKIPPED"})
            st = ds["state"]
            if d.get("outcome") is not None and st == "SUCCESS":
                if str(ds.get("outcome")).lower() != str(d["outcome"]).lower():
                    st = "EXCLUDED"
            dstates.append(st)
        run_if = t.get("run_if", "ALL_SUCCESS")
        succ = [s == "SUCCESS" for s in dstates]
        fail = [s in ("FAILED", "UPSTREAM_FAILED", "TIMEDOUT") for s in dstates]
        done_ok = True
        if deps:
            if run_if == "ALL_SUCCESS":
                done_ok = all(succ)
            elif run_if == "AT_LEAST_ONE_SUCCESS":
                done_ok = any(succ)
            elif run_if == "NONE_FAILED":
                done_ok = not any(fail) and not all(s == "EXCLUDED" for s in dstates)
            elif run_if == "ALL_DONE":
                done_ok = True
            elif run_if == "AT_LEAST_ONE_FAILED":
                done_ok = any(fail)
            elif run_if == "ALL_FAILED":
                done_ok = all(fail)
        res = {"key": k, "type": t.get("type", "notebook"), "start": datetime.datetime.now().strftime("%H:%M:%S"), "attempts": 0, "outputs": [], "values": {}}
        if not done_ok:
            if deps and all(s == "EXCLUDED" for s in dstates) or (any(s == "EXCLUDED" for s in dstates) and run_if == "ALL_SUCCESS" and not any(fail)):
                res["state"] = "EXCLUDED"
                res["message"] = "Tarefa excluída: o ramo da condição não foi escolhido."
            else:
                res["state"] = "UPSTREAM_FAILED" if any(fail) else "SKIPPED"
                res["message"] = f"Não executada: condição run_if={run_if} não satisfeita (dependências: {', '.join(f'{d['task_key']}={s}' for d, s in zip(deps, dstates))})."
            ctx["states"][k] = {"state": res["state"]}
            res["secs"] = 0
            results.append(res)
            continue
        retries = int(t.get("max_retries", 0) or 0)
        t0 = time.time()
        for attempt in range(retries + 1):
            res["attempts"] = attempt + 1
            ctx["task"] = k
            try:
                out = _run_task(t, ctx, sess)
                res.update(out)
                if res.get("state") != "FAILED":
                    break
            except Exception as e:
                res["state"] = "FAILED"
                res["message"] = f"{getattr(e, 'pyname', type(e).__name__)}: {e}"
        res["secs"] = round(time.time() - t0, 2)
        ctx["states"][k] = {"state": res["state"], "outcome": res.get("outcome")}
        res["values"] = ctx["values"].get(k, {})
        results.append(res)
    states = [r["state"] for r in results]
    leaf = [r for r in results if not any(r["key"] in [d["task_key"] for d in tasks[x].get("depends_on", [])] for x in tasks)]
    overall = "SUCCESS"
    if any(s in ("FAILED", "UPSTREAM_FAILED") for s in states):
        overall = "FAILED"
        if all(r["state"] in ("SUCCESS", "EXCLUDED", "SKIPPED") for r in leaf):
            overall = "SUCCESS_WITH_FAILURES" if False else "FAILED"
    STATE["job"] = None
    return {"run_id": run_id, "job": job.get("name"), "start": ctx["start"], "state": overall, "tasks": results,
            "parameters": ctx["params"], "trigger": trigger, "repair": bool(prev)}

def _run_task(t, ctx, sess):
    typ = t.get("type", "notebook")
    if typ == "condition":
        c = t["condition"]
        a = _resolve_refs(c.get("left", ""), ctx)
        b = _resolve_refs(c.get("right", ""), ctx)
        r = _cmp(a, c.get("op", "EQUAL_TO"), b)
        return {"state": "SUCCESS", "outcome": "true" if r else "false", "message": f"Condição: '{a}' {c.get('op')} '{b}' → {str(r).lower()}"}
    if typ == "notebook":
        params = {k: _resolve_refs(v, ctx) for k, v in (t.get("base_parameters") or {}).items()}
        params.update({k: str(v) for k, v in ctx["params"].items()})
        return _run_nb_task(t["notebook"], params, ctx)
    if typ == "sql":
        STATE["job"] = {"params": ctx["params"], "values": ctx["values"], "task": t["task_key"]}
        global OUT
        OUT = []
        q = _resolve_refs(t.get("sql", ""), ctx)
        try:
            run_sql_text(sess, q, {})
            return {"state": "SUCCESS", "outputs": OUT[:5]}
        except Exception as e:
            return {"state": "FAILED", "message": f"{getattr(e, 'pyname', type(e).__name__)}: {e}", "outputs": OUT[:5]}
    if typ == "pipeline":
        import dbx_pipe
        defs = STATE.get("pipelines", {})
        p = defs.get(t.get("pipeline"))
        if p is None:
            return {"state": "FAILED", "message": f"Pipeline '{t.get('pipeline')}' não encontrado. Crie-o na aba Pipelines."}
        r = dbx_pipe.run_pipeline(sess, p, full_refresh=bool(t.get("full_refresh")))
        return {"state": "SUCCESS" if r["state"] == "COMPLETED" else "FAILED", "message": f"Pipeline update {r['state']}" + (f": {r.get('error')}" if r.get("error") else ""), "pipeline": r}
    if typ == "for_each":
        inputs = _resolve_refs(t.get("inputs", "[]"), ctx)
        try:
            items = json.loads(inputs) if isinstance(inputs, str) else inputs
        except Exception:
            return {"state": "FAILED", "message": f"inputs do for_each não é um JSON válido: {inputs}"}
        sub = t.get("for_task", {})
        iters = []
        ok = True
        for it in items:
            c2 = dict(ctx, input=it)
            params = {k: _resolve_refs(v, c2) for k, v in (sub.get("base_parameters") or {}).items()}
            params.update({k: str(v) for k, v in ctx["params"].items()})
            r = _run_nb_task(sub.get("notebook"), params, c2)
            iters.append({"input": it, "state": r["state"], "message": r.get("message"), "exit": r.get("exit")})
            ok = ok and r["state"] == "SUCCESS"
        return {"state": "SUCCESS" if ok else "FAILED", "iterations": iters, "message": f"{sum(1 for i in iters if i['state'] == 'SUCCESS')}/{len(iters)} iterações com sucesso"}
    return {"state": "FAILED", "message": f"Tipo de tarefa não suportado no simulador: {typ}"}

def _run_nb_task(path, params, ctx):
    global OUT
    nb = find_notebook(path)
    STATE["job"] = {"params": params, "values": ctx["values"], "task": ctx["task"]}
    OUT = []
    r = run_notebook_cells(nb, f"job::{ctx['task']}::{nb['id']}", stop_on_error=True)
    outs = r["outputs"][-12:]
    if r["error"]:
        return {"state": "FAILED", "message": r["error"], "outputs": outs, "exit": r["exit"]}
    return {"state": "SUCCESS", "outputs": outs, "exit": r["exit"], "message": f"Notebook concluído" + (f" — exit: {r['exit']}" if r["exit"] else "")}
