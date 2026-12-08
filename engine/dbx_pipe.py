# Lakeflow Spark Declarative Pipelines (antigo Delta Live Tables) simulado: dlt / pyspark.pipelines, SQL, expectations, AUTO CDC e event log.
import sys, os, re, json, time, types, uuid, shutil, datetime, traceback, copy
from dbx_base import *
from dbx_core import TS, cloud_to_fs, split_commas, parse_kv_list

CTX = None  # contexto do pipeline em execução

def _now():
    return datetime.datetime.now().replace(microsecond=0).isoformat() + "Z"

class Dataset:
    def __init__(self, name, kind, lang):
        self.name = name
        self.kind = kind          # ST, MV, VIEW
        self.lang = lang
        self.fn = None
        self.toks = None
        self.expectations = []    # (nome, condição, ação: warn/drop/fail)
        self.comment = None
        self.props = {}
        self.partition = []
        self.cluster = []
        self.schema = None
        self.temporary = False
        self.flows = []           # fluxos extras: dict(name, kind=append/cdc, fn/toks/spec, once)
        self.explicit = False     # create_streaming_table sem consulta
        self.df = None
        self.inputs = set()
        self.metrics = {}

class PipelineContext:
    def __init__(self, sess, p, full_refresh=False, refresh=None):
        self.sess = sess
        self.p = p
        self.pid = p["id"]
        self.catalog = p.get("catalog", "main")
        self.schema = p.get("schema", "default")
        self.full = full_refresh
        self.only = set(refresh or [])
        self.defs = {}
        self.order = []
        self.phase = "define"
        self.stack = []
        self.done = set()
        self.events = []
        self.cur_src = None
        self.cur_inputs = None
        self.root = f"/pipelines/{self.pid}"

    # ---------- eventos
    def ev(self, etype, msg, level="INFO", details=None, flow=None, dataset=None):
        self.events.append({"id": str(uuid.uuid4()), "timestamp": _now(), "event_type": etype, "level": level, "message": msg,
                            "origin": {"pipeline_id": self.pid, "pipeline_name": self.p.get("name"), "update_id": self.update_id,
                                       "flow_name": flow, "dataset_name": dataset},
                            "details": details or {}})

    # ---------- nomes
    def fqn(self, name):
        parts = name.split(".")
        if len(parts) == 3:
            return name.lower()
        if len(parts) == 2:
            return f"{self.catalog}.{parts[0]}.{parts[1]}".lower()
        return f"{self.catalog}.{self.schema}.{name}".lower()

    def ds_name(self, parts):
        parts = [p.strip("`") for p in parts]
        low = [p.lower() for p in parts]
        if len(low) == 2 and low[0] == "live":
            n = low[1]
            if n not in self.defs:
                raise AnalysisException(f"Failed to read dataset '{parts[1]}'. Dataset is not defined in the pipeline.", "DLT_DATASET_NOT_FOUND")
            return n
        if len(low) == 1 and low[0] in self.defs:
            return low[0]
        if len(low) == 2 and low[0] == self.schema.lower() and low[1] in self.defs:
            return low[1]
        if len(low) == 3 and low[0] == self.catalog.lower() and low[1] == self.schema.lower() and low[2] in self.defs:
            return low[2]
        return None

    def _depend(self, n):
        if self.phase != "run":
            return
        if self.cur_inputs is not None:
            self.cur_inputs.add(n)
        self.materialize(n)

    def _meta_for(self, n):
        return self.sess.cat.tables.get(self.fqn(n))

    # ---------- ganchos chamados pelo motor SQL/DataFrame
    def resolve(self, parts, streaming=False, rw=None):
        n = self.ds_name(parts)
        if n is None:
            if streaming:
                df = self._stream_of_table(parts)
                if rw is not None:
                    rw.metas.append(types.SimpleNamespace(cols=[[f.name, f.dtype] for f in df._visible()], fqn=".".join(parts)))
                return "(" + df._sql + ")"
            return None
        self._depend(n)
        d = self.defs[n]
        if d.kind == "VIEW":
            df = d.df
            if df is None:
                raise AnalysisException(f"View '{n}' ainda não foi resolvida.", "DLT_DATASET_NOT_READY")
            if df._stream is not None:
                if not streaming:
                    pass
                self.cur_src = df._stream
            if rw is not None:
                rw.metas.append(types.SimpleNamespace(cols=[[f.name, f.dtype] for f in df._visible()], fqn=n))
            return "(" + df._sql + ")"
        m = self._meta_for(n)
        if rw is not None and m is not None:
            rw.metas.append(m)
        if streaming:
            if d.kind == "MV":
                raise AnalysisException(f"Não é possível ler a materialized view '{n}' como stream (STREAM()/read_stream). Leia-a em modo batch.", "DLT_STREAMING_READ_OF_MV")
            df = self._stream_of_table(self.fqn(n).split("."))
            return "(" + df._sql + ")"
        return m.phys

    def _stream_of_table(self, parts):
        import dbx_df
        saved = self.sess.pipe_ctx
        self.sess.pipe_ctx = None
        try:
            df = dbx_df._stream_table(self.sess, parts, {})
        finally:
            self.sess.pipe_ctx = saved
        self.cur_src = df._stream
        return df

    def table_df(self, parts):
        n = self.ds_name(parts)
        if n is None:
            return None
        self._depend(n)
        d = self.defs[n]
        from dbx_df import DataFrame
        if d.kind == "VIEW":
            if d.df._stream is not None:
                raise AnalysisException(f"A view '{n}' é de streaming: leia com spark.readStream.table('{n}') / dlt.read_stream.", "DLT_BATCH_READ_OF_STREAM")
            return d.df
        m = self._meta_for(n)
        return DataFrame._from_sql(self.sess, f"SELECT * FROM {m.phys}", [m], [("Scan", f"delta {m.fqn}")])

    def stream_df(self, parts, opts):
        n = self.ds_name(parts)
        if n is None:
            return None
        self._depend(n)
        d = self.defs[n]
        if d.kind == "VIEW":
            if d.df._stream is None:
                raise AnalysisException(f"A view '{n}' não é de streaming; leia com spark.read.table / dlt.read.", "DLT_STREAM_READ_OF_BATCH")
            self.cur_src = d.df._stream
            return d.df
        if d.kind == "MV":
            raise AnalysisException(f"Não é possível ler a materialized view '{n}' como stream. Materialized views não são fontes de streaming (append-only); use spark.read.table('{n}').", "DLT_STREAMING_READ_OF_MV")
        import dbx_df
        saved = self.sess.pipe_ctx
        self.sess.pipe_ctx = None
        try:
            df = dbx_df._stream_table(self.sess, self.fqn(n).split("."), opts)
        finally:
            self.sess.pipe_ctx = saved
        self.cur_src = df._stream
        return df

    def stream_read_files(self, path, fmt, opts, rw=None):
        import dbx_df
        o = dict(opts)
        o.setdefault("cloudFiles.format", fmt or "json")
        o.setdefault("cloudFiles.schemaLocation", f"{self.root}/autoloader/{self._cur_name()}/schema")
        if "schema" in o:
            sch = o.pop("schema")
        else:
            sch = None
        rd = self.sess.readStream.format("cloudFiles").options(**o)
        if sch:
            rd = rd.schema(sch)
        df = rd.load(path)
        self.cur_src = df._stream
        if rw is not None:
            rw.metas.append(types.SimpleNamespace(cols=[[f.name, f.dtype] for f in df._fields], fqn=path))
        return "(" + df._sql + ")"

    def _cur_name(self):
        return self.stack[-1] if self.stack else "x"

    # ---------- definição via SQL
    def sql_define(self, s, kind, replace, temp):
        if self.phase != "define":
            raise AnalysisException("Definições de datasets só podem aparecer no código-fonte do pipeline.", "DLT_INVALID_DEFINITION")
        name = ".".join(s.name())
        k = {"MATERIALIZED": "MV", "STREAMING": "ST", "VIEW": "VIEW", "LIVE": "MV"}[kind]
        d = Dataset(name.lower().split(".")[-1], k, "sql")
        d.temporary = temp
        if s.peek() is not None and s.peek().v == "(":
            inner = s.paren_ws()
            cols = []
            for part in split_commas(inner):
                pt = TS(part)
                if pt.accept("CONSTRAINT"):
                    cname = pt.next().v
                    pt.expect("EXPECT")
                    cond = detok(pt.paren_ws()) if pt.peek().v == "(" else ""
                    act = "warn"
                    if pt.accept("ON", "VIOLATION"):
                        act = "drop" if pt.accept("DROP") else ("fail" if pt.accept("FAIL") else "warn")
                    d.expectations.append((cname, cond.strip(), act))
                else:
                    cols.append(detok(part).strip())
            if cols:
                d.schema = ", ".join(cols)
        while not s.done() and s.pu() != "AS":
            if s.accept("COMMENT"):
                d.comment = str_value(s.next())
            elif s.accept("TBLPROPERTIES"):
                d.props = parse_kv_list(s.paren())
            elif s.accept("PARTITIONED", "BY"):
                d.partition = [ident_value(t) for t in s.paren() if t.k in ("id", "qid")]
            elif s.accept("CLUSTER", "BY"):
                d.cluster = [ident_value(t) for t in s.paren() if t.k in ("id", "qid")]
            elif s.accept("CONSTRAINT"):
                cname = s.next().v
                s.expect("EXPECT")
                cond = detok(s.paren_ws())
                act = "warn"
                if s.accept("ON", "VIOLATION"):
                    act = "drop" if s.accept("DROP") else ("fail" if s.accept("FAIL") else "warn")
                    s.accept("ROW") or s.accept("UPDATE")
                d.expectations.append((cname, cond.strip(), act))
            else:
                s.next()
        if s.accept("AS"):
            d.toks = s.rest()
            if k == "MV":
                if any(t.k == "id" and t.u == "STREAM" for t in d.toks):
                    if kind == "LIVE":
                        d.kind = "ST"
        else:
            if k != "ST":
                raise ParseException(f"{name}: a definição precisa de AS <consulta>.", "PARSE_SYNTAX_ERROR")
            d.explicit = True
        self.add(d)
        return self.sess._ok()

    def sql_flow(self, s):
        fname = s.next().v
        s.expect("AS")
        if s.pu() in ("AUTO", "APPLY"):
            spec = self._parse_cdc(s)
            spec["flow"] = fname
            self.add_cdc(spec)
            return self.sess._ok()
        once = False
        s.expect("INSERT")
        if s.accept("INTO"):
            pass
        tgt = ".".join(s.name())
        s.accept("BY", "NAME")
        n = self.ds_name(tgt.split(".")) or tgt.split(".")[-1].lower()
        self.pending_flows.append((n, {"name": fname, "kind": "append", "toks": s.rest(), "once": once}))
        return self.sess._ok()

    def sql_apply_changes(self, s):
        spec = self._parse_cdc(s)
        self.add_cdc(spec)
        return self.sess._ok()

    def _parse_cdc(self, s):
        if s.accept("APPLY", "CHANGES", "INTO"):
            pass
        else:
            s.expect("AUTO", "CDC", "INTO")
        tgt = ".".join(s.name())
        s.expect("FROM")
        src_toks = []
        if s.pu() == "STREAM":
            s.next()
            inner = s.paren()
            src = ".".join(ident_value(t) for t in inner if t.k in ("id", "qid"))
        else:
            src = ".".join(s.name())
        spec = {"target": tgt, "source": src, "keys": [], "sequence_by": None, "delete_when": None, "truncate_when": None,
                "except": [], "columns": None, "scd": 1, "track_history_except": None, "ignore_null_updates": False}
        while not s.done():
            if s.accept("KEYS"):
                spec["keys"] = [ident_value(t) for t in s.paren() if t.k in ("id", "qid")]
            elif s.accept("IGNORE", "NULL", "UPDATES"):
                spec["ignore_null_updates"] = True
            elif s.accept("APPLY", "AS", "DELETE", "WHEN"):
                spec["delete_when"] = self._until(s, ("APPLY", "SEQUENCE", "COLUMNS", "STORED", "TRACK", "KEYS", "WHERE"))
            elif s.accept("APPLY", "AS", "TRUNCATE", "WHEN"):
                spec["truncate_when"] = self._until(s, ("APPLY", "SEQUENCE", "COLUMNS", "STORED", "TRACK", "KEYS"))
            elif s.accept("SEQUENCE", "BY"):
                spec["sequence_by"] = self._until(s, ("APPLY", "COLUMNS", "STORED", "TRACK", "KEYS", "IGNORE"))
            elif s.accept("COLUMNS"):
                if s.accept("*"):
                    if s.accept("EXCEPT"):
                        spec["except"] = [ident_value(t) for t in s.paren() if t.k in ("id", "qid")]
                else:
                    spec["columns"] = [ident_value(t) for t in strip_ws(self._until_toks(s, ("STORED", "TRACK", "APPLY", "SEQUENCE", "KEYS"))) if t.k in ("id", "qid")]
            elif s.accept("STORED", "AS", "SCD", "TYPE"):
                spec["scd"] = int(s.next().v)
            elif s.accept("TRACK", "HISTORY", "ON"):
                if s.accept("*"):
                    if s.accept("EXCEPT"):
                        spec["track_history_except"] = [ident_value(t) for t in s.paren() if t.k in ("id", "qid")]
                else:
                    spec["track_history"] = [ident_value(t) for t in strip_ws(self._until_toks(s, ("STORED", "APPLY", "SEQUENCE", "KEYS", "COLUMNS"))) if t.k in ("id", "qid")]
            elif s.accept("WHERE"):
                spec["where"] = self._until(s, ("KEYS", "APPLY", "SEQUENCE", "COLUMNS", "STORED", "TRACK"))
            else:
                raise ParseException(f"AUTO CDC: sintaxe inesperada perto de '{s.peek().v}'.", "PARSE_SYNTAX_ERROR")
        if not spec["keys"] or not spec["sequence_by"]:
            raise ParseException("AUTO CDC / APPLY CHANGES exige KEYS (...) e SEQUENCE BY <coluna>.", "PARSE_SYNTAX_ERROR")
        return spec

    def _until_toks(self, s, stops):
        out = []
        depth = 0
        while not s.done():
            t = s.peek()
            if depth == 0 and t.u in stops:
                break
            if t.v == "(":
                depth += 1
            elif t.v == ")":
                depth -= 1
            out.append(s.next())
        return out

    def _until(self, s, stops):
        return " ".join(t.v for t in self._until_toks(s, stops)).strip()

    # ---------- registro
    def add(self, d):
        if d.name in self.defs:
            old = self.defs[d.name]
            if old.explicit and d.kind == "ST" and not d.explicit:
                old.toks, old.fn, old.explicit = d.toks, d.fn, False
                old.expectations += d.expectations
                return
            raise AnalysisException(f"Found duplicate dataset definitions for '{d.name}'. Cada dataset deve ser definido uma única vez no pipeline.", "DLT_DUPLICATE_DATASET")
        self.defs[d.name] = d
        self.order.append(d.name)

    def add_cdc(self, spec):
        n = self.ds_name(spec["target"].split(".")) if self.phase == "run" else None
        tn = spec["target"].split(".")[-1].lower()
        self.pending_flows.append((tn, {"name": spec.get("flow") or tn, "kind": "cdc", "spec": spec}))

    # ---------- execução
    def materialize(self, n):
        if n in self.done:
            return
        if n in self.stack:
            cyc = " -> ".join(self.stack[self.stack.index(n):] + [n])
            raise AnalysisException(f"Detectado ciclo entre datasets: {cyc}.", "DLT_CYCLIC_DEPENDENCY")
        d = self.defs[n]
        self.stack.append(n)
        saved_inputs, saved_src = self.cur_inputs, self.cur_src
        self.cur_inputs, self.cur_src = d.inputs, None
        t0 = time.time()
        try:
            self.ev("flow_progress", f"Flow '{n}' is STARTING.", details={"flow_progress": {"status": "STARTING"}}, flow=n, dataset=n)
            if d.kind == "AUTO":
                d._pre = self._query(d)
                d.kind = "ST" if d._pre._stream is not None else "MV"
            if d.kind == "VIEW":
                d.df = self._query(d)
                self.ev("flow_progress", f"Flow '{n}' has COMPLETED.", details={"flow_progress": {"status": "COMPLETED"}}, flow=n, dataset=n)
            else:
                self._run_table(d)
        except Exception:
            if not getattr(self, "failed_at", None):
                self.failed_at = n
            raise
        finally:
            self.stack.pop()
            self.cur_inputs, self.cur_src = saved_inputs, saved_src
        d.secs = round(time.time() - t0, 2)
        self.done.add(n)

    def _query(self, d, toks=None, fn=None):
        from dbx_df import DataFrame
        self.cur_src = None
        if fn is not None or (toks is None and d.fn is not None):
            f = fn or d.fn
            df = f()
            if not isinstance(df, DataFrame):
                raise DLTError(f"A função do dataset '{d.name}' precisa retornar um DataFrame (retornou {type(df).__name__}).", "DLT_INVALID_RETURN_TYPE")
        else:
            df = self.sess.query_df(toks or d.toks)
        if df._stream is None and self.cur_src is not None:
            df._stream = self.cur_src
        return df

    def _ensure_table(self, d, df, kind):
        fq = self.fqn(d.name)
        c, sc, _ = fq.split(".")
        self.sess._check_schema(c, sc)
        m = self.sess.cat.tables.get(fq)
        if m is not None and m.props.get("pipelines.pipelineId") != self.pid:
            raise AnalysisException(f"Não é possível materializar '{fq}': já existe uma tabela com esse nome que não é gerenciada por este pipeline.", "DLT_TABLE_ALREADY_EXISTS")
        cols = None
        if df is not None:
            df._infer_types()
            cols = [[f.name, f.dtype if f.dtype not in (None, "void") else "string", None, True, None, None, None] for f in df._visible()]
        if d.schema:
            from dbx_df import parse_ddl_schema
            cols = [[nn, tt, None, True, None, None, None] for nn, tt in parse_ddl_schema(d.schema)]
            if any(fl["kind"] == "cdc" and fl["spec"]["scd"] == 2 for fl in d.flows) and "__START_AT" not in [c[0] for c in cols]:
                cols += [["__START_AT", "bigint", None, True, None, None, None], ["__END_AT", "bigint", None, True, None, None, None]]
        if m is not None and (self.full or (kind == "MATERIALIZED_VIEW")):
            if self.full and kind == "STREAMING_TABLE":
                shutil.rmtree(self.sess._fs(f"{self.root}/checkpoints/{d.name}"), ignore_errors=True)
                shutil.rmtree(self.sess._fs(f"{self.root}/autoloader/{d.name}"), ignore_errors=True)
                for fl in d.flows:
                    shutil.rmtree(self.sess._fs(f"{self.root}/checkpoints/{d.name}/{fl['name']}"), ignore_errors=True)
                old = m
                self.sess.x(f"DELETE FROM {m.phys}")
                if cols:
                    m.cols = cols
                    self.sess._create_phys(m)
                m.removed_files += m.files
                m.files = []
                self.sess.commit(m, "CREATE OR REFRESH STREAMING TABLE", {"fullRefresh": "true"}, {}, change="overwrite")
            return m
        if m is None:
            if cols is None:
                raise AnalysisException(f"O streaming table '{d.name}' não tem consulta nem schema; defina um schema ou adicione um fluxo (AUTO CDC / append_flow).", "DLT_MISSING_SCHEMA")
            m = self.sess.new_table(fq, cols, kind)
            m.props.update(d.props)
            m.props["pipelines.pipelineId"] = self.pid
            m.comment = d.comment
            m.partition_cols = list(d.partition)
            m.cluster_cols = list(d.cluster)
            self.sess.commit(m, "CREATE STREAMING TABLE" if kind == "STREAMING_TABLE" else "CREATE MATERIALIZED VIEW", {"pipelineId": self.pid}, {}, change="create")
        return m

    def _check_expectations(self, d, batch, flow):
        """aplica expectations a um lote: retorna (df filtrado, métricas)."""
        if not d.expectations:
            return batch, []
        s = self.sess
        tv = f"__dlt_batch_{s.cat.next_id()}"
        batch.createOrReplaceTempView(tv)
        stats = []
        keep = []
        total = s.sql(f"SELECT count(*) AS n FROM {tv}").collect()[0][0]
        for name, cond, act in d.expectations:
            try:
                bad = s.sql(f"SELECT * FROM {tv} WHERE NOT coalesce(({cond}), false)")
                nbad = bad.count()
            except SparkError as e:
                raise DLTError(f"Expectation '{name}' inválida no dataset '{d.name}': {e}", "DLT_INVALID_EXPECTATION")
            stats.append({"name": name, "dataset": d.name, "passed_records": total - nbad, "failed_records": nbad, "action": act.upper()})
            if act == "fail" and nbad:
                row = bad.limit(1).collect()[0].asDict()
                raise DLTError(f"Flow '{flow}' failed to meet the expectation. Violated expectations: '{name}'. Input data: '{json.dumps(row, default=str, ensure_ascii=False)}'. Expectation '{name}': {cond}", "EXPECTATION_VIOLATION.VERBOSE")
            if act == "drop":
                keep.append(cond)
        if keep:
            out = s.sql(f"SELECT * FROM {tv} WHERE " + " AND ".join(f"coalesce(({c}), false)" for c in keep))
        else:
            out = s.sql(f"SELECT * FROM {tv}")
        s.temp_views.pop(tv, None)
        return out, stats

    def _add_dq(self, d, stats):
        acc = d.metrics.setdefault("expectations", {})
        for st in stats:
            a = acc.setdefault(st["name"], dict(st, passed_records=0, failed_records=0))
            a["passed_records"] += st["passed_records"]
            a["failed_records"] += st["failed_records"]

    def _run_table(self, d):
        s = self.sess
        if self.only and d.name not in self.only:
            m = self._meta_for(d.name)
            if m is not None:
                self.ev("flow_progress", f"Flow '{d.name}' foi ignorado (refresh seletivo).", details={"flow_progress": {"status": "SKIPPED"}}, flow=d.name, dataset=d.name)
                return
        d.metrics = {"num_output_rows": 0}
        pre = getattr(d, "_pre", None)
        d._pre = None
        if d.kind == "MV":
            df = pre if pre is not None else self._query(d)
            if df._stream is not None:
                raise AnalysisException(f"'{d.name}' é uma materialized view mas a consulta lê uma fonte de streaming. Use CREATE STREAMING TABLE (ou @dp.table com spark.readStream) para fontes de streaming.", "DLT_MV_WITH_STREAMING_SOURCE")
            df, stats = self._check_expectations(d, df, d.name)
            self._add_dq(d, stats)
            m = self._ensure_table(d, df, "MATERIALIZED_VIEW")
            n = s._write_df(m, df, "overwrite", op="CREATE OR REFRESH MATERIALIZED VIEW" if m.version else "CREATE MATERIALIZED VIEW", params={"pipelineId": self.pid}, overwrite_schema=True)
            m.mv_sql = detok(d.toks).strip() if d.toks else None
            d.metrics["num_output_rows"] = n
            self._flow_done(d, d.name, n)
            return
        # streaming table
        main_df = None
        if not d.explicit:
            main_df = pre if pre is not None else self._query(d)
            if main_df._stream is None:
                raise AnalysisException(f"'{d.name}' é um streaming table, mas a consulta não lê uma fonte de streaming. Use STREAM(...)/read_files em SQL ou spark.readStream em Python — ou defina como materialized view.", "DLT_ST_WITHOUT_STREAMING_SOURCE")
        first_df = main_df
        if first_df is None:
            for fl in d.flows:
                if fl["kind"] == "append":
                    first_df = self._query(d, fl.get("toks"), fl.get("fn"))
                    fl["_df"] = first_df
                    break
        cdc = [fl for fl in d.flows if fl["kind"] == "cdc"]
        if cdc and first_df is None and not d.schema:
            src_df = self._cdc_source(cdc[0]["spec"])
            cols = [f for f in src_df._visible() if f.name not in (cdc[0]["spec"]["except"] or [])]
            if cdc[0]["spec"].get("columns"):
                cols = [f for f in cols if f.name in cdc[0]["spec"]["columns"]]
            from dbx_df import DataFrame, Field
            cols_def = [Field(f.name, f.name, f.dtype) for f in cols]
            if cdc[0]["spec"]["scd"] == 2:
                cols_def += [Field("__START_AT", "__START_AT", None), Field("__END_AT", "__END_AT", None)]
            seq_t = None
            for f in src_df._visible():
                if f.name.lower() == cdc[0]["spec"]["sequence_by"].lower():
                    seq_t = f.dtype
            if cdc[0]["spec"]["scd"] == 2:
                cols_def[-2].dtype = seq_t or "bigint"
                cols_def[-1].dtype = seq_t or "bigint"
            first_df = DataFrame(s, "SELECT " + ", ".join(f"NULL AS {qi(f.name)}" for f in cols_def) + " WHERE 0", cols_def)
            cdc[0]["_src"] = src_df
        m = self._ensure_table(d, first_df, "STREAMING_TABLE")
        flows = []
        if main_df is not None:
            flows.append({"name": d.name, "kind": "append", "_df": main_df, "main": True})
        flows += d.flows
        for fl in flows:
            if fl["kind"] == "append":
                df = fl.get("_df") or self._query(d, fl.get("toks"), fl.get("fn"))
                fl.pop("_df", None)
                if df._stream is None:
                    raise AnalysisException(f"O fluxo '{fl['name']}' precisa ler uma fonte de streaming.", "DLT_FLOW_WITHOUT_STREAMING_SOURCE")
                ck = f"{self.root}/checkpoints/{d.name}" + ("" if fl.get("main") else f"/{fl['name']}")
                for attempt in range(4):
                    try:
                        n = self._run_stream(d, m, df, ck, fl["name"])
                        break
                    except DLTError as e:
                        if "UNKNOWN_FIELD_EXCEPTION" not in str(e) or attempt == 3:
                            raise
                        self.ev("flow_progress", f"Flow '{fl['name']}' detectou mudança de schema (novas colunas) e foi reiniciado automaticamente.", "WARN",
                                details={"flow_progress": {"status": "RESTARTING", "reason": "schema evolution"}}, flow=fl["name"], dataset=d.name)
                        df = self._query(d, fl.get("toks"), fl.get("fn"))
                d.metrics["num_output_rows"] += n
                self._flow_done(d, fl["name"], n)
            else:
                n = self._run_cdc(d, m, fl)
                d.metrics["num_output_rows"] += n
                self._flow_done(d, fl["name"], n)

    def _flow_done(self, d, flow, n):
        det = {"flow_progress": {"status": "COMPLETED", "metrics": {"num_output_rows": n}}}
        exps = list(d.metrics.get("expectations", {}).values())
        if exps:
            det["flow_progress"]["data_quality"] = {"dropped_records": sum(e["failed_records"] for e in exps if e["action"] == "DROP"),
                                                    "expectations": [{k: e[k] for k in ("name", "dataset", "passed_records", "failed_records")} for e in exps]}
        self.ev("flow_progress", f"Flow '{flow}' has COMPLETED.", details=det, flow=flow, dataset=d.name)

    def _run_stream(self, d, m, df, ck, flow):
        s = self.sess
        total = [0]
        ctx = self
        def fb(batch, bid):
            b, stats = ctx._check_expectations(d, batch, flow)
            ctx._add_dq(d, stats)
            n = s._write_df(m, b, "append", op="STREAMING UPDATE", params={"outputMode": "Append", "queryId": q_id[0], "epochId": str(bid), "flow": flow}, merge_schema=True)
            total[0] += n
        q_id = [""]
        saved = s.pipe_ctx
        try:
            w = df.writeStream.foreachBatch(fb).option("checkpointLocation", ck).trigger(availableNow=True)
            w._name = f"{self.p.get('name')}.{flow}"
            q_id[0] = "dlt"
            q = w.start()
        except StreamingQueryException as e:
            msg = str(e)
            raise DLTError(re.sub(r"^\[STREAM_FAILED\] Query \[[^\]]*\] terminated with exception: ", "", msg), getattr(e, "errorClass", None) or "STREAM_FAILED")
        finally:
            s.pipe_ctx = saved
        try:
            s.streams._all.remove(q)
        except Exception:
            pass
        return total[0]

    # ---------- AUTO CDC
    def _cdc_source(self, spec):
        src = spec["source"]
        parts = src.split(".")
        n = self.ds_name(parts)
        if n is not None:
            return self.stream_df(parts, {})
        import dbx_df
        return dbx_df._stream_table(self.sess, parts, {})

    def _run_cdc(self, d, m, fl):
        s = self.sess
        spec = fl["spec"]
        src_df = fl.pop("_src", None) or self._cdc_source(spec)
        ck = f"{self.root}/checkpoints/{d.name}/{fl['name']}_cdc"
        total = [0]
        ctx = self
        def fb(batch, bid):
            total[0] += ctx._apply_cdc_batch(d, m, spec, batch)
        w = src_df.writeStream.foreachBatch(fb).option("checkpointLocation", ck).trigger(availableNow=True)
        try:
            q = w.start()
        except StreamingQueryException as e:
            raise DLTError(re.sub(r"^\[STREAM_FAILED\] Query \[[^\]]*\] terminated with exception: ", "", str(e)), "STREAM_FAILED")
        try:
            s.streams._all.remove(q)
        except Exception:
            pass
        return total[0]

    def _apply_cdc_batch(self, d, m, spec, batch):
        s = self.sess
        tv = f"__cdc_{s.cat.next_id()}"
        batch.createOrReplaceTempView(tv)
        seq = spec["sequence_by"]
        dw = spec.get("delete_when")
        tw = spec.get("truncate_when")
        where = spec.get("where")
        sel = f"SELECT *, ({seq}) AS __seq" + (f", coalesce(({dw}), false) AS __del" if dw else ", false AS __del") + (f", coalesce(({tw}), false) AS __trunc" if tw else ", false AS __trunc") + f" FROM {tv}" + (f" WHERE {where}" if where else "") + " ORDER BY __seq"
        rows = [r.asDict() for r in s.sql(sel).collect()]
        s.temp_views.pop(tv, None)
        if not rows:
            return 0
        keys = spec["keys"]
        skip = set(x.lower() for x in (spec.get("except") or [])) | {"__seq", "__del", "__trunc"}
        tcols = [c[0] for c in m.cols if c[0] not in ("__START_AT", "__END_AT")]
        data_cols = [c for c in tcols if c.lower() not in skip]
        if spec.get("columns"):
            data_cols = [c for c in data_cols if c in spec["columns"] or c in keys]
        def g(r, c):
            for k in r:
                if k.lower() == c.lower():
                    return r[k]
            return None
        cur_cols, cur = s.q(f"SELECT * FROM {m.phys}")
        cur = [dict(zip(cur_cols, r)) for r in cur]
        from dbx_base import to_sql
        def kof(r):
            return tuple(str(g(r, k)) for k in keys)
        changed = 0
        if spec["scd"] == 1:
            state = {kof(r): r for r in cur}
            seqs = {k: None for k in state}
            tomb = getattr(m, "_cdc_tomb", {})
            for r in rows:
                k = kof(r)
                sv = to_sql(r["__seq"])
                if r["__trunc"]:
                    state.clear()
                    changed += 1
                    continue
                last = tomb.get(k)
                if last is not None and sv is not None and str(sv) <= str(last) and k not in state:
                    continue
                old = state.get(k)
                if old is not None and old.get("__seq_cache") is not None and sv is not None and _lt(sv, old["__seq_cache"]):
                    continue
                if r["__del"]:
                    if k in state:
                        del state[k]
                        changed += 1
                    tomb[k] = sv
                    continue
                newr = {c: to_sql(g(r, c)) for c in data_cols}
                if spec.get("ignore_null_updates") and old is not None:
                    for c in data_cols:
                        if newr[c] is None:
                            newr[c] = old.get(c)
                newr["__seq_cache"] = sv
                state[k] = newr
                changed += 1
            m._cdc_tomb = tomb
            out = [[r.get(c) for c in tcols] for r in state.values()]
        else:
            hist_ex = set(x.lower() for x in (spec.get("track_history_except") or []))
            track = [c for c in data_cols if c.lower() not in hist_ex and c not in keys]
            if spec.get("track_history"):
                track = [c for c in data_cols if c in spec["track_history"]]
            recs = cur
            for r in rows:
                k = kof(r)
                sv = to_sql(r["__seq"])
                open_ = [x for x in recs if kof(x) == k and x.get("__END_AT") is None]
                if r["__del"]:
                    for x in open_:
                        x["__END_AT"] = sv
                        changed += 1
                    continue
                newr = {c: to_sql(g(r, c)) for c in data_cols}
                if open_:
                    o = open_[0]
                    if all(str(o.get(c)) == str(newr.get(c)) for c in track):
                        for c in data_cols:
                            o[c] = newr[c]
                        continue
                    if o.get("__START_AT") is not None and _lt(sv, o["__START_AT"]):
                        continue
                    o["__END_AT"] = sv
                newr["__START_AT"] = sv
                newr["__END_AT"] = None
                recs.append(newr)
                changed += 1
            allc = tcols + ["__START_AT", "__END_AT"]
            out = [[r.get(c) for c in allc] for r in sorted(recs, key=lambda x: (kof(x), str(x.get("__START_AT"))))]
            tcols = allc
        s.x(f"DELETE FROM {m.phys}")
        if out:
            s._bulk_insert(m.phys, tcols, out)
        m.removed_files += m.files
        rowsn = len(out)
        f = s._mkfile(m, rowsn)
        m.files = [f] if rowsn else []
        s.commit(m, "MERGE", {"predicate": json.dumps([f"{k} = source.{k}" for k in keys]), "flow": "auto_cdc", "scdType": str(spec["scd"])},
                 {"numTargetRowsInserted": changed, "numOutputRows": rowsn}, change="merge", files_added=m.files, files_removed=[])
        return changed

    # ---------- update completo
    def run(self):
        s = self.sess
        self.update_id = str(uuid.uuid4())
        self.pending_flows = []
        self.ev("create_update", f"Update {self.update_id[:6]} started by API call ({'full refresh' if self.full else 'refresh'}).",
                details={"create_update": {"cause": "API_CALL", "full_refresh": self.full}})
        self.ev("update_progress", "Update is INITIALIZING.", details={"update_progress": {"state": "INITIALIZING"}})
        saved_cat = (s.cat.current_catalog, s.cat.current_schema)
        saved_conf = dict(s.conf.d)
        s.pipe_ctx = self
        global CTX
        CTX = self
        state = "COMPLETED"
        err = None
        try:
            if self.catalog not in s.cat.catalogs:
                raise AnalysisException(f"Catálogo de destino '{self.catalog}' não existe.", "NO_SUCH_CATALOG_EXCEPTION")
            s.cat.current_catalog, s.cat.current_schema = self.catalog, self.schema
            for k, v in (self.p.get("configuration") or {}).items():
                s.conf.d[k] = str(v)
            # fase 1: definir (executa o código-fonte)
            import dbx_nb
            for src in self.p.get("sources", []):
                code = src.get("code", "")
                lang = src.get("lang", "python")
                try:
                    if lang == "sql":
                        for st in split_statements(code):
                            s.exec_stmt(st)
                    else:
                        ns = dbx_nb.base_ns(s)
                        exec(compile(code, f"<pipeline:{src.get('name', 'source')}>", "exec"), ns)
                except SparkError:
                    raise
                except Exception as e:
                    raise DLTError(f"Erro ao executar o código-fonte '{src.get('name')}': {type(e).__name__}: {e}", "DLT_SOURCE_ERROR")
            for tn, fl in self.pending_flows:
                if tn not in self.defs:
                    if fl["kind"] == "cdc":
                        raise AnalysisException(f"O destino '{tn}' do AUTO CDC não foi declarado. Crie antes com CREATE OR REFRESH STREAMING TABLE {tn}; (ou dp.create_streaming_table('{tn}')).", "DLT_FLOW_TARGET_NOT_FOUND")
                    raise AnalysisException(f"O destino '{tn}' do fluxo '{fl['name']}' não foi declarado. Use create_streaming_table('{tn}').", "DLT_FLOW_TARGET_NOT_FOUND")
                if self.defs[tn].kind != "ST":
                    raise AnalysisException(f"Fluxos só podem escrever em streaming tables ('{tn}' é {self.defs[tn].kind}).", "DLT_INVALID_FLOW_TARGET")
                self.defs[tn].flows.append(fl)
            if not self.defs:
                raise AnalysisException("O pipeline não definiu nenhum dataset. Verifique o código-fonte.", "DLT_NO_DATASETS")
            for n in self.order:
                d = self.defs[n]
                self.ev("flow_definition", f"Flow '{n}' is defined as {'STREAMING TABLE' if d.kind == 'ST' else ('MATERIALIZED VIEW' if d.kind == 'MV' else 'VIEW')}.",
                        details={"flow_definition": {"output_dataset": n, "flow_type": d.kind, "expectations": [{"name": e[0], "condition": e[1], "action": e[2]} for e in d.expectations]}}, flow=n, dataset=n)
            self.ev("update_progress", "Update is SETTING_UP_TABLES.", details={"update_progress": {"state": "SETTING_UP_TABLES"}})
            self.phase = "run"
            self.ev("update_progress", "Update is RUNNING.", details={"update_progress": {"state": "RUNNING"}})
            for n in self.order:
                self.materialize(n)
            # datasets temporários/privados: removidos do catálogo depois
        except Exception as e:
            state = "FAILED"
            err = f"{getattr(e, 'pyname', type(e).__name__)}: {e}"
            fl = getattr(self, "failed_at", None)
            self.ev("flow_progress" if fl else "update_progress", f"Flow '{fl}' has FAILED." if fl else f"Update falhou: {e}", "ERROR",
                    details={"flow_progress": {"status": "FAILED"}} if fl else {"update_progress": {"state": "FAILED"}}, flow=fl, dataset=fl)
        finally:
            s.pipe_ctx = None
            CTX = None
            s.cat.current_catalog, s.cat.current_schema = saved_cat
            s.conf.d.clear()
            s.conf.d.update(saved_conf)
        self.ev("update_progress", f"Update is {state}.", "INFO" if state == "COMPLETED" else "ERROR", details={"update_progress": {"state": state}})
        self._publish_event_log()
        graph = []
        for n in self.order:
            d = self.defs[n]
            graph.append({"name": n, "kind": d.kind, "inputs": sorted(d.inputs | set(self._ext_inputs(d))), "rows": d.metrics.get("num_output_rows"),
                          "expectations": list(d.metrics.get("expectations", {}).values()), "status": "COMPLETED" if n in self.done else ("FAILED" if state == "FAILED" and n == getattr(self, "failed_at", None) else "SKIPPED"),
                          "secs": getattr(d, "secs", None), "temporary": d.temporary, "flows": [f["name"] for f in d.flows]})
        return {"state": state, "error": err, "update_id": self.update_id, "graph": graph, "events": self.events[-200:], "full_refresh": self.full}

    def _failed_name(self):
        for e in reversed(self.events):
            if e["level"] == "ERROR" and e["origin"].get("flow_name"):
                return e["origin"]["flow_name"]
        return None

    def _ext_inputs(self, d):
        return []

    def _publish_event_log(self):
        s = self.sess
        fq = f"{self.catalog}.{self.schema}.event_log_{re.sub(r'[^a-z0-9_]', '_', self.p.get('name', 'pipeline').lower())}"
        try:
            if self.catalog not in s.cat.catalogs:
                return
            m = s.cat.tables.get(fq)
            cols = [["id", "string"], ["timestamp", "timestamp"], ["event_type", "string"], ["level", "string"], ["message", "string"], ["origin", "string"], ["details", "string"]]
            if m is None:
                m = s.new_table(fq, [c + [None, True, None, None, None] for c in cols])
                m.comment = "Event log do pipeline (publicado como tabela Delta). Use details:flow_progress.data_quality para métricas de qualidade."
                m.props["pipelines.pipelineId"] = self.pid
                s.commit(m, "CREATE TABLE", {}, {}, change="create")
            rows = [[e["id"], e["timestamp"].replace("T", " ").rstrip("Z"), e["event_type"], e["level"], e["message"], json.dumps(e["origin"]), json.dumps(e["details"])] for e in self.events]
            before = s._maxrowid(m)
            s._bulk_insert(m.phys, [c[0] for c in cols], rows)
            f = s._mkfile(m, len(rows))
            m.files.append(f)
            s.commit(m, "WRITE", {"mode": "Append"}, {"numOutputRows": len(rows)}, change="append", added_rows_from=before, files_added=[f])
        except Exception:
            pass

def _lt(a, b):
    try:
        return float(a) < float(b)
    except (TypeError, ValueError):
        return str(a) < str(b)

def run_pipeline(sess, p, full_refresh=False, refresh=None):
    ctx = PipelineContext(sess, p, full_refresh, refresh)
    r = ctx.run()
    hist = p.setdefault("history", [])
    hist.append({"update_id": r["update_id"], "state": r["state"], "full_refresh": full_refresh, "time": datetime.datetime.now().strftime("%d/%m %H:%M:%S"), "error": r["error"]})
    del hist[:-15]
    return r

# ---------------------------------------------------------------- módulo python (dlt / pyspark.pipelines)
def _outside(what):
    raise DLTError(f"{what} só funciona quando o código roda dentro de um pipeline (aba Pipelines → Iniciar). Em um notebook comum, o código de pipeline só é validado, não executado.", "DLT_OUTSIDE_PIPELINE")

def make_module(modname):
    m = types.ModuleType(modname)
    is_dp = modname == "pyspark.pipelines"

    def _register(kind, fn, name=None, comment=None, schema=None, partition_cols=None, cluster_by=None, table_properties=None, temporary=False, private=False, spark_conf=None, **kw):
        ctx = CTX
        nm = (name or fn.__name__)
        if ctx is None or ctx.phase != "define":
            print(f"(simulador) '{nm}' foi registrado como dataset de pipeline ({kind}). Ele só é materializado quando você roda o pipeline na aba Pipelines.")
            return fn
        d = Dataset(nm.split(".")[-1].lower(), kind, "python")
        d.fn = fn
        d.comment = comment
        d.schema = schema if isinstance(schema, str) or schema is None else ", ".join(f"{f.name} {f.dataType.simpleString()}" for f in schema.fields)
        d.partition = list(partition_cols or [])
        d.cluster = list(cluster_by or [])
        d.props = dict(table_properties or {})
        d.temporary = bool(temporary or private)
        d.expectations = list(getattr(fn, "_dlt_exp", []))
        d.auto_kind = kind == "AUTO"
        ctx.add(d)
        fn._dlt_def = d
        return fn

    def _deco(kind):
        def deco(fn=None, **kw):
            if callable(fn):
                return _register(kind, fn)
            def w(f):
                return _register(kind, f, **kw)
            return w
        return deco

    table_deco = _deco("AUTO")
    m.table = table_deco
    m.materialized_view = _deco("MV")
    m.view = _deco("VIEW")
    m.temporary_view = _deco("VIEW")

    def _exp(items, action):
        def w(fn):
            d = getattr(fn, "_dlt_def", None)
            if d is not None:
                d.expectations += [(n, c, action) for n, c in items]
            else:
                fn._dlt_exp = list(getattr(fn, "_dlt_exp", [])) + [(n, c, action) for n, c in items]
            return fn
        return w
    m.expect = lambda name, constraint: _exp([(name, constraint)], "warn")
    m.expect_or_drop = lambda name, constraint: _exp([(name, constraint)], "drop")
    m.expect_or_fail = lambda name, constraint: _exp([(name, constraint)], "fail")
    m.expect_all = lambda d: _exp(list(d.items()), "warn")
    m.expect_all_or_drop = lambda d: _exp(list(d.items()), "drop")
    m.expect_all_or_fail = lambda d: _exp(list(d.items()), "fail")

    def read(name):
        ctx = CTX
        if ctx is None:
            _outside("dlt.read()")
        return ctx.sess.table(name)
    def read_stream(name):
        ctx = CTX
        if ctx is None:
            _outside("dlt.read_stream()")
        return ctx.sess.readStream.table(name)
    if not is_dp:
        m.read = read
        m.read_stream = read_stream

    def create_streaming_table(name, comment=None, schema=None, partition_cols=None, cluster_by=None, table_properties=None, expect_all=None, expect_all_or_drop=None, expect_all_or_fail=None, **kw):
        ctx = CTX
        if ctx is None or ctx.phase != "define":
            print(f"(simulador) streaming table '{name}' declarado (será criado ao rodar o pipeline).")
            return
        d = Dataset(name.split(".")[-1].lower(), "ST", "python")
        d.explicit = True
        d.comment = comment
        d.schema = schema if isinstance(schema, str) or schema is None else ", ".join(f"{f.name} {f.dataType.simpleString()}" for f in schema.fields)
        d.partition = list(partition_cols or [])
        d.cluster = list(cluster_by or [])
        d.props = dict(table_properties or {})
        for dd, act in ((expect_all, "warn"), (expect_all_or_drop, "drop"), (expect_all_or_fail, "fail")):
            for n, c in (dd or {}).items():
                d.expectations.append((n, c, act))
        ctx.add(d)
    m.create_streaming_table = create_streaming_table
    m.create_target_table = create_streaming_table

    def append_flow(target, name=None, once=False, comment=None, **kw):
        def w(fn):
            ctx = CTX
            if ctx is None or ctx.phase != "define":
                print(f"(simulador) fluxo de append para '{target}' registrado.")
                return fn
            ctx.pending_flows.append((target.split(".")[-1].lower(), {"name": name or fn.__name__, "kind": "append", "fn": fn, "once": once}))
            return fn
        return w
    m.append_flow = append_flow

    def apply_changes(target, source, keys, sequence_by, where=None, ignore_null_updates=False, apply_as_deletes=None, apply_as_truncates=None,
                      column_list=None, except_column_list=None, stored_as_scd_type=1, track_history_column_list=None, track_history_except_column_list=None, name=None, **kw):
        ctx = CTX
        if ctx is None or ctx.phase != "define":
            print(f"(simulador) fluxo AUTO CDC para '{target}' registrado.")
            return
        def expr_s(x):
            if x is None:
                return None
            if isinstance(x, str):
                return x
            from dbx_df import _col_to_spark_sql
            return _col_to_spark_sql(x)
        def names(lst):
            if lst is None:
                return None
            return [x if isinstance(x, str) else getattr(x, "_name", None) or str(x) for x in lst]
        spec = {"target": target, "source": source, "keys": names(keys), "sequence_by": expr_s(sequence_by), "delete_when": expr_s(apply_as_deletes),
                "truncate_when": expr_s(apply_as_truncates), "except": names(except_column_list) or [], "columns": names(column_list),
                "scd": int(stored_as_scd_type), "track_history_except": names(track_history_except_column_list), "track_history": names(track_history_column_list),
                "ignore_null_updates": ignore_null_updates, "where": expr_s(where), "flow": name}
        ctx.add_cdc(spec)
    m.apply_changes = apply_changes
    m.create_auto_cdc_flow = apply_changes

    def create_sink(name, format, options=None):
        ctx = CTX
        if ctx is not None:
            ctx.sinks = getattr(ctx, "sinks", {})
            ctx.sinks[name] = (format, options)
    m.create_sink = create_sink
    m.__doc__ = "Lakeflow Spark Declarative Pipelines (simulado)"
    return m
