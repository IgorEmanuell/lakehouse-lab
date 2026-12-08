# Camada SQL do simulador: reescrita Spark SQL -> SQLite, Unity Catalog, Delta Lake (DDL/DML).
import re, json, datetime, time, uuid, os, copy
from dbx_core import *
import dbx_funcs

CLAUSE_END = {"WHERE", "GROUP", "HAVING", "ORDER", "LIMIT", "UNION", "INTERSECT", "EXCEPT", "MINUS", "WINDOW",
              "QUALIFY", "SET", "WHEN", "LATERAL", "CLUSTER", "DISTRIBUTE", "SORT", "OFFSET", "SELECT", "VALUES"}
JOIN_WORDS = {"JOIN", "INNER", "LEFT", "RIGHT", "FULL", "OUTER", "CROSS", "NATURAL", "SEMI", "ANTI"}
FILE_FORMATS = {"json", "csv", "parquet", "delta", "text", "avro", "orc", "binaryfile"}

META_T_SQL = "struct<file_path:string,file_name:string,file_size:bigint,file_modification_time:timestamp,file_block_start:bigint,file_block_length:bigint>"

AGG_NAMES = {"count", "sum", "avg", "mean", "min", "max", "count_if", "collect_list", "collect_set", "first", "last", "any_value",
             "stddev", "stddev_samp", "stddev_pop", "variance", "var_samp", "var_pop", "median", "max_by", "min_by", "percentile_approx",
             "approx_count_distinct", "bool_and", "bool_or", "every", "some", "any", "array_agg", "string_agg", "listagg", "mode", "percentile", "corr", "covar_pop", "covar_samp", "kurtosis", "skewness", "sum_distinct", "first_value", "last_value"}

def subscripts(L):
    """expr[i] / map['k'] / arr[0].campo -> spark_getitem(...) (no SQLite [x] é identificador)."""
    out = []
    k = 0
    def prev_sig(lst, j):
        j -= 1
        while j >= 0 and lst[j].k == "ws":
            j -= 1
        return j
    while k < len(L):
        t = L[k]
        if t.v == "[" and t.k == "op":
            p = prev_sig(out, len(out))
            if p >= 0 and (out[p].k in ("id", "qid") and out[p].u not in KEYWORDS or out[p].v in (")", "]")):
                if out[p].v == ")":
                    depth, q = 0, p
                    while q >= 0:
                        if out[q].v == ")":
                            depth += 1
                        elif out[q].v == "(":
                            depth -= 1
                            if depth == 0:
                                break
                        q -= 1
                    start = q
                    b = prev_sig(out, q)
                    if b >= 0 and out[b].k == "id" and out[b].u not in KEYWORDS:
                        start = b
                else:
                    start = p
                    while True:
                        d1 = prev_sig(out, start)
                        if d1 >= 0 and out[d1].v == "." and prev_sig(out, d1) >= 0 and out[prev_sig(out, d1)].k in ("id", "qid"):
                            start = prev_sig(out, d1)
                        else:
                            break
                bb = prev_sig(out, start)
                if bb >= 0 and out[bb].v == ":":
                    out.append(t)
                    k += 1
                    continue
                depth, e = 0, k
                while e < len(L):
                    if L[e].v == "[":
                        depth += 1
                    elif L[e].v == "]":
                        depth -= 1
                        if depth == 0:
                            break
                    e += 1
                inner = subscripts(L[k + 1:e])
                operand = out[start:]
                out[start:] = [Tok("id", "spark_getitem"), Tok("op", "(")] + operand + [Tok("op", ","), Tok("ws", " ")] + inner + [Tok("op", ")")]
                k = e + 1
                while k + 1 < len(L) and L[k].v == "." and L[k + 1].k in ("id", "qid"):
                    key = ident_value(L[k + 1])
                    operand = out[start:]
                    out[start:] = [Tok("id", "spark_getitem"), Tok("op", "(")] + operand + [Tok("op", ","), Tok("ws", " "), Tok("str", "'" + key + "'"), Tok("op", ")")]
                    k += 2
                continue
        out.append(t)
        k += 1
    return out

def group_by_all(L):
    """GROUP BY ALL -> GROUP BY <posições das colunas não agregadas>."""
    sig = [k for k, t in enumerate(L) if t.k != "ws"]
    out = list(L)
    for pos, k in enumerate(sig):
        t = L[k]
        if not (t.k == "id" and t.u == "ALL" and pos >= 2 and L[sig[pos - 1]].u == "BY" and L[sig[pos - 2]].u == "GROUP"):
            continue
        depth = 0
        sel = None
        for j in range(pos - 3, -1, -1):
            v = L[sig[j]].v
            if v == ")":
                depth += 1
            elif v == "(":
                if depth == 0:
                    break
                depth -= 1
            elif depth == 0 and L[sig[j]].k == "id" and L[sig[j]].u == "SELECT":
                sel = j
                break
        if sel is None:
            continue
        items, cur, depth = [], [], 0
        j = sel + 1
        if j < len(sig) and L[sig[j]].u in ("DISTINCT", "ALL"):
            j += 1
        while j < pos - 2:
            tt = L[sig[j]]
            if tt.v == "(":
                depth += 1
            elif tt.v == ")":
                depth -= 1
            if depth == 0 and tt.k == "id" and tt.u == "FROM":
                break
            if depth == 0 and tt.v == ",":
                items.append(cur)
                cur = []
            else:
                cur.append(tt)
            j += 1
        items.append(cur)
        keep = []
        for n, it in enumerate(items, 1):
            has_agg = any(x.k == "id" and x.v.lower() in AGG_NAMES and q + 1 < len(it) and it[q + 1].v == "(" for q, x in enumerate(it))
            has_over = any(x.k == "id" and x.u == "OVER" for x in it)
            if not has_agg or has_over:
                if has_over:
                    continue
                keep.append(str(n))
        out[k] = Tok("raw", ", ".join(keep) if keep else "NULL")
    return out

class Rewriter:
    def __init__(self, sess, ctx_cols=None):
        self.s = sess
        self.metas = []
        self.ctx_cols = ctx_cols or {}
        self.col_alias = {}
        self.streams = []
        self._ctes = set()

    def sig(self, L, i):
        j = i + 1
        while j < len(L) and L[j].k == "ws":
            j += 1
        return j if j < len(L) else None

    def match_paren(self, L, i):
        depth = 0
        for j in range(i, len(L)):
            if L[j].v == "(":
                depth += 1
            elif L[j].v == ")":
                depth -= 1
                if depth == 0:
                    return j
        raise ParseException("Parênteses não fechados.", "PARSE_SYNTAX_ERROR")

    def cte_names(self, L):
        names = set()
        S = [t for t in L if t.k != "ws"]
        for k in range(1, len(S) - 2):
            if S[k].k in ("id", "qid") and S[k + 1].u == "AS" and S[k + 2].v == "(" and (S[k - 1].u in ("WITH", "RECURSIVE") or S[k - 1].v == ","):
                names.add(ident_value(S[k]).lower())
        return names

    def rw(self, toks):
        L = [t for t in toks if t.k != "comment"]
        U = {t.u for t in L if t.k == "id"}
        star_ex = any(t.v == "*" and t.k == "op" for t in L) and "EXCEPT" in U
        if U & {"QUALIFY", "SEMI", "ANTI", "ROLLUP", "CUBE", "SETS", "INTERVAL"} or star_ex:
            S = [t for t in L if t.k != "ws"]
            if U & {"SEMI", "ANTI"}:
                S = xf_semi_anti(S)
            if star_ex:
                S = xf_star_except(S, self._cols_of)
            if U & {"ROLLUP", "CUBE", "SETS"}:
                S = xf_grouping_sets(S)
            if "QUALIFY" in U:
                S = xf_qualify(S)
            if "INTERVAL" in U:
                S = xf_interval(S)
            L = _sp(S)
        if "DISTINCT" in U and "IS" in U:
            S = [t for t in L if t.k != "ws"]
            out2, k = [], 0
            while k < len(S):
                if S[k].u == "IS" and k + 2 < len(S) and S[k + 1].u == "DISTINCT" and S[k + 2].u == "FROM":
                    out2.append(Tok("raw", " IS NOT ")); k += 3; continue
                if S[k].u == "IS" and k + 3 < len(S) and S[k + 1].u == "NOT" and S[k + 2].u == "DISTINCT" and S[k + 3].u == "FROM":
                    out2.append(Tok("raw", " IS ")); k += 4; continue
                out2.append(S[k]); k += 1
            L = _sp(out2)
        if any(t.k == "id" and t.u == "ALL" for t in L):
            L = group_by_all(L)
        if any(t.v == "[" for t in L):
            L = subscripts(L)
        self._prescan_structs(L)
        if any(t.k == "op" and t.v == "->" for t in L):
            L = self._lambdas(L)
        if any(t.k == "id" and t.u == "PIVOT" for t in L):
            L = self._pivot(L)
        if any(t.k == "id" and t.u in ("EXPLODE", "EXPLODE_OUTER", "POSEXPLODE", "LATERAL", "INLINE") for t in L):
            L = self._explode(L)
        if len(L) > 4:
            L = self._qualified_fns(L)
        self._ctes |= self.cte_names(L)
        out = []
        i = 0
        depth = 0
        from_mode = {0: False}
        fn_paren = {0: False}
        expect_ref = False
        prev = None
        while i < len(L):
            t = L[i]
            if t.k == "ws":
                out.append(" ")
                i += 1
                continue
            u = t.u
            nj = self.sig(L, i)
            nt = L[nj] if nj is not None else None
            if t.k in ("id", "qid") and nt is not None and nt.v == "." and self.ctx_cols and ident_value(t).lower() not in self.ctx_cols:
                a = self.sig(L, nj)
                if a is not None and L[a].k in ("id", "qid") and (self.ctx_cols.get(ident_value(L[a]).lower()) or "").startswith("struct<"):
                    b = self.sig(L, a)
                    if b is not None and L[b].v == ".":
                        r, i2, prev = self._struct_path(L, a, b)
                        out.append(r.replace("get_json_object(", f"get_json_object({qi(ident_value(t))}.", 1))
                        i = i2
                        continue
            if expect_ref and from_mode.get(depth):
                expect_ref = False
                if t.v == "(":
                    depth += 1
                    from_mode[depth] = False
                    fn_paren[depth] = False
                    out.append("(")
                    prev = t
                    i += 1
                    continue
                if t.k in ("id", "qid"):
                    frag, i = self.table_ref(L, i)
                    out.append(frag)
                    prev = Tok("op", ")")
                    continue
            if t.k == "raw":
                out.append(t.v)
            elif t.k == "str":
                out.append(sql_str(str_value(t)))
            elif t.k == "qid":
                if nt is not None and nt.v == "." and ident_value(t).lower() in self.ctx_cols and (self.ctx_cols[ident_value(t).lower()] or "").startswith("struct<"):
                    r, i, prev = self._struct_path(L, i, nj)
                    out.append(r)
                    continue
                out.append(self.col_alias.get(ident_value(t).lower(), qi(ident_value(t))) if not (prev is not None and prev.v == ".") else qi(ident_value(t)))
            elif t.k == "num":
                v = t.v
                if v[-1] in "lLsSyY":
                    v = v[:-1]
                elif v[-1] in "dDfF":
                    v = v[:-1]
                    if "." not in v:
                        v += ".0"
                out.append(v)
            elif t.k == "op":
                if t.v == "(":
                    depth += 1
                    from_mode[depth] = False
                    fn_paren[depth] = prev is not None and prev.k == "id" and prev.u not in KEYWORDS and prev.u != "EXISTS"
                    out.append("(")
                elif t.v == ")":
                    from_mode[depth] = False
                    depth -= 1
                    out.append(")")
                elif t.v == "/":
                    out.append(" * 1.0 /")
                elif t.v == "==":
                    out.append("=")
                elif t.v == "<=>":
                    out.append(" IS ")
                elif t.v == "," and from_mode.get(depth):
                    out.append(",")
                    expect_ref = True
                elif t.v == "::":
                    j = nj
                    ty = L[j].v
                    k2 = j
                    s2 = self.sig(L, j)
                    if s2 is not None and L[s2].v == "(":
                        k2 = self.match_paren(L, s2)
                        ty = detok(L[j:k2 + 1])
                    last = out.pop() if out else ""
                    while out and last == " ":
                        last = out.pop()
                    out.append(type_cast_sql(last, ty))
                    i = k2 + 1
                    prev = t
                    continue
                elif t.v == ":" and prev is not None and prev.k in ("id", "qid") and nt is not None and nt.k in ("id", "qid"):
                    last = out.pop()
                    path = ident_value(nt)
                    k2 = nj
                    while True:
                        a = self.sig(L, k2)
                        if a is not None and L[a].v == "." and self.sig(L, a) is not None:
                            k2 = self.sig(L, a)
                            path += "." + ident_value(L[k2])
                        elif a is not None and L[a].v == "[" and self.sig(L, a) is not None:
                            b = self.sig(L, a)
                            c = self.sig(L, b)
                            if c is None or L[c].v != "]":
                                break
                            path += "[" + (L[b].v if L[b].k == "num" else ("*" if L[b].v == "*" else "'" + str_value(L[b]) + "'")) + "]"
                            k2 = c
                        else:
                            break
                    out.append(f"get_json_object({last}, '$.{path}')")
                    i = k2 + 1
                    prev = L[k2]
                    continue
                else:
                    out.append(t.v)
            elif t.k == "id":
                if (u == "FROM" and not fn_paren.get(depth)) or u == "JOIN":
                    from_mode[depth] = True
                    expect_ref = True
                    out.append(t.v)
                elif u in CLAUSE_END and from_mode.get(depth):
                    from_mode[depth] = False
                    out.append(t.v)
                elif u in ("RLIKE", "REGEXP") and nt is not None and nt.v != "(":
                    out.append(" REGEXP ")
                elif u == "DIV" and prev is not None and nt is not None:
                    out.append(" / ")
                elif u == "ILIKE":
                    out.append(" LIKE ")
                elif u in ("DATE", "TIMESTAMP", "TIMESTAMP_NTZ") and nt is not None and nt.k == "str":
                    pass
                elif u in ("CAST", "TRY_CAST") and nt is not None and nt.v == "(":
                    e = self.match_paren(L, nj)
                    inner = L[nj + 1:e]
                    d, pos = 0, None
                    for k, x in enumerate(inner):
                        if x.v == "(":
                            d += 1
                        elif x.v == ")":
                            d -= 1
                        elif d == 0 and x.u == "AS":
                            pos = k
                    if pos is None:
                        raise ParseException("CAST sem AS.", "PARSE_SYNTAX_ERROR")
                    ex = self.rw(inner[:pos])
                    ty = detok(inner[pos + 1:]).strip()
                    out.append(type_cast_sql(ex, ty))
                    i = e + 1
                    prev = L[e]
                    continue
                elif u in ("CURRENT_DATE", "CURRENT_TIMESTAMP") and (nt is None or nt.v != "("):
                    out.append("spark_today()" if u == "CURRENT_DATE" else "spark_now()")
                elif nt is not None and nt.v == "(" and (prev is None or prev.v != "."):
                    low = t.v.lower()
                    udf = (self.s.cat.functions.get(low) if "." in low else self.s.find_function([low])) if low not in FN_MAP else None
                    if udf is not None:
                        e = self.match_paren(L, nj)
                        args = [self.rw(a) for a in split_commas(L[nj + 1:e])]
                        out.append(self.s.inline_udf(udf, args))
                        i = e + 1
                        prev = L[e]
                        continue
                    if low in ("explode", "explode_outer", "posexplode"):
                        raise AnalysisException("No simulador, explode() em SQL funciona na lista do SELECT (SELECT id, explode(arr) AS x FROM t) ou com LATERAL VIEW. Para outros usos, use F.explode na API Python.", "UNSUPPORTED_IN_SIMULATOR")
                    if low in ("position", "extract", "timestampdiff", "timestampadd", "date_part", "datepart", "date_diff", "datediff", "dateadd", "date_add", "trunc", "date_trunc"):
                        e = self.match_paren(L, nj)
                        inner = [x for x in L[nj + 1:e] if x.k != "ws"]
                        args = split_commas(inner)
                        r = None
                        if low == "position" and len(args) == 1:
                            k = next((k for k, x in enumerate(inner) if x.u == "IN"), None)
                            if k is not None:
                                r = f"locate({self.rw(inner[:k])}, {self.rw(inner[k + 1:])})"
                        elif low == "extract":
                            k = next((k for k, x in enumerate(inner) if x.u == "FROM"), None)
                            if k is not None:
                                r = f"spark_date_part({sql_str(inner[0].v.upper())}, {self.rw(inner[k + 1:])})"
                        elif low in ("date_part", "datepart") and len(args) == 2:
                            r = f"spark_date_part({sql_str((str_value(args[0][0]) if args[0][0].k == 'str' else args[0][0].v).upper())}, {self.rw(args[1])})"
                        elif low in ("timestampdiff", "date_diff", "datediff") and len(args) == 3 and args[0][0].k == "id":
                            r = f"spark_tsdiff({sql_str(args[0][0].v.upper())}, {self.rw(args[1])}, {self.rw(args[2])})"
                        elif low in ("timestampadd", "dateadd", "date_add") and len(args) == 3 and args[0][0].k == "id":
                            r = f"spark_tsadd({sql_str(args[0][0].v.upper())}, {self.rw(args[1])}, {self.rw(args[2])})"
                        if r is not None:
                            out.append(r)
                            i = e + 1
                            prev = L[e]
                            continue
                    if low == "struct":
                        e = self.match_paren(L, nj)
                        inner = [x for x in L[nj + 1:e] if x.k != "ws"]
                        parts = []
                        for n, a in enumerate(split_commas(inner), 1):
                            k = next((k for k, x in enumerate(a) if x.u == "AS" and x.k == "id"), None)
                            if k is not None and k == len(a) - 2:
                                parts.append(sql_str(ident_value(a[-1])) + ", " + self.rw(_sp(a[:k])))
                            elif a and all(x.k in ("id", "qid") or x.v == "." for x in a):
                                parts.append(sql_str(ident_value(a[-1])) + ", " + self.rw(_sp(a)))
                            else:
                                parts.append(sql_str(f"col{n}") + ", " + self.rw(_sp(a)))
                        out.append("named_struct(" + ", ".join(parts) + ")")
                        i = e + 1
                        prev = L[e]
                        continue
                    if low in ("isnull", "isnotnull"):
                        e = self.match_paren(L, nj)
                        out.append("((" + self.rw(L[nj + 1:e]) + (") IS NULL)" if low == "isnull" else ") IS NOT NULL)"))
                        i = e + 1
                        prev = L[e]
                        continue
                    if low == "count_distinct":
                        e = self.match_paren(L, nj)
                        out.append("count(DISTINCT " + self.rw(L[nj + 1:e]) + ")")
                        i = e + 1
                        prev = L[e]
                        continue
                    if low in ("current_catalog", "current_schema", "current_database", "current_metastore"):
                        e = self.match_paren(L, nj)
                        out.append("spark_current_catalog()" if low == "current_catalog" else (sql_str("aws:us-east-1:simulado") if low == "current_metastore" else "spark_current_schema()"))
                        i = e + 1
                        prev = L[e]
                        continue
                    out.append(FN_MAP.get(low, t.v))
                elif nt is not None and nt.v == "." and t.v.lower() in self.ctx_cols and (self.ctx_cols[t.v.lower()] or "").startswith("struct<"):
                    r, i, prev = self._struct_path(L, i, nj)
                    out.append(r)
                    continue
                else:
                    out.append(self.col_alias.get(t.v.lower(), t.v) if self.col_alias and not (prev is not None and prev.v == ".") and not (nt is not None and nt.v in (".", "(")) else t.v)
            prev = t
            i += 1
        return "".join(out)

    def _cols_of(self, toks):
        sub = Rewriter(self.s, self.ctx_cols).rw(_sp(toks))
        return list(self.s.q(f"SELECT * FROM ({sub}) LIMIT 0")[0])

    def _struct_path(self, L, i, nj):
        path = []
        k2 = nj
        last_a = i
        while k2 is not None and L[k2].v == ".":
            a = self.sig(L, k2)
            path.append(ident_value(L[a]))
            last_a = a
            k2 = self.sig(L, a)
        base = self.col_alias.get(ident_value(L[i]).lower(), qi(ident_value(L[i])))
        return f"get_json_object({base}, '$.{'.'.join(path)}')", last_a + 1, L[last_a]

    def table_ref(self, L, i):
        t = L[i]
        nj = self.sig(L, i)
        nt = L[nj] if nj is not None else None
        low = t.v.lower() if t.k == "id" else None
        if t.k == "id" and t.u == "VALUES" and nt is not None:
            return self._inline_table(L, nj)
        if t.k == "id" and t.u == "STREAM":
            if nt is not None and nt.v == "(":
                e = self.match_paren(L, nj)
                inner = L[nj + 1:e]
                if [x for x in inner if x.k != "ws"] and [x for x in inner if x.k != "ws"][0].u in ("READ_FILES", "CLOUD_FILES"):
                    ii = [k for k, x in enumerate(inner) if x.k != "ws"][0]
                    self._in_stream = True
                    try:
                        frag, _ = self.table_ref(inner, ii)
                    finally:
                        self._in_stream = False
                    frag = re.sub(r' AS "[^"]*"$', "", frag)
                else:
                    parts = [ident_value(x) for x in inner if x.k in ("id", "qid")]
                    frag = self.s.resolve_stream_ref(parts, self)
                    self.metas_last = parts
                alias, i3 = self._alias(L, e + 1, "stream")
                return frag + alias, i3
            if nt is not None and nt.k == "id" and nt.u in ("READ_FILES", "CLOUD_FILES"):
                self._in_stream = True
                try:
                    frag, i3 = self.table_ref(L, nj)
                finally:
                    self._in_stream = False
                return frag, i3
            parts, i2 = self._name_at(L, nj)
            frag = self.s.resolve_stream_ref(parts, self)
            alias, i3 = self._alias(L, i2, parts[-1])
            return frag + alias, i3
        if low in ("read_files", "cloud_files") and nt is not None and nt.v == "(":
            e = self.match_paren(L, nj)
            frag = self.s.table_fn_read_files(L[nj + 1:e], self)
            alias, i3 = self._alias(L, e + 1, "read_files")
            return frag + alias, i3
        if low == "table_changes" and nt is not None and nt.v == "(":
            e = self.match_paren(L, nj)
            frag = self.s.table_changes(L[nj + 1:e])
            alias, i3 = self._alias(L, e + 1, "table_changes")
            return frag + alias, i3
        if low == "range" and nt is not None and nt.v == "(":
            e = self.match_paren(L, nj)
            args = [int(x.v) for x in L[nj + 1:e] if x.k == "num"]
            df = self.s.range(*args)
            alias, i3 = self._alias(L, e + 1, "range")
            return "(" + df._sql + ")" + alias, i3
        if low in FILE_FORMATS and nt is not None and nt.v == ".":
            a = self.sig(L, nj)
            if a is not None and L[a].k == "qid":
                path = ident_value(L[a])
                frag = self.s.file_query(low, path, self)
                alias, i3 = self._alias(L, a + 1, "files")
                return frag + alias, i3
        parts, i2 = self._name_at(L, i)
        if len(parts) == 1 and parts[0].lower() in self._ctes:
            alias, i3 = self._alias(L, i2, parts[0])
            return qi(parts[0]) + alias, i3
        version = ts = None
        j = i2
        while j < len(L) and L[j].k == "ws":
            j += 1
        if j < len(L):
            if L[j].u in ("VERSION", "TIMESTAMP"):
                kind = L[j].u
                s1 = self.sig(L, j)
                if s1 is not None and L[s1].u == "AS":
                    s2 = self.sig(L, s1)
                    s3 = self.sig(L, s2)
                    val = L[s3]
                    if kind == "VERSION":
                        version = int(val.v)
                    else:
                        ts = str_value(val) if val.k == "str" else val.v
                    i2 = s3 + 1
            elif L[j].v == "@":
                s1 = self.sig(L, j)
                v = L[s1].v
                if v.lower().startswith("v"):
                    version = int(v[1:])
                i2 = s1 + 1
        frag = self.s.resolve_read_sql(parts, self, version=version, ts=ts)
        alias, i3 = self._alias(L, i2, parts[-1])
        return frag + alias, i3

    def _sub(self, toks, extra=None):
        r = Rewriter(self.s, dict(self.ctx_cols, **(extra or {})))
        r._ctes = set(self._ctes)
        out = r.rw(toks)
        self.metas += r.metas
        return out

    def _lambdas(self, L):
        """transform/filter/exists/forall/aggregate com lambdas -> subconsultas sobre json_each."""
        out = list(L)
        k = 0
        while k < len(out):
            t = out[k]
            if t.k == "id" and t.u in ("TRANSFORM", "FILTER", "EXISTS", "FORALL", "AGGREGATE", "REDUCE", "ARRAY_SORT", "ZIP_WITH"):
                j = self.sig(out, k)
                if j is not None and out[j].v == "(":
                    e = self.match_paren(out, j)
                    args = split_commas(out[j + 1:e])
                    if any(x.v == "->" for a in args for x in a):
                        raw = self._lambda_sql(t.u, args)
                        out[k:e + 1] = [Tok("raw", raw)]
            k += 1
        return out

    def _lam(self, toks):
        sig = [x for x in toks if x.k != "ws"]
        ar = next(n for n, x in enumerate(toks) if x.v == "->")
        params = [ident_value(x) for x in toks[:ar] if x.k in ("id", "qid")]
        return params, toks[ar + 1:]

    def _lambda_sql(self, fn, args):
        STRUCT = "struct<lambda>"
        arr = self._sub(args[0])
        J = lambda b: f"iif(json_valid({b}) AND substr(trim(CAST({b} AS TEXT)), 1, 1) IN ('{{', '['), json({b}), {b})"
        if fn in ("TRANSFORM", "FILTER", "EXISTS", "FORALL"):
            params, body = self._lam(args[1])
            x = params[0]
            extra = {x.lower(): STRUCT}
            cols = f'value AS {qi(x)}' + (f', key AS {qi(params[1])}' if len(params) > 1 else '')
            src = f"(SELECT {cols}, key AS __k FROM json_each({arr}))"
            b = self._sub(body, extra)
            if fn == "TRANSFORM":
                return f"(SELECT CASE WHEN ({arr}) IS NULL THEN NULL ELSE coalesce(json_group_array({J(b)}), '[]') END FROM (SELECT * FROM {src} ORDER BY __k))"
            if fn == "FILTER":
                return f"(SELECT CASE WHEN ({arr}) IS NULL THEN NULL ELSE coalesce(json_group_array({J(qi(x))}), '[]') END FROM (SELECT * FROM {src} WHERE coalesce(({b}), 0) ORDER BY __k))"
            if fn == "EXISTS":
                return f"(EXISTS (SELECT 1 FROM {src} WHERE coalesce(({b}), 0)))"
            return f"(NOT EXISTS (SELECT 1 FROM {src} WHERE NOT coalesce(({b}), 0)))"
        if fn in ("AGGREGATE", "REDUCE"):
            init = self._sub(args[1])
            (acc, x), body = self._lam(args[2])
            extra = {x.lower(): STRUCT}
            merge = self._sub(body, extra)
            fin = qi(acc)
            if len(args) > 3:
                (a2,), b2 = self._lam(args[3])
                fin = self._sub(b2).replace(qi(a2), qi(acc))
            return (f"(WITH RECURSIVE __r(__n, {qi(acc)}) AS (SELECT 0, {init} UNION ALL "
                    f"SELECT __r.__n + 1, {merge} FROM __r JOIN (SELECT key AS __k, value AS {qi(x)} FROM json_each({arr})) __e ON __e.__k = __r.__n) "
                    f"SELECT {fin} FROM __r ORDER BY __n DESC LIMIT 1)")
        raise AnalysisException(f"{fn.lower()} com lambda não é suportado no simulador.", "UNSUPPORTED_IN_SIMULATOR")

    def _pivot(self, L):
        sig_idx = [k for k, t in enumerate(L) if t.k != "ws"]
        for pos, k in enumerate(sig_idx):
            if not (L[k].k == "id" and L[k].u == "PIVOT"):
                continue
            pj = self.sig(L, k)
            if pj is None or L[pj].v != "(":
                continue
            pe = self.match_paren(L, pj)
            # origem: subconsulta ou nome (com alias opcional) imediatamente antes
            b = pos - 1
            alias = None
            if L[sig_idx[b]].k in ("id", "qid") and L[sig_idx[b]].u not in KEYWORDS and pos >= 2 and (L[sig_idx[b - 1]].v == ")" or L[sig_idx[b - 1]].k in ("id", "qid")):
                alias = sig_idx[b]
                b -= 1
                if L[sig_idx[b]].u == "AS":
                    b -= 1
            end = sig_idx[b]
            if L[end].v == ")":
                depth, st = 0, end
                while st >= 0:
                    if L[st].v == ")":
                        depth += 1
                    elif L[st].v == "(":
                        depth -= 1
                        if depth == 0:
                            break
                    st -= 1
                src_toks = L[st:end + 1]
            else:
                st = end
                while st - 2 >= 0 and L[st - 1].v == "." and L[st - 2].k in ("id", "qid"):
                    st -= 2
                src_toks = [Tok("raw", "SELECT * FROM ")] + L[st:end + 1]
                src_toks = [Tok("op", "(")] + src_toks + [Tok("op", ")")]
            src_sql = self._sub(src_toks[1:-1])
            cols = self.s.q(f"SELECT * FROM ({src_sql}) LIMIT 0")[0]
            inner = L[pj + 1:pe]
            fpos = next(n for n, x in enumerate(inner) if x.k == "id" and x.u == "FOR")
            aggs = split_commas(inner[:fpos])
            rest = [x for x in inner[fpos + 1:]]
            ipos = next(n for n, x in enumerate(rest) if x.k == "id" and x.u == "IN")
            pcol_t = [x for x in rest[:ipos] if x.k != "ws"]
            pcol = ident_value(pcol_t[0]) if len(pcol_t) == 1 else None
            if pcol is None:
                raise AnalysisException("PIVOT com várias colunas não é suportado no simulador.", "UNSUPPORTED_IN_SIMULATOR")
            vs = rest[ipos + 1:]
            vs = vs[next(n for n, x in enumerate(vs) if x.v == "(") + 1:]
            depth, ve = 0, 0
            for n, x in enumerate(vs):
                if x.v == "(":
                    depth += 1
                elif x.v == ")":
                    if depth == 0:
                        ve = n
                        break
                    depth -= 1
            vals = []
            for part in split_commas(vs[:ve]):
                ps = [x for x in part if x.k != "ws"]
                if len(ps) >= 3 and ps[-2].u == "AS":
                    vals.append((self._sub(ps[:-2]), ident_value(ps[-1])))
                else:
                    vals.append((self._sub(ps), str_value(ps[0]) if ps[0].k == "str" else detok(ps)))
            used = {pcol.lower()}
            agg_parts = []
            for a in aggs:
                ats = [x for x in a if x.k != "ws"]
                aalias = None
                if len(ats) >= 3 and ats[-2].u == "AS":
                    aalias = ident_value(ats[-1])
                    a = ats[:-2]
                fnm = [x for x in a if x.k != "ws"][0].v
                o = next(n for n, x in enumerate(a) if x.v == "(")
                c = self.match_paren(a, o)
                arg = a[o + 1:c]
                for x in arg:
                    if x.k in ("id", "qid"):
                        used.add(ident_value(x).lower())
                agg_parts.append((fnm, self._sub(arg) if [x for x in arg if x.k != "ws"] else "*", aalias))
            group = [c for c in cols if c.lower() not in used]
            sel = [qi(c) for c in group]
            for v, vname in vals:
                for fnm, arg, aalias in agg_parts:
                    nm = vname if len(agg_parts) == 1 else f"{vname}_{aalias or fnm}"
                    expr = "1" if arg == "*" else arg
                    sel.append(f"{FN_MAP.get(fnm.lower(), fnm)}(CASE WHEN {qi(pcol)} = {v} THEN {expr} END) AS {qi(nm)}")
            sql = f"(SELECT {', '.join(sel)} FROM ({src_sql}) {('GROUP BY ' + ', '.join(qi(c) for c in group)) if group else ''}) AS {qi(ident_value(L[alias]) if alias is not None else '__pivot')}"
            return L[:st] + [Tok("raw", sql)] + self._pivot(L[pe + 1:])
        return L

    def _explode(self, L):
        """SELECT ..., explode(arr) AS x FROM t  e  FROM t LATERAL VIEW explode(arr) v AS x."""
        out = list(L)
        # LATERAL VIEW
        k = 0
        while k < len(out):
            t = out[k]
            j = self.sig(out, k)
            if t.k == "id" and t.u == "LATERAL" and j is not None and out[j].u == "VIEW":
                f = self.sig(out, j)
                outer = False
                if out[f].u == "OUTER":
                    outer = True
                    f = self.sig(out, f)
                fname = out[f].u
                o = self.sig(out, f)
                c = self.match_paren(out, o)
                arg = out[o + 1:c]
                q = self.sig(out, c)
                talias = ident_value(out[q])
                q2 = self.sig(out, q)
                names = []
                endk = q + 1
                if q2 is not None and out[q2].u == "AS":
                    q3 = self.sig(out, q2)
                    names.append(ident_value(out[q3]))
                    endk = q3 + 1
                    q4 = self.sig(out, q3)
                    while q4 is not None and out[q4].v == ",":
                        q5 = self.sig(out, q4)
                        names.append(ident_value(out[q5]))
                        endk = q5 + 1
                        q4 = self.sig(out, q5)
                if fname == "POSEXPLODE":
                    names = names or ["pos", "col"]
                    self.col_alias[names[0].lower()] = f"{qi(talias)}.key"
                    self.col_alias[names[1].lower()] = f"{qi(talias)}.value"
                else:
                    names = names or ["col"]
                    self.col_alias[names[0].lower()] = f"{qi(talias)}.value"
                    self.ctx_cols.setdefault(names[-1].lower(), "struct<lambda>")
                join = (" LEFT JOIN " if outer else ", ")
                rep = [Tok("raw", f"{join}json_each(")] + arg + [Tok("raw", f") AS {qi(talias)}" + (" ON 1" if outer else ""))]
                out[k:endk] = rep
                k += len(rep)
                continue
            k += 1
        # explode na lista do SELECT
        k = 0
        while k < len(out):
            t = out[k]
            if t.k == "id" and t.u in ("EXPLODE", "EXPLODE_OUTER", "POSEXPLODE") and self.sig(out, k) is not None and out[self.sig(out, k)].v == "(":
                o = self.sig(out, k)
                c = self.match_paren(out, o)
                arg = out[o + 1:c]
                # acha o SELECT e o FROM do mesmo nível
                depth, sel = 0, None
                for b in range(k - 1, -1, -1):
                    if out[b].v == ")":
                        depth += 1
                    elif out[b].v == "(":
                        if depth == 0:
                            break
                        depth -= 1
                    elif depth == 0 and out[b].k == "id" and out[b].u == "SELECT":
                        sel = b
                        break
                depth, frm, stop = 0, None, None
                for b in range(c + 1, len(out)):
                    if out[b].v == "(":
                        depth += 1
                    elif out[b].v == ")":
                        if depth == 0:
                            stop = b
                            break
                        depth -= 1
                    elif depth == 0 and out[b].k == "id" and out[b].u == "FROM" and frm is None:
                        frm = b
                    elif depth == 0 and frm is not None and out[b].k == "id" and out[b].u in ("WHERE", "GROUP", "ORDER", "LIMIT", "HAVING", "UNION", "WINDOW", "QUALIFY"):
                        stop = b
                        break
                if sel is not None and frm is None:
                    at = stop if stop is not None else len(out)
                    out = out[:at] + [Tok("ws", " "), Tok("id", "FROM"), Tok("ws", " "), Tok("op", "("), Tok("id", "SELECT"), Tok("ws", " "), Tok("num", "1"), Tok("op", ")"), Tok("ws", " "), Tok("id", "__one"), Tok("ws", " ")] + out[at:]
                    frm = at + 1
                    if stop is not None:
                        stop += 11
                if sel is None or frm is None:
                    k += 1
                    continue
                stop = stop if stop is not None else len(out)
                # json_each expõe colunas id/key/value/...: qualifica essas referências soltas com o alias da fonte
                AMB = {"id", "key", "value", "type", "atom", "parent", "fullkey", "path"}
                f1 = self.sig(out, frm)
                src_alias = None
                def _flat0(a, z):
                    d0, res = 0, []
                    for b in range(a, z):
                        if out[b].v == "(":
                            d0 += 1
                        elif out[b].v == ")":
                            d0 -= 1
                        elif d0 == 0:
                            res.append(out[b])
                    return res
                if f1 is not None and not any(x.v == "," or x.u == "JOIN" for x in _flat0(f1, stop)):
                    if out[f1].v == "(":
                        e1 = self.match_paren(out, f1)
                        a1 = self.sig(out, e1)
                        if a1 is not None and a1 < stop and out[a1].u == "AS":
                            a1 = self.sig(out, a1)
                        if a1 is not None and a1 < stop and out[a1].k in ("id", "qid") and out[a1].u not in KEYWORDS:
                            src_alias = ident_value(out[a1])
                        else:
                            src_alias = "__src"
                            out = out[:e1 + 1] + [Tok("ws", " "), Tok("id", "__src")] + out[e1 + 1:]
                            stop += 2
                    elif out[f1].k in ("id", "qid"):
                        b = f1
                        while self.sig(out, b) is not None and out[self.sig(out, b)].v == "." :
                            b = self.sig(out, self.sig(out, b))
                        src_alias = ident_value(out[b])
                        a1 = self.sig(out, b)
                        if a1 is not None and a1 < stop and out[a1].u == "AS":
                            a1 = self.sig(out, a1)
                        if a1 is not None and a1 < stop and out[a1].k in ("id", "qid") and out[a1].u not in KEYWORDS:
                            src_alias = ident_value(out[a1])
                if src_alias is not None:
                    d0, rend = 0, len(out)
                    for b in range(frm, len(out)):
                        if out[b].v == "(":
                            d0 += 1
                        elif out[b].v == ")":
                            if d0 == 0:
                                rend = b
                                break
                            d0 -= 1
                        elif d0 == 0 and out[b].u in ("UNION", "INTERSECT", "EXCEPT", "MINUS"):
                            rend = b
                            break
                    src_end = stop
                    for b in range(f1, stop):
                        if out[b].k != "ws" and out[b].u in ("WHERE", "GROUP", "HAVING", "ORDER", "LIMIT"):
                            src_end = b
                            break
                    OKPREV = {"SELECT", "WHERE", "AND", "OR", "NOT", "ON", "BY", "WHEN", "THEN", "ELSE", "DISTINCT", "IN", "IS", "BETWEEN", "CASE", "HAVING"}
                    for b in list(range(sel + 1, frm)) + list(range(src_end, rend)):
                        tb = out[b]
                        if tb.k in ("id", "qid") and ident_value(tb).lower() in AMB and not (o <= b <= c):
                            pv = next((out[x] for x in range(b - 1, -1, -1) if out[x].k != "ws"), None)
                            nx = self.sig(out, b)
                            if (pv is None or (pv.k == "op" and pv.v not in (")", ".")) or (pv.k == "id" and pv.u in OKPREV)) and (nx is None or out[nx].v not in (".", "(")):
                                out[b] = Tok("raw", f"{qi(src_alias)}.{qi(ident_value(tb))}")
                ea = f"__ex{k}"
                q = self.sig(out, c)
                alias_given = q is not None and (out[q].u == "AS" or (out[q].k in ("id", "qid") and out[q].u not in KEYWORDS))
                if t.u == "POSEXPLODE":
                    rep = [Tok("raw", f"{qi(ea)}.key AS {qi('pos')}, {qi(ea)}.value" + ("" if alias_given else f" AS {qi('col')}"))]
                else:
                    rep = [Tok("raw", f"{qi(ea)}.value" + ("" if alias_given else f" AS {qi('col')}"))]
                if alias_given:
                    an = self.sig(out, q) if out[q].u == "AS" else q
                    self.ctx_cols.setdefault(ident_value(out[an]).lower(), "struct<lambda>")
                outer = t.u == "EXPLODE_OUTER"
                ins = [Tok("raw", (" LEFT JOIN json_each(" if outer else ", json_each("))] + arg + [Tok("raw", f") AS {qi(ea)}" + (" ON 1 " if outer else " "))]
                out = out[:k] + rep + out[c + 1:stop] + ins + out[stop:]
                k += len(rep)
                continue
            k += 1
        return out

    def _qualified_fns(self, L):
        out = list(L)
        k = 0
        while k < len(out):
            t = out[k]
            if t.k in ("id", "qid"):
                parts, j = self._name_at(out, k)
                if len(parts) >= 2 and j < len(out) and out[j].v == "(":
                    fqn = self.s.cat.qualify(parts) if len(parts) <= 3 else None
                    if fqn and fqn in self.s.cat.functions:
                        out[k:j] = [Tok("id", fqn)]
            k += 1
        return out

    def _prescan_structs(self, L):
        """descobre colunas struct das tabelas citadas (para permitir col.campo no SELECT)."""
        sig = [t for t in L if t.k != "ws"]
        META = "struct<file_path:string,file_name:string,file_size:bigint,file_modification_time:timestamp,file_block_start:bigint,file_block_length:bigint>"
        for k, t in enumerate(sig):
            if t.k != "id" or t.u not in ("FROM", "JOIN", "STREAM", "USING", "INTO"):
                continue
            j = k + 1
            if j < len(sig) and sig[j].v == "(":
                j += 1
            if j < len(sig) and sig[j].k == "id" and sig[j].u == "STREAM":
                j += 1
                if j < len(sig) and sig[j].v == "(":
                    j += 1
            if j >= len(sig) or sig[j].k not in ("id", "qid"):
                continue
            if sig[j].k == "id" and sig[j].u in ("READ_FILES", "CLOUD_FILES", "JSON", "CSV", "PARQUET", "TEXT", "BINARYFILE"):
                self.ctx_cols.setdefault("_metadata", META)
                continue
            parts = [ident_value(sig[j])]
            while j + 2 < len(sig) and sig[j + 1].v == "." and sig[j + 2].k in ("id", "qid"):
                parts.append(ident_value(sig[j + 2]))
                j += 2
            if len(parts) == 2 and parts[0].lower() in ("json", "csv", "parquet", "text", "delta"):
                self.ctx_cols.setdefault("_metadata", META)
            try:
                if len(parts) == 1 and parts[0].lower() in self.s.temp_views:
                    cols = [[f.name, f.dtype] for f in self.s.temp_views[parts[0].lower()].temp_df._fields]
                elif self.s.pipe_ctx is not None and self.s.pipe_ctx.ds_name(parts) is not None:
                    m = self.s.cat.tables.get(self.s.pipe_ctx.fqn(self.s.pipe_ctx.ds_name(parts)))
                    d = self.s.pipe_ctx.defs.get(self.s.pipe_ctx.ds_name(parts))
                    cols = m.cols if m is not None else ([[f.name, f.dtype] for f in d.df._fields] if d is not None and d.df is not None else [])
                else:
                    m = self.s.find_table(parts, must=False)
                    cols = m.cols if m is not None else []
            except Exception:
                cols = []
            for c in cols:
                if c[1] and str(c[1]).startswith("struct<"):
                    self.ctx_cols.setdefault(c[0].lower(), c[1])
        for k, t in enumerate(sig):
            if t.k == "id" and t.u in ("NAMED_STRUCT", "STRUCT", "FROM_JSON") and k + 1 < len(sig) and sig[k + 1].v == "(":
                try:
                    e = self.match_paren(sig, k + 1)
                except ParseException:
                    continue
                a = e + 1
                if a < len(sig) and sig[a].u == "AS":
                    a += 1
                if a < len(sig) and sig[a].k in ("id", "qid") and sig[a].u not in KEYWORDS:
                    self.ctx_cols.setdefault(ident_value(sig[a]).lower(), "struct<>")

    def _name_at(self, L, i):
        parts = [ident_value(L[i])]
        j = i + 1
        while j + 1 < len(L) and L[j].v == "." and L[j + 1].k in ("id", "qid"):
            parts.append(ident_value(L[j + 1]))
            j += 2
        return parts, j

    def _inline_table(self, L, j):
        rows = []
        while j is not None and j < len(L):
            if L[j].v == "(":
                e = self.match_paren(L, j)
                rows.append(L[j + 1:e])
                j2 = self.sig(L, e)
            else:
                rows.append([L[j]])
                j2 = self.sig(L, j)
            if j2 is not None and L[j2].v == ",":
                j = self.sig(L, j2)
                continue
            j = j2
            break
        alias, cols = "__values", None
        if j is not None and L[j].u == "AS":
            j = self.sig(L, j)
        if j is not None and L[j].k in ("id", "qid") and L[j].u not in KEYWORDS and L[j].u not in JOIN_WORDS and L[j].u not in ("ON", "USING"):
            alias = ident_value(L[j])
            j2 = self.sig(L, j)
            if j2 is not None and L[j2].v == "(":
                e = self.match_paren(L, j2)
                cols = [ident_value(x) for x in L[j2 + 1:e] if x.k in ("id", "qid")]
                j = e + 1
            else:
                j = j + 1
        rws = []
        width = 0
        for r in rows:
            parts = split_commas([x for x in r])
            width = max(width, len(parts))
            rws.append("(" + ", ".join(Rewriter(self.s, self.ctx_cols).rw(p_) for p_ in parts) + ")")
        cols = cols or [f"col{k + 1}" for k in range(width)]
        if len(cols) != width:
            raise AnalysisException(f"[INVALID_INLINE_TABLE.NUM_COLUMNS_MISMATCH] Inline table expected {len(cols)} columns but found {width} columns in row 0.", None)
        sel = ", ".join(f"column{k + 1} AS {qi(c)}" for k, c in enumerate(cols))
        return f"(SELECT {sel} FROM (VALUES {', '.join(rws)})) AS {qi(alias)}", (j if j is not None else len(L))

    def _alias(self, L, i, default):
        j = i
        while j < len(L) and L[j].k == "ws":
            j += 1
        if j < len(L):
            t = L[j]
            if t.u == "AS":
                return "", i
            if t.k in ("id", "qid") and t.u not in KEYWORDS and t.u not in JOIN_WORDS and t.u not in ("ON", "USING", "TABLESAMPLE", "WITH", "FULL"):
                return "", i
        return " AS " + qi(default), i


class Conf:
    DEFAULTS = {
        "spark.sql.shuffle.partitions": "200",
        "spark.sql.adaptive.enabled": "true",
        "spark.sql.adaptive.coalescePartitions.enabled": "true",
        "spark.sql.adaptive.skewJoin.enabled": "true",
        "spark.sql.autoBroadcastJoinThreshold": "10485760",
        "spark.databricks.delta.retentionDurationCheck.enabled": "true",
        "spark.databricks.delta.optimizeWrite.enabled": "true",
        "spark.databricks.delta.autoCompact.enabled": "auto",
        "spark.databricks.delta.schema.autoMerge.enabled": "false",
        "spark.sql.ansi.enabled": "false",
        "spark.sql.files.maxPartitionBytes": "134217728",
        "spark.databricks.io.cache.enabled": "true",
        "spark.app.name": "Databricks Shell",
        "spark.master": "local[*, 4]",
        "spark.databricks.clusterUsageTags.sparkVersion": "16.4.x-scala2.12",
    }
    def __init__(self):
        self.d = dict(self.DEFAULTS)
    def set(self, k, v):
        if isinstance(v, bool):
            v = "true" if v else "false"
        self.d[k] = str(v)
    def get(self, k, default=None):
        if k in self.d:
            return self.d[k]
        if default is not None:
            return default
        raise SparkError(f"The SQL config \"{k}\" cannot be found. Please verify that the config exists.", "SQL_CONF_NOT_FOUND")
    def unset(self, k):
        if k in self.DEFAULTS:
            self.d[k] = self.DEFAULTS[k]
        else:
            self.d.pop(k, None)
    def isModifiable(self, k):
        return True
    def getAll(self):
        return dict(self.d)


class SqlEngine:
    def _init_sql(self):
        self.db = Backend()
        dbx_funcs.register_all(self.db)
        for n in ("left", "right"):
            self.db.register("spark_" + n, 2, dbx_funcs.impl(n))
        st, fi = dbx_funcs.AGGS["first"][1:]
        self.db.register_agg("spark_first", 1, st, fi)
        st, fi = dbx_funcs.AGGS["last"][1:]
        self.db.register_agg("spark_last", 1, st, fi)
        self.db.register("spark_getitem", 2, dbx_funcs.getitem)
        def _soj(x):
            import dbx_df
            return dbx_df._schema_of_json(x)
        self.db.register("schema_of_json", 1, _soj)
        self.db.register("spark_current_catalog", 0, lambda: self.cat.current_catalog)
        self.db.register("spark_current_schema", 0, lambda: self.cat.current_schema)
        self.cat = Catalog()
        self.conf = Conf()
        self.temp_views = {}
        self.user = "igor@estudo.dev"
        self.pipe_ctx = None

    # ---------- usuários / permissões
    @property
    def groups(self):
        return USERS.get(self.user, [])

    def set_user(self, user):
        if user not in USERS:
            raise SparkError(f"Usuário desconhecido: {user}")
        self.user = user
        dbx_funcs.STATE["user"] = user
        dbx_funcs.STATE["groups"] = USERS[user] + ["account users"]

    def is_admin(self):
        return "admins" in self.groups

    def _principals(self):
        return {self.user, "account users", "users"} | set(self.groups)

    def owner_of(self, kind, name):
        c = self.cat
        if kind == "CATALOG":
            return c.catalogs.get(name, {}).get("owner")
        if kind == "SCHEMA":
            cat, sch = name.split(".")
            return c.catalogs.get(cat, {}).get("schemas", {}).get(sch, {}).get("owner")
        if kind == "TABLE":
            m = c.tables.get(name)
            return m.owner if m else None
        if kind == "VOLUME":
            return c.volumes.get(name, {}).get("owner")
        if kind == "FUNCTION":
            return c.functions.get(name, {}).get("owner")
        return None

    def has_priv(self, priv, kind, name):
        P = self._principals()
        parts = name.split(".")
        if kind in ("TABLE", "VOLUME", "FUNCTION"):
            chain = [("CATALOG", parts[0]), ("SCHEMA", ".".join(parts[:2])), (kind, name)]
        elif kind == "SCHEMA":
            chain = [("CATALOG", parts[0]), ("SCHEMA", name)]
        else:
            chain = [("CATALOG", parts[0])]
        for k, n in chain:
            if self.owner_of(k, n) in P:
                return True
        for (pr, pv, k, n) in self.cat.grants:
            if pr in P and (k, n) in chain and (pv == priv or pv == "ALL PRIVILEGES"):
                return True
        return False

    def require(self, priv, kind, name):
        if self.user == "igor@estudo.dev":
            return
        parts = name.split(".")
        if kind in ("TABLE", "VOLUME", "FUNCTION", "SCHEMA") and not self.has_priv("USE CATALOG", "CATALOG", parts[0]):
            raise AnalysisException(f"Insufficient privileges:\nUser does not have USE CATALOG on Catalog '{parts[0]}'.", "INSUFFICIENT_PERMISSIONS")
        if kind in ("TABLE", "VOLUME", "FUNCTION") and not self.has_priv("USE SCHEMA", "SCHEMA", ".".join(parts[:2])):
            raise AnalysisException(f"Insufficient privileges:\nUser does not have USE SCHEMA on Schema '{'.'.join(parts[:2])}'.", "INSUFFICIENT_PERMISSIONS")
        if priv in ("USE CATALOG", "USE SCHEMA"):
            return
        if not self.has_priv(priv, kind, name):
            label = {"TABLE": "Table", "SCHEMA": "Schema", "CATALOG": "Catalog", "VOLUME": "Volume", "FUNCTION": "Function"}[kind]
            raise AnalysisException(f"Insufficient privileges:\nUser does not have {priv} on {label} '{name}'.", "INSUFFICIENT_PERMISSIONS")

    # ---------- resolução de nomes
    def find_table(self, parts, must=True):
        if len(parts) == 1 and parts[0].lower() in self.temp_views:
            return self.temp_views[parts[0].lower()]
        fqn = self.cat.qualify(parts)
        m = self.cat.tables.get(fqn)
        if m is None and must:
            raise not_found_table(".".join(parts))
        return m

    def find_function(self, parts):
        fqn = self.cat.qualify(parts)
        return self.cat.functions.get(fqn)

    def inline_udf(self, f, args):
        if len(args) != len(f["params"]):
            raise AnalysisException(f"A função {f['name']} espera {len(f['params'])} argumentos, recebeu {len(args)}.", "WRONG_NUM_ARGS")
        sub = {p[0].lower(): f"({a})" for p, a in zip(f["params"], args)}
        out = []
        for t in tokenize(f["body"]):
            if t.k in ("id", "qid") and ident_value(t).lower() in sub:
                out.append(Tok("raw", sub[ident_value(t).lower()]))
            else:
                out.append(t)
        return "(" + Rewriter(self).rw(out) + ")"

    def _apply_policies(self, m, base):
        if not m.row_filter and not m.masks:
            return base
        cols = []
        for c in m.cols:
            n = c[0]
            mk = m.masks.get(n.lower())
            if mk:
                f = self.cat.functions.get(mk[0])
                if f is None:
                    raise AnalysisException(f"Função de máscara {mk[0]} não encontrada.", "ROUTINE_NOT_FOUND")
                cols.append(f"{self.inline_udf(f, [qi(n)] + [qi(x) for x in mk[1]])} AS {qi(n)}")
            else:
                cols.append(qi(n))
        where = ""
        if m.row_filter:
            f = self.cat.functions.get(m.row_filter[0])
            if f is None:
                raise AnalysisException(f"Função de filtro {m.row_filter[0]} não encontrada.", "ROUTINE_NOT_FOUND")
            where = " WHERE " + self.inline_udf(f, [qi(x) for x in m.row_filter[1]])
        return f"(SELECT {', '.join(cols)} FROM {base}{where})"

    def resolve_read_sql(self, parts, rw=None, version=None, ts=None, check=True):
        if self.pipe_ctx is not None:
            r = self.pipe_ctx.resolve(parts, streaming=False, rw=rw)
            if r is not None:
                return r
        if len(parts) == 1 and parts[0].lower() in self.temp_views:
            tv = self.temp_views[parts[0].lower()]
            if rw is not None:
                rw.metas.append(tv)
            return "(" + tv.temp_df._sql + ")"
        m = self.find_table(parts)
        if rw is not None:
            rw.metas.append(m)
        if check:
            self.require("SELECT", "TABLE", m.fqn)
        if m.kind == "VIEW":
            # como no Unity Catalog: a view lê as tabelas base com as permissões do dono da view
            saved = self.user
            if m.owner and "@" in str(m.owner):
                self.user = m.owner
            try:
                return "(" + Rewriter(self).rw(tokenize(m.view_sql)) + ")"
            finally:
                self.user = saved
        if version is not None or ts is not None:
            return self._snapshot_for(m, version, ts)
        return self._apply_policies(m, m.phys)

    def _snapshot_for(self, m, version, ts):
        if ts is not None:
            t = dbx_funcs._ts(ts)
            cand = [v for v in m.versions if t and datetime.datetime.fromisoformat(v["timestamp"]) <= t]
            if not cand:
                raise DeltaError(f"The provided timestamp ({ts}) is before the earliest version available to this table ({m.versions[0]['timestamp']}). Please use a timestamp after {m.versions[0]['timestamp']}.", "DELTA_TIMESTAMP_EARLIER_THAN_COMMIT_RETENTION")
            version = cand[-1]["version"]
        vs = [v for v in m.versions if v["version"] == version]
        if not vs:
            raise DeltaError(f"Cannot time travel Delta table to version {version}. Available versions: [{m.versions[0]['version']}, {m.version}].", "DELTA_VERSION_NOT_FOUND")
        if not vs[0].get("snap"):
            raise DeltaError(f"File referenced in the transaction log cannot be found. This occurs when data has been manually deleted from the file system rather than using the table `DELETE` statement. (Os arquivos da versão {version} foram removidos pelo VACUUM.)", "DELTA_FILE_NOT_FOUND_DETAILED")
        return vs[0]["snap"]

    def resolve_stream_ref(self, parts, rw):
        if self.pipe_ctx is not None:
            r = self.pipe_ctx.resolve(parts, streaming=True, rw=rw)
            if r is not None:
                return r
        return self.resolve_read_sql(parts, rw)

    # ---------- execução
    def q(self, sql):
        try:
            return self.db.query(sql)
        except SparkError:
            raise
        except Exception as e:
            raise map_sqlite_error(e)

    def x(self, sql):
        try:
            return self.db.execute(sql)
        except SparkError:
            raise
        except Exception as e:
            raise map_sqlite_error(e)

    def now_iso(self):
        off = float(self.conf.get("dbx.sim.clockOffsetHours", "0"))
        return (datetime.datetime.now() + datetime.timedelta(hours=off)).replace(microsecond=0).isoformat(sep=" ")

    def _result(self, cols, rows, types=None):
        from dbx_df import DataFrame
        return DataFrame._from_rows(self, cols, rows, types)

    def _ok(self):
        r = self._result([], [])
        r._is_ok = True
        return r

    def sql(self, text, args=None, **kwargs):
        if args or kwargs:
            params = dict(args or {})
            params.update(kwargs)
            for k, v in params.items():
                if hasattr(v, "createOrReplaceTempView"):
                    nm = f"__arg_{k}"
                    v.createOrReplaceTempView(nm)
                    text = text.replace("{" + k + "}", nm)
                else:
                    lit = sql_str(v) if isinstance(v, str) else ("NULL" if v is None else str(v))
                    text = re.sub(r":" + re.escape(k) + r"\b", lit, text)
                    text = text.replace("{" + k + "}", str(v))
        stmts = split_statements(text)
        if not stmts:
            raise ParseException("Comando SQL vazio.", "PARSE_EMPTY_STATEMENT")
        res = None
        for st in stmts:
            res = self.exec_stmt(st)
        return res

    def exec_stmt(self, toks):
        s = TS(toks)
        u0 = s.pu()
        if u0 in ("SELECT", "WITH", "VALUES", "(", "TABLE"):
            return self.query_df(toks)
        h = {
            "CREATE": self.st_create, "INSERT": self.st_insert, "UPDATE": self.st_update,
            "DELETE": self.st_delete, "MERGE": self.st_merge, "DROP": self.st_drop, "ALTER": self.st_alter,
            "DESCRIBE": self.st_describe, "DESC": self.st_describe, "SHOW": self.st_show, "USE": self.st_use,
            "SET": self.st_set, "RESET": self.st_reset, "GRANT": self.st_grant, "REVOKE": self.st_revoke,
            "OPTIMIZE": self.st_optimize, "VACUUM": self.st_vacuum, "RESTORE": self.st_restore, "COPY": self.st_copy,
            "REFRESH": self.st_refresh, "TRUNCATE": self.st_truncate, "ANALYZE": self._noop, "CACHE": self._noop,
            "UNCACHE": self._noop, "CLEAR": self._noop, "LIST": self.st_list, "EXPLAIN": self.st_explain,
            "COMMENT": self.st_comment, "MSCK": self._noop, "FSCK": self._noop, "APPLY": self.st_apply_changes,
            "AUTO": self.st_apply_changes, "DENY": self.st_deny, "UNDROP": self.st_undrop, "DECLARE": self._noop,
        }.get(u0)
        if h is None:
            raise ParseException(f"Syntax error at or near '{s.peek().v}'.", "PARSE_SYNTAX_ERROR")
        return h(s)

    def _noop(self, s):
        return self._ok()

    def query_df(self, toks, ctx_cols=None):
        from dbx_df import DataFrame
        s = TS(toks)
        if s.pu() == "TABLE":
            s.next()
            parts = s.name()
            toks = tokenize("SELECT * FROM " + ".".join(qi(p) for p in parts))
        rw = Rewriter(self, ctx_cols)
        sql = rw.rw(toks)
        try:
            pn = sql_plan_nodes(self, toks)
        except Exception:
            pn = None
        df = DataFrame._from_sql(self, sql, metas=rw.metas, plan=pn or [("SQL", detok(toks).strip()[:80])])
        self._infer_complex(df, toks)
        if any(f.name == "__qualify" for f in df._fields):
            keep = [f.name for f in df._fields if f.name != "__qualify" and not getattr(f, "hidden", False)]
            df = DataFrame._from_sql(self, "SELECT " + ", ".join(qi(c) for c in keep) + f" FROM ({sql})", metas=rw.metas, plan=[("SQL", detok(toks).strip()[:80])])
        # CAST(x AS tipo) AS nome: o tipo do CAST vale mesmo quando o nome repete o da coluna de origem
        TN = {"int": "int", "integer": "int", "long": "bigint", "bigint": "bigint", "smallint": "smallint", "tinyint": "tinyint", "double": "double",
              "float": "float", "real": "float", "string": "string", "varchar": "string", "timestamp": "timestamp", "timestamp_ntz": "timestamp_ntz",
              "date": "date", "boolean": "boolean", "bool": "boolean"}
        castmap = {}
        for mm in re.finditer(r"(?i)\b(?:try_)?cast\s*\((?:[^()]|\([^()]*\))*?\s+as\s+(\w+)(\s*\(\s*\d+\s*(?:,\s*\d+\s*)?\))?\s*\)\s+(?:as\s+)?`?(\w+)`?", detok(toks)):
            t = mm.group(1).lower()
            t = "decimal" + re.sub(r"\s", "", mm.group(2)) if t == "decimal" and mm.group(2) else TN.get(t)
            if t:
                castmap[mm.group(3).lower()] = t
        for f in df._fields:
            if f.name.lower() in castmap:
                f.dtype = castmap[f.name.lower()]
        if "_metadata" not in detok(toks).lower():
            for f in df._fields:
                if f.name == "_metadata":
                    f.hidden = True
                    f.dtype = META_T_SQL
        return df

    COMPLEX_FNS = {"named_struct", "struct", "array", "map", "collect_list", "collect_set", "array_agg", "from_json", "split", "transform",
                   "filter", "array_distinct", "sort_array", "array_sort", "arrays_zip", "array_union", "slice", "flatten", "map_keys",
                   "map_values", "array_remove", "array_compact", "sequence", "array_intersect", "array_except", "map_from_arrays", "str_to_map"}

    def _infer_complex(self, df, toks):
        """tipos array/struct/map para colunas criadas por funções complexas no SELECT."""
        S = [t for t in toks if t.k not in ("ws", "comment")]
        names, maps = set(), set()
        for k, t in enumerate(S):
            if t.k == "id" and t.v.lower() in self.COMPLEX_FNS and k + 1 < len(S) and S[k + 1].v == "(" and (k == 0 or S[k - 1].v in (",", "(") or S[k - 1].u in ("SELECT", "DISTINCT")):
                try:
                    e = Rewriter.match_paren(None, S, k + 1)
                except ParseException:
                    continue
                a = e + 1
                if a < len(S) and S[a].u == "AS":
                    a += 1
                if a < len(S) and S[a].k in ("id", "qid") and S[a].u not in KEYWORDS:
                    names.add(ident_value(S[a]).lower())
                    if t.v.lower() in ("map", "map_from_arrays", "str_to_map"):
                        maps.add(ident_value(S[a]).lower())
        # itens do SELECT final que são condições -> boolean
        S = [t for k, t in enumerate(S) if not (t.u in ("DISTINCT", "FROM") and k >= 1 and ((t.u == "DISTINCT" and S[k - 1].u in ("IS", "NOT") and k + 1 < len(S) and S[k + 1].u == "FROM") or (t.u == "FROM" and S[k - 1].u == "DISTINCT" and k >= 2 and S[k - 2].u in ("IS", "NOT"))))]
        d0, sel = 0, None
        for k, t in enumerate(S):
            if t.v == "(":
                d0 += 1
            elif t.v == ")":
                d0 -= 1
            elif d0 == 0 and t.u == "SELECT":
                sel = k
        if sel is not None:
            fr = _scan0(S, sel + 1, {"FROM", "WHERE", "GROUP", "ORDER", "LIMIT", "HAVING"})
            for it in split_commas(S[sel + 1:fr]):
                if not it or it[0].u == "DISTINCT":
                    it = it[1:]
                expr, alias = _item_alias(it)
                if not alias or any(x.u in ("CASE", "IF", "IFF") for x in expr if x.k == "id"):
                    continue
                d1, cond = 0, False
                for x in expr:
                    if x.v == "(":
                        d1 += 1
                    elif x.v == ")":
                        d1 -= 1
                    elif d1 == 0 and ((x.k == "op" and x.v in ("=", "==", "<", ">", "<=", ">=", "!=", "<>", "<=>")) or (x.k == "id" and x.u in ("IS", "AND", "OR", "NOT", "IN", "LIKE", "ILIKE", "RLIKE", "BETWEEN", "EXISTS", "REGEXP"))):
                        cond = True
                if expr and expr[0].k == "id" and expr[0].v.lower() in ("exists", "forall", "array_contains", "regexp_like", "rlike", "startswith", "endswith", "contains", "isnull", "isnotnull", "isnan", "is_member", "is_account_group_member") and len(expr) > 1 and expr[1].v == "(":
                    cond = True
                if cond:
                    for f in df._fields:
                        if f.name.lower() == alias.lower() and f.dtype in (None, "bigint", "int"):
                            f.dtype = "boolean"
        for f in df._fields:
            if f.name.lower() in names and (f.dtype in (None, "string")):
                try:
                    r = self.q(f"SELECT {qi(f.iname)} FROM ({df._sql}) WHERE {qi(f.iname)} IS NOT NULL LIMIT 1")[1]
                    if r:
                        v0 = json.loads(r[0][0]) if isinstance(r[0][0], str) else r[0][0]
                        t = _json_type(v0)
                        if f.name.lower() in maps and isinstance(v0, dict):
                            vals = list(v0.values())
                            t = f"map<string,{_json_type(vals[0]) if vals else 'string'}>"
                        if t and t.startswith(("array", "struct", "map<")):
                            f.dtype = t
                except Exception:
                    pass

    # ---------- USE / SET
    def st_use(self, s):
        s.next()
        if s.accept("CATALOG"):
            c = s.name()[0].lower()
            if c not in self.cat.catalogs:
                raise AnalysisException(f"The catalog `{c}` cannot be found.", "NO_SUCH_CATALOG_EXCEPTION")
            self.require("USE CATALOG", "CATALOG", c)
            self.cat.current_catalog = c
            sch = self.cat.catalogs[c]["schemas"]
            self.cat.current_schema = "default" if "default" in sch else next(iter(sch), "default")
        else:
            s.accept("SCHEMA") or s.accept("DATABASE")
            p = [x.lower() for x in s.name()]
            cat = p[0] if len(p) == 2 else self.cat.current_catalog
            sch = p[-1]
            if not self.cat.schema_exists(cat, sch):
                raise AnalysisException(f"The schema `{cat}`.`{sch}` cannot be found. Verify the spelling and correctness of the schema and catalog.", "SCHEMA_NOT_FOUND")
            self.require("USE SCHEMA", "SCHEMA", f"{cat}.{sch}")
            self.cat.current_catalog, self.cat.current_schema = cat, sch
        dbx_funcs.STATE["catalog"] = self.cat.current_catalog
        dbx_funcs.STATE["schema"] = self.cat.current_schema
        return self._ok()

    def st_set(self, s):
        s.next()
        rest = detok(s.rest()).strip()
        if not rest:
            return self._result(["key", "value"], sorted(self.conf.d.items()))
        if re.match(r"(?i)var(iable)?\b", rest):
            return self._ok()
        if "=" in rest:
            k, v = rest.split("=", 1)
            k, v = k.strip(), v.strip().strip("'\"")
            self.conf.set(k, v)
            return self._result(["key", "value"], [(k, v)])
        return self._result(["key", "value"], [(rest, self.conf.get(rest, "<undefined>"))])

    def st_reset(self, s):
        s.next()
        rest = detok(s.rest()).strip()
        if rest:
            self.conf.unset(rest)
        else:
            self.conf = Conf()
        return self._ok()

    # ---------- CREATE
    def st_create(self, s):
        s.next()
        replace = s.accept("OR", "REPLACE")
        refresh = s.accept("OR", "REFRESH")
        temp = s.accept("TEMPORARY") or s.accept("TEMP")
        if s.accept("GLOBAL"):
            temp = s.accept("TEMPORARY") or s.accept("TEMP") or True
        external = s.accept("EXTERNAL")
        u = s.pu()
        if u == "CATALOG":
            s.next()
            return self.create_catalog(s)
        if u in ("SCHEMA", "DATABASE"):
            s.next()
            return self.create_schema(s)
        if u == "VOLUME":
            s.next()
            return self.create_volume(s, external)
        if u == "VIEW":
            s.next()
            if self.pipe_ctx is not None:
                return self.pipe_ctx.sql_define(s, "VIEW", True, True)
            return self.create_view(s, replace, temp)
        if u == "FUNCTION":
            s.next()
            return self.create_function(s, replace)
        if u in ("MATERIALIZED", "STREAMING", "LIVE"):
            kind = s.next().u
            if kind == "MATERIALIZED":
                s.expect("VIEW")
            else:
                s.accept("LIVE")
                if not (s.accept("TABLE") or s.accept("VIEW")):
                    pass
            if self.pipe_ctx is not None:
                return self.pipe_ctx.sql_define(s, kind, replace or refresh, temp)
            if kind == "MATERIALIZED":
                return self.create_mv(s, replace or refresh)
            raise AnalysisException("STREAMING TABLE em SQL é definida dentro de um pipeline (Lakeflow Spark Declarative Pipelines). Use a aba Pipelines do simulador.", "UNSUPPORTED_OUTSIDE_PIPELINE")
        if u == "FLOW":
            s.next()
            if self.pipe_ctx is not None:
                return self.pipe_ctx.sql_flow(s)
            raise AnalysisException("CREATE FLOW só pode ser usado dentro de um pipeline declarativo (aba Pipelines).", "UNSUPPORTED_OUTSIDE_PIPELINE")
        if u == "POLICY":
            s.next()
            return self.create_policy(s)
        if u in ("CONNECTION", "STORAGE", "SHARE", "RECIPIENT", "EXTERNAL"):
            raise AnalysisException(f"CREATE {u} depende de recursos de nuvem (não disponível no ambiente local). Estude a sintaxe na lição.", "UNSUPPORTED_IN_SIMULATOR")
        if u == "TABLE":
            s.next()
            if self.pipe_ctx is not None:
                return self.pipe_ctx.sql_define(s, "MATERIALIZED", True, temp)
            return self.create_table(s, replace, external)
        raise ParseException(f"Syntax error at or near '{s.peek().v if s.peek() else ''}'.", "PARSE_SYNTAX_ERROR")

    def create_catalog(self, s):
        ine = s.accept("IF", "NOT", "EXISTS")
        name = s.name()[0].lower()
        comment, loc = None, None
        while not s.done():
            if s.accept("COMMENT"):
                comment = str_value(s.next())
            elif s.accept("MANAGED", "LOCATION"):
                loc = str_value(s.next())
            else:
                s.next()
        if name in self.cat.catalogs:
            if ine:
                return self._ok()
            raise AnalysisException(f"Catalog '{name}' already exists.", "CATALOG_ALREADY_EXISTS")
        if not self.is_admin() and not any(g[1] == "CREATE CATALOG" and g[0] in self._principals() for g in self.cat.grants):
            raise AnalysisException("Insufficient privileges:\nUser does not have CREATE CATALOG on Metastore 'metastore_simulado'.", "INSUFFICIENT_PERMISSIONS")
        self.cat.catalogs[name] = {"owner": self.user, "comment": comment, "location": loc, "created": self.now_iso(), "schemas": {
            "default": {"owner": self.user, "comment": "Default schema (auto-created)"},
            "information_schema": {"owner": "System user", "comment": "Information schema (auto-created)"}}}
        return self._ok()

    def create_schema(self, s):
        ine = s.accept("IF", "NOT", "EXISTS")
        p = [x.lower() for x in s.name()]
        cat = p[0] if len(p) == 2 else self.cat.current_catalog
        sch = p[-1]
        comment, loc = None, None
        while not s.done():
            if s.accept("COMMENT"):
                comment = str_value(s.next())
            elif s.accept("MANAGED", "LOCATION") or s.accept("LOCATION"):
                loc = str_value(s.next())
            else:
                s.next()
        if cat not in self.cat.catalogs:
            raise AnalysisException(f"The catalog `{cat}` cannot be found.", "NO_SUCH_CATALOG_EXCEPTION")
        if sch in self.cat.catalogs[cat]["schemas"]:
            if ine:
                return self._ok()
            raise AnalysisException(f"Cannot create schema `{sch}` because it already exists.\nChoose a different name, drop the existing schema, or add the IF NOT EXISTS clause to tolerate pre-existing schema.", "SCHEMA_ALREADY_EXISTS")
        self.require("CREATE SCHEMA", "CATALOG", cat)
        self.cat.catalogs[cat]["schemas"][sch] = {"owner": self.user, "comment": comment, "location": loc, "created": self.now_iso()}
        return self._ok()

    def create_volume(self, s, external):
        ine = s.accept("IF", "NOT", "EXISTS")
        fqn = self.cat.qualify(s.name())
        loc, comment = None, None
        while not s.done():
            if s.accept("LOCATION"):
                loc = str_value(s.next())
            elif s.accept("COMMENT"):
                comment = str_value(s.next())
            else:
                s.next()
        c, sc, v = fqn.split(".")
        self._check_schema(c, sc)
        if fqn in self.cat.volumes:
            if ine:
                return self._ok()
            raise AnalysisException(f"Volume '{fqn}' already exists.", "VOLUME_ALREADY_EXISTS")
        if external and not loc:
            raise ParseException("Volume externo exige LOCATION.", "PARSE_SYNTAX_ERROR")
        self.require("CREATE VOLUME", "SCHEMA", f"{c}.{sc}")
        self.cat.volumes[fqn] = {"owner": self.user, "type": "EXTERNAL" if external else "MANAGED", "location": loc, "comment": comment, "created": self.now_iso()}
        os.makedirs(f"/Volumes/{c}/{sc}/{v}", exist_ok=True)
        return self._ok()

    def create_view(self, s, replace, temp):
        ine = s.accept("IF", "NOT", "EXISTS")
        parts = s.name()
        cols = None
        if s.peek() and s.peek().v == "(":
            cols = [ident_value(x) for x in s.paren() if x.k in ("id", "qid")]
        comment = None
        while s.pu() not in ("AS", None):
            if s.accept("COMMENT"):
                comment = str_value(s.next())
            elif s.accept("TBLPROPERTIES"):
                s.paren()
            else:
                s.next()
        s.expect("AS")
        body_toks = s.rest()
        body = detok(body_toks).strip()
        df = self.query_df(body_toks)
        if cols:
            df = df.toDF(*cols)
            body = f"SELECT {', '.join(qi(a) + ' AS ' + qi(b) for a, b in zip([f.name for f in self.query_df(body_toks)._visible()], cols))} FROM ({body})"
        df._infer_types()
        if temp:
            m = TableMeta(parts[-1].lower(), "TEMP_VIEW")
            m.temp_df = df
            m.view_sql = body
            m.cols = [[f.name, f.dtype, None, True, None, None, None] for f in df._visible()]
            if parts[-1].lower() in self.temp_views and not replace:
                raise AnalysisException(f"Cannot create the temporary view `{parts[-1]}` because it already exists.", "TEMP_TABLE_OR_VIEW_ALREADY_EXISTS")
            self.temp_views[parts[-1].lower()] = m
            return self._ok()
        fqn = self.cat.qualify(parts)
        if fqn in self.cat.tables:
            if ine:
                return self._ok()
            if not replace:
                raise AnalysisException(f"Cannot create view `{fqn}` because it already exists.", "TABLE_OR_VIEW_ALREADY_EXISTS")
            if self.cat.tables[fqn].kind != "VIEW":
                raise AnalysisException(f"`{fqn}` is not a view.", "EXPECT_VIEW_NOT_TABLE")
        c, sc, _ = fqn.split(".")
        self._check_schema(c, sc)
        self.require("CREATE TABLE", "SCHEMA", f"{c}.{sc}")
        m = TableMeta(fqn, "VIEW")
        m.cols = [[f.name, f.dtype, None, True, None, None, None] for f in df._visible()]
        m.view_sql = body
        m.owner = self.user
        m.comment = comment
        m.provider = None
        self.cat.tables[fqn] = m
        return self._ok()

    def create_function(self, s, replace):
        ine = s.accept("IF", "NOT", "EXISTS")
        fqn = self.cat.qualify(s.name())
        params = []
        for part in split_commas(s.paren()):
            ids = [x for x in part if x.k in ("id", "qid")]
            if ids:
                params.append([ident_value(ids[0]), " ".join(x.v for x in part[1:2])])
        ret, comment, lang = None, None, "SQL"
        while not s.done() and s.pu() != "RETURN":
            if s.accept("RETURNS"):
                if s.pu() == "TABLE":
                    raise AnalysisException("Funções de tabela (RETURNS TABLE) não são suportadas no simulador.", "UNSUPPORTED_IN_SIMULATOR")
                ret = s.next().v
                if s.peek() and s.peek().v == "(":
                    s.paren()
            elif s.accept("COMMENT"):
                comment = str_value(s.next())
            elif s.accept("LANGUAGE"):
                lang = s.next().u
            elif s.pu() == "AS":
                break
            else:
                s.next()
        if lang == "PYTHON" or s.pu() == "AS":
            raise AnalysisException("UDFs Python do Unity Catalog (LANGUAGE PYTHON) não rodam no simulador; use funções SQL (RETURN expr) ou udf() do PySpark.", "UNSUPPORTED_IN_SIMULATOR")
        s.expect("RETURN")
        body = detok(s.rest()).strip()
        if fqn in self.cat.functions and not replace:
            if ine:
                return self._ok()
            raise AnalysisException(f"Function {fqn} already exists.", "ROUTINE_ALREADY_EXISTS")
        c, sc, n = fqn.split(".")
        self._check_schema(c, sc)
        self.require("CREATE FUNCTION", "SCHEMA", f"{c}.{sc}")
        self.cat.functions[fqn] = {"name": fqn, "params": params, "returns": ret, "body": body, "owner": self.user, "comment": comment}
        return self._ok()

    def create_policy(self, s):
        name = s.name()[0]
        rest = detok(s.rest()).strip()
        self.cat.__dict__.setdefault("policies", []).append({"name": name, "text": f"CREATE POLICY {name} {rest}", "owner": self.user})
        return self._result(["info"], [("Política ABAC registrada. O simulador guarda a definição (veja SHOW POLICIES na lição); a avaliação por tags é ilustrativa.",)])

    def _check_schema(self, c, sc):
        if c not in self.cat.catalogs:
            raise AnalysisException(f"The catalog `{c}` cannot be found.", "NO_SUCH_CATALOG_EXCEPTION")
        if sc not in self.cat.catalogs[c]["schemas"]:
            raise AnalysisException(f"The schema `{c}`.`{sc}` cannot be found. Verify the spelling and correctness of the schema and catalog.", "SCHEMA_NOT_FOUND")

    def parse_col_defs(self, toks):
        cols, cons = [], {}
        parts, cur, d, ang, prev = [], [], 0, 0, None
        for t in toks:
            if t.v in ("(", "["):
                d += 1
            elif t.v in (")", "]"):
                d -= 1
            elif t.v == "<" and (ang or (prev is not None and prev.u in ("STRUCT", "ARRAY", "MAP"))):
                ang += 1
            elif t.v in (">", ">>") and ang:
                ang = max(0, ang - len(t.v))
            if t.v == "," and d == 0 and ang == 0:
                parts.append(cur)
                cur = []
            else:
                cur.append(t)
            if t.k != "ws":
                prev = t
        if cur:
            parts.append(cur)
        for part in parts:
            if not part:
                continue
            ps = TS(part)
            if ps.pu() == "CONSTRAINT":
                ps.next()
                cname = ident_value(ps.next())
                if ps.accept("CHECK"):
                    cons[cname] = toks_text(ps.paren())
                else:
                    cons[cname] = "INFO: " + toks_text(ps.t[ps.i:])
                continue
            if ps.pu() in ("PRIMARY", "FOREIGN"):
                continue
            name = ident_value(ps.next())
            tparts, depth = [], 0
            while not ps.done():
                t = ps.peek()
                if depth == 0 and t.u in ("NOT", "COMMENT", "GENERATED", "DEFAULT", "MASK", "PRIMARY", "CONSTRAINT", "NULL"):
                    break
                if t.v in ("(", "<"):
                    depth += 1
                if t.v in (")", ">", ">>"):
                    depth -= len(t.v) if t.v == ">>" else 1
                tparts.append(t.v)
                ps.next()
            ctype = norm_type(" ".join(tparts))
            nullable, comment, gen, ident, mask = True, None, None, None, None
            while not ps.done():
                if ps.accept("NOT", "NULL"):
                    nullable = False
                elif ps.accept("NULL"):
                    pass
                elif ps.accept("COMMENT"):
                    comment = str_value(ps.next())
                elif ps.accept("GENERATED"):
                    ps.accept("ALWAYS") or (ps.accept("BY") and ps.accept("DEFAULT"))
                    ps.expect("AS")
                    if ps.accept("IDENTITY"):
                        ident = {"start": 1, "step": 1}
                        if ps.peek() and ps.peek().v == "(":
                            txt = toks_text(ps.paren()).upper()
                            m1 = re.search(r"START WITH (-?\d+)", txt)
                            m2 = re.search(r"INCREMENT BY (-?\d+)", txt)
                            if m1:
                                ident["start"] = int(m1.group(1))
                            if m2:
                                ident["step"] = int(m2.group(1))
                    else:
                        gen = toks_text(ps.paren())
                elif ps.accept("DEFAULT"):
                    ps.next()
                elif ps.accept("MASK"):
                    mask = self.cat.qualify(ps.name())
                elif ps.accept("PRIMARY", "KEY"):
                    pass
                else:
                    ps.next()
            cols.append([name, ctype, comment, nullable, gen, ident, mask])
        return cols, cons

    def create_table(self, s, replace, external):
        ine = s.accept("IF", "NOT", "EXISTS")
        parts = s.name()
        fqn = self.cat.qualify(parts)
        c, sc, tname = fqn.split(".")
        if s.pu() in ("SHALLOW", "DEEP", "CLONE"):
            mode = "SHALLOW" if s.accept("SHALLOW") else "DEEP"
            s.accept("DEEP")
            s.expect("CLONE")
            src = s.name()
            ver = None
            if s.accept("VERSION", "AS", "OF"):
                ver = int(s.next().v)
            return self.clone_table(fqn, src, mode, ver, replace, ine)
        cols, cons = None, {}
        if s.peek() and s.peek().v == "(":
            cols, cons = self.parse_col_defs(s.paren())
        provider, partition, cluster, loc, comment, props, options = "delta", [], [], None, None, {}, {}
        while not s.done() and s.pu() != "AS":
            if s.accept("USING"):
                provider = s.next().v.lower()
            elif s.accept("PARTITIONED", "BY"):
                partition = [ident_value(x) for x in s.paren() if x.k in ("id", "qid")]
            elif s.accept("CLUSTER", "BY"):
                if s.accept("AUTO"):
                    cluster = ["AUTO"]
                elif s.accept("NONE"):
                    cluster = []
                else:
                    cluster = [ident_value(x) for x in s.paren() if x.k in ("id", "qid")]
            elif s.accept("LOCATION"):
                loc = str_value(s.next())
            elif s.accept("COMMENT"):
                comment = str_value(s.next())
            elif s.accept("TBLPROPERTIES"):
                props = parse_kv_list(s.paren())
            elif s.accept("OPTIONS"):
                options = parse_kv_list(s.paren())
            else:
                raise ParseException(f"Syntax error at or near '{s.peek().v}'.", "PARSE_SYNTAX_ERROR")
        if partition and cluster:
            raise AnalysisException("Clustering and partitioning cannot both be specified. Please remove PARTITIONED BY if you want to create a Delta table with clustering.", "SPECIFY_CLUSTER_BY_WITH_PARTITIONED_BY_IS_NOT_ALLOWED")
        query_df = None
        if s.accept("AS"):
            query_df = self.query_df(s.rest())
            query_df._infer_types()
        exists = fqn in self.cat.tables
        if exists:
            if ine:
                return self._ok()
            if not replace:
                raise AnalysisException(f"Cannot create table or view `{c}`.`{sc}`.`{tname}` because it already exists.\nChoose a different name, drop or replace the existing object, or add the IF NOT EXISTS clause to tolerate pre-existing objects.", "TABLE_OR_VIEW_ALREADY_EXISTS")
        self._check_schema(c, sc)
        self.require("CREATE TABLE", "SCHEMA", f"{c}.{sc}")
        if loc:
            external = True
        if provider != "delta":
            if provider not in ("csv", "json", "parquet", "text"):
                raise AnalysisException(f"Formato {provider} não suportado no simulador.", "UNSUPPORTED_DATA_SOURCE")
            path = loc or options.get("path")
            if not path:
                raise AnalysisException("Tabelas não-Delta precisam de LOCATION (tabela externa sobre arquivos).", "MISSING_LOCATION")
            return self.create_file_table(fqn, provider, path, options, cols, comment)
        if exists and replace:
            old = self.cat.tables[fqn]
            if old.kind == "VIEW":
                raise AnalysisException(f"`{fqn}` is a view.", "EXPECT_TABLE_NOT_VIEW")
            return self.replace_table(old, cols, query_df, partition, cluster, props, comment, cons)
        if loc and cloud_to_fs(loc) in self.cat.orphans and cols is None and query_df is None:
            m = self.cat.orphans.pop(cloud_to_fs(loc))
            m.fqn, m.kind, m.owner = fqn, "EXTERNAL", self.user
            self.cat.tables[fqn] = m
            return self._ok()
        if cols is None and query_df is None and (loc or provider not in (None, "delta")):
            raise AnalysisException("É preciso definir as colunas, usar AS SELECT ou apontar LOCATION para uma tabela Delta existente.", "DELTA_SCHEMA_NOT_PROVIDED")
        if cols is None and query_df is None:
            cols = []
        if loc and cloud_to_fs(loc) in self.cat.orphans:
            raise AnalysisException(f"The location {loc} already contains a Delta table. Remova a definição de colunas para registrar a tabela existente.", "DELTA_CREATE_TABLE_WITH_NON_EMPTY_LOCATION")
        if cols is None:
            cols = [[f.name, f.dtype or "string", None, True, None, None, None] for f in query_df._visible()]
        m = self.new_table(fqn, cols, "EXTERNAL" if external else "MANAGED", loc)
        m.partition_cols, m.cluster_cols, m.comment = partition, cluster, comment
        m.props.update(props)
        m.constraints.update(cons)
        params = {"isManaged": str(not external).lower(), "description": comment, "partitionBy": json.dumps(partition),
                  "clusterBy": json.dumps(cluster), "properties": json.dumps(props)}
        if query_df is not None:
            self._write_df(m, query_df, "append", op="CREATE OR REPLACE TABLE AS SELECT" if replace else "CREATE TABLE AS SELECT", params=params, create=True)
        else:
            self.commit(m, "CREATE OR REPLACE TABLE" if replace else "CREATE TABLE", params, {}, change="create")
        return self._ok()

    def new_table(self, fqn, cols, kind="MANAGED", loc=None):
        m = TableMeta(fqn, kind)
        m.phys = f"t_{self.cat.next_id()}"
        m.cols = [list(c) + [None] * (7 - len(c)) for c in cols]
        m.owner = self.user
        m.id = str(uuid.uuid4())
        m.location = loc or f"s3://uc-metastore-sa/metastore/7f3a/tables/{m.id}"
        self._create_phys(m)
        self.cat.tables[fqn] = m
        return m

    def _create_phys(self, m, name=None):
        defs = []
        for c in m.cols:
            name_, ctype, comment, nullable, gen, ident, mask = (list(c) + [None] * 7)[:7]
            d = f"{qi(name_)} {affinity(ctype)}"
            if ident:
                d = f"{qi(name_)} INTEGER PRIMARY KEY AUTOINCREMENT"
            if gen:
                d += f" GENERATED ALWAYS AS ({Rewriter(self).rw(tokenize(gen))}) STORED"
            if nullable is False and not ident:
                d += " NOT NULL"
            defs.append(d)
            if mask:
                m.masks[name_.lower()] = (mask, [])
        tn = name or m.phys
        self.x(f"DROP TABLE IF EXISTS {tn}")
        self.x(f"CREATE TABLE {tn} ({', '.join(defs) if defs else '_dummy INTEGER'})")
        idc = [c for c in m.cols if c[5]]
        if idc:
            try:
                self.x(f"INSERT INTO sqlite_sequence(name, seq) VALUES ('{tn}', {idc[0][5]['start'] - 1})")
            except Exception:
                pass

    def replace_table(self, old, cols, query_df, partition, cluster, props, comment, cons):
        if cols is None:
            cols = [[f.name, f.dtype or "string", None, True, None, None, None] for f in query_df._visible()]
        old.cols = [list(c) + [None] * (7 - len(c)) for c in cols]
        self._create_phys(old)
        old.partition_cols, old.cluster_cols = partition, cluster
        old.props.update(props)
        if comment:
            old.comment = comment
        old.constraints = dict(cons)
        old.removed_files += old.files
        old.files = []
        p = {"isManaged": str(old.kind == "MANAGED").lower()}
        if query_df is not None:
            self._write_df(old, query_df, "append", op="CREATE OR REPLACE TABLE AS SELECT", params=p, create=True, change="overwrite")
        else:
            self.commit(old, "CREATE OR REPLACE TABLE", p, {}, change="overwrite")
        return self._ok()

    def create_file_table(self, fqn, provider, path, options, cols, comment):
        m = TableMeta(fqn, "EXTERNAL")
        m.provider, m.location, m.comment, m.owner = provider, path, comment, self.user
        m.options = options
        m.phys = f"t_{self.cat.next_id()}"
        rd = self.read.format(provider).options(**options)
        if cols:
            rd = rd.schema(", ".join(f"{c[0]} {c[1]}" for c in cols))
        df = rd.load(path)
        df._infer_types()
        m.cols = [[f.name, f.dtype or "string", None, True, None, None, None] for f in df._visible()]
        self._create_phys(m)
        names = ", ".join(qi(f.name) for f in df._visible())
        self.x(f"INSERT INTO {m.phys} ({names}) SELECT {', '.join(qi(f.iname) for f in df._visible())} FROM ({df._sql})")
        self.cat.tables[fqn] = m
        return self._ok()

    def create_mv(self, s, replace):
        fqn = self.cat.qualify(s.name())
        comment = None
        while not s.done() and s.pu() != "AS":
            if s.accept("COMMENT"):
                comment = str_value(s.next())
            else:
                s.next()
        s.expect("AS")
        body = detok(s.rest()).strip()
        df = self.query_df(s.rest())
        df._infer_types()
        if fqn in self.cat.tables:
            if not replace:
                raise AnalysisException(f"Cannot create materialized view `{fqn}` because it already exists.", "TABLE_OR_VIEW_ALREADY_EXISTS")
            self._drop_obj(self.cat.tables[fqn], purge=True)
        m = self.new_table(fqn, [[f.name, f.dtype or "string", None, True] for f in df._visible()], "MATERIALIZED_VIEW")
        m.mv_sql, m.comment = body, comment
        self._write_df(m, df, "append", op="CREATE MATERIALIZED VIEW", params={}, create=True)
        return self._ok()

    def clone_table(self, fqn, src, mode, ver, replace, ine):
        sm = self.find_table(src)
        if fqn in self.cat.tables:
            if ine:
                return self._ok()
            if not replace:
                raise AnalysisException(f"Table {fqn} already exists.", "TABLE_OR_VIEW_ALREADY_EXISTS")
            self._drop_obj(self.cat.tables[fqn], purge=True)
        c, sc, _ = fqn.split(".")
        self._check_schema(c, sc)
        m = self.new_table(fqn, copy.deepcopy(sm.cols))
        src_sql = self._snapshot_for(sm, ver, None) if ver is not None else sm.phys
        self.x(f"INSERT INTO {m.phys} SELECT * FROM {src_sql}")
        m.props = dict(sm.props)
        m.partition_cols, m.cluster_cols = list(sm.partition_cols), list(sm.cluster_cols)
        rows = self._count(m.phys)
        f = self._mkfile(m, rows)
        m.files = [f] if rows else []
        size = sum(x["size"] for x in sm.files)
        self.commit(m, "CLONE", {"source": sm.fqn, "sourceVersion": str(ver if ver is not None else sm.version), "isShallow": str(mode == "SHALLOW").lower()},
                    {"sourceTableSize": size, "sourceNumOfFiles": len(sm.files), "numRemovedFiles": 0, "numCopiedFiles": 0 if mode == "SHALLOW" else len(sm.files), "copiedFilesSize": 0 if mode == "SHALLOW" else size},
                    change="create", files_added=m.files)
        return self._result(["source_table_size", "source_num_of_files", "num_removed_files", "num_copied_files", "removed_files_size", "copied_files_size"],
                            [(size, len(sm.files), 0, 0 if mode == "SHALLOW" else len(sm.files), 0, 0 if mode == "SHALLOW" else size)], ["bigint"] * 6)

    # ---------- commits Delta
    def _mkfile(self, m, rows, part=None):
        n = len(m.files) + len(m.removed_files)
        return {"path": (f"{part}/" if part else "") + f"part-{n:05d}-{uuid.uuid4()}-c000.snappy.parquet",
                "size": 600 + rows * 41, "rows": rows, "ts": time.time() + float(self.conf.get("dbx.sim.clockOffsetHours", "0")) * 3600}

    def commit(self, m, op, params, metrics, change="change", added_rows_from=None, files_added=None, files_removed=None):
        v = (m.versions[-1]["version"] + 1) if m.versions else 0
        snap = f"s_{m.phys}_v{v}"
        self.x(f"DROP TABLE IF EXISTS {snap}")
        self.x(f"CREATE TABLE {snap} AS SELECT * FROM {m.phys}")
        add = None
        if added_rows_from is not None:
            add = f"a_{m.phys}_v{v}"
            self.x(f"DROP TABLE IF EXISTS {add}")
            self.x(f"CREATE TABLE {add} AS SELECT * FROM {m.phys} WHERE rowid > {added_rows_from}")
        ent = {"version": v, "timestamp": self.now_iso(), "user": self.user, "operation": op,
               "params": {k: v2 for k, v2 in (params or {}).items() if v2 is not None},
               "metrics": {k: str(x) for k, x in (metrics or {}).items()}, "snap": snap, "add": add, "change": change,
               "files_added": files_added or [], "files_removed": files_removed or [], "readVersion": v - 1 if v else None,
               "isBlindAppend": change == "append", "schema": copy.deepcopy(m.cols)}
        m.versions.append(ent)
        self._write_delta_log(m, ent)
        return ent

    def _write_delta_log(self, m, ent):
        try:
            loc = cloud_to_fs(m.location)
            if not loc:
                return
            os.makedirs(loc + "/_delta_log", exist_ok=True)
            ts = int(time.time() * 1000)
            lines = [{"commitInfo": {"timestamp": ts, "userName": ent["user"], "operation": ent["operation"],
                                     "operationParameters": ent["params"], "readVersion": ent["readVersion"],
                                     "isolationLevel": "WriteSerializable", "isBlindAppend": ent["isBlindAppend"],
                                     "operationMetrics": ent["metrics"], "engineInfo": "Databricks-Runtime/16.4.x (simulado)",
                                     "txnId": str(uuid.uuid4())}}]
            if ent["version"] == 0:
                lines.append({"protocol": {"minReaderVersion": 3, "minWriterVersion": 7, "readerFeatures": ["deletionVectors"],
                                           "writerFeatures": ["deletionVectors", "invariants", "appendOnly"] + (["clustering", "domainMetadata"] if m.cluster_cols else [])}})
            if ent["version"] == 0 or ent["change"] in ("create", "schema", "overwrite"):
                schema = {"type": "struct", "fields": [{"name": c[0], "type": long_type(c[1]), "nullable": c[3] is not False, "metadata": ({"comment": c[2]} if c[2] else {})} for c in m.cols]}
                lines.append({"metaData": {"id": getattr(m, "id", ""), "format": {"provider": "parquet", "options": {}},
                                           "schemaString": json.dumps(schema), "partitionColumns": m.partition_cols,
                                           "configuration": m.props, "createdTime": int(m.created.timestamp() * 1000)}})
            for f in ent["files_removed"]:
                lines.append({"remove": {"path": f["path"], "deletionTimestamp": ts, "dataChange": ent["operation"] != "OPTIMIZE", "size": f["size"]}})
            for f in ent["files_added"]:
                lines.append({"add": {"path": f["path"], "partitionValues": {}, "size": f["size"], "modificationTime": ts,
                                      "dataChange": ent["operation"] != "OPTIMIZE", "stats": json.dumps({"numRecords": f["rows"]})}})
                p = loc + "/" + f["path"]
                os.makedirs(os.path.dirname(p), exist_ok=True)
                with open(p, "w") as fh:
                    fh.write(f"PAR1 (arquivo Parquet simulado: {f['rows']} registros)\n")
            with open(f"{loc}/_delta_log/{ent['version']:020d}.json", "w") as fh:
                fh.write("\n".join(json.dumps(x) for x in lines) + "\n")
        except Exception:
            pass

    def _maxrowid(self, m):
        return int(self.q(f"SELECT coalesce(max(rowid), 0) FROM {m.phys}")[1][0][0] or 0)

    def _count(self, phys):
        return int(self.q(f"SELECT count(*) FROM {phys}")[1][0][0])

    def check_constraints(self, m):
        for name, expr in m.constraints.items():
            if expr.startswith("INFO:"):
                continue
            cond = Rewriter(self).rw(tokenize(expr))
            cols, rows = self.q(f"SELECT * FROM {m.phys} WHERE NOT coalesce(({cond}), 1) LIMIT 1")
            if rows:
                vals = "\n".join(f" - {c} : {v}" for c, v in zip(cols, rows[0]) if re.search(r"\b" + re.escape(c) + r"\b", expr, re.I))
                raise DeltaError(f"CHECK constraint {name} ({expr}) violated by row with values:\n{vals}", "DELTA_VIOLATE_CONSTRAINT_WITH_VALUES")

    def guarded(self, m, fn):
        self.x("SAVEPOINT dbxw")
        try:
            r = fn()
            self.check_constraints(m)
            self.x("RELEASE dbxw")
            return r
        except BaseException:
            try:
                self.x("ROLLBACK TO dbxw")
                self.x("RELEASE dbxw")
            except Exception:
                pass
            raise

    def _target(self, parts, priv="MODIFY"):
        m = self.find_table(parts)
        if m.kind in ("TEMP_VIEW", "VIEW"):
            raise AnalysisException(f"`{m.fqn}` is a view. Views are read-only.", "EXPECT_TABLE_NOT_VIEW")
        if m.kind in ("MATERIALIZED_VIEW", "STREAMING_TABLE") and self.pipe_ctx is None:
            raise AnalysisException(f"{m.fqn} é uma {m.kind.replace('_', ' ').lower()} gerenciada por pipeline e não aceita DML direto.", "TABLE_MANAGED_BY_PIPELINE")
        if m.provider != "delta":
            raise AnalysisException(f"{m.fqn} não é uma tabela Delta: UPDATE/DELETE/MERGE só funcionam em tabelas Delta.", "UNSUPPORTED_FEATURE.TABLE_OPERATION")
        self.require(priv, "TABLE", m.fqn)
        return m

    # ---------- INSERT
    def st_insert(self, s):
        s.next()
        overwrite = s.accept("OVERWRITE")
        if not overwrite:
            s.expect("INTO")
        s.accept("TABLE")
        m = self._target(s.name())
        cols = None
        if s.peek() and s.peek().v == "(" and s.pu(1) not in ("SELECT", "WITH", "VALUES"):
            cols = [ident_value(x) for x in s.paren() if x.k in ("id", "qid")]
        by_name = s.accept("BY", "NAME")
        rest = s.rest()
        body = Rewriter(self).rw(rest)
        rs = TS(rest)
        if rs.pu() == "TABLE":
            rs.next()
            body = "SELECT * FROM " + self.resolve_read_sql(rs.name())
        if rs.pu() == "VALUES":
            body = "SELECT * FROM (" + body + ")"
        if cols:
            low = [x.lower() for x in m.colnames]
            bad = [c for c in cols if c.lower() not in low]
            if bad:
                raise unresolved_col(bad[0], m.colnames)
            clist = cols
        else:
            clist = [c[0] for c in m.cols if not c[4] and not c[5]]
        scols = self.q(f"SELECT * FROM ({body}) LIMIT 0")[0]
        if by_name:
            clist = [c for c in scols]
        if len(scols) != len(clist):
            kind = "NOT_ENOUGH_DATA_COLUMNS" if len(scols) < len(clist) else "TOO_MANY_DATA_COLUMNS"
            raise AnalysisException(f"Cannot write to `{m.fqn}`, the reason is {'not enough' if len(scols) < len(clist) else 'too many'} data columns:\nTable columns: {', '.join('`' + c + '`' for c in clist)}.\nData columns: {', '.join('`' + c + '`' for c in scols)}.", f"INSERT_COLUMN_ARITY_MISMATCH.{kind}")
        tmp = f"_ins_{self.cat.next_id()}"
        sel = ", ".join(f"{type_cast_sql(qi(sc_), m.ctype(c) or 'string')}" for sc_, c in zip(scols, clist))
        def run():
            before = self._maxrowid(m)
            removed = []
            if overwrite:
                self.x(f"DELETE FROM {m.phys}")
                removed = list(m.files)
                m.removed_files += removed
                m.files = []
            n = self.x(f"INSERT INTO {m.phys} ({', '.join(qi(c) for c in clist)}) SELECT {sel} FROM ({body}) AS {tmp}")
            f = self._mkfile(m, n)
            m.files.append(f)
            self.commit(m, "WRITE", {"mode": "Overwrite" if overwrite else "Append", "statsOnLoad": "false", "partitionBy": json.dumps(m.partition_cols)},
                        {"numFiles": 1, "numOutputRows": n, "numOutputBytes": f["size"]},
                        change="overwrite" if overwrite else "append", added_rows_from=None if overwrite else before,
                        files_added=[f], files_removed=removed)
            return n
        n = self.guarded(m, run)
        return self._result(["num_affected_rows", "num_inserted_rows"], [(n, n)], ["bigint", "bigint"])

    # ---------- UPDATE / DELETE / TRUNCATE
    def _alias_after(self, s, default, stop):
        if s.accept("AS"):
            return ident_value(s.next())
        if s.pu() not in stop and s.peek() is not None and s.peek().k in ("id", "qid"):
            return ident_value(s.next())
        return default

    def st_update(self, s):
        s.next()
        parts = s.name()
        m = self._target(parts)
        alias = self._alias_after(s, parts[-1], ("SET",))
        s.expect("SET")
        rest = s.rest()
        body = Rewriter(self, {c[0].lower(): c[1] for c in m.cols}).rw(rest)
        txt = detok(rest)
        pred = re.split(r"(?i)\bWHERE\b", txt, 1)[1].strip() if re.search(r"(?i)\bWHERE\b", txt) else "true"
        def run():
            n = self.x(f"UPDATE {m.phys} AS {qi(alias)} SET {body}")
            total = self._count(m.phys)
            rem = list(m.files) if n else []
            if n:
                m.removed_files += rem
                m.files = [self._mkfile(m, total)]
            self.commit(m, "UPDATE", {"predicate": json.dumps([pred])},
                        {"numUpdatedRows": n, "numCopiedRows": total - n if n else 0, "numAddedFiles": 1 if n else 0, "numRemovedFiles": len(rem), "numDeletionVectorsAdded": 0},
                        change="change", files_added=m.files if n else [], files_removed=rem)
            return n
        n = self.guarded(m, run)
        return self._result(["num_affected_rows"], [(n,)], ["bigint"])

    def st_delete(self, s):
        s.next()
        s.expect("FROM")
        parts = s.name()
        m = self._target(parts)
        alias = self._alias_after(s, parts[-1], ("WHERE",))
        rest = s.rest()
        body = Rewriter(self, {c[0].lower(): c[1] for c in m.cols}).rw(rest)
        txt = detok(rest).strip()
        pred = txt[5:].strip() if txt.upper().startswith("WHERE") else "true"
        def run():
            n = self.x(f"DELETE FROM {m.phys} AS {qi(alias)} {body}")
            total = self._count(m.phys)
            rem = list(m.files) if n else []
            if n:
                m.removed_files += rem
                m.files = [self._mkfile(m, total)] if total else []
            self.commit(m, "DELETE", {"predicate": json.dumps([pred])},
                        {"numDeletedRows": n, "numCopiedRows": total if n else 0, "numAddedFiles": len(m.files) if n else 0, "numRemovedFiles": len(rem), "numDeletionVectorsAdded": 0},
                        change="change", files_added=m.files if n else [], files_removed=rem)
            return n
        n = self.guarded(m, run)
        return self._result(["num_affected_rows"], [(n,)], ["bigint"])

    def st_truncate(self, s):
        s.next()
        s.expect("TABLE")
        m = self._target(s.name())
        def run():
            self.x(f"DELETE FROM {m.phys}")
            rem = list(m.files)
            m.removed_files += rem
            m.files = []
            self.commit(m, "TRUNCATE", {}, {"numRemovedFiles": len(rem)}, change="change", files_removed=rem)
        self.guarded(m, run)
        return self._ok()

    # ---------- MERGE
    def st_merge(self, s):
        s.next()
        s.expect("INTO")
        parts = s.name()
        m = self._target(parts)
        talias = self._alias_after(s, parts[-1], ("USING",))
        s.expect("USING")
        if s.peek().v == "(":
            src_sql = Rewriter(self).rw(s.paren_ws())
            salias = "source"
        else:
            sp = s.name()
            src_sql = self.resolve_read_sql(sp)
            salias = sp[-1]
        salias = self._alias_after(s, salias, ("ON",))
        s.expect("ON")
        on_toks = []
        while not s.done() and s.pu() != "WHEN":
            on_toks.append(s.next())
        clauses = []
        while s.accept("WHEN"):
            neg = s.accept("NOT")
            s.expect("MATCHED")
            by = None
            if s.accept("BY", "SOURCE"):
                by = "source"
            elif s.accept("BY", "TARGET"):
                by = "target"
            kind = "matched" if not neg else ("not_matched_by_source" if by == "source" else "not_matched")
            cond = None
            if s.accept("AND"):
                cond = []
                while not s.done() and s.pu() != "THEN":
                    cond.append(s.next())
            s.expect("THEN")
            act = s.next().u
            spec = None
            if act == "UPDATE":
                s.expect("SET")
                if s.peek() and s.peek().v == "*":
                    s.next()
                    spec = "*"
                else:
                    spec = []
                    while not s.done() and s.pu() != "WHEN":
                        spec.append(s.next())
            elif act == "INSERT":
                if s.peek() and s.peek().v == "*":
                    s.next()
                    spec = "*"
                else:
                    cl = [ident_value(x) for x in s.paren() if x.k in ("id", "qid")]
                    s.expect("VALUES")
                    spec = (cl, split_commas(s.paren()))
            elif act != "DELETE":
                raise ParseException(f"Ação MERGE inválida: {act}", "PARSE_SYNTAX_ERROR")
            clauses.append((kind, cond, act, spec))
        if not clauses:
            raise ParseException("MERGE precisa de ao menos uma cláusula WHEN.", "PARSE_SYNTAX_ERROR")
        return self.do_merge(m, talias, src_sql, salias, on_toks, clauses)

    def _strip_target(self, sets, talias):
        # "t.col = expr" -> "col = expr" (SQLite não aceita alias no lado esquerdo do SET)
        parts = split_commas(tokenize(sets))
        out = []
        for p in parts:
            p2 = [t for t in p]
            sig = [k for k, t in enumerate(p2) if t.k != "ws"]
            if len(sig) >= 3 and p2[sig[1]].v == "." and ident_value(p2[sig[0]]).lower() == talias.lower():
                p2 = p2[sig[2]:]
            out.append("".join(t.v for t in p2).strip())
        return ", ".join(out)

    def do_merge(self, m, talias, src_sql, salias, on_toks, clauses):
        on = Rewriter(self).rw(on_toks)
        T, S = qi(talias), qi(salias)
        tid = self.cat.next_id()
        src_tab, map_tab = f"msrc_{tid}", f"mmap_{tid}"
        tcols = [c[0] for c in m.cols if not c[4]]
        def run():
            self.x(f"CREATE TABLE {src_tab} AS SELECT * FROM ({src_sql})")
            scols = self.q(f"SELECT * FROM {src_tab} LIMIT 0")[0]
            self.x(f"CREATE TABLE {map_tab} AS SELECT {T}.rowid AS trid, {S}.rowid AS srid FROM {m.phys} AS {T} JOIN {src_tab} AS {S} ON {on}")
            dup = self.q(f"SELECT trid FROM {map_tab} GROUP BY trid HAVING count(*) > 1 LIMIT 1")[1]
            if dup and any(c[0] == "matched" for c in clauses):
                raise DeltaError("Cannot perform Merge as multiple source rows matched and attempted to modify the same\ntarget row in the Delta table in possibly conflicting ways. By SQL semantics of Merge,\nwhen multiple source rows match on the same target row, the result may be ambiguous\nas it is unclear which source row should be used to update or delete the matching\ntarget row. You can preprocess the source table to eliminate the possibility of\nmultiple matches.", "DELTA_MULTIPLE_SOURCE_ROW_MATCHING_TARGET_ROW_IN_MERGE")
            st = {"numSourceRows": self._count(src_tab), "numTargetRowsInserted": 0, "numTargetRowsUpdated": 0, "numTargetRowsDeleted": 0,
                  "numTargetRowsMatchedUpdated": 0, "numTargetRowsMatchedDeleted": 0, "numTargetRowsNotMatchedBySourceUpdated": 0,
                  "numTargetRowsNotMatchedBySourceDeleted": 0, "numTargetRowsCopied": 0}
            low_s = [x.lower() for x in scols]
            handled_t, handled_s, inserts = set(), set(), []
            def star_check(where):
                miss = [c for c in tcols if c.lower() not in low_s]
                if miss:
                    raise AnalysisException(f"Cannot resolve {talias}.{miss[0]} in {where} clause given columns {', '.join(salias + '.' + c for c in scols)}.", "DELTA_MERGE_UNRESOLVED_EXPRESSION")
            for kind, cond, act, spec in clauses:
                c_sql = Rewriter(self).rw(cond) if cond else "1"
                if kind == "matched":
                    rows = self.q(f"SELECT {T}.rowid FROM {map_tab} mm JOIN {m.phys} AS {T} ON {T}.rowid = mm.trid JOIN {src_tab} AS {S} ON {S}.rowid = mm.srid WHERE ({c_sql})")[1]
                    ids = [r[0] for r in rows if r[0] not in handled_t]
                    handled_t.update(ids)
                    if not ids:
                        continue
                    il = ",".join(str(a) for a in ids)
                    if act == "DELETE":
                        n = self.x(f"DELETE FROM {m.phys} WHERE rowid IN ({il})")
                        st["numTargetRowsDeleted"] += n
                        st["numTargetRowsMatchedDeleted"] += n
                    else:
                        if spec == "*":
                            star_check("UPDATE")
                            sets = ", ".join(f"{qi(c)} = {S}.{qi(c)}" for c in tcols)
                        else:
                            sets = self._strip_target(Rewriter(self).rw(spec), talias)
                        n = self.x(f"UPDATE {m.phys} AS {T} SET {sets} FROM {map_tab} AS mm, {src_tab} AS {S} WHERE mm.trid = {T}.rowid AND mm.srid = {S}.rowid AND {T}.rowid IN ({il})")
                        st["numTargetRowsUpdated"] += n
                        st["numTargetRowsMatchedUpdated"] += n
                elif kind == "not_matched":
                    rows = self.q(f"SELECT {S}.rowid FROM {src_tab} AS {S} WHERE {S}.rowid NOT IN (SELECT srid FROM {map_tab}) AND ({c_sql})")[1]
                    ids = [r[0] for r in rows if r[0] not in handled_s]
                    handled_s.update(ids)
                    if ids:
                        inserts.append((act, spec, ids))
                else:
                    rows = self.q(f"SELECT {T}.rowid FROM {m.phys} AS {T} WHERE {T}.rowid NOT IN (SELECT trid FROM {map_tab}) AND ({c_sql})")[1]
                    ids = [r[0] for r in rows if r[0] not in handled_t]
                    handled_t.update(ids)
                    if not ids:
                        continue
                    il = ",".join(str(x) for x in ids)
                    if act == "DELETE":
                        n = self.x(f"DELETE FROM {m.phys} WHERE rowid IN ({il})")
                        st["numTargetRowsDeleted"] += n
                        st["numTargetRowsNotMatchedBySourceDeleted"] += n
                    else:
                        sets = self._strip_target(Rewriter(self).rw(spec), talias)
                        n = self.x(f"UPDATE {m.phys} AS {T} SET {sets} WHERE rowid IN ({il})")
                        st["numTargetRowsUpdated"] += n
                        st["numTargetRowsNotMatchedBySourceUpdated"] += n
            for act, spec, ids in inserts:
                il = ",".join(str(x) for x in ids)
                if spec == "*":
                    star_check("INSERT")
                    cl, vals = tcols, ", ".join(f"{S}.{qi(c)}" for c in tcols)
                else:
                    cl, vt = spec
                    vals = ", ".join(Rewriter(self).rw(v) for v in vt)
                n = self.x(f"INSERT INTO {m.phys} ({', '.join(qi(c) for c in cl)}) SELECT {vals} FROM {src_tab} AS {S} WHERE {S}.rowid IN ({il})")
                st["numTargetRowsInserted"] += n
            total = self._count(m.phys)
            changed = st["numTargetRowsUpdated"] + st["numTargetRowsDeleted"] + st["numTargetRowsInserted"]
            rem = list(m.files) if changed else []
            if changed:
                m.removed_files += rem
                m.files = [self._mkfile(m, total)] if total else []
            st["numTargetFilesAdded"] = len(m.files) if changed else 0
            st["numTargetFilesRemoved"] = len(rem)
            st["numOutputRows"] = total
            st["numTargetRowsCopied"] = max(0, total - st["numTargetRowsInserted"] - st["numTargetRowsUpdated"]) if changed else 0
            mp = [{"actionType": a.lower(), **({"predicate": toks_text(c)} if c else {})} for k, c, a, sp in clauses if k == "matched"]
            nmp = [{"actionType": a.lower(), **({"predicate": toks_text(c)} if c else {})} for k, c, a, sp in clauses if k == "not_matched"]
            nmbs = [{"actionType": a.lower(), **({"predicate": toks_text(c)} if c else {})} for k, c, a, sp in clauses if k == "not_matched_by_source"]
            self.commit(m, "MERGE", {"predicate": json.dumps([toks_text(on_toks)]), "matchedPredicates": json.dumps(mp),
                                     "notMatchedPredicates": json.dumps(nmp), "notMatchedBySourcePredicates": json.dumps(nmbs)},
                        st, change="change", files_added=m.files if changed else [], files_removed=rem)
            return st
        try:
            st = self.guarded(m, run)
        finally:
            for t in (src_tab, map_tab):
                try:
                    self.x(f"DROP TABLE IF EXISTS {t}")
                except Exception:
                    pass
        aff = st["numTargetRowsUpdated"] + st["numTargetRowsDeleted"] + st["numTargetRowsInserted"]
        return self._result(["num_affected_rows", "num_updated_rows", "num_deleted_rows", "num_inserted_rows"],
                            [(aff, st["numTargetRowsUpdated"], st["numTargetRowsDeleted"], st["numTargetRowsInserted"])], ["bigint"] * 4)

    # ---------- DROP / UNDROP
    def st_drop(self, s):
        s.next()
        kind = s.next().u
        if kind == "MATERIALIZED":
            s.expect("VIEW")
            kind = "VIEW"
        if kind in ("TEMPORARY", "TEMP"):
            s.accept("VIEW")
            kind = "VIEW"
        ie = s.accept("IF", "EXISTS")
        parts = s.name()
        cascade = s.accept("CASCADE")
        s.accept("PURGE")
        if kind in ("TABLE", "VIEW"):
            if len(parts) == 1 and parts[0].lower() in self.temp_views:
                del self.temp_views[parts[0].lower()]
                return self._ok()
            m = self.find_table(parts, must=not ie)
            if m is None:
                return self._ok()
            if kind == "TABLE" and m.kind == "VIEW":
                raise AnalysisException(f"`{m.fqn}` is a view. 'DROP TABLE' expects a table. Please use DROP VIEW instead.", "WRONG_COMMAND_FOR_OBJECT_TYPE")
            if kind == "VIEW" and m.kind not in ("VIEW", "MATERIALIZED_VIEW"):
                raise AnalysisException(f"`{m.fqn}` is a table. 'DROP VIEW' expects a view. Please use DROP TABLE instead.", "WRONG_COMMAND_FOR_OBJECT_TYPE")
            if m.owner != self.user and not self.is_admin():
                raise AnalysisException(f"Insufficient privileges:\nUser is not an owner of Table '{m.fqn}'.", "INSUFFICIENT_PERMISSIONS")
            self._drop_obj(m)
            return self._ok()
        if kind in ("SCHEMA", "DATABASE"):
            p = [x.lower() for x in parts]
            cat = p[0] if len(p) == 2 else self.cat.current_catalog
            sch = p[-1]
            if not self.cat.schema_exists(cat, sch):
                if ie:
                    return self._ok()
                raise AnalysisException(f"The schema `{cat}`.`{sch}` cannot be found.", "SCHEMA_NOT_FOUND")
            objs = [t for t in list(self.cat.tables.values()) if t.fqn.startswith(f"{cat}.{sch}.")]
            vols = [v for v in self.cat.volumes if v.startswith(f"{cat}.{sch}.")]
            if (objs or vols) and not cascade:
                raise AnalysisException(f"Cannot drop a schema `{sch}` because it contains objects.\nUse DROP SCHEMA ... CASCADE to drop the schema and all its objects.", "SCHEMA_NOT_EMPTY")
            for t in objs:
                self._drop_obj(t)
            for v in vols:
                self._drop_volume(v)
            del self.cat.catalogs[cat]["schemas"][sch]
            if self.cat.current_schema == sch and self.cat.current_catalog == cat:
                self.cat.current_schema = "default"
            return self._ok()
        if kind == "CATALOG":
            c = parts[0].lower()
            if c not in self.cat.catalogs:
                if ie:
                    return self._ok()
                raise AnalysisException(f"The catalog `{c}` cannot be found.", "NO_SUCH_CATALOG_EXCEPTION")
            schemas = [x for x in self.cat.catalogs[c]["schemas"] if x not in ("default", "information_schema")]
            has = [t for t in list(self.cat.tables.values()) if t.fqn.startswith(c + ".")]
            if (schemas or has) and not cascade:
                raise AnalysisException(f"Cannot drop catalog `{c}` because it is not empty. Use CASCADE.", "CATALOG_NOT_EMPTY")
            for t in has:
                self._drop_obj(t)
            del self.cat.catalogs[c]
            if self.cat.current_catalog == c:
                self.cat.current_catalog, self.cat.current_schema = "main", "default"
            return self._ok()
        if kind == "VOLUME":
            fqn = self.cat.qualify(parts)
            if fqn not in self.cat.volumes:
                if ie:
                    return self._ok()
                raise AnalysisException(f"Volume {fqn} not found.", "VOLUME_NOT_FOUND")
            self._drop_volume(fqn)
            return self._ok()
        if kind == "FUNCTION":
            fqn = self.cat.qualify(parts)
            if fqn not in self.cat.functions:
                if ie:
                    return self._ok()
                raise AnalysisException(f"Function {fqn} not found.", "ROUTINE_NOT_FOUND")
            del self.cat.functions[fqn]
            return self._ok()
        raise ParseException(f"DROP {kind} não suportado.", "PARSE_SYNTAX_ERROR")

    def _drop_volume(self, fqn):
        v = self.cat.volumes.pop(fqn)
        c, sc, n = fqn.split(".")
        if v["type"] == "MANAGED":
            import shutil
            shutil.rmtree(f"/Volumes/{c}/{sc}/{n}", ignore_errors=True)

    def _drop_obj(self, m, purge=False):
        self.cat.tables.pop(m.fqn, None)
        if m.kind == "EXTERNAL" and not purge:
            self.cat.orphans[cloud_to_fs(m.location)] = m
            return
        if m.kind in ("MANAGED", "MATERIALIZED_VIEW", "STREAMING_TABLE"):
            m.dropped_at = self.now_iso()
            self.cat.__dict__.setdefault("trash", {})[m.fqn] = m
            import shutil
            shutil.rmtree(cloud_to_fs(m.location), ignore_errors=True)

    def st_undrop(self, s):
        s.next()
        s.expect("TABLE")
        fqn = self.cat.qualify(s.name())
        trash = self.cat.__dict__.get("trash", {})
        if fqn not in trash:
            raise AnalysisException(f"Nenhuma tabela gerenciada removida com o nome {fqn} nos últimos 7 dias.", "UC_UNDROP_NOT_FOUND")
        m = trash.pop(fqn)
        self.cat.tables[fqn] = m
        return self._ok()

    # ---------- ALTER
    def st_alter(self, s):
        s.next()
        kind = s.next().u
        if kind in ("SCHEMA", "DATABASE", "CATALOG", "VOLUME"):
            parts = s.name()
            if s.accept("OWNER", "TO"):
                who = self._principal(s.next())
                if kind == "CATALOG":
                    self.cat.catalogs[parts[0].lower()]["owner"] = who
                elif kind == "VOLUME":
                    self.cat.volumes[self.cat.qualify(parts)]["owner"] = who
                else:
                    p = [x.lower() for x in parts]
                    cat = p[0] if len(p) == 2 else self.cat.current_catalog
                    self.cat.catalogs[cat]["schemas"][p[-1]]["owner"] = who
                return self._ok()
            return self._ok()
        if kind in ("MATERIALIZED", "STREAMING"):
            s.next()
            m = self.find_table(s.name())
            if s.accept("OWNER", "TO"):
                m.owner = self._principal(s.next())
            return self._ok()
        if kind == "VIEW":
            m = self.find_table(s.name())
            if s.accept("AS"):
                m.view_sql = detok(s.rest()).strip()
                df = self.query_df(s.rest())
                df._infer_types()
                m.cols = [[f.name, f.dtype, None, True, None, None, None] for f in df._visible()]
            elif s.accept("OWNER", "TO"):
                m.owner = self._principal(s.next())
            elif s.accept("SET", "TAGS"):
                m.tags.update(parse_kv_list(s.paren()))
            return self._ok()
        if kind != "TABLE":
            raise ParseException(f"ALTER {kind} não suportado.", "PARSE_SYNTAX_ERROR")
        m = self.find_table(s.name())
        if m.kind in ("VIEW", "TEMP_VIEW"):
            raise AnalysisException(f"{m.fqn} é uma view.", "EXPECT_TABLE_NOT_VIEW")
        if s.accept("OWNER", "TO"):
            if m.owner != self.user and not self.is_admin():
                raise AnalysisException(f"Insufficient privileges:\nUser is not an owner of Table '{m.fqn}'.", "INSUFFICIENT_PERMISSIONS")
            m.owner = self._principal(s.next())
            return self._ok()
        self.require("MODIFY", "TABLE", m.fqn)
        if s.accept("ADD"):
            if s.accept("CONSTRAINT"):
                name = ident_value(s.next())
                s.expect("CHECK")
                expr = toks_text(s.paren())
                cond = Rewriter(self).rw(tokenize(expr))
                bad = self.q(f"SELECT count(*) FROM {m.phys} WHERE NOT coalesce(({cond}), 1)")[1][0][0]
                if bad:
                    raise DeltaError(f"{bad} rows in {m.fqn} violate the new CHECK constraint ({expr})", "DELTA_NEW_CHECK_CONSTRAINT_VIOLATION")
                m.constraints[name] = expr
                m.props[f"delta.constraints.{name.lower()}"] = expr
                self.commit(m, "ADD CONSTRAINT", {"name": name, "expr": expr}, {}, change="meta")
                return self._ok()
            s.accept("COLUMNS") or s.accept("COLUMN")
            cols, _ = self.parse_col_defs(s.paren() if s.peek() and s.peek().v == "(" else s.t[s.i:])
            for c in cols:
                if c[0].lower() in [x.lower() for x in m.colnames]:
                    raise AnalysisException(f"Cannot add column `{c[0]}` because it already exists.", "FIELD_ALREADY_EXISTS")
                self.x(f"ALTER TABLE {m.phys} ADD COLUMN {qi(c[0])} {affinity(c[1])}")
                m.cols.append(c)
            self.commit(m, "ADD COLUMNS", {"columns": json.dumps([{"column": {"name": c[0], "type": c[1]}} for c in cols])}, {}, change="schema")
            return self._ok()
        if s.accept("DROP"):
            if s.accept("CONSTRAINT"):
                ie = s.accept("IF", "EXISTS")
                name = ident_value(s.next())
                if name not in m.constraints and not ie:
                    raise DeltaError(f"Cannot drop nonexistent constraint {name} from table {m.fqn}.", "DELTA_CONSTRAINT_DOES_NOT_EXIST")
                m.constraints.pop(name, None)
                m.props.pop(f"delta.constraints.{name.lower()}", None)
                self.commit(m, "DROP CONSTRAINT", {"name": name}, {}, change="meta")
                return self._ok()
            if s.accept("ROW", "FILTER"):
                m.row_filter = None
                return self._ok()
            s.accept("COLUMNS") or s.accept("COLUMN")
            s.accept("IF", "EXISTS")
            names = [ident_value(x) for x in (s.paren() if s.peek() and s.peek().v == "(" else s.t[s.i:]) if x.k in ("id", "qid")]
            self._need_colmap(m, "DROP COLUMN")
            for n in names:
                self.x(f"ALTER TABLE {m.phys} DROP COLUMN {qi(n)}")
                m.cols = [c for c in m.cols if c[0].lower() != n.lower()]
            self.commit(m, "DROP COLUMNS", {"columns": json.dumps(names)}, {}, change="schema")
            return self._ok()
        if s.accept("RENAME"):
            if s.accept("COLUMN"):
                old = ident_value(s.next())
                s.expect("TO")
                new = ident_value(s.next())
                self._need_colmap(m, "RENAME COLUMN")
                self.x(f"ALTER TABLE {m.phys} RENAME COLUMN {qi(old)} TO {qi(new)}")
                for c in m.cols:
                    if c[0].lower() == old.lower():
                        c[0] = new
                self.commit(m, "RENAME COLUMN", {"oldColumnPath": old, "newColumnPath": new}, {}, change="schema")
                return self._ok()
            s.expect("TO")
            newfqn = self.cat.qualify(s.name())
            if newfqn in self.cat.tables:
                raise AnalysisException(f"Table {newfqn} already exists.", "TABLE_OR_VIEW_ALREADY_EXISTS")
            del self.cat.tables[m.fqn]
            m.fqn = newfqn
            self.cat.tables[newfqn] = m
            return self._ok()
        if s.accept("ALTER") or s.accept("CHANGE"):
            s.accept("COLUMN")
            col = ident_value(s.next())
            if col.lower() not in [x.lower() for x in m.colnames]:
                raise unresolved_col(col, m.colnames)
            if s.accept("COMMENT"):
                cm = str_value(s.next())
                for c in m.cols:
                    if c[0].lower() == col.lower():
                        c[2] = cm
                self.commit(m, "CHANGE COLUMN", {"column": col, "comment": cm}, {}, change="meta")
                return self._ok()
            if s.accept("SET", "MASK"):
                fn = self.cat.qualify(s.name())
                if fn not in self.cat.functions:
                    raise AnalysisException(f"Function {fn} not found.", "ROUTINE_NOT_FOUND")
                extra = []
                if s.accept("USING", "COLUMNS"):
                    extra = [ident_value(x) for x in s.paren() if x.k in ("id", "qid")]
                m.masks[col.lower()] = (fn, extra)
                return self._ok()
            if s.accept("DROP", "MASK"):
                m.masks.pop(col.lower(), None)
                return self._ok()
            if s.accept("SET", "TAGS"):
                m.col_tags.setdefault(col.lower(), {}).update(parse_kv_list(s.paren()))
                return self._ok()
            if s.accept("UNSET", "TAGS"):
                for x in s.paren():
                    if x.k == "str":
                        m.col_tags.get(col.lower(), {}).pop(str_value(x), None)
                return self._ok()
            if s.accept("SET", "NOT", "NULL"):
                bad = self.q(f"SELECT count(*) FROM {m.phys} WHERE {qi(col)} IS NULL")[1][0][0]
                if bad:
                    raise DeltaError(f"Column {col} has {bad} NULL values; cannot add NOT NULL constraint.", "DELTA_NOT_NULL_CONSTRAINT_VIOLATED")
                for c in m.cols:
                    if c[0].lower() == col.lower():
                        c[3] = False
                return self._ok()
            if s.accept("DROP", "NOT", "NULL"):
                for c in m.cols:
                    if c[0].lower() == col.lower():
                        c[3] = True
                return self._ok()
            if s.accept("TYPE"):
                raise DeltaError(f"ALTER TABLE ALTER COLUMN is not supported for changing column {col} type. Reescreva a tabela com .option('overwriteSchema', 'true').", "DELTA_UNSUPPORTED_ALTER_TABLE_CHANGE_COL_OP")
            raise ParseException("ALTER COLUMN não suportado.", "PARSE_SYNTAX_ERROR")
        if s.accept("SET", "TBLPROPERTIES"):
            props = parse_kv_list(s.paren())
            m.props.update(props)
            self.commit(m, "SET TBLPROPERTIES", {"properties": json.dumps(props)}, {}, change="meta")
            return self._ok()
        if s.accept("UNSET", "TBLPROPERTIES"):
            s.accept("IF", "EXISTS")
            for x in s.paren():
                if x.k == "str":
                    m.props.pop(str_value(x), None)
            self.commit(m, "UNSET TBLPROPERTIES", {}, {}, change="meta")
            return self._ok()
        if s.accept("CLUSTER", "BY"):
            if m.partition_cols:
                raise AnalysisException("Não é possível usar CLUSTER BY em tabela particionada. Recrie a tabela (CREATE OR REPLACE ... CLUSTER BY) sem PARTITIONED BY.", "DELTA_ALTER_CLUSTER_BY_ON_PARTITIONED_TABLE_NOT_ALLOWED")
            if s.accept("NONE"):
                m.cluster_cols = []
            elif s.accept("AUTO"):
                m.cluster_cols = ["AUTO"]
            else:
                m.cluster_cols = [ident_value(x) for x in s.paren() if x.k in ("id", "qid")]
            self.commit(m, "CLUSTER BY", {"newClusteringColumns": ",".join(m.cluster_cols)}, {}, change="meta")
            return self._ok()
        if s.accept("SET", "ROW", "FILTER"):
            fn = self.cat.qualify(s.name())
            if fn not in self.cat.functions:
                raise AnalysisException(f"Function {fn} not found.", "ROUTINE_NOT_FOUND")
            s.expect("ON")
            m.row_filter = (fn, [ident_value(x) for x in s.paren() if x.k in ("id", "qid")])
            return self._ok()
        if s.accept("DROP", "ROW", "FILTER"):
            m.row_filter = None
            return self._ok()
        if s.accept("SET", "TAGS"):
            m.tags.update(parse_kv_list(s.paren()))
            return self._ok()
        if s.accept("UNSET", "TAGS"):
            for x in s.paren():
                if x.k == "str":
                    m.tags.pop(str_value(x), None)
            return self._ok()
        raise ParseException(f"ALTER TABLE: cláusula não suportada perto de '{s.peek().v if s.peek() else ''}'.", "PARSE_SYNTAX_ERROR")

    def _need_colmap(self, m, op):
        if m.props.get("delta.columnMapping.mode", "none") not in ("name", "id"):
            raise DeltaError(f"{op} is unsupported for your Delta table. Please enable Column Mapping on your Delta table with mapping mode 'name'.\nYou can use one of the following commands.\n\nALTER TABLE {m.fqn} SET TBLPROPERTIES ('delta.columnMapping.mode' = 'name')", "DELTA_UNSUPPORTED_DROP_COLUMN" if "DROP" in op else "DELTA_UNSUPPORTED_RENAME_COLUMN")

    def _principal(self, tok):
        return str_value(tok) if tok.k == "str" else ident_value(tok)

    def st_comment(self, s):
        s.next()
        s.expect("ON")
        kind = s.next().u
        parts = s.name()
        s.expect("IS")
        val = s.next()
        txt = None if val.u == "NULL" else str_value(val)
        if kind == "TABLE":
            self.find_table(parts).comment = txt
        elif kind in ("SCHEMA", "DATABASE"):
            p = [x.lower() for x in parts]
            cat = p[0] if len(p) == 2 else self.cat.current_catalog
            self.cat.catalogs[cat]["schemas"][p[-1]]["comment"] = txt
        elif kind == "CATALOG":
            self.cat.catalogs[parts[0].lower()]["comment"] = txt
        elif kind == "COLUMN":
            m = self.find_table(parts[:-1])
            for c in m.cols:
                if c[0].lower() == parts[-1].lower():
                    c[2] = txt
        return self._ok()

    # ---------- GRANT / REVOKE
    def _securable(self, s):
        kind = "TABLE"
        if s.pu() in ("CATALOG", "SCHEMA", "DATABASE", "TABLE", "VIEW", "VOLUME", "FUNCTION", "EXTERNAL", "STORAGE", "METASTORE", "MATERIALIZED"):
            kind = s.next().u
            if kind == "EXTERNAL":
                s.expect("LOCATION")
                return "EXTERNAL LOCATION", ident_value(s.next())
            if kind == "STORAGE":
                s.expect("CREDENTIAL")
                return "STORAGE CREDENTIAL", ident_value(s.next())
            if kind == "METASTORE":
                return "METASTORE", "__metastore__"
            if kind == "MATERIALIZED":
                s.expect("VIEW")
                kind = "TABLE"
        name = s.name()
        if kind == "DATABASE":
            kind = "SCHEMA"
        if kind == "VIEW":
            kind = "TABLE"
        if kind == "CATALOG":
            n = name[0].lower()
            if n not in self.cat.catalogs:
                raise AnalysisException(f"The catalog `{n}` cannot be found.", "NO_SUCH_CATALOG_EXCEPTION")
            return kind, n
        if kind == "SCHEMA":
            p = [x.lower() for x in name]
            cat = p[0] if len(p) == 2 else self.cat.current_catalog
            if not self.cat.schema_exists(cat, p[-1]):
                raise AnalysisException(f"The schema `{cat}`.`{p[-1]}` cannot be found.", "SCHEMA_NOT_FOUND")
            return kind, f"{cat}.{p[-1]}"
        if kind == "TABLE":
            return kind, self.find_table(name).fqn
        fqn = self.cat.qualify(name)
        if kind == "VOLUME" and fqn not in self.cat.volumes:
            raise AnalysisException(f"Volume {fqn} not found.", "VOLUME_NOT_FOUND")
        if kind == "FUNCTION" and fqn not in self.cat.functions:
            raise AnalysisException(f"Function {fqn} not found.", "ROUTINE_NOT_FOUND")
        return kind, fqn

    def _privs(self, s, stop):
        privs, cur = [], []
        while not s.done() and s.pu() != stop:
            t = s.next()
            if t.v == ",":
                privs.append(" ".join(cur))
                cur = []
            else:
                cur.append(t.u)
        if cur:
            privs.append(" ".join(cur))
        out = []
        for p in privs:
            if p == "ALL":
                p = "ALL PRIVILEGES"
            if p == "USAGE":
                raise AnalysisException("USAGE é do Hive metastore legado. No Unity Catalog use USE CATALOG / USE SCHEMA.", "INVALID_PRIVILEGE")
            if p not in ALL_PRIVS:
                raise AnalysisException(f"Privilege {p} is not valid.", "INVALID_PRIVILEGE")
            out.append(p)
        return out

    def _can_grant(self, kind, name):
        if self.is_admin():
            return True
        if kind in ("TABLE", "SCHEMA", "CATALOG", "VOLUME", "FUNCTION") and self.owner_of(kind, name) in self._principals():
            return True
        return kind in ("TABLE", "SCHEMA", "CATALOG", "VOLUME", "FUNCTION") and self.has_priv("MANAGE", kind, name)

    def st_deny(self, s):
        raise AnalysisException("[UC_COMMAND_NOT_SUPPORTED.WITHOUT_RECOMMENDATION] The command(s): DENY are not supported in Unity Catalog. "
                                "(No Unity Catalog não existe DENY: o acesso é negado por padrão e só existe o que foi concedido com GRANT. DENY só existia nas table ACLs legadas do Hive metastore. Use REVOKE, ou row filters/column masks para restringir dados.)", None)

    def st_grant(self, s):
        s.next()
        privs = self._privs(s, "ON")
        s.expect("ON")
        kind, name = self._securable(s)
        s.expect("TO")
        who = self._principal(s.next())
        if not self._can_grant(kind, name):
            raise AnalysisException(f"Insufficient privileges:\nUser does not have MANAGE on {kind.title()} '{name}'.", "INSUFFICIENT_PERMISSIONS")
        known = set(USERS) | {g for gs in USERS.values() for g in gs} | {"account users"}
        if who not in known:
            raise AnalysisException(f"Could not find principal with name {who}. (Principais do simulador: {', '.join(sorted(known))})", "PRINCIPAL_DOES_NOT_EXIST")
        for p in privs:
            g = (who, p, kind, name)
            if g not in self.cat.grants:
                self.cat.grants.append(g)
        return self._ok()

    def st_revoke(self, s):
        s.next()
        privs = self._privs(s, "ON")
        s.expect("ON")
        kind, name = self._securable(s)
        s.expect("FROM")
        who = self._principal(s.next())
        if not self._can_grant(kind, name):
            raise AnalysisException(f"Insufficient privileges:\nUser does not have MANAGE on {kind.title()} '{name}'.", "INSUFFICIENT_PERMISSIONS")
        self.cat.grants = [g for g in self.cat.grants if not (g[0] == who and g[2] == kind and g[3] == name and (g[1] in privs or "ALL PRIVILEGES" in privs))]
        return self._ok()

    # ---------- DESCRIBE
    def st_describe(self, s):
        s.next()
        if s.accept("HISTORY"):
            m = self.find_table(s.name())
            self.require("SELECT", "TABLE", m.fqn)
            lim = int(s.next().v) if s.accept("LIMIT") else None
            rows = [(v["version"], v["timestamp"], v.get("user"), v["operation"], json.dumps(v["params"], ensure_ascii=False),
                     "0123-456789-simul4d0", v.get("readVersion"), "WriteSerializable", v.get("isBlindAppend", False),
                     json.dumps(v["metrics"]), "Databricks-Runtime/16.4.x") for v in reversed(m.versions)]
            if lim:
                rows = rows[:lim]
            return self._result(["version", "timestamp", "userName", "operation", "operationParameters", "clusterId", "readVersion",
                                 "isolationLevel", "isBlindAppend", "operationMetrics", "engineInfo"], rows,
                                ["bigint", "timestamp", "string", "string", "map<string,string>", "string", "bigint", "string", "boolean", "map<string,string>", "string"])
        if s.accept("DETAIL"):
            m = self.find_table(s.name())
            size = sum(f["size"] for f in m.files)
            feats = ["appendOnly", "deletionVectors", "invariants"] + (["clustering", "domainMetadata"] if m.cluster_cols else []) + (["checkConstraints"] if m.constraints else [])
            return self._result(["format", "id", "name", "description", "location", "createdAt", "lastModified", "partitionColumns",
                                 "clusteringColumns", "numFiles", "sizeInBytes", "properties", "minReaderVersion", "minWriterVersion", "tableFeatures"],
                                [(m.provider, getattr(m, "id", ""), m.fqn, m.comment, m.location, m.created.isoformat(sep=" "),
                                  m.versions[-1]["timestamp"] if m.versions else None, json.dumps(m.partition_cols), json.dumps(m.cluster_cols),
                                  len(m.files), size, json.dumps(m.props), 3, 7, json.dumps(feats))],
                                ["string", "string", "string", "string", "string", "timestamp", "timestamp", "array<string>", "array<string>",
                                 "bigint", "bigint", "map<string,string>", "int", "int", "array<string>"])
        if s.pu() in ("CATALOG", "SCHEMA", "DATABASE", "VOLUME", "FUNCTION"):
            kind = s.next().u
            s.accept("EXTENDED")
            parts = s.name()
            if kind == "CATALOG":
                c = self.cat.catalogs.get(parts[0].lower())
                if not c:
                    raise AnalysisException(f"The catalog `{parts[0]}` cannot be found.", "NO_SUCH_CATALOG_EXCEPTION")
                return self._result(["info_name", "info_value"], [("Catalog Name", parts[0].lower()), ("Comment", c.get("comment")), ("Owner", c.get("owner")), ("Catalog Type", "Regular")])
            if kind in ("SCHEMA", "DATABASE"):
                p = [x.lower() for x in parts]
                cat = p[0] if len(p) == 2 else self.cat.current_catalog
                sc = self.cat.catalogs.get(cat, {}).get("schemas", {}).get(p[-1])
                if sc is None:
                    raise AnalysisException(f"The schema `{cat}`.`{p[-1]}` cannot be found.", "SCHEMA_NOT_FOUND")
                return self._result(["database_description_item", "database_description_value"], [("Catalog Name", cat), ("Namespace Name", p[-1]), ("Comment", sc.get("comment")), ("Owner", sc.get("owner")), ("Location", sc.get("location"))])
            fqn = self.cat.qualify(parts)
            if kind == "VOLUME":
                v = self.cat.volumes.get(fqn)
                if not v:
                    raise AnalysisException(f"Volume {fqn} not found.", "VOLUME_NOT_FOUND")
                c, sc_, n = fqn.split(".")
                return self._result(["name", "catalog", "database", "owner", "storage_location", "volume_type", "comment"],
                                    [(n, c, sc_, v["owner"], v.get("location") or f"s3://uc-metastore-sa/volumes/{n}", v["type"], v.get("comment"))])
            f = self.cat.functions.get(fqn)
            if not f:
                raise AnalysisException(f"Function {fqn} not found.", "ROUTINE_NOT_FOUND")
            return self._result(["function_desc"], [(f"Function:    {fqn}",), ("Type:        SCALAR",), ("Input:       " + ", ".join(f"{a} {b}" for a, b in f["params"]),),
                                                    (f"Returns:     {f['returns']}",), (f"Body:        {f['body']}",), (f"Owner:       {f['owner']}",)])
        s.accept("TABLE")
        ext = s.accept("EXTENDED") or s.accept("FORMATTED")
        if s.pu() in ("SELECT", "WITH"):
            df = self.query_df(s.rest())
            df._infer_types()
            return self._result(["col_name", "data_type", "comment"], [(f.name, f.dtype, None) for f in df._visible()])
        m = self.find_table(s.name())
        if m.kind != "TEMP_VIEW" and not self.has_priv("BROWSE", "TABLE", m.fqn):
            self.require("SELECT", "TABLE", m.fqn)
        rows = [(c[0], c[1], c[2]) for c in m.cols]
        if m.partition_cols:
            rows += [("# Partition Information", "", ""), ("# col_name", "data_type", "comment")] + [(p, m.ctype(p), None) for p in m.partition_cols]
        if m.cluster_cols and m.cluster_cols != ["AUTO"]:
            rows += [("# Clustering Information", "", ""), ("# col_name", "data_type", "comment")] + [(p, m.ctype(p), None) for p in m.cluster_cols]
        if ext:
            c, sc, n = m.fqn.split(".") if m.fqn.count(".") == 2 else ("", "", m.fqn)
            rows += [("", "", ""), ("# Detailed Table Information", "", ""), ("Catalog", c, ""), ("Database", sc, ""), ("Table", n, ""),
                     ("Created Time", m.created.strftime("%a %b %d %H:%M:%S UTC %Y"), ""), ("Last Access", "UNKNOWN", ""),
                     ("Created By", "Spark", ""), ("Type", m.kind, ""), ("Comment", m.comment or "", ""), ("Location", m.location or "", ""),
                     ("Provider", m.provider or "", ""), ("Owner", m.owner, ""), ("Is_managed_location", str(m.kind == "MANAGED").lower(), ""),
                     ("Table Properties", "[" + ",".join(f"{k}={v}" for k, v in m.props.items()) + "]", "")]
            if m.view_sql:
                rows.append(("View Text", m.view_sql, ""))
            if m.row_filter:
                rows.append(("Row Filter", f"{m.row_filter[0]}({', '.join(m.row_filter[1])})", ""))
            for c2, mk in m.masks.items():
                rows.append(("Column Mask", f"{c2} -> {mk[0]}", ""))
            for k, v in m.constraints.items():
                rows.append(("Constraint", f"{k}: {v}", ""))
        return self._result(["col_name", "data_type", "comment"], rows)

    # ---------- SHOW
    def st_show(self, s):
        s.next()
        if s.accept("CATALOGS"):
            names = sorted(c for c in self.cat.catalogs if self.user == "igor@estudo.dev" or self.has_priv("USE CATALOG", "CATALOG", c) or self.has_priv("BROWSE", "CATALOG", c))
            return self._result(["catalog"], [(c,) for c in names])
        if s.accept("SCHEMAS") or s.accept("DATABASES"):
            cat = self.cat.current_catalog
            if s.accept("IN") or s.accept("FROM"):
                cat = s.name()[0].lower()
            if cat not in self.cat.catalogs:
                raise AnalysisException(f"The catalog `{cat}` cannot be found.", "NO_SUCH_CATALOG_EXCEPTION")
            return self._result(["databaseName"], [(x,) for x in sorted(self.cat.catalogs[cat]["schemas"])])
        if s.accept("TABLES"):
            cat, sch = self.cat.current_catalog, self.cat.current_schema
            if s.accept("IN") or s.accept("FROM"):
                p = [x.lower() for x in s.name()]
                cat, sch = (p if len(p) == 2 else (cat, p[0]))
            like = str_value(s.next()) if s.accept("LIKE") else None
            rows = []
            for t in sorted(self.cat.tables.values(), key=lambda x: x.fqn):
                c, sc_, n = t.fqn.split(".")
                if c == cat and sc_ == sch and (not like or re.fullmatch(like.replace("*", ".*"), n)):
                    rows.append((sch, n, False))
            rows += [("", n, True) for n in sorted(self.temp_views)]
            return self._result(["database", "tableName", "isTemporary"], rows, ["string", "string", "boolean"])
        if s.accept("VIEWS"):
            cat, sch = self.cat.current_catalog, self.cat.current_schema
            rows = [(sch, t.fqn.split(".")[2], False) for t in self.cat.tables.values() if t.kind == "VIEW" and t.fqn.startswith(f"{cat}.{sch}.")]
            rows += [("", n, True) for n in self.temp_views]
            return self._result(["namespace", "viewName", "isTemporary"], rows, ["string", "string", "boolean"])
        if s.accept("VOLUMES"):
            cat, sch = self.cat.current_catalog, self.cat.current_schema
            if s.accept("IN") or s.accept("FROM"):
                p = [x.lower() for x in s.name()]
                cat, sch = (p if len(p) == 2 else (cat, p[0]))
            return self._result(["database", "volume_name"], [(sch, k.split(".")[2]) for k in sorted(self.cat.volumes) if k.startswith(f"{cat}.{sch}.")])
        if s.accept("FUNCTIONS") or s.accept("USER", "FUNCTIONS"):
            return self._result(["function"], [(k,) for k in sorted(self.cat.functions)])
        if s.accept("POLICIES"):
            return self._result(["name", "definition"], [(p["name"], p["text"]) for p in self.cat.__dict__.get("policies", [])])
        if s.accept("COLUMNS"):
            s.accept("IN") or s.accept("FROM")
            return self._result(["col_name"], [(c[0],) for c in self.find_table(s.name()).cols])
        if s.accept("TBLPROPERTIES"):
            m = self.find_table(s.name())
            props = dict(m.props)
            props.setdefault("delta.minReaderVersion", "3")
            props.setdefault("delta.minWriterVersion", "7")
            props.setdefault("delta.enableDeletionVectors", "true")
            return self._result(["key", "value"], sorted(props.items()))
        if s.accept("CREATE", "TABLE"):
            return self._result(["createtab_stmt"], [(self.show_create(self.find_table(s.name())),)])
        if s.accept("PARTITIONS"):
            m = self.find_table(s.name())
            if not m.partition_cols:
                raise AnalysisException(f"SHOW PARTITIONS is not allowed on a table that is not partitioned: {m.fqn}", "INVALID_PARTITION_OPERATION.PARTITION_SCHEMA_IS_EMPTY")
            cols = ", ".join(qi(c) for c in m.partition_cols)
            from dbx_df import DataFrame
            return DataFrame._from_sql(self, f"SELECT DISTINCT {cols} FROM {m.phys} ORDER BY {cols}", metas=[m])
        if s.accept("GRANTS") or s.accept("GRANT"):
            who = None
            if s.pu() != "ON":
                who = self._principal(s.next())
            s.expect("ON")
            kind, name = self._securable(s)
            rows = [(g[0], g[1], g[2].title(), g[3]) for g in self.cat.grants if g[2] == kind and g[3] == name and (who is None or g[0] == who)]
            return self._result(["Principal", "ActionType", "ObjectType", "ObjectKey"], rows)
        if s.accept("EXTERNAL", "LOCATIONS"):
            return self._result(["name", "url", "credential_name", "owner"], [(k, v["url"], v["credential"], v["owner"]) for k, v in self.cat.locations.items()])
        if s.accept("STORAGE", "CREDENTIALS") or s.accept("CREDENTIALS"):
            return self._result(["name", "owner"], [("cred_datalake", "igor@estudo.dev")])
        raise ParseException("SHOW: variação não suportada no simulador.", "PARSE_SYNTAX_ERROR")

    def show_create(self, m):
        if m.kind == "VIEW":
            return f"CREATE VIEW {m.fqn} AS {m.view_sql}"
        cols = ",\n  ".join(f"{c[0]} {c[1].upper()}" + (" NOT NULL" if c[3] is False else "") + (f" GENERATED ALWAYS AS ({c[4]})" if c[4] else "") + (" GENERATED ALWAYS AS IDENTITY" if c[5] else "") + (f" COMMENT '{c[2]}'" if c[2] else "") for c in m.cols)
        out = f"CREATE TABLE {m.fqn} (\n  {cols})\nUSING {m.provider}"
        if m.partition_cols:
            out += f"\nPARTITIONED BY ({', '.join(m.partition_cols)})"
        if m.cluster_cols:
            out += "\nCLUSTER BY AUTO" if m.cluster_cols == ["AUTO"] else f"\nCLUSTER BY ({', '.join(m.cluster_cols)})"
        if m.comment:
            out += f"\nCOMMENT '{m.comment}'"
        if m.kind == "EXTERNAL":
            out += f"\nLOCATION '{m.location}'"
        if m.props:
            out += "\nTBLPROPERTIES (\n  " + ",\n  ".join(f"'{k}' = '{v}'" for k, v in m.props.items()) + ")"
        return out

    # ---------- OPTIMIZE / VACUUM / RESTORE
    def st_optimize(self, s):
        s.next()
        m = self._target(s.name())
        where = None
        if s.accept("WHERE"):
            wt = []
            while not s.done() and s.pu() != "ZORDER":
                wt.append(s.next())
            where = toks_text(wt)
        z = []
        if s.accept("ZORDER", "BY"):
            if m.cluster_cols:
                raise DeltaError("ZORDER BY não pode ser usado em tabelas com liquid clustering (CLUSTER BY). Rode apenas OPTIMIZE.", "DELTA_CLUSTERING_WITH_ZORDER_BY")
            z = [ident_value(x) for x in s.paren() if x.k in ("id", "qid")] if s.peek() and s.peek().v == "(" else [ident_value(s.next())]
            for c in z:
                if c in m.partition_cols:
                    raise DeltaError(f"{c} is a partition column. Z-Ordering can only be performed on data columns", "DELTA_ZORDERING_ON_PARTITION_COLUMN")
        s.accept("FULL")
        total = self._count(m.phys)
        before = list(m.files)
        if len(before) <= 1 and not z:
            return self._result(["path", "metrics"], [(m.location, json.dumps({"numFilesAdded": 0, "numFilesRemoved": 0, "partitionsOptimized": 0, "numBatches": 0}))])
        f = self._mkfile(m, total)
        m.removed_files += before
        m.files = [f]
        params = {"predicate": json.dumps([where] if where else []), "zOrderBy": json.dumps(z)}
        if m.cluster_cols:
            params["clusterBy"] = json.dumps(m.cluster_cols)
        rb = sum(x["size"] for x in before)
        self.commit(m, "OPTIMIZE", params, {"numAddedFiles": 1, "numRemovedFiles": len(before), "numAddedBytes": f["size"], "numRemovedBytes": rb,
                                             "minFileSize": f["size"], "maxFileSize": f["size"], "p50FileSize": f["size"]},
                    change="optimize", files_added=[f], files_removed=before)
        met = {"numFilesAdded": 1, "numFilesRemoved": len(before), "filesAdded": {"totalFiles": 1, "totalSize": f["size"]},
               "filesRemoved": {"totalFiles": len(before), "totalSize": rb}, "partitionsOptimized": 1, "numBatches": 1}
        if z:
            met["zOrderStats"] = {"strategyName": "minCubeSize(107374182400)", "mergedFiles": {"num": len(before)}}
        if m.cluster_cols:
            met["clusteringStats"] = {"inputZCubeFiles": len(before), "clusteringColumns": m.cluster_cols}
        return self._result(["path", "metrics"], [(m.location, json.dumps(met))])

    def st_vacuum(self, s):
        s.next()
        m = self._target(s.name())
        hours, dry = 168.0, False
        while not s.done():
            if s.accept("RETAIN"):
                hours = float(s.next().v)
                s.accept("HOURS") or s.accept("HOUR")
            elif s.accept("DRY", "RUN"):
                dry = True
            else:
                s.next()
        if hours < 168 and self.conf.get("spark.databricks.delta.retentionDurationCheck.enabled") == "true":
            raise DeltaError("Are you sure you would like to vacuum files with such a low retention period? If you have\nwriters that are currently writing to this table, there is a risk that you may corrupt the\nstate of your Delta table.\n\nIf you are certain that there are no operations being performed on this table, such as\ninsert/upsert/delete/optimize, then you may turn off this check by setting:\nspark.databricks.delta.retentionDurationCheck.enabled = false\n\nIf you are not sure, please use a value not less than \"168 hours\".", "DELTA_VACUUM_RETENTION_PERIOD_TOO_SHORT")
        sim_now = time.time() + float(self.conf.get("dbx.sim.clockOffsetHours", "0")) * 3600
        cutoff = sim_now - hours * 3600
        victims = [f for f in m.removed_files if f.get("ts", 0) <= cutoff]
        loc = cloud_to_fs(m.location)
        if dry:
            return self._result(["path"], [(f"{m.location}/{f['path']}",) for f in victims])
        for f in victims:
            try:
                os.remove(f"{loc}/{f['path']}")
            except Exception:
                pass
        m.removed_files = [f for f in m.removed_files if f not in victims]
        if victims:
            vic = {f["path"] for f in victims}
            # uma versão antiga fica inacessível se algum arquivo dela foi apagado
            live = {f["path"] for f in m.files}
            for v in m.versions[:-1]:
                needed = self._files_at(m, v["version"])
                if needed & vic and v.get("snap"):
                    try:
                        self.x(f"DROP TABLE IF EXISTS {v['snap']}")
                    except Exception:
                        pass
                    v["snap"] = None
            self.commit(m, "VACUUM END", {"status": "COMPLETED"}, {"numDeletedFiles": len(victims), "numVacuumedDirectories": 1}, change="vacuum")
        return self._result(["path"], [(m.location,)])

    def _files_at(self, m, version):
        live = set()
        for v in m.versions:
            if v["version"] > version:
                break
            for f in v.get("files_removed", []):
                live.discard(f["path"])
            for f in v.get("files_added", []):
                live.add(f["path"])
        return live

    def st_restore(self, s):
        s.next()
        s.accept("TABLE")
        m = self._target(s.name())
        s.expect("TO")
        version = ts = None
        if s.accept("VERSION", "AS", "OF"):
            version = int(s.next().v)
        elif s.accept("TIMESTAMP", "AS", "OF"):
            ts = str_value(s.next())
        snap = self._snapshot_for(m, version, ts)
        if version is None:
            version = [v for v in m.versions if v["snap"] == snap][0]["version"]
        vschema = [v for v in m.versions if v["version"] == version][0]["schema"]
        def run():
            before = self._count(m.phys)
            cl = ", ".join(qi(c[0]) for c in vschema if c[0].lower() in [x.lower() for x in m.colnames])
            self.x(f"DELETE FROM {m.phys}")
            self.x(f"INSERT INTO {m.phys} ({cl}) SELECT {cl} FROM {snap}")
            after = self._count(m.phys)
            rem = list(m.files)
            m.removed_files += rem
            f = self._mkfile(m, after)
            m.files = [f]
            self.commit(m, "RESTORE", {"version": str(version), "timestamp": ts}, {"tableSizeAfterRestore": f["size"], "numOfFilesAfterRestore": 1, "numRemovedFiles": len(rem), "numRestoredFiles": 1, "removedFilesSize": sum(x["size"] for x in rem), "restoredFilesSize": f["size"]}, change="change", files_added=[f], files_removed=rem)
            return f["size"], len(rem), sum(x["size"] for x in rem)
        size, nrem, rsize = self.guarded(m, run)
        return self._result(["table_size_after_restore", "num_of_files_after_restore", "num_removed_files", "num_restored_files", "removed_files_size", "restored_files_size"],
                            [(size, 1, nrem, 1, rsize, size)], ["bigint"] * 6)

    # ---------- REFRESH / LIST / EXPLAIN
    def st_refresh(self, s):
        s.next()
        if s.accept("MATERIALIZED", "VIEW") or s.accept("STREAMING", "TABLE") or s.accept("TABLE"):
            m = self.find_table(s.name())
            if m.kind == "MATERIALIZED_VIEW" and m.mv_sql:
                df = self.query_df(tokenize(m.mv_sql))
                self.x(f"DELETE FROM {m.phys}")
                m.removed_files += m.files
                m.files = []
                self._write_df(m, df, "append", op="REFRESH MATERIALIZED VIEW", params={}, create=False, change="overwrite")
            elif m.provider != "delta" and getattr(m, "options", None) is not None:
                df = self.read.format(m.provider).options(**m.options).load(m.location)
                self.x(f"DELETE FROM {m.phys}")
                names = [f.name for f in df._visible() if f.name in m.colnames]
                self.x(f"INSERT INTO {m.phys} ({', '.join(qi(n) for n in names)}) SELECT {', '.join(qi(n) for n in names)} FROM ({df._sql})")
        return self._ok()

    def st_list(self, s):
        s.next()
        path = str_value(s.next())
        from dbx_nb import fs_ls
        rows = [(f.path, f.name, f.size, f.modificationTime) for f in fs_ls(self, path)]
        return self._result(["path", "name", "size", "modification_time"], rows, ["string", "string", "bigint", "bigint"])

    def st_explain(self, s):
        s.next()
        mode = s.next().u if s.pu() in ("EXTENDED", "FORMATTED", "CODEGEN", "COST") else None
        df = self.query_df(s.rest())
        return self._result(["plan"], [(df._explain_text(mode == "EXTENDED"),)])

    def st_apply_changes(self, s):
        if self.pipe_ctx is not None:
            return self.pipe_ctx.sql_apply_changes(s)
        raise AnalysisException("APPLY CHANGES / AUTO CDC só pode ser usado dentro de um pipeline declarativo (aba Pipelines).", "UNSUPPORTED_OUTSIDE_PIPELINE")

    # ---------- COPY INTO
    def st_copy(self, s):
        s.next()
        s.expect("INTO")
        m = self._target(s.name())
        s.expect("FROM")
        select_toks = None
        if s.peek().v == "(":
            its = TS(s.paren())
            its.expect("SELECT")
            sel = []
            while not its.done() and its.pu() != "FROM":
                sel.append(its.next())
            its.expect("FROM")
            path = str_value(its.next())
            select_toks = sel
        else:
            path = str_value(s.next())
        fmt, fopts, copts, pattern, files = None, {}, {}, None, None
        while not s.done():
            if s.accept("FILEFORMAT"):
                s.accept("=")
                fmt = s.next().v.lower()
            elif s.accept("FORMAT_OPTIONS"):
                fopts = parse_kv_list(s.paren())
            elif s.accept("COPY_OPTIONS"):
                copts = parse_kv_list(s.paren())
            elif s.accept("PATTERN"):
                s.accept("=")
                pattern = str_value(s.next())
            elif s.accept("FILES"):
                s.accept("=")
                files = [str_value(x) for x in s.paren() if x.k == "str"]
            else:
                s.next()
        if not fmt:
            raise ParseException("COPY INTO requer FILEFORMAT = CSV | JSON | PARQUET ...", "PARSE_SYNTAX_ERROR")
        from dbx_nb import list_files
        allf = list_files(self, path, pattern)
        if files:
            allf = [f for f in allf if os.path.basename(f) in files]
        force = str(copts.get("force", "false")).lower() == "true"
        new = [f for f in allf if force or f not in m.loaded_files]
        if not new:
            return self._result(["num_affected_rows", "num_inserted_rows", "num_skipped_corrupt_files"], [(0, 0, 0)], ["bigint"] * 3)
        df = self.read.format(fmt).options(**fopts)._load_files(new)
        if select_toks:
            df = df.selectExpr(*[toks_text(p) for p in split_commas(select_toks)])
        merge_schema = str(copts.get("mergeSchema", fopts.get("mergeSchema", "false"))).lower() == "true"
        n = self._write_df(m, df, "append", op="COPY INTO", params={}, merge_schema=merge_schema, return_count=True)
        m.loaded_files += [f for f in new if f not in m.loaded_files]
        return self._result(["num_affected_rows", "num_inserted_rows", "num_skipped_corrupt_files"], [(n, n, 0)], ["bigint"] * 3)

    def table_fn_read_files(self, toks, rw):
        args = split_commas([t for t in toks if t.k != "ws"])
        path = str_value(args[0][0])
        opts = {}
        for a in args[1:]:
            if len(a) >= 3 and a[1].v == "=>":
                v = a[2]
                opts[ident_value(a[0])] = str_value(v) if v.k == "str" else v.v
        fmt = opts.pop("format", None)
        if getattr(rw, "_in_stream", False) and self.pipe_ctx is not None:
            return self.pipe_ctx.stream_read_files(path, fmt, opts, rw)
        if fmt is None:
            from dbx_nb import list_files
            fl = list_files(self, path)
            fmt = fl[0].rsplit(".", 1)[-1].lower() if fl else "json"
            fmt = {"txt": "text"}.get(fmt, fmt)
        opts.setdefault("inferSchema", "true")
        sch = opts.pop("schema", None)
        rd = self.read.format(fmt).options(**opts)
        if sch:
            rd = rd.schema(sch)
        df = rd.load(path)
        rw.streams.append(path)
        import types as _t
        rw.metas.append(_t.SimpleNamespace(cols=[[f.name, f.dtype] for f in df._fields], fqn=path))
        return "(" + df._sql + ")"

    def file_query(self, fmt, path, rw=None):
        df = self.read.format(fmt).load(path)
        if rw is not None:
            import types as _t
            rw.metas.append(_t.SimpleNamespace(cols=[[f.name, f.dtype] for f in df._fields], fqn=path))
        return "(" + df._sql + ")"

    def table_changes(self, toks):
        args = [t for t in toks if t.k != "ws" and t.v != ","]
        name = str_value(args[0])
        start = int(args[1].v)
        end = int(args[2].v) if len(args) > 2 else None
        m = self.find_table(name.split("."))
        if str(m.props.get("delta.enableChangeDataFeed", "false")).lower() != "true":
            raise DeltaError(f"Error getting change data for range [{start} , {end or m.version}] as change data was not\nrecorded for version [{start}]. If you've enabled change data feed on this table,\nuse `DESCRIBE HISTORY` to see when it was first enabled.\nOtherwise, to start recording change data, use `ALTER TABLE table_name SET TBLPROPERTIES\n(delta.enableChangeDataFeed=true)`.", "DELTA_MISSING_CHANGE_DATA")
        cols = ", ".join(qi(c) for c in m.colnames)
        parts = []
        for v in m.versions:
            if v["version"] < max(start, 1) or (end is not None and v["version"] > end) or not v.get("snap") or v["operation"] == "OPTIMIZE":
                continue
            prev = [p for p in m.versions if p["version"] == v["version"] - 1]
            if not prev or not prev[0].get("snap"):
                continue
            a, b, ver, ts = prev[0]["snap"], v["snap"], v["version"], v["timestamp"]
            ins = f"(SELECT {cols} FROM {b} EXCEPT SELECT {cols} FROM {a})"
            dele = f"(SELECT {cols} FROM {a} EXCEPT SELECT {cols} FROM {b})"
            if v["operation"] in ("UPDATE", "MERGE"):
                parts.append(f"SELECT {cols}, 'update_postimage' AS _change_type, {ver} AS _commit_version, '{ts}' AS _commit_timestamp FROM {ins}")
                parts.append(f"SELECT {cols}, 'update_preimage' AS _change_type, {ver} AS _commit_version, '{ts}' AS _commit_timestamp FROM {dele}")
            else:
                parts.append(f"SELECT {cols}, 'insert' AS _change_type, {ver} AS _commit_version, '{ts}' AS _commit_timestamp FROM {ins}")
                parts.append(f"SELECT {cols}, 'delete' AS _change_type, {ver} AS _commit_version, '{ts}' AS _commit_timestamp FROM {dele}")
        if not parts:
            return f"(SELECT {cols}, '' AS _change_type, 0 AS _commit_version, '' AS _commit_timestamp FROM {m.phys} WHERE 0)"
        return "(" + " UNION ALL ".join(parts) + ")"


# ---------------------------------------------------------------- reescritas de blocos (QUALIFY, ROLLUP/CUBE, * EXCEPT, SEMI/ANTI)
_WS = Tok("ws", " ")
_BLOCK_STOP = {"UNION", "INTERSECT", "EXCEPT", "MINUS"}

def _sp(S):
    out = []
    for n, t in enumerate(S):
        out.append(t)
        if n + 1 >= len(S):
            break
        nx = S[n + 1]
        if t.v in (".", "(") or nx.v in (".", ")", ",") or (nx.v == "(" and t.k == "id" and t.u not in KEYWORDS and t.u != "EXISTS"):
            continue
        out.append(_WS)
    return out

def _T(sql):
    return [t for t in tokenize(sql) if t.k != "ws"]

def _close_idx(S, i):
    d = 0
    for j in range(i, len(S)):
        if S[j].v == "(":
            d += 1
        elif S[j].v == ")":
            d -= 1
            if d == 0:
                return j
    raise ParseException("Parênteses não fechados.", "PARSE_SYNTAX_ERROR")

def _select_start(S, k):
    d = 0
    for j in range(k - 1, -1, -1):
        v = S[j].v
        if v == ")":
            d += 1
        elif v == "(":
            if d == 0:
                return None
            d -= 1
        elif d == 0 and S[j].k == "id" and S[j].u == "SELECT":
            return j
    return None

def _scan0(S, i, stop_words, stop_close=True):
    """primeiro índice >= i, na profundidade 0, cujo token é uma das palavras (ou ')' que fecha / fim)."""
    d = 0
    for j in range(i, len(S)):
        v = S[j].v
        if v == "(":
            d += 1
        elif v == ")":
            if d == 0 and stop_close:
                return j
            d -= 1
        elif d == 0 and S[j].k == "id" and S[j].u in stop_words:
            return j
    return len(S)

def _norm(toks):
    return "".join((ident_value(t) if t.k in ("id", "qid") else t.v).lower() for t in toks)

def _item_alias(it):
    """(expr, alias) de um item da lista do SELECT."""
    if len(it) >= 3 and it[-2].u == "AS" and it[-1].k in ("id", "qid"):
        return it[:-2], ident_value(it[-1])
    if len(it) >= 2 and it[-1].k in ("id", "qid") and it[-2].v not in (".",) and it[-2].k in ("id", "qid", "op", "num", "str") and not (it[-2].k == "op" and it[-2].v != ")") and it[-1].u not in KEYWORDS:
        return it[:-1], ident_value(it[-1])
    ids = [t for t in it if t.k in ("id", "qid")]
    if ids and all(t.k in ("id", "qid") or t.v == "." for t in it):
        return it, ident_value(it[-1])
    return it, None

def xf_semi_anti(S):
    while True:
        j = next((k for k, t in enumerate(S) if t.k == "id" and t.u == "JOIN" and k > 0 and S[k - 1].u in ("SEMI", "ANTI")), None)
        if j is None:
            return S
        kind = S[j - 1].u
        js = j - 2 if j >= 2 and S[j - 2].u == "LEFT" else j - 1
        left = S[js - 1]
        lname = ident_value(left) if left.k in ("id", "qid") else None
        on = _scan0(S, j + 1, {"ON", "USING"})
        right = S[j + 1:on]
        rname = ident_value(right[-1]) if right and right[-1].k in ("id", "qid") else None
        if on >= len(S) or S[on].u not in ("ON", "USING"):
            raise ParseException(f"LEFT {kind} JOIN precisa de ON ou USING.", "PARSE_SYNTAX_ERROR")
        stops = {"WHERE", "GROUP", "HAVING", "ORDER", "LIMIT", "QUALIFY", "WINDOW", "JOIN", "INNER", "LEFT", "RIGHT", "FULL", "CROSS", "NATURAL", "SEMI", "ANTI"} | _BLOCK_STOP
        if S[on].u == "USING":
            e = _close_idx(S, on + 1)
            cols = [ident_value(t) for t in S[on + 2:e] if t.k in ("id", "qid")]
            cond = []
            for n, c in enumerate(cols):
                if n:
                    cond.append(Tok("id", "AND"))
                cond += [Tok("qid", f"`{lname}`"), Tok("op", "."), Tok("qid", f"`{c}`"), Tok("op", "="), Tok("qid", f"`{rname}`"), Tok("op", "."), Tok("qid", f"`{c}`")]
            cend = e + 1
        else:
            cend = _scan0(S, on + 1, stops)
            cond = S[on + 1:cend]
        ex = ([Tok("id", "NOT")] if kind == "ANTI" else []) + [Tok("id", "EXISTS"), Tok("op", "("), Tok("id", "SELECT"), Tok("num", "1"), Tok("id", "FROM")] + right + [Tok("id", "WHERE"), Tok("op", "(")] + cond + [Tok("op", ")"), Tok("op", ")")]
        S = S[:js] + S[cend:]
        w = _scan0(S, js, stops - {"JOIN", "INNER", "LEFT", "RIGHT", "FULL", "CROSS", "NATURAL", "SEMI", "ANTI"})
        if w < len(S) and S[w].u == "WHERE":
            we = _scan0(S, w + 1, {"GROUP", "HAVING", "ORDER", "LIMIT", "QUALIFY", "WINDOW"} | _BLOCK_STOP)
            S = S[:w + 1] + ex + [Tok("id", "AND"), Tok("op", "(")] + S[w + 1:we] + [Tok("op", ")")] + S[we:]
        else:
            S = S[:w] + [Tok("id", "WHERE")] + ex + S[w:]

def xf_interval(S):
    """x + INTERVAL n UNIT  ->  timestampadd(UNIT, n, x)"""
    while True:
        k = next((k for k, t in enumerate(S) if t.k == "id" and t.u == "INTERVAL" and k >= 2 and S[k - 1].v in ("+", "-")), None)
        if k is None:
            return S
        sign = S[k - 1].v
        n = k + 1
        if n < len(S) and S[n].k == "str":
            parts = str_value(S[n]).split()
            num, unit, e = parts[0], (parts[1] if len(parts) > 1 else S[n + 1].v), (n + 1 if len(parts) > 1 else n + 2)
        else:
            num, unit, e = S[n].v, S[n + 1].v, n + 2
        b = k - 2
        if S[b].v == ")":
            d = 0
            for j in range(b, -1, -1):
                if S[j].v == ")":
                    d += 1
                elif S[j].v == "(":
                    d -= 1
                    if d == 0:
                        b = j
                        break
            if b > 0 and S[b - 1].k == "id" and S[b - 1].u not in KEYWORDS:
                b -= 1
        elif S[b].k == "str" and b > 0 and S[b - 1].u in ("DATE", "TIMESTAMP"):
            b -= 1
        else:
            while b >= 2 and S[b - 1].v == ".":
                b -= 2
        val = num if sign == "+" else ("-" + num if not num.startswith("-") else num[1:])
        S = S[:b] + _T(f"timestampadd({unit.upper()}, {val},") + S[b:k - 1] + [Tok("op", ")")] + S[e:]

def xf_qualify(S):
    while True:
        q = next((k for k, t in enumerate(S) if t.k == "id" and t.u == "QUALIFY"), None)
        if q is None:
            return S
        sel = _select_start(S, q)
        if sel is None:
            raise ParseException("QUALIFY fora de um SELECT.", "PARSE_SYNTAX_ERROR")
        end = _scan0(S, q + 1, _BLOCK_STOP)
        ce = _scan0(S, q + 1, {"ORDER", "LIMIT", "OFFSET", "WINDOW"} | _BLOCK_STOP)
        cond = S[q + 1:ce]
        fr = _scan0(S, sel + 1, {"FROM"})
        if any(t.u == "OVER" for t in cond if t.k == "id") and fr < q:
            new = _T("SELECT * FROM (") + S[sel:fr] + _T(", (") + cond + _T(") AS __qualify") + S[fr:q] + _T(") __qx WHERE __qualify")
        else:
            new = _T("SELECT * FROM (") + S[sel:q] + _T(") __qx WHERE") + cond
        S = S[:sel] + new + S[ce:end] + S[end:]

def _gsets(items):
    """itens do GROUP BY -> (todas as expressões, lista de conjuntos)."""
    fixed, combos = [], [[]]
    for it in items:
        u = it[0].u if it else ""
        if u in ("ROLLUP", "CUBE") and len(it) > 1 and it[1].v == "(":
            parts = split_commas(it[2:_close_idx(it, 1)])
            if u == "ROLLUP":
                sets = [parts[:n] for n in range(len(parts), -1, -1)]
            else:
                sets = []
                for m in range(2 ** len(parts) - 1, -1, -1):
                    sets.append([p for b, p in enumerate(parts) if m >> (len(parts) - 1 - b) & 1])
                sets.sort(key=lambda s: -len(s))
            combos = [c + s for c in combos for s in sets]
        elif u == "GROUPING" and len(it) > 1 and it[1].u == "SETS":
            inner = it[3:_close_idx(it, 2)]
            sets = []
            for g in split_commas(inner):
                if g and g[0].v == "(":
                    sets.append([p for p in split_commas(g[1:_close_idx(g, 0)]) if p])
                else:
                    sets.append([g])
            combos = [c + s for c in combos for s in sets]
        else:
            fixed.append(it)
    allx = list(fixed)
    for c in combos:
        for e in c:
            if _norm(e) not in [_norm(x) for x in allx]:
                allx.append(e)
    return allx, [fixed + c for c in combos]

def xf_grouping_sets(S):
    while True:
        k = next((k for k, t in enumerate(S) if t.k == "id" and t.u == "GROUP" and k + 2 < len(S) and S[k + 1].u == "BY"
                  and (S[k + 2].u in ("ROLLUP", "CUBE", "GROUPING") or any(x.u in ("ROLLUP", "CUBE") or (x.u == "GROUPING" and S[n + 1].u == "SETS") for n, x in enumerate(S[k + 2:_scan0(S, k + 2, {"HAVING", "ORDER", "LIMIT", "QUALIFY", "WINDOW"} | _BLOCK_STOP)], k + 2) if x.k == "id"))), None)
        if k is None:
            return S
        sel = _select_start(S, k)
        ge = _scan0(S, k + 2, {"HAVING", "ORDER", "LIMIT", "QUALIFY", "WINDOW"} | _BLOCK_STOP)
        he = _scan0(S, ge, {"ORDER", "LIMIT", "QUALIFY", "WINDOW"} | _BLOCK_STOP) if ge < len(S) and S[ge].u == "HAVING" else ge
        end = _scan0(S, k, _BLOCK_STOP)
        fr = _scan0(S, sel + 1, {"FROM"})
        allx, sets = _gsets(split_commas(S[k + 2:ge]))
        h0 = sel + 1 + (1 if S[sel + 1].u == "DISTINCT" else 0)
        items = split_commas(S[h0:fr])
        branches = []
        for st in sets:
            keys = {_norm(e) for e in st}
            gx = [e for e in allx]
            out_items = []
            for it in items:
                expr, alias = _item_alias(it)
                n = _norm(expr)
                if n in {_norm(e) for e in allx} and n not in keys:
                    out_items.append(_T("NULL AS") + [Tok("qid", f"`{alias or detok(expr)}`")])
                    continue
                new, i = [], 0
                while i < len(it):
                    t = it[i]
                    if t.k == "id" and t.u in ("GROUPING", "GROUPING_ID") and i + 1 < len(it) and it[i + 1].v == "(":
                        e = _close_idx(it, i + 1)
                        args = split_commas(it[i + 2:e])
                        bits = 0
                        for a in args:
                            bits = bits * 2 + (0 if _norm(a) in keys else 1)
                        new.append(Tok("num", str(bits)))
                        i = e + 1
                        continue
                    new.append(t)
                    i += 1
                out_items.append(new)
            b = [S[sel]] + S[sel + 1:h0]
            for n, it in enumerate(out_items):
                if n:
                    b.append(Tok("op", ","))
                b += it
            b += S[fr:k]
            if st:
                b += _T("GROUP BY")
                for n, e in enumerate(st):
                    if n:
                        b.append(Tok("op", ","))
                    b += e
            b += S[ge:he]
            branches.append(b)
        new = _T("SELECT * FROM (")
        for n, b in enumerate(branches):
            if n:
                new += _T("UNION ALL")
            new += _T("SELECT * FROM (") + b + _T(")")
        new += _T(") __gs") + S[he:end]
        S = S[:sel] + new + S[end:]

def _cte_defs(S):
    """[(ini, fim)] das definições do WITH do topo."""
    if not S or S[0].u != "WITH":
        return []
    out, i = [], 1
    if i < len(S) and S[i].u == "RECURSIVE":
        i += 1
    while i + 2 < len(S) and S[i + 1].u == "AS" and S[i + 2].v == "(":
        e = _close_idx(S, i + 2)
        out.append((i, e))
        i = e + 1
        if i < len(S) and S[i].v == ",":
            i += 1
        else:
            break
    return out

def xf_star_except(S, cols_of):
    while True:
        k = next((k for k, t in enumerate(S) if t.v == "*" and t.k == "op" and k + 2 < len(S) and S[k + 1].u == "EXCEPT" and S[k + 2].v == "("
                  and k > 0 and (S[k - 1].u in ("SELECT", "DISTINCT") or S[k - 1].v in (",", "."))), None)
        if k is None:
            return S
        qual = []
        star = k
        if S[k - 1].v == ".":
            qual = [S[k - 2], S[k - 1]]
            star = k - 2
        sel = _select_start(S, k)
        fr = _scan0(S, k, {"FROM"})
        end = _scan0(S, fr + 1, {"GROUP", "HAVING", "ORDER", "LIMIT", "QUALIFY", "WINDOW", "WHERE"} | _BLOCK_STOP)
        e = _close_idx(S, k + 2)
        drop = {ident_value(t).lower() for t in S[k + 3:e] if t.k in ("id", "qid")}
        pre = [d for d in _cte_defs(S) if d[1] < sel]
        prefix = []
        if pre:
            prefix = [Tok("id", "WITH")]
            for n, (a, b) in enumerate(pre):
                if n:
                    prefix.append(Tok("op", ","))
                prefix += S[a:b + 1]
        cols = cols_of(prefix + [Tok("id", "SELECT")] + qual + [Tok("op", "*")] + S[fr:end])
        keep = [c for c in cols if c.lower() not in drop and c != "_metadata"]
        if not keep:
            raise AnalysisException("SELECT * EXCEPT removeu todas as colunas.", "EXCEPT_RESOLVED_COLUMNS_EMPTY")
        rep = []
        for n, c in enumerate(keep):
            if n:
                rep.append(Tok("op", ","))
            rep += qual + [Tok("qid", "`" + c.replace("`", "``") + "`")]
        S = S[:star] + rep + S[e + 1:]


def _json_type(v):
    if isinstance(v, bool):
        return "boolean"
    if isinstance(v, int):
        return "int" if -2**31 <= v < 2**31 else "bigint"
    if isinstance(v, float):
        return "double"
    if isinstance(v, dict):
        return "struct<" + ",".join(f"{k}:{_json_type(x)}" for k, x in v.items()) + ">"
    if isinstance(v, list):
        el = next((x for x in v if x is not None), None)
        return "array<" + (_json_type(el) if el is not None else "string") + ">"
    if v is None:
        return "string"
    s = str(v)
    if re.fullmatch(r"\d{4}-\d{2}-\d{2}", s):
        return "date"
    return "string"


def sql_plan_nodes(sess, toks):
    """plano aproximado (estilo Spark) para um SELECT simples: scans, filtros, joins, agregação, janela, ordenação e limite."""
    S = [t for t in toks if t.k not in ("ws", "comment")]
    if not S:
        return None
    if S[0].u == "WITH":
        defs = _cte_defs(S)
        if defs:
            S = S[defs[-1][1] + 1:]
    if not S or S[0].u != "SELECT":
        return None
    hint_bc = set()
    for t in toks:
        if t.k == "comment":
            for m in re.finditer(r"(?i)(?:BROADCAST|MAPJOIN|BROADCASTJOIN)\s*\(([^)]*)\)", t.v):
                hint_bc |= {x.strip().lower() for x in m.group(1).split(",")}
    fr = _scan0(S, 1, {"FROM"})
    sel_txt = detok(_sp(S[1:fr])).strip()
    if fr >= len(S):
        return [("LocalTableScan", "<1 linha>"), ("Project", sel_txt[:120])]
    stops = {"WHERE", "GROUP", "HAVING", "ORDER", "LIMIT", "QUALIFY", "WINDOW"} | _BLOCK_STOP
    fe = _scan0(S, fr + 1, stops)
    src = S[fr + 1:fe]
    # separa as fontes: primeira tabela e cada JOIN
    parts, cur, kinds, d = [], [], ["FROM"], 0
    k = 0
    while k < len(src):
        t = src[k]
        if t.v == "(":
            d += 1
        elif t.v == ")":
            d -= 1
        if d == 0 and t.k == "id" and t.u in ("JOIN", "INNER", "LEFT", "RIGHT", "FULL", "CROSS", "SEMI", "ANTI", "OUTER", "NATURAL"):
            jw = []
            while k < len(src) and src[k].u in ("JOIN", "INNER", "LEFT", "RIGHT", "FULL", "CROSS", "SEMI", "ANTI", "OUTER", "NATURAL"):
                jw.append(src[k].u)
                k += 1
            parts.append(cur)
            cur = []
            kinds.append(" ".join(w for w in jw if w != "JOIN") or "INNER")
            continue
        cur.append(t)
        k += 1
    parts.append(cur)

    def scan_of(p):
        on = next((i for i, t in enumerate(p) if t.u in ("ON", "USING")), len(p))
        ref = p[:on]
        name = ".".join(ident_value(t) for t in ref if t.k in ("id", "qid") and t.u not in ("AS",))
        alias = ident_value(ref[-1]).lower() if ref and ref[-1].k in ("id", "qid") else name.lower()
        if ref and ref[0].v == "(":
            name, alias = "subquery", alias
        else:
            names = [ident_value(t) for t in ref if t.k in ("id", "qid")]
            dots = [t for t in ref if t.v == "."]
            name = ".".join(names[:len(dots) + 1]) if names else "?"
        cond = detok(_sp(p[on + 1:])).strip() if on < len(p) else ""
        return name, alias, cond

    where = ""
    w = next((i for i in range(fe, len(S)) if S[i].u == "WHERE"), None)
    if w is not None and w == fe:
        we = _scan0(S, w + 1, {"GROUP", "HAVING", "ORDER", "LIMIT", "QUALIFY", "WINDOW"} | _BLOCK_STOP)
        where = detok(_sp(S[w + 1:we])).strip()
    def rows_of(name):
        try:
            m = sess.find_table([x for x in name.split(".")], must=False)
            if m is not None and getattr(m, "phys", None):
                return sess._count(m.phys)
        except Exception:
            pass
        return None
    thr = int(sess.conf.get("spark.sql.autoBroadcastJoinThreshold") or 0)
    name0, alias0, _ = scan_of(parts[0])
    pushed = ""
    if where:
        pushed = f" PushedFilters: [{where[:90]}]"
    nodes = [("Scan", f"parquet {name0}{pushed}")]
    if where:
        nodes.append(("Filter", f"({where[:110]})"))
    for p, kind in zip(parts[1:], kinds[1:]):
        nm, al, cond = scan_of(p)
        n = rows_of(nm)
        bc = al in hint_bc or nm.lower().split(".")[-1] in hint_bc or (thr > 0 and (n is None or n <= 1000))
        jt = {"INNER": "Inner", "LEFT": "LeftOuter", "LEFT OUTER": "LeftOuter", "RIGHT": "RightOuter", "RIGHT OUTER": "RightOuter", "FULL": "FullOuter",
              "FULL OUTER": "FullOuter", "CROSS": "Cross", "LEFT SEMI": "LeftSemi", "SEMI": "LeftSemi", "LEFT ANTI": "LeftAnti", "ANTI": "LeftAnti"}.get(kind, kind.title())
        nodes.append(("Join", f"{jt}, {cond[:90]}", {"hint": "broadcast" if bc else None, "right": [("Scan", f"parquet {nm}")], "smj": not bc}))
    g = next((i for i in range(fe, len(S)) if S[i].u == "GROUP" and i + 1 < len(S) and S[i + 1].u == "BY"), None)
    aggs = re.findall(r"(?i)\b(count|sum|avg|min|max|count_if|collect_list|collect_set|approx_count_distinct|percentile_approx|median|stddev|max_by|min_by|any_value|array_agg|string_agg)\s*\(", sel_txt)
    over = any(t.u == "OVER" for t in S[1:fr])
    if g is not None or (aggs and not over):
        ge = _scan0(S, g + 2, {"HAVING", "ORDER", "LIMIT", "QUALIFY", "WINDOW"} | _BLOCK_STOP) if g is not None else None
        keys = detok(_sp(S[g + 2:ge])).strip() if g is not None else ""
        fn = ", ".join(dict.fromkeys(a.lower() + "(...)" for a in aggs)) or "-"
        nodes.append(("Aggregate", f"keys=[{keys[:80]}], functions=[{fn}]"))
    if over:
        m = re.search(r"(?i)OVER\s*\(\s*PARTITION\s+BY\s+(.+?)(?:ORDER\s+BY|ROWS|RANGE|\))", sel_txt)
        nodes.append(("Window", f"[... OVER (PARTITION BY {m.group(1).strip() if m else '<nada: 1 partição só!>'})]"))
    o = next((i for i in range(fe, len(S)) if S[i].u == "ORDER" and i + 1 < len(S) and S[i + 1].u == "BY"), None)
    lim = next((S[i + 1].v for i in range(fe, len(S)) if S[i].u == "LIMIT" and i + 1 < len(S)), None)
    if o is not None:
        oe = _scan0(S, o + 2, {"LIMIT", "OFFSET"} | _BLOCK_STOP)
        ob = detok(_sp(S[o + 2:oe])).strip()
        if lim:
            nodes.append(("TakeOrderedAndProject", f"(limit={lim}, orderBy=[{ob[:80]}])"))
            lim = None
        else:
            nodes.append(("Sort", ob[:80]))
    if lim:
        nodes.append(("GlobalLimit", lim))
    if nodes[-1][0] != "TakeOrderedAndProject":
        nodes.append(("Project", sel_txt[:110]))
    return nodes
