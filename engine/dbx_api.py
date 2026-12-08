# API JSON usada pela interface (chamada pelo worker).
import json, os, traceback, time
import dbx_data, dbx_nb, dbx_pipe
from dbx_base import *

def _j(o):
    return json.dumps(o, default=str, ensure_ascii=False)

def _err(e):
    return {"error": f"{getattr(e, 'pyname', type(e).__name__)}: {e}", "tb": traceback.format_exc()[-1500:]}

def init(fresh=True, state=None):
    t0 = time.time()
    if state:
        try:
            dbx_data.load_state(state)
            return _j({"ok": True, "restored": True, "secs": round(time.time() - t0, 2)})
        except Exception as e:
            fresh = True
            err = _err(e)
    dbx_data.boot(fresh=True)
    return _j({"ok": True, "restored": False, "secs": round(time.time() - t0, 2)})

def reset():
    dbx_data.boot(fresh=True)
    return _j({"ok": True})

def set_notebooks(js):
    dbx_nb.STATE["notebooks"] = json.loads(js)
    return "{}"

def cell(code, lang, nb):
    try:
        return _j(dbx_nb.run_cell(code, lang, nb))
    except Exception as e:
        return _j({"outputs": [{"t": "error", "ename": type(e).__name__, "msg": str(e), "where": ""}], "error": True})

def set_widget(nb, name, value):
    d = dbx_nb.STATE["widgets"].get(nb, {})
    if name in d:
        d[name]["value"] = value
    return _j(d)

def clear_ns(nb):
    dbx_nb.STATE["ns"].pop(nb, None)
    return "{}"

def job(job_js, prev_js=None, params_js=None):
    try:
        jb = json.loads(job_js)
        if params_js:
            jb["_params_override"] = json.loads(params_js)
        prev = json.loads(prev_js) if prev_js else None
        r = dbx_nb.run_job(jb, prev=prev)
        return _j(r)
    except Exception as e:
        return _j(dict(_err(e), state="FAILED", tasks=[]))

def pipeline(p_js, full_refresh=False, refresh=None):
    try:
        p = json.loads(p_js)
        dbx_nb.STATE.setdefault("pipelines", {})[p["name"]] = p
        r = dbx_pipe.run_pipeline(dbx_nb.STATE["spark"], p, full_refresh=bool(full_refresh), refresh=json.loads(refresh) if refresh else None)
        return _j(r)
    except Exception as e:
        return _j(dict(_err(e), state="FAILED", graph=[], events=[]))

def sync_pipelines(js):
    dbx_nb.STATE["pipelines"] = {p["name"]: p for p in json.loads(js)}
    return "{}"

def catalog():
    s = dbx_nb.STATE["spark"]
    c = s.cat
    out = []
    for cn in sorted(c.catalogs):
        cat = c.catalogs[cn]
        schemas = []
        for sn in sorted(cat.get("schemas", {})):
            if sn == "information_schema":
                continue
            pre = f"{cn}.{sn}."
            tabs = [{"name": t.fqn.split(".")[-1], "kind": t.kind, "fqn": t.fqn} for k, t in sorted(c.tables.items()) if k.startswith(pre)]
            vols = [{"name": v.split(".")[-1], "fqn": v, "type": c.volumes[v].get("type", "MANAGED")} for v in sorted(c.volumes) if v.startswith(pre)]
            fns = [{"name": f.split(".")[-1], "fqn": f} for f in sorted(c.functions) if f.startswith(pre)]
            schemas.append({"name": sn, "tables": tabs, "volumes": vols, "functions": fns, "owner": cat["schemas"][sn].get("owner"), "comment": cat["schemas"][sn].get("comment")})
        out.append({"name": cn, "owner": cat.get("owner"), "comment": cat.get("comment"), "schemas": schemas})
    return _j({"catalogs": out, "user": s.user, "current": [c.current_catalog, c.current_schema]})

def table(fqn):
    s = dbx_nb.STATE["spark"]
    try:
        m = s.cat.tables[fqn]
        info = {"fqn": fqn, "kind": m.kind, "owner": m.owner, "comment": m.comment, "location": getattr(m, "location", None),
                "provider": m.provider, "cols": [{"name": c[0], "type": c[1], "comment": c[2], "nullable": c[3] is not False, "mask": (m.masks.get(c[0].lower()) or [None])[0]} for c in m.cols],
                "partition": m.partition_cols, "cluster": m.cluster_cols, "props": m.props, "constraints": m.constraints,
                "row_filter": m.row_filter[0] if m.row_filter else None, "tags": getattr(m, "tags", {}), "view_sql": getattr(m, "view_sql", None) or getattr(m, "mv_sql", None),
                "files": len(m.files), "size": sum(f["size"] for f in m.files), "version": m.version if m.versions else None,
                "history": [{"version": v["version"], "timestamp": v["timestamp"], "user": v["user"], "operation": v["operation"], "params": v["params"], "metrics": v["metrics"]} for v in reversed(m.versions[-25:])],
                "grants": [list(g) for g in s.cat.grants if g[3] == fqn]}
        try:
            df = s.table(fqn).limit(25)
            from dbx_nb import table_output
            info["sample"] = table_output(df, 25)
        except Exception as e:
            info["sample_error"] = str(e)
        return _j(info)
    except Exception as e:
        return _j(_err(e))

def files(path):
    s = dbx_nb.STATE["spark"]
    try:
        fs = dbx_nb.fs_ls(s, path)
        return _j({"path": path, "items": [{"path": f.path, "name": f.name, "size": f.size, "dir": f.isDir()} for f in fs]})
    except Exception as e:
        return _j(_err(e))

def head(path):
    s = dbx_nb.STATE["spark"]
    try:
        return _j({"text": dbx_nb.STATE["dbutils"].fs.head(path, 20000)})
    except Exception as e:
        return _j(_err(e))

def put_file(path, text):
    s = dbx_nb.STATE["spark"]
    try:
        fs = dbx_nb.check_path_write(s, path)
        os.makedirs(os.path.dirname(fs), exist_ok=True)
        with open(fs, "w", encoding="utf-8") as fh:
            fh.write(text)
        return _j({"ok": True})
    except Exception as e:
        return _j(_err(e))

def set_user(u):
    s = dbx_nb.STATE["spark"]
    s.set_user(u)
    return _j({"user": s.user, "groups": s.groups})

def save():
    return dbx_data.save_state()

def sparkui():
    s = dbx_nb.STATE["spark"]
    return _j({"jobs": s.jobs[-40:], "streams": dbx_nb.streams_info(s), "conf": {k: v for k, v in s.conf.d.items()}})

def tick():
    s = dbx_nb.STATE["spark"]
    try:
        n = s.tick()
    except Exception:
        n = 0
    return _j({"n": n, "streams": dbx_nb.streams_info(s)})

def stop_streams():
    s = dbx_nb.STATE["spark"]
    for q in list(s.streams.active):
        q.stop()
    return "{}"

def check(code):
    """roda a verificação de um lab: o código define check() que retorna (ok, mensagem)."""
    s = dbx_nb.STATE["spark"]
    saved_user = s.user
    ns = dbx_nb.base_ns(s)
    try:
        s.set_user("igor@estudo.dev")
        exec(code, ns)
        r = ns["check"]()
        if isinstance(r, tuple):
            ok, msg = r
        else:
            ok, msg = bool(r), ""
        return _j({"ok": bool(ok), "msg": msg})
    except AssertionError as e:
        return _j({"ok": False, "msg": str(e) or "Ainda não está certo."})
    except Exception as e:
        return _j({"ok": False, "msg": f"{getattr(e, 'pyname', type(e).__name__)}: {e}"})
    finally:
        s.set_user(saved_user)

def complete(prefix, nb):
    """autocompletar simples: nomes do namespace, métodos e tabelas."""
    ns = dbx_nb.get_ns(nb)
    out = []
    if "." in prefix:
        base, _, part = prefix.rpartition(".")
        try:
            obj = eval(base, ns)
            out = [base + "." + n for n in dir(obj) if not n.startswith("_") and n.startswith(part)]
        except Exception:
            s = dbx_nb.STATE["spark"]
            out = [t for t in s.cat.tables if t.startswith(prefix.lower())]
    else:
        out = [n for n in ns if n.startswith(prefix) and not n.startswith("_")]
    return _j(out[:30])

def dump_db(path):
    """grava o SQLite em memória num arquivo para o worker salvar no IndexedDB."""
    return dbx_nb.STATE["spark"].db.dump(path)
