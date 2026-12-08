# Dados de exemplo determinísticos + inicialização do ambiente simulado.
import os, json, random, datetime, shutil, base64, types
from dbx_base import *

STAGING = "/sim/staging"
RAW = "/Volumes/main/default/raw"

def _w(path, text):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", encoding="utf-8") as fh:
        fh.write(text)

def _jl(rows):
    return "\n".join(json.dumps(r, ensure_ascii=False) for r in rows) + "\n"

CIDADES = [("São Paulo", "SP"), ("Rio de Janeiro", "RJ"), ("Belo Horizonte", "MG"), ("Curitiba", "PR"), ("Porto Alegre", "RS"),
           ("Salvador", "BA"), ("Recife", "PE"), ("Fortaleza", "CE"), ("Brasília", "DF"), ("Campinas", "SP")]
NOMES = ["Ana", "Bruno", "Carla", "Diego", "Elisa", "Fábio", "Gabriela", "Heitor", "Isabela", "João", "Karina", "Lucas", "Marina",
         "Nicolas", "Olívia", "Paulo", "Quésia", "Rafael", "Sofia", "Tiago", "Úrsula", "Vitor", "Wesley", "Yara", "Zeca"]
SOBRENOMES = ["Silva", "Souza", "Costa", "Oliveira", "Pereira", "Lima", "Ferreira", "Almeida", "Ribeiro", "Gomes"]
PRODUTOS = [(1, "Pão de fermentação natural", "Padaria", 18.9), (2, "Croissant", "Padaria", 9.5), (3, "Café especial 250g", "Mercearia", 39.9),
            (4, "Bolo de cenoura", "Confeitaria", 32.0), (5, "Brigadeiro gourmet", "Confeitaria", 4.5), (6, "Queijo minas", "Frios", 27.8),
            (7, "Presunto parma 100g", "Frios", 45.0), (8, "Suco de laranja 1L", "Bebidas", 12.0), (9, "Kombucha", "Bebidas", 15.5),
            (10, "Granola artesanal", "Mercearia", 22.4), (11, "Torta de limão", "Confeitaria", 58.0), (12, "Baguete", "Padaria", 8.0)]

def gen_files():
    rnd = random.Random(42)
    base = datetime.datetime(2025, 3, 1, 8, 0, 0)
    # clientes
    clientes = []
    for i in range(1, 41):
        c, uf = CIDADES[i % len(CIDADES)]
        nome = f"{NOMES[i % len(NOMES)]} {SOBRENOMES[(i * 7) % len(SOBRENOMES)]}"
        email = f"{nome.split()[0].lower().replace('á','a').replace('é','e').replace('í','i').replace('ó','o').replace('ú','u').replace('ô','o')}.{i}@exemplo.com"
        clientes.append([i, nome, email, c, uf, (base - datetime.timedelta(days=400 - i * 9)).strftime("%Y-%m-%d"), "ouro" if i % 7 == 0 else ("prata" if i % 3 == 0 else "bronze")])
    lines = ["id_cliente,nome,email,cidade,uf,data_cadastro,segmento"] + [",".join(str(x) for x in r) for r in clientes]
    _w(f"{RAW}/clientes/clientes.csv", "\n".join(lines) + "\n")
    _w(f"{RAW}/produtos/produtos.csv", "id_produto;nome;categoria;preco\n" + "\n".join(f"{a};{b};{c};{d}" for a, b, c, d in PRODUTOS) + "\n")
    # pedidos (JSON lines) em lotes
    pid = 1000
    lotes = []
    for b in range(5):
        rows = []
        for k in range(12 if b < 4 else 8):
            pid += 1
            ts = base + datetime.timedelta(days=b * 3, hours=k * 2, minutes=rnd.randint(0, 59))
            itens = []
            for _ in range(rnd.randint(1, 3)):
                p = PRODUTOS[rnd.randint(0, len(PRODUTOS) - 1)]
                itens.append({"id_produto": p[0], "qtd": rnd.randint(1, 4), "preco_unit": p[3]})
            r = {"id_pedido": pid, "id_cliente": rnd.randint(1, 40), "data_pedido": ts.strftime("%Y-%m-%dT%H:%M:%S"),
                 "status": rnd.choice(["PAGO", "PAGO", "PAGO", "ENVIADO", "CANCELADO"]), "canal": rnd.choice(["loja", "app", "site"]),
                 "valor_total": round(sum(i["qtd"] * i["preco_unit"] for i in itens), 2), "itens": itens}
            if b >= 2:
                r["cupom"] = rnd.choice([None, "BEMVINDO10", "FRETEGRATIS"])
            if b == 3 and k == 4:
                r["valor_total"] = "doze reais"
            rows.append(r)
        lotes.append(rows)
    for b, rows in enumerate(lotes):
        dest = f"{RAW}/pedidos" if b < 2 else f"{STAGING}/pedidos"
        _w(f"{dest}/pedidos_{b + 1:03d}.json", _jl(rows))
    # vendas CSV para COPY INTO
    for mth in range(1, 5):
        rows = ["id_venda,data_venda,id_produto,quantidade,valor"]
        for k in range(15):
            p = PRODUTOS[(mth * 5 + k) % len(PRODUTOS)]
            q = (k % 4) + 1
            rows.append(f"{mth * 100 + k},2025-{mth:02d}-{(k % 27) + 1:02d},{p[0]},{q},{round(q * p[3], 2)}")
        dest = f"{RAW}/vendas_csv" if mth <= 2 else f"{STAGING}/vendas_csv"
        _w(f"{dest}/vendas_2025_{mth:02d}.csv", "\n".join(rows) + "\n")
    # CDC de clientes
    cdc1 = []
    seq = 1
    for i in range(1, 9):
        c, uf = CIDADES[i % len(CIDADES)]
        cdc1.append({"id_cliente": i, "nome": f"{NOMES[i]} {SOBRENOMES[i % 10]}", "cidade": c, "uf": uf, "operacao": "INSERT", "seq": seq, "ts_evento": f"2025-04-01T10:{seq:02d}:00"})
        seq += 1
    cdc1 += [{"id_cliente": 2, "nome": f"{NOMES[2]} {SOBRENOMES[2]}", "cidade": "Recife", "uf": "PE", "operacao": "UPDATE", "seq": seq, "ts_evento": f"2025-04-01T11:{seq:02d}:00"},
             {"id_cliente": 5, "nome": None, "cidade": None, "uf": None, "operacao": "DELETE", "seq": seq + 1, "ts_evento": f"2025-04-01T11:{seq + 1:02d}:00"}]
    _w(f"{RAW}/cdc_clientes/cdc_001.json", _jl(cdc1))
    cdc2 = [{"id_cliente": 2, "nome": f"{NOMES[2]} {SOBRENOMES[2]}", "cidade": "Olinda", "uf": "PE", "operacao": "UPDATE", "seq": 20, "ts_evento": "2025-04-02T09:00:00"},
            {"id_cliente": 3, "nome": f"{NOMES[3]} {SOBRENOMES[3]}", "cidade": "Niterói", "uf": "RJ", "operacao": "UPDATE", "seq": 22, "ts_evento": "2025-04-02T09:05:00"},
            {"id_cliente": 3, "nome": f"{NOMES[3]} {SOBRENOMES[3]}", "cidade": "Rio de Janeiro", "uf": "RJ", "operacao": "UPDATE", "seq": 21, "ts_evento": "2025-04-02T09:03:00"},
            {"id_cliente": 9, "nome": "Igor Teste", "cidade": "Curitiba", "uf": "PR", "operacao": "INSERT", "seq": 23, "ts_evento": "2025-04-02T09:10:00"}]
    _w(f"{STAGING}/cdc_clientes/cdc_002.json", _jl(cdc2))
    # eventos aninhados (JSON multilinha)
    evs = []
    for i in range(1, 11):
        evs.append({"evento_id": f"ev-{i:03d}", "usuario": {"id": 100 + i, "nome": NOMES[i], "dispositivo": {"so": "iOS" if i % 2 else "Android", "versao": f"17.{i % 5}"}},
                    "tipo": ["view", "click", "add_to_cart", "purchase"][i % 4], "ts": f"2025-05-0{1 + i % 5}T1{i % 10}:00:00",
                    "tags": ["promo", "mobile"] if i % 3 == 0 else ["mobile"], "propriedades": {"pagina": f"/produto/{i % 12 + 1}", "tempo_ms": 1200 + i * 37}})
    _w(f"{RAW}/eventos/eventos.json", json.dumps(evs, ensure_ascii=False, indent=2) + "\n")
    # logs de texto
    log = []
    for i in range(30):
        lvl = ["INFO", "INFO", "WARN", "ERROR"][i % 4 if i % 5 else 0]
        log.append(f"2025-05-10 0{i % 10}:{i:02d}:00 {lvl} [{['api', 'worker', 'scheduler'][i % 3]}] " + {"INFO": f"requisição {i} concluída em {80 + i * 3}ms", "WARN": "latência alta detectada", "ERROR": f"falha ao conectar no banco (tentativa {i % 3 + 1})"}[lvl])
    _w(f"{RAW}/logs/app.log", "\n".join(log) + "\n")
    # JSON sujo
    sujo = ['{"id": 1, "valor": 10.5, "data": "2025-01-05"}', '{"id": 2, "valor": "abc", "data": "2025-01-06"}', '{"id": 3, "valor": 7.0, "data": "06/01/2025"}',
            '{"id": 4, "valor": 3.2, "data": "2025-01-07", "extra": "campo novo"}', '{id: 5, valor: 1}', '{"id": 6, "valor": null, "data": "2025-01-08"}',
            '{"id": 6, "valor": 9.9, "data": "2025-01-08"}', '{"id": 7, "valor": -4, "data": "2025-01-09"}']
    _w(f"{RAW}/sujos/registros.json", "\n".join(sujo) + "\n")
    # IoT para streaming (lotes)
    for b in range(4):
        rows = [{"sensor": f"s{(k % 4) + 1}", "temperatura": round(20 + rnd.random() * 15, 1), "umidade": rnd.randint(30, 90),
                 "ts": (datetime.datetime(2025, 6, 1, 12, 0) + datetime.timedelta(minutes=b * 10 + k)).strftime("%Y-%m-%dT%H:%M:%S")} for k in range(10)]
        dest = f"{RAW}/iot" if b == 0 else f"{STAGING}/iot"
        _w(f"{dest}/leituras_{b + 1:03d}.json", _jl(rows))
    # databricks-datasets
    _w("/databricks-datasets/README.md", "Datasets de exemplo (simulados localmente).\nretail-org/customers: clientes de varejo em CSV.\n")
    rows = ["customer_id,customer_name,state,city,units_purchased,loyalty_segment"]
    for i in range(1, 31):
        c, uf = CIDADES[i % 10]
        rows.append(f"{i},{NOMES[i % 25]} {SOBRENOMES[i % 10]},{uf},{c},{(i * 13) % 50},{i % 4}")
    _w("/databricks-datasets/retail-org/customers/customers.csv", "\n".join(rows) + "\n")
    for d in ("/Workspace/Users/igor@estudo.dev", "/tmp", "/cloud/s3/empresa-datalake/externo"):
        os.makedirs(d, exist_ok=True)

def build_catalog(spark, only_padaria=False):
    sql = spark.sql
    sql("CREATE CATALOG IF NOT EXISTS main COMMENT 'Catálogo principal do workspace'")
    sql("CREATE CATALOG IF NOT EXISTS samples COMMENT 'Dados de exemplo (somente leitura)'")
    sql("CREATE SCHEMA IF NOT EXISTS samples.padaria")
    sql("CREATE SCHEMA IF NOT EXISTS samples.nyctaxi")
    sql("CREATE VOLUME IF NOT EXISTS main.default.raw COMMENT 'Arquivos brutos para ingestão'")
    rnd = random.Random(7)
    fr = [(i, f"Padaria {['Aurora', 'Bom Grão', 'Trigo Dourado', 'Fermento', 'Massa Mãe'][i % 5]} {CIDADES[i % 10][0]}", CIDADES[i % 10][0], CIDADES[i % 10][1], "Brasil", 10 + i % 7) for i in range(1, 21)]
    spark.createDataFrame(fr, "id_franquia INT, nome STRING, cidade STRING, estado STRING, pais STRING, porte INT").write.saveAsTable("samples.padaria.franquias")
    cu = [(i, NOMES[i % 25], SOBRENOMES[i % 10], f"{NOMES[i % 25].lower()}{i}@email.com", CIDADES[i % 10][0], CIDADES[i % 10][1], ["M", "F"][i % 2]) for i in range(1, 61)]
    spark.createDataFrame(cu, "id_cliente INT, nome STRING, sobrenome STRING, email STRING, cidade STRING, estado STRING, genero STRING").write.saveAsTable("samples.padaria.clientes")
    tx = []
    for i in range(1, 401):
        p = PRODUTOS[rnd.randint(0, 11)]
        q = rnd.randint(1, 6)
        dt = datetime.datetime(2025, 1, 1) + datetime.timedelta(hours=rnd.randint(0, 24 * 120))
        tx.append((i, rnd.randint(1, 60), rnd.randint(1, 20), dt, p[1], q, p[3], round(q * p[3], 2), rnd.choice(["pix", "cartao", "dinheiro"])))
    spark.createDataFrame(tx, "id_transacao BIGINT, id_cliente INT, id_franquia INT, data_hora TIMESTAMP, produto STRING, quantidade INT, preco_unitario DOUBLE, valor_total DOUBLE, forma_pagamento STRING").write.saveAsTable("samples.padaria.vendas")
    rv = [(i, rnd.randint(1, 20), ["Ótimo pão, chegou quentinho!", "Demorou muito o atendimento.", "Croissant perfeito.", "Preço alto mas vale.", "Voltarei sempre!"][i % 5], datetime.date(2025, 2, 1 + i % 27)) for i in range(1, 41)]
    spark.createDataFrame(rv, "id_avaliacao INT, id_franquia INT, texto STRING, data_avaliacao DATE").write.saveAsTable("samples.padaria.avaliacoes")
    if only_padaria:
        return
    trips = []
    for i in range(500):
        pu = datetime.datetime(2016, 2, 1) + datetime.timedelta(minutes=rnd.randint(0, 60 * 24 * 28))
        dur = rnd.randint(3, 55)
        dist = round(dur * (0.15 + rnd.random() * 0.4), 2)
        trips.append((pu, pu + datetime.timedelta(minutes=dur), dist, round(2.5 + dist * 2.5 + rnd.random() * 3, 2), rnd.choice([10001, 10002, 10003, 10011, 10019, 10021, 10023]), rnd.choice([10001, 10003, 10016, 10022, 10028, 10036])))
    spark.createDataFrame(trips, "tpep_pickup_datetime TIMESTAMP, tpep_dropoff_datetime TIMESTAMP, trip_distance DOUBLE, fare_amount DOUBLE, pickup_zip INT, dropoff_zip INT").write.saveAsTable("samples.nyctaxi.trips")
    for t in spark.cat.tables.values():
        if t.fqn.startswith("samples."):
            t.comment = t.comment or "Tabela de exemplo"
    sql("GRANT USE CATALOG, USE SCHEMA, SELECT ON CATALOG samples TO `account users`")
    sql("GRANT USE CATALOG ON CATALOG main TO `account users`")
    sql("GRANT USE SCHEMA, CREATE TABLE ON SCHEMA main.default TO engenheiros")
    sql("GRANT READ VOLUME ON VOLUME main.default.raw TO engenheiros")
    spark.createDataFrame([(a, b, c, d) for a, b, c, d in PRODUTOS], "id_produto INT, nome STRING, categoria STRING, preco DOUBLE").write.mode("overwrite").parquet(f"{RAW}/parquet/produtos")

class Lab:
    """utilitários do simulador para os laboratórios (não existem no Databricks real)."""
    def __init__(self, spark):
        self._s = spark
    def chegar_arquivo(self, pasta="pedidos", n=1):
        """move o(s) próximo(s) arquivo(s) da fila simulada para o volume raw — simula chegada de dados novos."""
        src = f"{STAGING}/{pasta}"
        if not os.path.isdir(src) or not os.listdir(src):
            print(f"Não há mais arquivos pendentes para '{pasta}'.")
            return []
        moved = []
        for f in sorted(os.listdir(src))[:n]:
            os.makedirs(f"{RAW}/{pasta}", exist_ok=True)
            shutil.move(f"{src}/{f}", f"{RAW}/{pasta}/{f}")
            moved.append(f"{RAW}/{pasta}/{f}")
        for m in moved:
            print(f"Novo arquivo chegou: {m}")
        restantes = len(os.listdir(src))
        print(f"Pendentes em '{pasta}': {restantes}")
        return moved
    def pendentes(self):
        return {d: sorted(os.listdir(f"{STAGING}/{d}")) for d in sorted(os.listdir(STAGING))} if os.path.isdir(STAGING) else {}
    def avancar_relogio(self, horas):
        """adianta o relógio do simulador (útil para testar VACUUM e retenção)."""
        cur = float(self._s.conf.get("dbx.sim.clockOffsetHours", "0"))
        self._s.conf.set("dbx.sim.clockOffsetHours", str(cur + horas))
        print(f"Relógio adiantado em {horas}h (total: {cur + horas}h). Agora: {self._s.now_iso()}")
    def como(self, usuario):
        """troca o usuário atual (igor, ana, joao, etl-sp) para testar permissões."""
        u = usuario if "@" in usuario else f"{usuario}@estudo.dev"
        self._s.set_user(u)
        print(f"Agora executando como {u} (grupos: {', '.join(self._s.groups)})")
    def help(self):
        print("lab.chegar_arquivo('pedidos'|'vendas_csv'|'cdc_clientes'|'iot'), lab.pendentes(), lab.avancar_relogio(horas), lab.como('ana')")

def boot(fresh=True):
    import dbx_df, dbx_nb, dbx_funcs
    for d in ("/Volumes", "/sim", "/databricks-datasets", "/pipelines", "/tmp/checkpoints", "/cloud", "/Workspace"):
        if fresh:
            shutil.rmtree(d, ignore_errors=True)
    spark = dbx_df.SparkSession()
    spark.set_user("igor@estudo.dev")
    dbx_nb.STATE.update({"spark": spark, "ns": {}, "widgets": {}, "job": None, "cell": 0, "nb": None, "exit": None, "redact": set()})
    dbx_nb.STATE.setdefault("notebooks", {})
    dbx_nb.STATE.setdefault("pipelines", {})
    dbx_nb.STATE["dbutils"] = dbx_nb.DBUtils(spark)
    dbx_nb.install_modules(spark)
    if fresh:
        gen_files()
        build_catalog(spark)
        spark.jobs.clear()
    dbx_nb.STATE["lab"] = Lab(spark)
    _patch_ns()
    return spark

def _patch_ns():
    import dbx_nb
    orig = dbx_nb.base_ns
    if getattr(orig, "_patched", False):
        return
    def base_ns(sess):
        ns = orig(sess)
        ns["lab"] = dbx_nb.STATE["lab"]
        return ns
    base_ns._patched = True
    dbx_nb.base_ns = base_ns

# ---------------------------------------------------------------- persistência
FS_ROOTS = ("/Volumes", "/sim", "/pipelines", "/tmp/checkpoints", "/tmp/display", "/tmp/dbx", "/cloud", "/Workspace", "/databricks-datasets")

def dump_fs():
    out = {}
    for r in FS_ROOTS:
        for root, dirs, files in os.walk(r):
            if not files and not dirs:
                out[root + "/"] = None
            for f in files:
                p = os.path.join(root, f)
                try:
                    with open(p, "rb") as fh:
                        b = fh.read()
                    if len(b) > 2_000_000:
                        continue
                    try:
                        out[p] = b.decode("utf-8")
                    except UnicodeDecodeError:
                        out[p] = "b64:" + base64.b64encode(b).decode()
                except OSError:
                    pass
    return out

def load_fs(d):
    for r in FS_ROOTS:
        shutil.rmtree(r, ignore_errors=True)
    for p, v in d.items():
        if v is None:
            os.makedirs(p, exist_ok=True)
            continue
        os.makedirs(os.path.dirname(p), exist_ok=True)
        if v.startswith("b64:"):
            with open(p, "wb") as fh:
                fh.write(base64.b64decode(v[4:]))
        else:
            with open(p, "w", encoding="utf-8") as fh:
                fh.write(v)

def save_state():
    import dbx_nb
    s = dbx_nb.STATE["spark"]
    return json.dumps({"v": 1, "cat": s.cat.to_state(), "conf": s.conf.d, "user": s.user, "widgets": dbx_nb.STATE["widgets"],
                       "pipelines": dbx_nb.STATE.get("pipelines", {}), "jobs_ui": s.jobs[-30:], "fs": dump_fs()}, default=str)

def load_state(txt):
    import dbx_nb
    d = json.loads(txt)
    s = boot(fresh=False)
    load_fs(d["fs"])
    s.cat.load_state(d["cat"])
    s.conf.d.update(d["conf"])
    s.set_user(d.get("user", "igor@estudo.dev"))
    dbx_nb.STATE["widgets"] = d.get("widgets", {})
    dbx_nb.STATE["pipelines"] = d.get("pipelines", {})
    s.jobs[:] = d.get("jobs_ui", [])
    _migrar_padaria(s)
    return s

def _migrar_padaria(s):
    # ambientes salvos antes da tradução têm samples.bakehouse e não têm samples.padaria
    try:
        s.table("samples.padaria.vendas").columns
        return
    except Exception:
        pass
    try:
        s.sql("DROP SCHEMA IF EXISTS samples.bakehouse CASCADE")
    except Exception:
        pass
    u = s.user
    s.set_user("igor@estudo.dev")
    try:
        for t in ("vendas", "franquias", "clientes", "avaliacoes"):
            try:
                s.sql(f"DROP TABLE IF EXISTS samples.padaria.{t}")
            except Exception:
                pass
        build_catalog(s, only_padaria=True)
    finally:
        s.set_user(u)
