# Funções Spark SQL registradas no SQLite (escalares e de agregação).
import re, json, datetime, hashlib, math, random, uuid, calendar, statistics

STATE = {"user": "igor@estudo.dev", "groups": ["admins", "engenheiros"], "now": None}

def _today():
    return datetime.date.today()

def _now():
    return datetime.datetime.now().replace(microsecond=0)

def _d(v):
    if v is None:
        return None
    if isinstance(v, (int, float)):
        return None
    s = str(v).strip()
    try:
        return datetime.date.fromisoformat(s[:10])
    except Exception:
        return None

def _ts(v):
    if v is None:
        return None
    s = str(v).strip().replace("T", " ")
    for fmt in ("%Y-%m-%d %H:%M:%S.%f", "%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M", "%Y-%m-%d"):
        try:
            return datetime.datetime.strptime(s[:26], fmt)
        except Exception:
            pass
    return None

JFMT = [("yyyy", "%Y"), ("yy", "%y"), ("MMMM", "%B"), ("MMM", "%b"), ("MM", "%m"), ("M", "%-m"),
        ("dd", "%d"), ("d", "%-d"), ("HH", "%H"), ("H", "%-H"), ("hh", "%I"), ("mm", "%M"), ("ss", "%S"),
        ("SSS", "%f3"), ("a", "%p"), ("EEEE", "%A"), ("EEE", "%a"), ("E", "%a")]

def _java_to_py(fmt):
    out, i = "", 0
    while i < len(fmt):
        if fmt[i] == "'":
            j = fmt.find("'", i + 1)
            j = len(fmt) if j < 0 else j
            out += fmt[i + 1:j]
            i = j + 1
            continue
        for jf, pf in JFMT:
            if fmt.startswith(jf, i):
                out += pf
                i += len(jf)
                break
        else:
            out += fmt[i].replace("%", "%%")
            i += 1
    return out

def _strf(dt, fmt):
    pf = _java_to_py(fmt)
    s = ""
    i = 0
    while i < len(pf):
        if pf[i] == "%" and i + 1 < len(pf):
            if pf[i + 1] == "-":
                code = pf[i + 2]
                s += str(int(dt.strftime("%" + code)))
                i += 3
                continue
            if pf[i + 1:i + 3] == "f3":
                s += f"{getattr(dt, 'microsecond', 0) // 1000:03d}"
                i += 3
                continue
            s += dt.strftime(pf[i:i + 2])
            i += 2
        else:
            s += pf[i]
            i += 1
    return s

def _parse_with(s, fmt):
    pf = _java_to_py(fmt).replace("%-", "%")
    try:
        return datetime.datetime.strptime(str(s), pf)
    except Exception:
        return None

def to_date(s, fmt=None):
    if s is None:
        return None
    if fmt:
        dt = _parse_with(s, fmt)
        return dt.date().isoformat() if dt else None
    t = _ts(s)
    return t.date().isoformat() if t else None

def to_timestamp(s, fmt=None):
    if s is None:
        return None
    if isinstance(s, (int, float)):
        return datetime.datetime.utcfromtimestamp(s).strftime("%Y-%m-%d %H:%M:%S")
    if fmt:
        dt = _parse_with(s, fmt)
    else:
        dt = _ts(s)
    return dt.strftime("%Y-%m-%d %H:%M:%S") if dt else None

def date_format(s, fmt):
    t = _ts(s)
    if t is None or fmt is None:
        return None
    return _strf(t, fmt)

def _part(fn):
    def f(s):
        t = _ts(s)
        return None if t is None else fn(t)
    return f

def date_add(s, n):
    d = _d(s)
    return None if d is None or n is None else (d + datetime.timedelta(days=int(n))).isoformat()

def date_sub(s, n):
    return date_add(s, -int(n)) if n is not None else None

def datediff(a, b):
    x, y = _d(a), _d(b)
    return None if x is None or y is None else (x - y).days

def add_months(s, n):
    d = _d(s)
    if d is None or n is None:
        return None
    m = d.month - 1 + int(n)
    y = d.year + m // 12
    m = m % 12 + 1
    day = min(d.day, calendar.monthrange(y, m)[1])
    return datetime.date(y, m, day).isoformat()

def months_between(a, b, *r):
    x, y = _ts(a), _ts(b)
    if x is None or y is None:
        return None
    return round((x.year - y.year) * 12 + (x.month - y.month) + (x.day - y.day) / 31.0, 8)

def last_day(s):
    d = _d(s)
    return None if d is None else d.replace(day=calendar.monthrange(d.year, d.month)[1]).isoformat()

def date_trunc(unit, s):
    t = _ts(s)
    if t is None or unit is None:
        return None
    u = unit.lower()
    if u in ("year", "yyyy", "yy"):
        t = t.replace(month=1, day=1, hour=0, minute=0, second=0)
    elif u in ("quarter",):
        t = t.replace(month=(t.month - 1) // 3 * 3 + 1, day=1, hour=0, minute=0, second=0)
    elif u in ("month", "mon", "mm"):
        t = t.replace(day=1, hour=0, minute=0, second=0)
    elif u == "week":
        t = (t - datetime.timedelta(days=t.weekday())).replace(hour=0, minute=0, second=0)
    elif u in ("day", "dd"):
        t = t.replace(hour=0, minute=0, second=0)
    elif u == "hour":
        t = t.replace(minute=0, second=0)
    elif u == "minute":
        t = t.replace(second=0)
    return t.strftime("%Y-%m-%d %H:%M:%S")

def trunc(s, unit):
    r = date_trunc(unit, s)
    return r[:10] if r else None

def unix_timestamp(s=None, fmt=None):
    t = _now() if s is None else (_parse_with(s, fmt) if fmt else _ts(s))
    return None if t is None else int(calendar.timegm(t.timetuple()))

def from_unixtime(n, fmt="yyyy-MM-dd HH:mm:ss"):
    if n is None:
        return None
    return _strf(datetime.datetime.utcfromtimestamp(int(n)), fmt)

def _jl(v):
    if v is None:
        return None
    if isinstance(v, str):
        try:
            x = json.loads(v)
            return x if isinstance(x, list) else None
        except Exception:
            return None
    return None

def _jd(v):
    return json.dumps(v, ensure_ascii=False)

def split(s, pat, limit=-1):
    if s is None:
        return None
    parts = re.split(pat, s) if limit is None or limit <= 0 else re.split(pat, s, maxsplit=int(limit) - 1)
    return _jd(parts)

def split_part(s, d, n):
    if s is None:
        return None
    p = s.split(d)
    n = int(n)
    try:
        return p[n - 1] if n > 0 else p[n]
    except IndexError:
        return ""

def array(*a):
    return _jd(list(a))

def array_contains(a, v):
    l = _jl(a)
    return None if l is None else int(v in l)

def array_distinct(a):
    l = _jl(a)
    if l is None:
        return None
    out = []
    for x in l:
        if x not in out:
            out.append(x)
    return _jd(out)

def array_join(a, d, nr=None):
    l = _jl(a)
    return None if l is None else d.join(str(x) if x is not None else (nr or "") for x in l if x is not None or nr is not None)

def array_sort(a):
    l = _jl(a)
    return None if l is None else _jd(sorted(l, key=lambda x: (x is None, x)))

def size(a):
    l = _jl(a)
    if l is None:
        try:
            d = json.loads(a)
            return len(d)
        except Exception:
            return -1
    return len(l)

def element_at(a, i):
    l = _jl(a)
    if l is None:
        try:
            d = json.loads(a)
            v = d.get(str(i)) if isinstance(d, dict) else None
            return v if not isinstance(v, (list, dict)) else _jd(v)
        except Exception:
            return None
    i = int(i)
    try:
        v = l[i - 1] if i > 0 else l[i]
    except IndexError:
        return None
    return v if not isinstance(v, (list, dict)) else _jd(v)

def array_union(a, b):
    l1, l2 = _jl(a) or [], _jl(b) or []
    out = []
    for x in l1 + l2:
        if x not in out:
            out.append(x)
    return _jd(out)

def named_struct(*a):
    return _jd({a[i]: a[i + 1] for i in range(0, len(a) - 1, 2)})

def get_json_object(j, path):
    if j is None:
        return None
    try:
        o = json.loads(j)
    except Exception:
        return None
    for part in re.findall(r"\.([A-Za-z_][\w]*)|\[(\d+)\]", path or "$"):
        k, idx = part
        try:
            o = o[k] if k else o[int(idx)]
        except Exception:
            return None
    if isinstance(o, (dict, list)):
        return _jd(o)
    if isinstance(o, bool):
        return "true" if o else "false"
    return None if o is None else str(o)

def regexp_replace(s, p, r):
    if s is None:
        return None
    r2 = re.sub(r"\$(\d)", r"\\\1", r or "")
    return re.sub(p, r2, s)

def regexp_extract(s, p, idx=1):
    if s is None:
        return None
    m = re.search(p, s)
    if not m:
        return ""
    try:
        return m.group(int(idx)) or ""
    except IndexError:
        return ""

def regexp(p, s):
    if s is None or p is None:
        return None
    return int(re.search(p, str(s)) is not None)

def initcap(s):
    return None if s is None else " ".join(w[:1].upper() + w[1:].lower() for w in s.split(" "))

def lpad(s, n, p=" "):
    if s is None:
        return None
    s, n = str(s), int(n)
    if len(s) >= n:
        return s[:n]
    pad = (p * n)[: n - len(s)] if p else ""
    return pad + s

def rpad(s, n, p=" "):
    if s is None:
        return None
    s, n = str(s), int(n)
    if len(s) >= n:
        return s[:n]
    return s + ((p * n)[: n - len(s)] if p else "")

def concat_ws(sep, *a):
    out = []
    for x in a:
        if x is None:
            continue
        l = _jl(x) if isinstance(x, str) and x.startswith("[") else None
        if l is not None:
            out.extend(str(i) for i in l if i is not None)
        else:
            out.append(_s(x))
    return (sep or "").join(out)

def _s(x):
    if isinstance(x, float) and x == int(x):
        return f"{x}"
    return str(x)

def spark_concat(*a):
    if any(x is None for x in a):
        return None
    return "".join(_s(x) for x in a)

def nvl(a, b):
    return b if a is None else a

def nvl2(a, b, c):
    return c if a is None else b

def greatest(*a):
    v = [x for x in a if x is not None]
    return max(v) if v else None

def least(*a):
    v = [x for x in a if x is not None]
    return min(v) if v else None

def sha2(s, bits=256):
    if s is None:
        return None
    alg = {224: "sha224", 256: "sha256", 384: "sha384", 512: "sha512", 0: "sha256"}.get(int(bits), "sha256")
    return hashlib.new(alg, str(s).encode()).hexdigest()

def md5(s):
    return None if s is None else hashlib.md5(str(s).encode()).hexdigest()

def sha1(s):
    return None if s is None else hashlib.sha1(str(s).encode()).hexdigest()

def xxhash(*a):
    h = hashlib.md5(json.dumps(a, default=str).encode()).hexdigest()
    v = int(h[:8], 16)
    return v - (1 << 32) if v >= (1 << 31) else v

def spark_round(x, d=0):
    if x is None:
        return None
    d = int(d)
    q = 10 ** d
    v = math.floor(abs(x) * q + 0.5) / q
    v = v if x >= 0 else -v
    return v if d > 0 or isinstance(x, float) else int(v)

def bround(x, d=0):
    return None if x is None else round(x, int(d))

def ceil(x):
    return None if x is None else math.ceil(x)

def floor(x):
    return None if x is None else math.floor(x)

def fn1(f):
    def g(x):
        try:
            return None if x is None else f(x)
        except Exception:
            return None
    return g

def spark_pow(a, b):
    return None if a is None or b is None else float(a) ** float(b)

def spark_log(a, b=None):
    try:
        if b is None:
            return math.log(a)
        return math.log(b, a)
    except Exception:
        return None

def current_user():
    return STATE["user"]

def is_member(g):
    return int(g in STATE["groups"])

def spark_now():
    return _now().strftime("%Y-%m-%d %H:%M:%S")

def spark_today():
    return _today().isoformat()

def spark_uuid():
    return str(uuid.uuid4())

def spark_rand(seed=None):
    return random.random()

def try_divide(a, b):
    if a is None or b in (None, 0):
        return None
    return a / b

def to_json(v):
    return v

def from_json_raw(v):
    return v

def translate(s, a, b):
    if s is None:
        return None
    tbl = {ord(c): (b[i] if i < len(b) else None) for i, c in enumerate(a)}
    return s.translate(tbl)

def spark_reverse(s):
    if s is None:
        return None
    l = _jl(s) if s.startswith("[") else None
    return _jd(l[::-1]) if l is not None else s[::-1]

def spark_repeat(s, n):
    return None if s is None else str(s) * int(n)

def format_number(x, d):
    if x is None:
        return None
    return f"{x:,.{int(d)}f}"

def spark_locate(sub, s, pos=1):
    if s is None or sub is None:
        return None
    return s.find(sub, int(pos) - 1) + 1

def left(s, n):
    return None if s is None else str(s)[: int(n)]

def right(s, n):
    return None if s is None else (str(s)[-int(n):] if int(n) > 0 else "")

def startswith(s, p):
    return None if s is None or p is None else int(str(s).startswith(p))

def endswith(s, p):
    return None if s is None or p is None else int(str(s).endswith(p))

def contains(s, p):
    return None if s is None or p is None else int(p in str(s))

def ilike(s, p):
    if s is None or p is None:
        return None
    rx = "^" + re.escape(p).replace("%", ".*").replace("_", ".") + "$"
    rx = rx.replace("\\%", ".*").replace("\\_", ".")
    return int(re.match(rx, s, re.I | re.S) is not None)

def spark_bool(x):
    if x is None:
        return None
    if isinstance(x, str):
        return {"true": 1, "false": 0, "t": 1, "f": 0, "yes": 1, "no": 0, "1": 1, "0": 0}.get(x.strip().lower())
    return int(bool(x))

def spark_int(x):
    if x is None:
        return None
    try:
        return int(float(x)) if not isinstance(x, str) else int(float(x.strip()))
    except Exception:
        return None

def spark_double(x):
    if x is None:
        return None
    try:
        return float(x)
    except Exception:
        return None

def spark_string(x):
    if x is None:
        return None
    if isinstance(x, float):
        return _s(x) if x != int(x) else f"{x}"
    return str(x)

def raise_error(msg):
    raise Exception(f"[USER_RAISED_EXCEPTION] {msg}")

def assert_true(c, msg=None):
    if not c:
        raise Exception(msg or "'false' is not true!")
    return None

def mask_fn(s, up="X", lo="x", dig="n", oth=None):
    if s is None:
        return None
    out = ""
    for ch in str(s):
        if ch.isupper():
            out += up if up is not None else ch
        elif ch.islower():
            out += lo if lo is not None else ch
        elif ch.isdigit():
            out += dig if dig is not None else ch
        else:
            out += oth if oth is not None else ch
    return out

SCALARS = {
    "to_date": [1, 2], "to_timestamp": [1, 2], "date_format": [2],
    "year": [1], "month": [1], "day": [1], "dayofmonth": [1], "dayofweek": [1], "dayofyear": [1],
    "hour": [1], "minute": [1], "second": [1], "quarter": [1], "weekofyear": [1],
    "date_add": [2], "date_sub": [2], "datediff": [2], "add_months": [2], "months_between": [2, 3],
    "last_day": [1], "date_trunc": [2], "trunc": [2], "unix_timestamp": [0, 1, 2], "from_unixtime": [1, 2],
    "split": [2, 3], "split_part": [3], "array": list(range(0, 9)), "array_contains": [2], "array_distinct": [1],
    "array_join": [2, 3], "array_sort": [1], "sort_array": [1], "size": [1], "cardinality": [1], "element_at": [2],
    "array_union": [2], "named_struct": [2, 4, 6, 8, 10], "struct": list(range(1, 9)),
    "get_json_object": [2], "regexp_replace": [3], "regexp_extract": [2, 3], "regexp": [2], "rlike_fn": [2],
    "initcap": [1], "lpad": [2, 3], "rpad": [2, 3], "concat_ws": list(range(1, 12)), "spark_concat": list(range(1, 12)),
    "nvl": [2], "nvl2": [3], "greatest": list(range(1, 9)), "least": list(range(1, 9)),
    "sha2": [2], "sha1": [1], "sha": [1], "md5": [1], "hash": list(range(1, 6)), "xxhash64": list(range(1, 6)),
    "spark_round": [1, 2], "bround": [1, 2], "ceil": [1], "ceiling": [1], "floor": [1], "sqrt": [1], "exp": [1],
    "ln": [1], "log10": [1], "log2": [1], "log": [1, 2], "pow": [2], "power": [2], "signum": [1], "sign": [1],
    "current_user": [0], "spark_current_user": [0], "session_user": [0], "is_member": [1], "is_account_group_member": [1],
    "spark_now": [0], "spark_today": [0], "uuid": [0], "rand": [0, 1], "randn": [0, 1], "try_divide": [2],
    "to_json": [1], "from_json_raw": [1, 2], "translate": [3], "reverse": [1], "repeat": [2],
    "format_number": [2], "locate": [2, 3], "position": [2, 3], "left": [2], "right": [2],
    "startswith": [2], "endswith": [2], "contains": [2], "ilike_fn": [2], "char_length": [1], "character_length": [1],
    "spark_bool": [1], "spark_int": [1], "spark_double": [1], "spark_string": [1],
    "raise_error": [1], "assert_true": [1, 2], "mask": [1, 2, 3, 4, 5], "monotonically_increasing_id": [0],
    "current_catalog": [0], "current_schema": [0], "current_database": [0], "current_version": [0],
    "input_file_name": [0], "spark_partition_id": [0], "typeof_spark": [1], "ascii": [1], "base64": [1],
    "isnan": [1], "nanvl": [2], "array_size": [1], "array_max": [1], "array_min": [1], "flatten": [1],
    "array_intersect": [2], "array_except": [2], "regexp_count": [2], "format_string": list(range(1, 10)), "printf": list(range(1, 10)), "sequence": [2, 3],
    "spark_date_part": [2], "spark_tsdiff": [3], "spark_tsadd": [3], "make_date": [3], "next_day": [2], "dayname": [1],
    "try_to_number": [1, 2], "to_number": [1, 2], "mod": [2], "pmod": [2],
    "slice": [3], "arrays_zip": [2], "map_keys": [1], "map_values": [1], "array_position": [2], "array_remove": [2],
}


_UNITS = {"YEAR": "year", "YEARS": "year", "YYYY": "year", "Y": "year", "MONTH": "month", "MONTHS": "month", "MON": "month", "MM": "month",
          "DAY": "day", "DAYS": "day", "D": "day", "DD": "day", "HOUR": "hour", "HOURS": "hour", "H": "hour", "MINUTE": "minute", "MINUTES": "minute",
          "SECOND": "second", "SECONDS": "second", "S": "second", "WEEK": "week", "WEEKS": "week", "W": "week", "QUARTER": "quarter", "QUARTERS": "quarter",
          "DAYOFWEEK": "dow", "DOW": "dow", "DAYOFYEAR": "doy", "DOY": "doy"}

def spark_date_part(unit, v):
    t = _ts(v)
    if t is None or unit is None:
        return None
    u = _UNITS.get(str(unit).upper(), str(unit).lower())
    return {"year": t.year, "month": t.month, "day": t.day, "hour": t.hour, "minute": t.minute, "second": t.second,
            "week": t.isocalendar()[1], "quarter": (t.month - 1) // 3 + 1, "dow": _wd(t), "doy": t.timetuple().tm_yday}.get(u)

def spark_tsdiff(unit, a, b):
    x, y = _ts(a), _ts(b)
    if x is None or y is None:
        return None
    u = _UNITS.get(str(unit).upper(), "day")
    if u in ("year", "month", "quarter"):
        m = (y.year - x.year) * 12 + (y.month - x.month)
        if (y.day, y.hour, y.minute, y.second) < (x.day, x.hour, x.minute, x.second) and m > 0:
            m -= 1
        return m // 12 if u == "year" else (m // 3 if u == "quarter" else m)
    sec = (y - x).total_seconds()
    return int(sec // {"week": 604800, "day": 86400, "hour": 3600, "minute": 60}.get(u, 1))

def spark_tsadd(unit, n, v):
    t = _ts(v)
    if t is None or n is None:
        return None
    u = _UNITS.get(str(unit).upper(), "day")
    if u in ("year", "month", "quarter"):
        k = int(n) * {"year": 12, "month": 1, "quarter": 3}[u]
        y, m = divmod(t.month - 1 + k, 12)
        t = t.replace(year=t.year + y, month=m + 1, day=min(t.day, calendar.monthrange(t.year + y, m + 1)[1]))
    else:
        t = t + datetime.timedelta(seconds=int(n) * {"week": 604800, "day": 86400, "hour": 3600, "minute": 60}.get(u, 1))
    if len(str(v).strip()) == 10 and u in ("year", "month", "quarter", "week", "day"):
        return t.date().isoformat()
    return t.isoformat(" ")

def make_date(y, m, d):
    try:
        return datetime.date(int(y), int(m), int(d)).isoformat()
    except Exception:
        return None

_DOW = ["MO", "TU", "WE", "TH", "FR", "SA", "SU"]

def next_day(v, dow):
    d = _d(v)
    if d is None or dow is None:
        return None
    k = next((n for n, x in enumerate(_DOW) if str(dow).upper().startswith(x)), None)
    if k is None:
        return None
    delta = (k - d.weekday()) % 7 or 7
    return (d + datetime.timedelta(days=delta)).isoformat()

def try_to_number(v, fmt=None):
    if v is None:
        return None
    s = str(v).strip().replace(",", "").replace("$", "").replace("R", "")
    try:
        f = float(s)
    except ValueError:
        return None
    return int(f) if f == int(f) and "." not in s else f

def typeof_spark(x):
    if x is None:
        return "void"
    if isinstance(x, bool):
        return "boolean"
    if isinstance(x, int):
        return "int" if -2**31 <= x < 2**31 else "bigint"
    if isinstance(x, float):
        return "double"
    s = str(x)
    if s[:1] in "[{":
        return "array<string>" if s[:1] == "[" else "struct"
    if re.fullmatch(r"\d{4}-\d{2}-\d{2}", s):
        return "date"
    if re.fullmatch(r"\d{4}-\d{2}-\d{2}[ T]\d{2}:\d{2}:\d{2}(\.\d+)?", s):
        return "timestamp"
    return "string"

def _corr_final(st, kind):
    l = [p for p in (json.loads(st) if st else []) if p[0] is not None and p[1] is not None]
    n = len(l)
    if n < 2:
        return None
    mx = sum(float(a) for a, _ in l) / n
    my = sum(float(b) for _, b in l) / n
    cov = sum((float(a) - mx) * (float(b) - my) for a, b in l)
    if kind == "corr":
        sx = math.sqrt(sum((float(a) - mx) ** 2 for a, _ in l))
        sy = math.sqrt(sum((float(b) - my) ** 2 for _, b in l))
        return None if sx == 0 or sy == 0 else cov / (sx * sy)
    return cov / (n if kind == "pop" else n - 1)

def _pairs(st, a, b):
    l = json.loads(st) if st else []
    l.append([a, b])
    return json.dumps(l)

def array_intersect(a, b):
    l1, l2 = _jl(a), _jl(b)
    if l1 is None or l2 is None:
        return None
    out = []
    for x in l1:
        if x in l2 and x not in out:
            out.append(x)
    return _jd(out)

def array_except(a, b):
    l1, l2 = _jl(a), _jl(b)
    if l1 is None or l2 is None:
        return None
    out = []
    for x in l1:
        if x not in l2 and x not in out:
            out.append(x)
    return _jd(out)

def regexp_count(s, p):
    if s is None or p is None:
        return None
    return len(re.findall(_jre(p), str(s)))

def _jre(p):
    return str(p)

def format_string(fmt, *a):
    if fmt is None:
        return None
    try:
        return str(fmt) % tuple(a)
    except Exception:
        return None

def sequence(a, b, step=None):
    if a is None or b is None:
        return None
    da, db = _d(a) if isinstance(a, str) else None, _d(b) if isinstance(b, str) else None
    if da is not None and db is not None:
        st = int(step) if step is not None else (1 if db >= da else -1)
        out, cur = [], da
        while (cur <= db if st > 0 else cur >= db) and len(out) < 100000:
            out.append(cur.isoformat())
            cur += datetime.timedelta(days=st)
        return _jd(out)
    a, b = int(a), int(b)
    st = int(step) if step is not None else (1 if b >= a else -1)
    return _jd(list(range(a, b + (1 if st > 0 else -1), st)))

_mono = [0]

def monotonically_increasing_id():
    _mono[0] += 1
    return _mono[0] - 1

def _wd(t):
    return (t.isoweekday() % 7) + 1

def _aj(f):
    def g(a, *r):
        l = _jl(a)
        return None if l is None else f(l, *r)
    return g

def impl(name):
    m = {
        "to_date": to_date, "to_timestamp": to_timestamp, "date_format": date_format,
        "year": _part(lambda t: t.year), "month": _part(lambda t: t.month), "day": _part(lambda t: t.day),
        "dayofmonth": _part(lambda t: t.day), "dayofweek": _part(_wd), "dayofyear": _part(lambda t: t.timetuple().tm_yday),
        "hour": _part(lambda t: t.hour), "minute": _part(lambda t: t.minute), "second": _part(lambda t: t.second),
        "quarter": _part(lambda t: (t.month - 1) // 3 + 1), "weekofyear": _part(lambda t: t.isocalendar()[1]),
        "date_add": date_add, "date_sub": date_sub, "datediff": datediff, "add_months": add_months,
        "months_between": months_between, "last_day": last_day, "date_trunc": date_trunc, "trunc": trunc,
        "unix_timestamp": unix_timestamp, "from_unixtime": from_unixtime,
        "split": split, "split_part": split_part, "array": array, "array_contains": array_contains,
        "array_distinct": array_distinct, "array_join": array_join, "array_sort": array_sort, "sort_array": array_sort,
        "size": size, "cardinality": size, "array_size": size, "element_at": element_at, "array_union": array_union,
        "named_struct": named_struct, "struct": lambda *a: _jd({f"col{i+1}": v for i, v in enumerate(a)}),
        "get_json_object": get_json_object, "regexp_replace": regexp_replace, "regexp_extract": regexp_extract,
        "regexp": regexp, "rlike_fn": lambda s, p: regexp(p, s), "initcap": initcap, "lpad": lpad, "rpad": rpad,
        "concat_ws": concat_ws, "spark_concat": spark_concat, "nvl": nvl, "nvl2": nvl2,
        "greatest": greatest, "least": least, "sha2": sha2, "sha1": sha1, "sha": sha1, "md5": md5,
        "hash": xxhash, "xxhash64": xxhash, "spark_round": spark_round, "bround": bround, "ceil": ceil,
        "ceiling": ceil, "floor": floor, "sqrt": fn1(math.sqrt), "exp": fn1(math.exp), "ln": fn1(math.log),
        "log10": fn1(math.log10), "log2": fn1(math.log2), "log": spark_log, "pow": spark_pow, "power": spark_pow,
        "signum": fn1(lambda x: float((x > 0) - (x < 0))), "sign": fn1(lambda x: float((x > 0) - (x < 0))),
        "current_user": current_user, "spark_current_user": current_user, "session_user": current_user,
        "is_member": is_member, "is_account_group_member": is_member, "spark_now": spark_now, "spark_today": spark_today,
        "uuid": spark_uuid, "rand": spark_rand, "randn": lambda s=None: random.gauss(0, 1), "try_divide": try_divide,
        "to_json": to_json, "from_json_raw": lambda v, s=None: v, "translate": translate, "reverse": spark_reverse,
        "repeat": spark_repeat, "format_number": format_number, "locate": spark_locate,
        "position": spark_locate, "left": left, "right": right, "startswith": startswith, "endswith": endswith,
        "contains": contains, "ilike_fn": ilike, "char_length": fn1(lambda s: len(str(s))),
        "character_length": fn1(lambda s: len(str(s))), "spark_bool": spark_bool, "spark_int": spark_int,
        "spark_double": spark_double, "spark_string": spark_string, "raise_error": raise_error,
        "assert_true": assert_true, "mask": mask_fn, "monotonically_increasing_id": monotonically_increasing_id,
        "current_catalog": lambda: STATE.get("catalog", "main"), "current_schema": lambda: STATE.get("schema", "default"),
        "current_database": lambda: STATE.get("schema", "default"), "current_version": lambda: "16.4 LTS (simulado)",
        "input_file_name": lambda: STATE.get("input_file", ""), "spark_partition_id": lambda: 0,
        "array_intersect": array_intersect, "array_except": array_except, "regexp_count": regexp_count, "format_string": format_string,
        "printf": format_string, "sequence": sequence,
        "typeof_spark": typeof_spark, "spark_date_part": spark_date_part, "spark_tsdiff": spark_tsdiff, "spark_tsadd": spark_tsadd,
        "make_date": make_date, "next_day": next_day, "dayname": _part(lambda t: ["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"][t.weekday()]),
        "try_to_number": try_to_number, "to_number": try_to_number,
        "mod": lambda a, b: None if a is None or not b else math.fmod(a, b) if isinstance(a, float) or isinstance(b, float) else int(math.fmod(a, b)),
        "pmod": lambda a, b: None if a is None or not b else a % b, "ascii": fn1(lambda s: ord(str(s)[0]) if str(s) else 0),
        "base64": fn1(lambda s: __import__("base64").b64encode(str(s).encode()).decode()),
        "isnan": lambda x: int(isinstance(x, float) and math.isnan(x)), "nanvl": lambda a, b: b if isinstance(a, float) and math.isnan(a) else a,
        "array_max": _aj(lambda l: max([x for x in l if x is not None], default=None)),
        "array_min": _aj(lambda l: min([x for x in l if x is not None], default=None)),
        "flatten": _aj(lambda l: _jd([y for x in l for y in (x or [])])),
        "slice": _aj(lambda l, s, n: _jd(l[int(s) - 1:int(s) - 1 + int(n)] if int(s) > 0 else l[int(s):][:int(n)])),
        "arrays_zip": lambda a, b: _jd([{"0": x, "1": y} for x, y in zip(_jl(a) or [], _jl(b) or [])]),
        "map_keys": fn1(lambda m: _jd(list(json.loads(m).keys()))), "map_values": fn1(lambda m: _jd(list(json.loads(m).values()))),
        "array_position": lambda a, v: (_jl(a) or []).index(v) + 1 if v in (_jl(a) or []) else 0,
        "array_remove": _aj(lambda l, v: _jd([x for x in l if x != v])),
    }
    return m[name]

# ---------------------------------------------------------------- agregações (estado em JSON)
def _agg(init, step, final):
    return init, step, final

def _st_list(state, v, distinct=False, keep_null=False):
    l = json.loads(state) if state else []
    if v is not None or keep_null:
        if not distinct or v not in l:
            l.append(v)
    return json.dumps(l)

AGGS = {
    "collect_list": (1, lambda st, v: _st_list(st, v), lambda st: json.dumps(json.loads(st) if st else [])),
    "collect_set": (1, lambda st, v: _st_list(st, v, True), lambda st: json.dumps(json.loads(st) if st else [])),
    "array_agg": (1, lambda st, v: _st_list(st, v), lambda st: json.dumps(json.loads(st) if st else [])),
    "count_if": (1, lambda st, v: str(int(st or 0) + (1 if v else 0)), lambda st: int(st or 0)),
    "first": (1, lambda st, v: st if st else json.dumps([v]), lambda st: json.loads(st)[0] if st else None),
    "first_value_agg": (1, lambda st, v: st if st else json.dumps([v]), lambda st: json.loads(st)[0] if st else None),
    "last": (1, lambda st, v: json.dumps([v]), lambda st: json.loads(st)[0] if st else None),
    "any_value": (1, lambda st, v: st if st else json.dumps([v]), lambda st: json.loads(st)[0] if st else None),
    "stddev": (1, lambda st, v: _st_list(st, v), lambda st: _stdev(st, True)),
    "stddev_samp": (1, lambda st, v: _st_list(st, v), lambda st: _stdev(st, True)),
    "stddev_pop": (1, lambda st, v: _st_list(st, v), lambda st: _stdev(st, False)),
    "variance": (1, lambda st, v: _st_list(st, v), lambda st: _var(st, True)),
    "var_samp": (1, lambda st, v: _st_list(st, v), lambda st: _var(st, True)),
    "median": (1, lambda st, v: _st_list(st, v), lambda st: _median(st)),
    "approx_count_distinct": (1, lambda st, v: _st_list(st, v, True), lambda st: len(json.loads(st)) if st else 0),
    "bool_and": (1, lambda st, v: str(int((st is None or st == "1") and bool(v))) if v is not None else (st or "1"), lambda st: int(st or 1)),
    "bool_or": (1, lambda st, v: str(int((st == "1") or bool(v))), lambda st: int(st or 0)),
    "max_by": (2, lambda st, v, k: _maxby(st, v, k, 1), lambda st: json.loads(st)[0] if st else None),
    "min_by": (2, lambda st, v, k: _maxby(st, v, k, -1), lambda st: json.loads(st)[0] if st else None),
    "percentile_approx": (2, lambda st, v, p: _pct_step(st, v, p), lambda st: _pct_final(st)),
    "corr": (2, _pairs, lambda st: _corr_final(st, "corr")),
    "covar_samp": (2, _pairs, lambda st: _corr_final(st, "samp")),
    "covar_pop": (2, _pairs, lambda st: _corr_final(st, "pop")),
    "percentile": (2, lambda st, v, p: _pct_step(st, v, p), lambda st: _pct_final(st)),
}

def _maxby(st, v, k, sign):
    if k is None:
        return st
    if not st:
        return json.dumps([v, k])
    cv, ck = json.loads(st)
    if ck is None or (k > ck if sign > 0 else k < ck):
        return json.dumps([v, k])
    return st

def _pct_step(st, v, p):
    d = json.loads(st) if st else {"p": p, "v": []}
    if v is not None:
        d["v"].append(v)
    return json.dumps(d)

def _pct_final(st):
    if not st:
        return None
    d = json.loads(st)
    v = sorted(d["v"])
    if not v:
        return None
    i = min(len(v) - 1, max(0, int(math.ceil(d["p"] * len(v))) - 1))
    return v[i]

def _stdev(st, samp):
    l = json.loads(st) if st else []
    l = [float(x) for x in l if x is not None]
    if len(l) < (2 if samp else 1):
        return None
    return statistics.stdev(l) if samp else statistics.pstdev(l)

def _var(st, samp):
    l = json.loads(st) if st else []
    l = [float(x) for x in l if x is not None]
    if len(l) < 2:
        return None
    return statistics.variance(l)

def _median(st):
    l = [x for x in (json.loads(st) if st else []) if x is not None]
    return float(statistics.median(l)) if l else None

def register_all(backend):
    for name, arities in SCALARS.items():
        f = impl(name)
        for n in arities:
            backend.register(name, n, _safe(f))
    for name, (n, step, fin) in AGGS.items():
        backend.register_agg(name, n, step, fin)

def _safe(f):
    def g(*a):
        r = f(*a)
        if isinstance(r, bool):
            return int(r)
        return r
    return g


def getitem(c, k):
    """arr[i] (base 0), map['k'], struct['campo']."""
    if c is None or k is None:
        return None
    try:
        o = json.loads(c) if isinstance(c, str) else c
    except Exception:
        return None
    if isinstance(o, list):
        try:
            i = int(k)
        except (TypeError, ValueError):
            return None
        if i < 0 or i >= len(o):
            return None
        v = o[i]
    elif isinstance(o, dict):
        v = o.get(str(k))
        if v is None and isinstance(k, str):
            for kk in o:
                if kk.lower() == k.lower():
                    v = o[kk]
    else:
        return None
    if isinstance(v, (list, dict)):
        return json.dumps(v, ensure_ascii=False)
    if isinstance(v, bool):
        return int(v)
    return v
