#!/usr/bin/env python3
# Витрина новинок: коллекционные раздачи из локального JacRed с постерами TMDB
# и отправкой в Transmission. Только стандартная библиотека Python.
import base64, gzip, hashlib, io, json, os, random, re, socket, sqlite3, struct, sys, threading, time, traceback, zlib
import urllib.error, urllib.parse, urllib.request
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

DATA = os.environ.get("VITRINA_DATA", "/data")
OPT_PATH = os.path.join(DATA, "options.json")
DB_PATH = os.path.join(DATA, "vitrina.db")
POSTERS = os.path.join(DATA, "posters")
PORT = int(os.environ.get("VITRINA_PORT", "8099"))
TMDB_API = os.environ.get("VITRINA_TMDB_API", "https://api.themoviedb.org/3")
TMDB_IMG = os.environ.get("VITRINA_TMDB_IMG", "https://image.tmdb.org/t/p")

DEFAULTS = {
    "jacred_url": "http://192.168.1.117:9117",
    "transmission_url": "http://192.168.1.1:8090/transmission/rpc",
    "transmission_user": "vitrina",
    "transmission_password": "",
    "tmdb_api_key": "",
    "lookback_days": 45,
    "poll_minutes": 30,
    "min_score": 25,
    "exclude_genres": ["ужасы"],
    "comedy_min_rating": 7.0,
    "min_year": 1980,
    "classic_min_rating": 8.0,
    "classic_min_votes": 2000,
    "directors": [], "actors": [], "franchises": [], "studios": [], "authors": [],
}


# «Витрина Blackroom» (U-BR): демо для коллег на VPS. Только просмотр: без Transmission, ПК, Zidoo, роутера, HA,
# медиатеки и вкусовых фильтров Димы. Данные присылает домашняя Витрина (br_push_worker) — дом наружу не открыт.
BLACKROOM = os.environ.get("BLACKROOM") == "1"
BR_TOKEN = os.environ.get("BR_TOKEN", "")
NEUTRAL = {"exclude_genres": [], "comedy_min_rating": 0, "min_year": 0, "classic_min_rating": 0, "classic_min_votes": 0,
           "directors": [], "actors": [], "franchises": [], "studios": [], "authors": []}


def load_opts():
    o = dict(DEFAULTS)
    try:
        with open(OPT_PATH, encoding="utf-8") as f:
            o.update({k: v for k, v in json.load(f).items() if v is not None})
    except FileNotFoundError:
        pass
    o["jacred_url"] = o["jacred_url"].rstrip("/")
    if BLACKROOM:
        o.update(NEUTRAL)
    return o


OPT = load_opts()
STATUS = {"last_sync": None, "last_error": None, "syncing": False, "pages": 0, "seen": 0, "kept": 0, "moving": ""}
LOCK = threading.Lock()
LIB_LOCK = threading.RLock()
SID_LOCK = threading.Lock()
FV_LOCK = threading.Lock()
PLAY_LOCK = threading.Lock()


class _ClosingConn(sqlite3.Connection):
    """Автоматически закрывает соединение SQLite при выходе из блока `with db() as c:`."""
    def __exit__(self, *a):
        try:
            return super().__exit__(*a)
        finally:
            self.close()


def log(*a):
    print(time.strftime("%Y-%m-%d %H:%M:%S"), *a, flush=True)


# ---------------------------------------------------------------- база
def db():
    c = sqlite3.connect(DB_PATH, timeout=30, check_same_thread=False, factory=_ClosingConn)
    c.row_factory = sqlite3.Row
    return c


def init_db(path=None):
    os.makedirs(POSTERS, exist_ok=True)
    conn = sqlite3.connect(path, factory=_ClosingConn) if path else db()
    with conn as c:
        if not path:
            c.execute("PRAGMA journal_mode=WAL")
            c.execute("PRAGMA synchronous=NORMAL")
        c.executescript("""
        CREATE TABLE IF NOT EXISTS films(
          key TEXT PRIMARY KEY, kind TEXT, name TEXT, orig TEXT, year INT,
          tmdb_id INT, tmdb_kind TEXT, poster TEXT, rating REAL, votes INT,
          directors TEXT, cast TEXT, collection TEXT, genres TEXT, overview TEXT,
          tmdb_done INT DEFAULT 0, film_score INT DEFAULT 0, why TEXT,
          first_seen REAL, hidden INT DEFAULT 0);
        CREATE TABLE IF NOT EXISTS releases(
          hash TEXT PRIMARY KEY, film_key TEXT, title TEXT, trackers TEXT, url TEXT,
          magnet TEXT, size REAL, quality INT, videotype TEXT, voices TEXT, ffprobe TEXT,
          created REAL, sid INT, pir INT, score INT, why TEXT,
          hidden INT DEFAULT 0, downloaded INT DEFAULT 0, first_seen REAL);
        CREATE INDEX IF NOT EXISTS rel_film ON releases(film_key);
        CREATE INDEX IF NOT EXISTS rel_created ON releases(created);
        CREATE TABLE IF NOT EXISTS state(k TEXT PRIMARY KEY, v TEXT);
        CREATE TABLE IF NOT EXISTS hide_log(
          id INTEGER PRIMARY KEY, ts REAL, what TEXT, film_key TEXT, hash TEXT, film TEXT, rel TEXT);
        CREATE TABLE IF NOT EXISTS hidden_seasons(film_key TEXT, season INT, ts REAL, PRIMARY KEY(film_key, season));
        CREATE TABLE IF NOT EXISTS replace_jobs(hash TEXT PRIMARY KEY, film_key TEXT, old TEXT, state TEXT,
          msg TEXT, created REAL, updated REAL, woke REAL, tries INT DEFAULT 0, fails INT DEFAULT 0);
        CREATE TABLE IF NOT EXISTS named(hash TEXT PRIMARY KEY, ts REAL, result TEXT);
        CREATE TABLE IF NOT EXISTS trash(id INTEGER PRIMARY KEY, ts REAL, state TEXT, loc TEXT, path TEXT, item TEXT,
          unhide TEXT, moves TEXT, msg TEXT, moved REAL);
        CREATE TABLE IF NOT EXISTS zidoo_moves(id INTEGER PRIMARY KEY, ts REAL, src_loc TEXT, src_path TEXT,
          dst_loc TEXT, dst_path TEXT, done_ts REAL, state TEXT, tries INT DEFAULT 0);
        CREATE TABLE IF NOT EXISTS offload_log(id INTEGER PRIMARY KEY, ts REAL, name TEXT, gb REAL, dest TEXT,
          up_per_day REAL, leechers INT, result TEXT);
        CREATE TABLE IF NOT EXISTS tv_seasons(tmdb_id INT, season INT, episodes INT, name TEXT, overview TEXT,
          air TEXT, ts REAL, PRIMARY KEY(tmdb_id, season));
        """)
        for col in ("seasons TEXT", "episodes TEXT", "year INT", "rv INT", "ra INT", "downloaded_at REAL"):
            try:
                c.execute("ALTER TABLE releases ADD COLUMN " + col)
            except sqlite3.OperationalError:
                pass
        for tbl, col in (("replace_jobs", "dest TEXT"), ("replace_jobs", "mode TEXT"), ("replace_jobs", "why TEXT"),
                         ("trash", "days INT")):
            try:
                c.execute("ALTER TABLE %s ADD COLUMN %s" % (tbl, col))
            except sqlite3.OperationalError:
                pass
        for tbl in ("films", "tv_seasons"):
            try:
                c.execute("ALTER TABLE %s ADD COLUMN trailer TEXT" % tbl)
            except sqlite3.OperationalError:
                pass
        try:
            c.execute("ALTER TABLE films ADD COLUMN people TEXT")
        except sqlite3.OperationalError:
            pass


def state_get(k, default=None):
    with db() as c:
        r = c.execute("SELECT v FROM state WHERE k=?", (k,)).fetchone()
    return r["v"] if r else default


def state_set(k, v):
    with LOCK, db() as c:
        c.execute("INSERT OR REPLACE INTO state(k,v) VALUES(?,?)", (k, str(v)))


# ---------------------------------------------------------------- сеть
UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/111.0.0.0 Safari/537.36"


def http_json(url, data=None, headers=None, timeout=120, auth=None):
    h = {"User-Agent": UA, "Accept": "application/json", "Accept-Encoding": "gzip"}
    h.update(headers or {})
    body = None
    if data is not None:
        body = json.dumps(data).encode()
        h["Content-Type"] = "application/json"
    if auth:
        h["Authorization"] = "Basic " + base64.b64encode(("%s:%s" % auth).encode()).decode()
    req = urllib.request.Request(url, data=body, headers=h)
    with urllib.request.urlopen(req, timeout=timeout) as r:
        raw = r.read()
        if r.headers.get("Content-Encoding") == "gzip":
            raw = gzip.decompress(raw)
    return json.loads(raw.decode("utf-8"))


def filetime(dt):
    return int((dt.timestamp() + 11644473600) * 10_000_000)


def parse_dt(s):
    if not s:
        return 0.0
    s = re.sub(r"(\.\d{6})\d+", r"\1", s).replace("Z", "+00:00")
    try:
        d = datetime.fromisoformat(s)
    except ValueError:
        return 0.0
    if d.tzinfo is None:
        d = d.replace(tzinfo=timezone.utc)
    return d.timestamp()


# ---------------------------------------------------------------- разбор раздачи
CODEC = {"truehd": "TrueHD", "eac3": "DD+", "ac3": "DD", "dts": "DTS", "aac": "AAC",
         "flac": "FLAC", "opus": "Opus", "mp3": "MP3", "pcm_s24le": "PCM", "pcm_s16le": "PCM"}
SERIAL_TYPES = {"serial", "multserial", "docuserial", "tvshow", "anime"}


def channels_label(ch):
    return {12: "7.1.4", 8: "7.1", 7: "6.1", 6: "5.1", 2: "2.0", 1: "1.0"}.get(ch or 0, str(ch or "?"))


def audio_tracks(ff):
    out = []
    for s in ff or []:
        if s.get("codec_type") != "audio":
            continue
        tags = s.get("tags") or {}
        title = (tags.get("title") or "").strip()
        br = s.get("bit_rate") or tags.get("BPS") or ""
        try:
            kbps = int(int(br) / 1000) if str(br).isdigit() else None
        except ValueError:
            kbps = None
        codec = s.get("codec_name") or ""
        lang = (tags.get("language") or "").lower()
        out.append({
            "lang": lang, "codec": CODEC.get(codec, codec.upper()), "raw": codec,
            "ch": s.get("channels") or 0, "chl": channels_label(s.get("channels")),
            "kbps": kbps, "title": title,
            "atmos": bool(re.search(r"\batmos\b", title, re.I))
                     or (codec in ("truehd", "eac3") and bool(re.search(r"rus\s?atmos", title, re.I))),
            "profile": s.get("profile") or "",
            "dtsx": bool(re.search(r"dts[:\- ]?x\b", title, re.I)),
        })
    return out


def video_info(ff, size):
    v = next((s for s in ff or [] if s.get("codec_type") == "video"), None)
    if not v:
        return {}
    tags = v.get("tags") or {}
    info = {"codec": (v.get("codec_name") or "").upper().replace("HEVC", "HEVC"),
            "w": v.get("width"), "h": v.get("height")}
    dur = tags.get("DURATION") or ""
    m = re.match(r"(\d+):(\d+):(\d+)", dur)
    if m and size:
        secs = int(m[1]) * 3600 + int(m[2]) * 60 + int(m[3])
        if secs > 600:
            info["minutes"] = secs // 60
            info["avg_mbps"] = round(size * 8 / secs / 1e6, 1)
    return info


NOT_RU_WORDS = re.compile(r"оригинал|английск|комментар|украин|\bукр|китайск|корейск|японск|французск|немецк|"
                          r"испанск|итальянск|казахск|english|original|commentary|ukr", re.I)


def is_ru(t):
    """Русская ли дорожка. Указанному языку верим; по русским буквам в названии судим, только если язык не указан
    (на трекерах английские дорожки часто подписаны «Оригинал»/«Английский», а украинские — «Дубляж»)."""
    lang = (t.get("lang") or "").lower().split("-")[0]     # «ru-RU» тоже русский
    if lang in ("rus", "ru"):
        return True
    if lang and lang not in ("und", "unk", "mul", "zxx"):
        return False
    title = t.get("title") or ""
    if NOT_RU_WORDS.search(title):
        return False
    return (bool(re.search(r"[а-яё]", title, re.I)) and not re.search(r"[іїєґ]", title, re.I)) \
        or bool(re.search(r"\b(?:rus|russian|rus\s?atmos)\b", title, re.I))


# ---- тип перевода дорожки (решение Димы 06.12: одно-/двухголосые не учитываем нигде)
AVO_RE = re.compile(r"\bavo\b|\bvo\b|авторск|одноголос|\bА\.?\s?П\b|\bЛ\.?\s?О\b", re.I)
DVO_RE = re.compile(r"\bdvo\b|двухгол|\bП\.?\s?Д\b|\bkvk\b|кубик\s+в\s+кубе|\btycoon\b|гланц\s*(?:и|&)\s*корол[её]в|\bsuperbit\b", re.I)
DUB_RE = re.compile(r"dub|дубл|\bD\b|\bДБ\b", re.I)
MVO_RE = re.compile(r"\bmvo\b|многогол|\bП\.?\s?М\b|\bM\b", re.I)
AUTHOR_RE = re.compile(r"goblin|гоблин|пучков|гаврилов|сербин|живов|володарск|михал[её]в|яроцк|рукин|визгунов|"
                       r"горчаков|карцев|дохалов|zavgorodniy|завгородн", re.I)
VOICE_NAME = {"dub": "дубляж", "mvo": "проф. многоголосый", "dvo": "двухголосый", "avo": "одноголосый"}


def track_voice(title):
    """dub / mvo / dvo / avo / "" — какой перевод в дорожке, по её подписи."""
    t = title or ""
    if AVO_RE.search(t):
        return "avo"
    if DVO_RE.search(t):
        return "dvo"
    if DUB_RE.search(t):
        return "dub"
    if MVO_RE.search(t):
        return "mvo"
    if AUTHOR_RE.search(t):
        return "avo"
    return ""


STUDIO_JUNK = re.compile(
    r"[-+]?\d+(?:\.\d+)?\s*db\b|"
    r"\b(dub|dubbing(?! /)|mvo|dvo|avo|russian|rus|ru|original|custom|rusatmos(?:\.ru)?|atmos|atmosphera|truehd|true-hd|"
    r"dolby|dts(?:-hd)?|ma|hd|x|e-ac-3|eac3|ac3|dd\+?|lpcm|pcm|flac|audio|uncompressed|from|uhd|4k|by|il|"
    r"bluray|blu-ray|bdremux|remux|web-dl|web|eur|usa|uk|itunes|улучшено|дубляж|дублированн\w*|русский|многоголосый|профессиональный|кбит/с|kbps|db|п\.?м|д|dvd|r5|"
    r"krat\d*|thd|core|ac|master|digital|lossless|bit|official|dublyazh|movie|ch|khz|а[са]+з)\b|"
    r"№|\d+(\.\d+)*|@|[\[\]\(\)\|,:+]|-(?=\s)|(?<=\s)-", re.I)


def track_studio(title, voice):
    """Студия перевода из подписи («MVO, HDRezka Studio» → «HDRezka Studio»), если она там есть."""
    t = title or ""
    if voice in ("avo", "dvo") or re.search(r"\.(?:mkv|remux|bluray)|-FGT|\.\d{4}\.", t, re.I):
        return ""
    t = re.sub(r"\{[^}]*\}", " ", t)
    t = t.replace("_", " ")
    m_cmp = re.search(r"\s+-\s+(.+)$", t)
    if m_cmp and len(m_cmp.group(1)) > 18 and " " in m_cmp.group(1):
        t = t[:m_cmp.start()]
    t = re.sub(r"custom\s+by\s+\S+|\bby\s+\S+|\bil2003\b|\bULF\b|\bRussDub\b|\bRHS\b|\bkbps\b", " ", t, flags=re.I)
    s = STUDIO_JUNK.sub(" ", t)
    s = re.sub(r"\s*(/\s*)+", " / ", s)
    s = re.sub(r"\s+", " ", s).strip(" -./")
    return s if len(s) >= 2 and re.search(r"[A-Za-zА-Яа-яЁё]{2}", s) else ""


def track_build(title):
    """Самодельная сборка: «RusAtmos» или «Custom» (решение Димы: так и подписывать)."""
    t = title or ""
    if re.search(r"rus\s?atmos", t, re.I):
        return "RusAtmos"
    if re.search(r"custom", t, re.I):
        return "Custom"
    return ""


def voice_ok(a):
    """Дорожку учитываем, если это не одно-/двухголосый (авторский) перевод."""
    return track_voice(a.get("title")) not in ("avo", "dvo")


def track_nice(a, fallback=""):
    """Понятная подпись русской дорожки: «дубляж Невафильм · RusAtmos», «одноголосый — не учитывается»."""
    v = track_voice(a.get("title")) or fallback
    if not v:
        return ""
    if v in ("avo", "dvo"):
        return VOICE_NAME[v] + " — не учитывается"
    b = track_build(a.get("title"))
    st = track_studio(a.get("title"), v)
    atm = a.get("atmos") or a.get("dtsx")
    bs = "RusAtmos" if b == "RusAtmos" else ("Custom Atmos" if atm else "Custom-сборка") if b else ""
    return " · ".join(x for x in (VOICE_NAME[v] + (" " + st if st else ""), bs) if x)


CONCERT_RE = re.compile(r"концерт|\bin concert\b|\bconcert\b|\blive (?:in|at|from|on)\b|\bunplugged\b|\bworld tour\b|"
                        r"\bthe tour\b|\blive on tour\b|\bsymphonic\b", re.I)


CONCERT_MOVIE_RE = re.compile(r"\bin concert\b|\blive (?:in|at|from|on)\b|\bunplugged\b|\bworld tour\b|концертн\w* (?:тур|фильм)", re.I)
CONCERT_EXCLUDE_RE = re.compile(r"\b(?:we|you|they|to|i)\s+live\s+(?:in|at|from|on)\b", re.I)
HARD_SERIAL_TYPES = {"serial", "multserial", "docuserial"}
MOVIE_MARKER_RE = re.compile(r"\b(?:bdremux|blu-?ray\s*remux|uhd\s*bdremux)\b|\[movie\]|\(фильм\)", re.I)


def is_concert(t):
    """Концерт / музыкальный фильм: тип JacRed (тв-шоу, документальное) и слова «концерт», «Live in…» и т.п.;
    у типа «кино» — только явные «Live in/at…», «in Concert» (фильм «Концерт» 2009 — не концерт)."""
    types, title = set(t.get("types") or []), t.get("title") or ""
    if types & {"tvshow", "documovie", "docuserial"}:
        return bool(CONCERT_RE.search(title))
    return "movie" in types and bool(CONCERT_MOVIE_RE.search(title)) and not CONCERT_EXCLUDE_RE.search(title)


def detect_kind(t):
    """Единое определение типа раздачи: concert / serial / movie.
    Для неоднозначных типов tvshow/anime требуем явных сезонов/серий либо отсутствия признаков полнометражного фильма."""
    if is_concert(t):
        return "concert"
    types = set(t.get("types") or [])
    if types & HARD_SERIAL_TYPES:
        return "serial"
    if types & {"tvshow", "anime"}:
        title = t.get("title") or ""
        if parse_seasons(t) or parse_episodes(title):
            return "serial"
        if not (types & {"movie", "multfilm"}) and not MOVIE_MARKER_RE.search(title):
            return "serial"
    return "movie"


def title_audio(title):
    """Звук по названию раздачи (у концертов JacRed часто без дорожек): 4 Atmos/DTS:X, 3 без потерь, 2 5.1."""
    if re.search(r"atmos|dts[:\- ]?x\b|auro", title, re.I) and not re.search(r"dd\+|e-?ac-?3|ddp", title, re.I):
        return 4, ("TrueHD Atmos" if re.search(r"atmos", title, re.I) else "DTS:X")
    m = re.search(r"truehd|dts-?hd(?:[ .-]?ma)?|lpcm|\bpcm\b|flac", title, re.I)
    if m:
        return 3, {"t": "TrueHD", "d": "DTS-HD MA", "l": "LPCM", "p": "LPCM", "f": "FLAC"}[m.group(0)[0].lower()]
    if re.search(r"\b(?:5|7)\.1\b|\bdts\b|\bac-?3\b|\bdd\b", title, re.I):
        return 2, "5.1"
    return 0, ""


def concert_audio(aud, title):
    """Лучшая дорожка концерта на любом языке: (ранг, дорожка или None, подпись)."""
    if aud:
        tr = max(aud, key=lambda a: (audio_rank(a), a["atmos"], a["ch"], a["kbps"] or 0))
        return audio_rank(tr), tr, track_name(tr)
    r, nm = title_audio(title)
    if not nm and re.search(r"remux|blu-?ray|bdmv|\bbd(?:-?25|-?50|-?66|-?100)\b|\buhd\b", title, re.I) and \
            not re.search(r"rip\b", title, re.I):
        # диск или ремукс: звук оригинального диска (решение Димы 06.12) — ранг не знаем, сравниваем только видео
        nm = "звук с диска (обычно без потерь)"
    return r, None, nm


def classify(t, ff):
    """Признаки раздачи по названию, голосам и дорожкам."""
    title = t.get("title") or ""
    voices = t.get("voices") or []
    aud = audio_tracks(ff)
    ru = [a for a in aud if is_ru(a) and voice_ok(a)]      # одно-/двухголосые не учитываем вовсе
    ru_lossless = [a for a in ru if a["raw"] in ("truehd", "dts", "flac") or a["raw"].startswith("pcm")]
    f = {
        "remux": bool(re.search(r"remux", title, re.I)),
        "webdl": bool(re.search(r"web-?dl(?!rip)", title, re.I)),
        "rip": bool(re.search(r"rip\b|bdrip|webrip|hdrip|dvdrip", title, re.I)) and not re.search(r"remux", title, re.I),
        "dv": bool(re.search(r"dolby vision|\bdv\b|dovi", title, re.I)),
        "hdr": (t.get("videotype") == "hdr") or bool(re.search(r"hdr", title, re.I)),
        "ru_atmos": any((a["raw"] == "truehd" and a["atmos"]) or a["dtsx"] for a in ru),
        "ru_lossless": bool(ru_lossless),
        "ru_51": any(a["ch"] >= 6 for a in ru),
        "dub": ("Дубляж" in voices) or any(track_voice(a["title"]) == "dub" for a in ru)
               or bool(re.search(r"\bДБ\b|\bDub\b|\| D\b|\bD,", title)),
        "mvo": any(track_voice(a["title"]) == "mvo" for a in ru)
               or bool(re.search(r"\bПМ\b|\bMVO\b|\| P\b|, P\b", title)),
        "en_atmos": any(a["raw"] == "truehd" and a["ch"] >= 8 and not is_ru(a) for a in aud),
        "aud": aud,
        "concert": bool(t.get("concert")),
    }
    # одноголосые (АП/AVO/ЛО) сами по себе не годятся — нужен дубляж, многоголосый или русский lossless
    f["voiced"] = f["dub"] or f["mvo"] or f["ru_lossless"]
    return f


def wanted(t, f, kind):
    q = t.get("quality") or 0
    size = t.get("size") or 0
    if f.get("concert"):
        # концерты: язык не важен; только хорошее качество — Remux/Blu-ray или крупный файл, не рипы
        if re.search(r"hdcam|camrip|\bCAM\b|\bTS\b|dvd[59]?\b", t.get("title") or "", re.I):
            return False
        return q >= 1080 and not f["rip"] and (f["remux"] or bool(re.search(r"blu-?ray|bdmv|uhd", t.get("title") or "", re.I))
                                              or size >= 15e9)
    if q < 1080 or not f["voiced"]:
        return False
    if re.search(r"\b3D\b|\bTS\b|camrip|\bCAM\b", t.get("title") or "", re.I):
        return False
    if kind == "serial":
        return q >= 2160 and not f["rip"]
    if f["remux"]:
        return True
    if f["ru_atmos"] and q >= 2160 and size >= 12e9 and not f["rip"]:
        return True        # WEB-DL с русским TrueHD/Atmos от энтузиастов
    return size >= 40e9 and not f["rip"]


def release_score(t, f, o=None):
    o = o or OPT
    s, why = 0, []
    q = t.get("quality") or 0
    if f["remux"]:
        s += 20 if q >= 2160 else 10
        why.append("Remux")
    elif q >= 2160:
        s += 5
    if f["ru_atmos"]:
        s += 50; why.append("русский TrueHD/Atmos")
    elif f["ru_lossless"]:
        s += 25; why.append("русская lossless-дорожка")
    if f["dub"] and f["ru_51"]:
        s += 20; why.append("дубляж 5.1")
    elif f["mvo"]:
        s += 5
    text = (t.get("title") or "") + " " + " ".join(t.get("voices") or []) + " " + \
        " ".join(a["title"] for a in f["aud"])
    for st in o["studios"]:
        if st and st.lower() in text.lower():
            s += 10; why.append(st); break
    for au in o["authors"]:
        if au and re.search(r"\b" + re.escape(au) + r"\b", text, re.I):
            s += 15; why.append("автор " + au); break
    return s, why


def parse_seasons(t):
    """Номера сезонов раздачи: из поля JacRed, иначе из названия."""
    ss = [int(x) for x in (t.get("seasons") or []) if str(x).isdigit() and 0 < int(x) < 100]
    if ss:
        return sorted(set(ss))
    title = t.get("title") or ""
    for rx in (r"(\d{1,2})\s*[-–]\s*(\d{1,2})\s*сезон", r"(\d{1,2})\s*сезон()",
               r"сезон[ыа]?\s*:?\s*(\d{1,2})(?:\s*[-–]\s*(\d{1,2})(?!\s*сери))?", r"\bS(\d{1,2})(?:E\d+)?(?:\s*[-–]\s*S(\d{1,2}))?\b",
               r"season\s*(\d{1,2})(?:\s*[-–]\s*(\d{1,2}))?", r"\b(\d{1,2})x\d{1,3}()"):
        m = re.search(rx, title, re.I)
        if m:
            a = int(m[1]); b = int(m[2]) if m[2] else a
            if 0 < a <= b < 100:
                return list(range(a, b + 1))
    if parse_episodes(title) is not None:
        return [1]
    return []


def parse_episodes(title):
    """Серии в раздаче: (с, по, всего) или None."""
    for rx in (r"сери[ияй]\s*:?\s*(\d+)\s*[-–]\s*(\d+)\s*из\s*(\d+)", r"(\d+)\s*[-–]\s*(\d+)\s*сери[ияй]\s*из\s*(\d+)",
               r"сери[ия]\s*(\d+)()\s*из\s*(\d+)", r"(\d+)()\s*сери[яи]\s*из\s*(\d+)"):
        m = re.search(rx, title or "", re.I)
        if m:
            a = int(m[1]); b = int(m[2]) if m[2] else a
            return [a, b, int(m[3])]
    m = re.search(r"\b\d{1,2}x(\d{1,3})(?:\s*-\s*(\d{1,3}))?\s*из\s*(\d{1,3})", title or "")
    if m:
        return [int(m[1]), int(m[2] or m[1]), int(m[3])]
    m = re.search(r"S\d{1,2}E(\d{1,3})\s*-\s*E?(\d{1,3})\b", title or "", re.I)
    if m:
        return [int(m[1]), int(m[2]), 0]
    return None


def compact_ff(ff):
    """Из ffprobe оставляем только то, что нужно для оценки и показа."""
    out = []
    for s in ff or []:
        if s.get("codec_type") not in ("video", "audio"):
            continue
        tags = s.get("tags") or {}
        x = {k: s[k] for k in ("codec_type", "codec_name", "channels", "profile", "bit_rate", "width", "height") if s.get(k)}
        x["tags"] = {k: tags[k] for k in ("title", "language", "BPS", "DURATION") if tags.get(k)}
        out.append(x)
    return out


def btih(magnet):
    m = re.search(r"btih:([a-zA-Z0-9]+)", magnet or "")
    return m[1].lower() if m else None


# ---------------------------------------------------------------- синхронизация
def sync_once():
    o = OPT
    cursor = state_get("cursor")
    if not cursor:
        cursor = str(filetime(datetime.now(timezone.utc) - timedelta(days=o["lookback_days"])))
    STATUS.update(syncing=True, pages=0, seen=0, kept=0)
    while True:
        url = "%s/sync/fdb/torrents?time=%s&start=-1" % (o["jacred_url"], cursor)
        data = http_json(url, timeout=300)
        cols = data.get("collections") or []
        rows = []
        for col in cols:
            key = col.get("Key") or ""
            val = col.get("Value") or {}
            for t in (val.get("torrents") or {}).values():
                STATUS["seen"] += 1
                if not t.get("title") or not t.get("magnet"):
                    continue
                created = parse_dt(t.get("createTime"))
                kind = detect_kind(t)
                if kind == "concert":
                    t["concert"] = True
                ff = t.get("ffprobe") or []
                f = classify(t, ff)
                if not wanted(t, f, kind):
                    continue
                h = btih(t["magnet"])
                if not h:
                    continue
                sc, why = release_score(t, f)
                rows.append((key, kind, t, ff, h, created, sc, why))
            ft = val.get("fileTime")
            if ft:
                cursor = str(ft)
        store(rows)
        STATUS["kept"] += len(rows)
        STATUS["pages"] += 1
        state_set("cursor", cursor)
        if not data.get("nextread") or not cols:
            break
    STATUS.update(syncing=False, last_sync=time.time(), last_error=None)
    prune()


def store(rows):
    if not rows:
        return
    now = time.time()
    with LOCK, db() as c:
        for key, kind, t, ff, h, created, sc, why in rows:
            existing_f = c.execute("SELECT kind FROM films WHERE key=?", (key,)).fetchone()
            if existing_f and existing_f["kind"] != kind and kind != "concert" and existing_f["kind"] != "concert":
                key = "%s:%s" % (key, kind)
            c.execute("""INSERT INTO films(key,kind,name,orig,year,first_seen) VALUES(?,?,?,?,?,?)
                         ON CONFLICT(key) DO NOTHING""",
                      (key, kind, t.get("name") or t.get("title"), t.get("originalname") or "",
                       t.get("relased") or 0, now))
            # ремейк с тем же названием: карточка следует за свежей раздачей, TMDB ищем заново
            yr = t.get("relased") or 0
            if kind == "concert":
                c.execute("UPDATE films SET kind='concert' WHERE key=?", (key,))
                CONCERT_KEYS.add(key)
            if kind == "movie" and yr and created >= now - OPT["lookback_days"] * 86400:
                c.execute("""UPDATE films SET year=?, tmdb_done=0 WHERE key=? AND hidden=0
                             AND (year IS NULL OR year=0 OR abs(year-?)>1)""", (yr, key, yr))
            tracker = t.get("trackerName") or t.get("tracker") or ""
            old = c.execute("SELECT trackers FROM releases WHERE hash=?", (h,)).fetchone()
            trackers = set(json.loads(old["trackers"])) if old else set()
            trackers.add(tracker)
            ff = compact_ff(ff)
            rv, ra = rank_tf(t, classify(t, ff))
            c.execute("""INSERT INTO releases(hash,film_key,title,trackers,url,magnet,size,quality,videotype,
                           voices,ffprobe,created,sid,pir,score,why,first_seen,seasons,episodes,year,rv,ra)
                         VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
                         ON CONFLICT(hash) DO UPDATE SET trackers=excluded.trackers, sid=MAX(sid,excluded.sid),
                           pir=excluded.pir, ffprobe=CASE WHEN length(excluded.ffprobe)>2 THEN excluded.ffprobe ELSE ffprobe END,
                           score=excluded.score, why=excluded.why, seasons=excluded.seasons, episodes=excluded.episodes,
                           year=excluded.year, rv=excluded.rv,
                           ra=CASE WHEN length(excluded.ffprobe)>2 OR ra IS NULL THEN excluded.ra ELSE ra END,
                           url=CASE WHEN excluded.url LIKE '%kinozal%' THEN excluded.url ELSE url END""",
                      (h, key, t["title"], json.dumps(sorted(trackers)), t.get("url") or "", t["magnet"],
                       t.get("size") or 0, t.get("quality") or 0, t.get("videotype") or "",
                       json.dumps(t.get("voices") or [], ensure_ascii=False), json.dumps(ff, ensure_ascii=False),
                       created, t.get("sid") or 0, t.get("pir") or 0, sc, json.dumps(why, ensure_ascii=False), now,
                       json.dumps(parse_seasons(t)) if kind == "serial" else "[]",
                       json.dumps(parse_episodes(t["title"])) if kind == "serial" else "null",
                       t.get("relased") or 0, rv, ra))


def prune():
    # старые раздачи храним: из них выбирается лучшая версия за всё время
    with LOCK, db() as c:
        c.execute("DELETE FROM films WHERE hidden=0 AND key NOT IN (SELECT film_key FROM releases)")


# ---------------------------------------------------------------- TMDB
def tmdb(path, **params):
    params["api_key"] = OPT["tmdb_api_key"]
    params.setdefault("language", "ru-RU")
    return http_json("%s%s?%s" % (TMDB_API, path, urllib.parse.urlencode(params)), timeout=20)


def tmdb_find(film):
    kinds = ["tv", "movie"] if film["kind"] == "serial" else ["movie", "tv"]
    queries = [q for q in (film["orig"], film["name"]) if q]
    for kind in kinds:
        for q in queries:
            for yr in ([film["year"], None] if film["year"] else [None]):
                p = {"query": q}
                if yr:
                    p["year" if kind == "movie" else "first_air_date_year"] = yr
                res = tmdb("/search/" + kind, **p).get("results") or []
                if res:
                    return kind, res[0]["id"]
    return None, None


def pick_trailer(videos):
    """Ключ YouTube лучшего трейлера: русский раньше английского, трейлер раньше тизера, официальный раньше прочих."""
    vs = [v for v in (videos or {}).get("results") or [] if v.get("site") == "YouTube" and v.get("key")
          and v.get("type") in ("Trailer", "Teaser")]
    vs.sort(key=lambda v: (v.get("iso_639_1") != "ru", v.get("type") != "Trailer", not v.get("official"),
                           v.get("published_at") or ""))
    return vs[0]["key"] if vs else ""


def people_from(d):
    """Режиссёр, главный продюсер и 5 основных актёров (у сериала — авторы вместо режиссёра)."""
    cr = d.get("credits") or {}
    crew, cast = cr.get("crew") or [], cr.get("cast") or []
    out, seen = [], set()

    def add(p, role, kind):
        if p.get("id") in seen:
            return
        seen.add(p.get("id"))
        out.append({"id": p.get("id"), "name": p.get("name"), "role": role, "photo": p.get("profile_path") or "", "kind": kind})
    for p in [p for p in crew if p.get("job") == "Director"][:2]:
        add(p, "режиссёр", "crew")
    for p in (d.get("created_by") or [])[:2]:
        add(p, "автор", "crew")
    for p in [p for p in crew if p.get("job") == "Producer"][:1]:
        add(p, "продюсер", "crew")
    for p in sorted(cast, key=lambda x: x.get("order", 99))[:5]:
        add(p, p.get("character") or "", "cast")
    return out


def enrich_people():
    """Создатели и актёры для карточек, у которых их ещё нет."""
    if not OPT["tmdb_api_key"]:
        return
    with db() as c:
        rows = c.execute("""SELECT key, tmdb_id, tmdb_kind FROM films WHERE tmdb_id AND people IS NULL AND key IN
                            (SELECT film_key FROM releases WHERE created>=?)""",
                         (time.time() - OPT["lookback_days"] * 86400,)).fetchall()
    for f in rows:
        try:
            d = tmdb("/%s/%s" % (f["tmdb_kind"], f["tmdb_id"]), append_to_response="credits")
        except Exception:
            continue
        with LOCK, db() as c:
            c.execute("UPDATE films SET people=? WHERE key=?", (json.dumps(people_from(d), ensure_ascii=False), f["key"]))
        time.sleep(0.15)


def enrich_trailers():
    """Трейлеры для карточек, у которых их ещё не искали."""
    if not OPT["tmdb_api_key"]:
        return
    with db() as c:
        rows = c.execute("""SELECT key, tmdb_id, tmdb_kind FROM films WHERE tmdb_id AND trailer IS NULL AND key IN
                            (SELECT film_key FROM releases WHERE created>=?)""",
                         (time.time() - OPT["lookback_days"] * 86400,)).fetchall()
    for f in rows:
        try:
            tr = pick_trailer(tmdb("/%s/%s/videos" % (f["tmdb_kind"], f["tmdb_id"]), include_video_language="ru,en"))
        except Exception:
            continue
        with LOCK, db() as c:
            c.execute("UPDATE films SET trailer=? WHERE key=?", (tr, f["key"]))
        time.sleep(0.15)


def film_score(f, o=None):
    o = o or OPT
    s, why = 0, []
    dirs = json.loads(f["directors"] or "[]")
    cast = json.loads(f["cast"] or "[]")
    for d in o["directors"]:
        if any(d.lower() == x.lower() for x in dirs):
            s += 30; why.append("режиссёр " + d); break
    for a in o["actors"]:
        if any(a.lower() == x.lower() for x in cast):
            s += 30; why.append(a); break
    hay = " ".join([f["collection"] or "", f["name"] or "", f["orig"] or ""]).lower()
    for fr in o["franchises"]:
        if fr and fr.lower() in hay:
            s += 40; why.append("франшиза: " + fr); break
    r, v = f["rating"] or 0, f["votes"] or 0
    if r >= 8 and v >= 300:
        s += 25; why.append("рейтинг %.1f" % r)
    elif r >= 7.5 and v >= 300:
        s += 15
    elif r and r < 6 and v >= 100:
        s -= 20
    return s, why


def enrich():
    if not OPT["tmdb_api_key"]:
        return
    while True:
        with db() as c:
            todo = c.execute("""SELECT * FROM films WHERE tmdb_done=0 AND hidden=0 AND (kind='concert' OR key IN
                                (SELECT film_key FROM releases WHERE created>=? OR ra>=3)) LIMIT 100""",
                             (time.time() - OPT["lookback_days"] * 86400,)).fetchall()
        if not todo or not enrich_batch(todo):
            return


def enrich_batch(todo):
    progress = False
    for f in todo:
        upd = {"tmdb_done": 1}
        try:
            kind, tid = tmdb_find(f)
            if tid:
                d = tmdb("/%s/%s" % (kind, tid), append_to_response="credits,videos", include_video_language="ru,en")
                crew = (d.get("credits") or {}).get("crew") or []
                cast = (d.get("credits") or {}).get("cast") or []
                dirs = [p["name"] for p in crew if p.get("job") == "Director"] or \
                       [p["name"] for p in d.get("created_by") or []]
                upd.update(tmdb_id=tid, tmdb_kind=kind, poster=d.get("poster_path") or "",
                           rating=d.get("vote_average") or 0, votes=d.get("vote_count") or 0,
                           directors=json.dumps(dirs, ensure_ascii=False),
                           cast=json.dumps([p["name"] for p in cast[:10]], ensure_ascii=False),
                           collection=(d.get("belongs_to_collection") or {}).get("name") or "",
                           genres=", ".join(g["name"] for g in d.get("genres") or []),
                           overview=d.get("overview") or "", trailer=pick_trailer(d.get("videos")),
                           people=json.dumps(people_from(d), ensure_ascii=False),
                           name=d.get("title") or d.get("name") or f["name"])
                # трекер не указал год — берём из TMDB
                dt = d.get("release_date") or d.get("first_air_date") or ""
                if not f["year"] and dt[:4].isdigit():
                    upd["year"] = int(dt[:4])
                if f["kind"] == "serial" and kind == "movie":
                    with db() as c2:
                        has_s = c2.execute(
                            "SELECT 1 FROM releases WHERE film_key=? AND seasons IS NOT NULL AND seasons!='[]' LIMIT 1",
                            (f["key"],),
                        ).fetchone()
                    if not has_s:
                        upd["kind"] = "movie"
        except urllib.error.HTTPError as e:
            if e.code == 401:
                STATUS["last_error"] = "TMDB: ключ не принят (401)"
                return False
            upd = {}
        except Exception as e:
            STATUS["last_error"] = "TMDB: %s" % e
            upd = {}
        if not upd:
            continue
        progress = True
        with LOCK, db() as c:
            sets = ", ".join("%s=?" % k for k in upd)
            c.execute("UPDATE films SET %s WHERE key=?" % sets, (*upd.values(), f["key"]))
            row = c.execute("SELECT * FROM films WHERE key=?", (f["key"],)).fetchone()
            sc, why = film_score(row)
            c.execute("UPDATE films SET film_score=?, why=? WHERE key=?",
                      (sc, json.dumps(why, ensure_ascii=False), f["key"]))
        time.sleep(0.15)
    return progress


def rescore_all(path=None, o=None):
    with LOCK, (sqlite3.connect(path) if path else db()) as c:
        c.row_factory = sqlite3.Row
        for f in c.execute("SELECT * FROM films WHERE tmdb_done=1").fetchall():
            sc, why = film_score(f, o)
            c.execute("UPDATE films SET film_score=?, why=? WHERE key=?",
                      (sc, json.dumps(why, ensure_ascii=False), f["key"]))
        kinds = {f["key"]: (f["kind"], f["year"]) for f in c.execute("SELECT key, kind, year FROM films")}
        for r in c.execute("SELECT * FROM releases").fetchall():
            t = {"title": r["title"], "voices": json.loads(r["voices"] or "[]"),
                 "quality": r["quality"], "videotype": r["videotype"], "size": r["size"]}
            ff = compact_ff(json.loads(r["ffprobe"] or "[]"))
            kind, fy = kinds.get(r["film_key"], ("movie", 0))
            if kind == "concert":
                t["concert"] = True
            fl = classify(t, ff)
            sc, why = release_score(t, fl, o)
            rv, ra = rank_tf(t, fl)
            c.execute("""UPDATE releases SET score=?, why=?, rv=?, ra=?, ffprobe=?,
                           seasons=COALESCE(seasons, ?), episodes=COALESCE(episodes, ?), year=COALESCE(year, ?) WHERE hash=?""",
                      (sc, json.dumps(why, ensure_ascii=False), rv, ra, json.dumps(ff, ensure_ascii=False),
                       json.dumps(parse_seasons(t)) if kind == "serial" else "[]",
                       json.dumps(parse_episodes(t["title"])) if kind == "serial" else "null", fy or 0, r["hash"]))


def fix_missing_years():
    """Карточки без года: перечитать TMDB (там год есть)."""
    if state_get("fix_years") == "1":
        return
    with LOCK, db() as c:
        n = c.execute("UPDATE films SET tmdb_done=0 WHERE (year IS NULL OR year=0) AND tmdb_done=1").rowcount
    log("без года, перечитаю TMDB:", n)
    state_set("fix_years", "1")


def migrate_hidden_serials():
    """Раньше «Неинтересно» скрывало сериал целиком. Теперь — только сезоны, которые вы видели."""
    if state_get("mig_seasons") == "1":
        return
    with LOCK, db() as c:
        for f in c.execute("SELECT key FROM films WHERE kind='serial' AND hidden=1").fetchall():
            ss = set()
            for h in c.execute("SELECT rel FROM hide_log WHERE film_key=? AND rel IS NOT NULL", (f["key"],)):
                rel = json.loads(h["rel"] or "null") or {}
                ss |= set(parse_seasons({"seasons": json.loads(rel.get("seasons") or "[]"), "title": rel.get("title")}))
            if not ss:
                for r in c.execute("SELECT seasons FROM releases WHERE film_key=?", (f["key"],)):
                    ss |= set(json.loads(r["seasons"] or "[]"))
            if not ss:
                continue
            for n in ss:
                c.execute("INSERT OR IGNORE INTO hidden_seasons(film_key, season, ts) VALUES(?,?,?)", (f["key"], n, time.time()))
            c.execute("UPDATE films SET hidden=0 WHERE key=?", (f["key"],))
            log("сериал %s: скрыты сезоны %s вместо всего сериала" % (f["key"], sorted(ss)))
    state_set("mig_seasons", "1")


def enrich_seasons():
    """Число серий и описание сезона из TMDB для сериалов со свежими раздачами."""
    if not OPT["tmdb_api_key"]:
        return
    since = time.time() - OPT["lookback_days"] * 86400
    with db() as c:
        rows = c.execute("""SELECT DISTINCT f.tmdb_id, r.seasons FROM releases r JOIN films f ON f.key=r.film_key
                            WHERE f.kind='serial' AND f.tmdb_kind='tv' AND f.tmdb_id AND r.created>=?""", (since,)).fetchall()
        have = {(x["tmdb_id"], x["season"]): x for x in c.execute("SELECT * FROM tv_seasons")}
    need = set()
    for r in rows:
        for n in json.loads(r["seasons"] or "[]"):
            old = have.get((r["tmdb_id"], n))
            # идущий сезон перепроверяем раз в неделю
            if not old or old["trailer"] is None or (time.time() - (old["ts"] or 0) > 7 * 86400 and (old["air"] or "") >= time.strftime("%Y", time.gmtime(time.time() - 365 * 86400))):
                need.add((r["tmdb_id"], n))
    for tid, n in sorted(need):
        try:
            d = tmdb("/tv/%s/season/%s" % (tid, n), append_to_response="videos", include_video_language="ru,en")
        except urllib.error.HTTPError as e:
            if e.code != 404:
                continue
            d = {}
        except Exception:
            continue
        with LOCK, db() as c:
            c.execute("""INSERT OR REPLACE INTO tv_seasons(tmdb_id, season, episodes, name, overview, air, ts, trailer)
                         VALUES(?,?,?,?,?,?,?,?)""",
                      (tid, n, len(d.get("episodes") or []), d.get("name") or "", d.get("overview") or "",
                       d.get("air_date") or "", time.time(), pick_trailer(d.get("videos"))))
        time.sleep(0.15)


def worker():
    load_concert_keys()
    # 0.1.41–0.1.50: замена падала на подписи для шапки (ошибка 'name') — такие задачи вернуть в очередь
    with LOCK, db() as c:
        n = c.execute("""UPDATE replace_jobs SET state='wait', fails=0, msg='Скачано ✓ · повторяю перенос'
                         WHERE msg LIKE '%''name''%' AND state IN ('error','wait')""").rowcount
    if n:
        log("замена: возвращено в очередь после ошибки 'name':", n)
    rescore_all()
    migrate_hidden_serials()
    fix_missing_years()
    if state_get("history") != "1":
        # один раз проходим всю базу JacRed, чтобы знать лучшие раздачи за всё время
        state_set("cursor", filetime(datetime(2010, 1, 1, tzinfo=timezone.utc)))
        state_set("history", "1")
    if state_get("concerts_hist") != "1":
        # концерты раньше отсеивались (нет русской дорожки) — один раз проходим всю историю заново
        state_set("cursor", filetime(datetime(2010, 1, 1, tzinfo=timezone.utc)))
        state_set("concerts_hist", "1")
    while True:
        try:
            sync_once()
            enrich()
            enrich_seasons()
            enrich_trailers()
            enrich_people()
            with FV_LOCK:
                FV_CACHE.clear()
        except Exception as e:
            STATUS.update(syncing=False, last_error="%s: %s" % (type(e).__name__, e))
            log("ошибка:", STATUS["last_error"])
            traceback.print_exc()
        log("цикл: страниц %(pages)s, раздач просмотрено %(seen)s, отобрано %(kept)s" % STATUS)
        time.sleep(max(5, int(OPT["poll_minutes"])) * 60)


# ---------------------------------------------------------------- Blackroom: выгрузка и приём
BR_TABLES = ("films", "releases", "tv_seasons")
BR_PK = {"films": ("key",), "releases": ("hash",), "tv_seasons": ("tmdb_id", "season")}
BR_VOL = {"releases": ("sid", "pir")}        # число раздающих меняется постоянно — шлём отдельно, коротко
BR_SENT = os.path.join(DATA, "br_sent.json")  # что уже лежит на VPS: отпечатки строк после прошлой отправки


def br_export(bid=""):
    """Копия базы для «Витрины Blackroom»: только фильмы, раздачи и сезоны (то же, что публично на трекерах + TMDB).
    Без медиатеки, скрытого, загрузок, замен, корзины, Zidoo и настроек. Баллы — без вкусов Димы."""
    tmp = os.path.join(DATA, "br_export.db")
    for p in (tmp, tmp + "-journal", tmp + ".gz"):
        if os.path.exists(p):
            os.remove(p)
    init_db(tmp)
    with LOCK, db() as c:
        c.execute("ATTACH DATABASE ? AS x", (tmp,))
        for t in BR_TABLES:
            have = [r[1] for r in c.execute("PRAGMA main.table_info(%s)" % t)]
            want = {r[1] for r in c.execute("PRAGMA x.table_info(%s)" % t)}
            cols = ",".join('"%s"' % k for k in have if k in want)
            c.execute("INSERT INTO x.%s (%s) SELECT %s FROM main.%s" % (t, cols, cols, t))
        c.execute("UPDATE x.films SET hidden=0")
        c.execute("UPDATE x.releases SET hidden=0, downloaded=0, downloaded_at=NULL")
        c.execute("INSERT INTO x.state(k,v) VALUES('br_last_sync', ?)", (str(STATUS.get("last_sync") or time.time()),))
        c.execute("INSERT INTO x.state(k,v) VALUES('br_id', ?)", (bid,))
        c.commit()
        c.execute("DETACH DATABASE x")
    rescore_all(tmp, dict(OPT, **NEUTRAL))
    with sqlite3.connect(tmp) as c:
        c.execute("VACUUM")
    return tmp


def br_gzip(tmp):
    with open(tmp, "rb") as fi, gzip.open(tmp + ".gz", "wb", 6) as fo:
        while True:
            b = fi.read(1 << 20)
            if not b:
                break
            fo.write(b)
    os.remove(tmp)
    return tmp + ".gz"


def br_delta(tmp, prev):
    """Отпечатки всех строк копии и (если есть прошлая отправка) только новые/изменённые строки,
    удалённые ключи и изменившееся число раздающих."""
    d_new, s_new = {}, {}
    tabs = {t: {"cols": [], "rows": [], "del": []} for t in BR_TABLES}
    sids = []
    with sqlite3.connect(tmp) as c:
        for t in BR_TABLES:
            cols = [r[1] for r in c.execute("PRAGMA table_info(%s)" % t)]
            tabs[t]["cols"] = cols
            pki = [cols.index(k) for k in BR_PK[t]]
            vi = [cols.index(k) for k in BR_VOL.get(t, ())]
            for row in c.execute("SELECT * FROM %s" % t):
                key = t + json.dumps([row[i] for i in pki], ensure_ascii=False)
                base = [v for i, v in enumerate(row) if i not in vi]
                dg = hashlib.blake2b(json.dumps(base, ensure_ascii=False, default=str).encode(), digest_size=8).hexdigest()
                d_new[key] = dg
                vol = [row[i] for i in vi]
                if vi:
                    s_new[key] = vol
                if prev is None:
                    continue
                if prev["d"].get(key) != dg:
                    tabs[t]["rows"].append(list(row))
                elif vi and prev["s"].get(key) != vol:
                    sids.append([row[pki[0]]] + vol)
    if prev is not None:
        for key in set(prev["d"]) - set(d_new):
            t = next(x for x in BR_TABLES if key.startswith(x + "["))
            tabs[t]["del"].append(json.loads(key[len(t):]))
    return d_new, s_new, tabs, sids


def br_post(url, tok, data, mode):
    req = urllib.request.Request(url, data=data, method="POST",
                                 headers={"X-BR-Token": tok, "X-BR-Mode": mode, "Content-Type": "application/octet-stream"})
    try:
        with urllib.request.urlopen(req, timeout=600) as r:
            return r.status, r.read().decode()[:200]
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode(errors="replace")[:200]


def br_push_once(url, tok):
    """Раз в час: на VPS уходят только изменения с прошлой отправки. Полная копия — в первый раз
    или если на VPS база не та (потерял, пересоздан): он отвечает 409."""
    t0 = time.time()
    try:
        prev = json.load(open(BR_SENT))
    except Exception:
        prev = None
    bid = "%d" % (time.time() * 1000)
    tmp = br_export(bid)
    try:
        d_new, s_new, tabs, sids = br_delta(tmp, prev)
        sent, what = None, ""
        full_ts = (prev or {}).get("full_ts") or 0
        h = datetime.now(MSK).hour
        # полная копия раз в сутки ночью (3–6 МСК) — сверка; если ночью не вышло — не позже чем через 30 ч
        need_full = prev is None or (time.time() - full_ts > 20 * 3600 and 3 <= h < 6) or time.time() - full_ts > 30 * 3600
        if not need_full:
            body = gzip.compress(json.dumps({"base": prev["id"], "id": bid, "last_sync": STATUS.get("last_sync") or time.time(),
                                             "tables": tabs, "sid": sids}, ensure_ascii=False, default=str).encode(), 6)
            code, res = br_post(url, tok, body, "delta") if len(body) < 20 * 2**20 else (409, "много изменений")
            what = "изменения: строк %d, удалено %d, сидов %d" % (sum(len(x["rows"]) for x in tabs.values()),
                                                               sum(len(x["del"]) for x in tabs.values()), len(sids))
            if code == 200:
                sent = len(body)
            elif code != 409:
                raise RuntimeError("VPS ответил %s: %s" % (code, res))
        if sent is None:
            gz = br_gzip(tmp)
            with open(gz, "rb") as f:
                body = f.read()
            os.remove(gz)
            code, res = br_post(url, tok, body, "full")
            if code != 200:
                raise RuntimeError("VPS ответил %s: %s" % (code, res))
            sent, what, full_ts = len(body), "полная копия", time.time()
        with open(BR_SENT + ".tmp", "w") as f:
            json.dump({"id": bid, "d": d_new, "s": s_new, "full_ts": full_ts}, f)
        os.replace(BR_SENT + ".tmp", BR_SENT)
        log("Blackroom: отправлено %.0f КБ (%s) за %.0f с" % (sent / 1024, what, time.time() - t0))
    finally:
        if os.path.exists(tmp):
            os.remove(tmp)


def br_push_worker():
    url, tok = OPT.get("blackroom_push_url") or "", OPT.get("blackroom_token") or ""
    if not url or not tok:
        return
    time.sleep(180)
    while True:
        try:
            br_push_once(url, tok)
        except Exception as e:
            log("Blackroom: отправка не удалась:", e)
        time.sleep(60 * 60)       # раз в час (решение Димы 07.12)


def br_ingest(h):
    """VPS: принять свежую копию базы от домашней Витрины и подменить свою."""
    import hmac, shutil
    if not BR_TOKEN or not hmac.compare_digest(h.headers.get("X-BR-Token") or "", BR_TOKEN):
        return h.send(403, {"error": "forbidden"})
    n = int(h.headers.get("Content-Length") or 0)
    if not 0 < n < 300 * 2**20:
        return h.send(413, {"error": "size"})
    if h.headers.get("X-BR-Mode") == "delta":
        if n > 30 * 2**20:
            return h.send(409, {"error": "слишком большие изменения — нужна полная копия"})
        return br_apply_delta(h, gzip.decompress(h.rfile.read(n)))
    gz, new = os.path.join(DATA, "in.db.gz"), os.path.join(DATA, "in.db")
    with open(gz, "wb") as f:
        while n > 0:
            b = h.rfile.read(min(n, 1 << 20))
            if not b:
                break
            f.write(b)
            n -= len(b)
    with gzip.open(gz, "rb") as fi, open(new, "wb") as fo:
        shutil.copyfileobj(fi, fo, 1 << 20)
    os.remove(gz)
    with sqlite3.connect(new) as c:
        ok = c.execute("PRAGMA quick_check").fetchone()[0]
        nr = c.execute("SELECT COUNT(*) FROM releases").fetchone()[0]
        nf = c.execute("SELECT COUNT(*) FROM films").fetchone()[0]
        ls = c.execute("SELECT v FROM state WHERE k='br_last_sync'").fetchone()
        c.execute("INSERT OR IGNORE INTO state(k,v) VALUES('br_id','')")
    if ok != "ok" or nr < 1000:
        os.remove(new)
        return h.send(400, {"error": "bad db: %s, %d" % (ok, nr)})
    with LOCK:
        os.replace(new, DB_PATH)
    br_after()
    STATUS.update(last_sync=float(ls[0]) if ls else time.time(), last_error=None)
    log("Blackroom: принята полная копия — раздач %d, фильмов %d" % (nr, nf))
    return h.send(200, {"ok": True, "releases": nr, "films": nf})


def br_after():
    load_concert_keys()
    FV_CACHE.clear()
    PERSON_CACHE.clear()
    SEARCH_IDX.update(ts=0)
    INDEX.update(ts=0)


def br_apply_delta(h, raw):
    d = json.loads(raw)
    with LOCK, db() as c:
        cur = c.execute("SELECT v FROM state WHERE k='br_id'").fetchone()
        if not cur or cur[0] != d.get("base"):
            return h.send(409, {"error": "нужна полная копия"})
        n = 0
        for t, x in (d.get("tables") or {}).items():
            if t not in BR_PK:
                continue
            have = {r[1] for r in c.execute("PRAGMA table_info(%s)" % t)}
            cols = x["cols"]
            if not set(cols) <= have:
                return h.send(409, {"error": "другая схема — нужна полная копия"})
            if x["rows"]:
                c.executemany('INSERT OR REPLACE INTO %s (%s) VALUES (%s)' % (t, ",".join('"%s"' % k for k in cols),
                              ",".join("?" * len(cols))), x["rows"])
            for pk in x["del"]:
                c.execute("DELETE FROM %s WHERE %s" % (t, " AND ".join("%s=?" % k for k in BR_PK[t])), pk)
            n += len(x["rows"]) + len(x["del"])
        c.executemany("UPDATE releases SET sid=?, pir=? WHERE hash=?", [(a[1], a[2], a[0]) for a in d.get("sid") or []])
        c.execute("INSERT OR REPLACE INTO state(k,v) VALUES('br_id',?)", (d["id"],))
    br_after()
    STATUS.update(last_sync=float(d.get("last_sync") or time.time()), last_error=None)
    log("Blackroom: приняты изменения — строк %d, сидов %d" % (n, len(d.get("sid") or [])))
    return h.send(200, {"ok": True, "rows": n})


BR_GET = {"/", "/index.html", "/manifest.webmanifest", "/icon.png", "/apple-touch-icon.png",
          "/api/films", "/api/sound", "/api/card", "/api/search", "/api/person", "/api/status"}


# ---------------------------------------------------------------- Transmission
SID = {"v": ""}


def transmission(method, args, timeout=None):
    o = OPT
    tmo = timeout if timeout is not None else (90 if method == "torrent-remove" else 20)
    auth = (o["transmission_user"], o["transmission_password"]) if o["transmission_password"] else None
    for _ in range(3):
        with SID_LOCK:
            sid = SID["v"]
        try:
            return http_json(o["transmission_url"], {"method": method, "arguments": args},
                             headers={"X-Transmission-Session-Id": sid}, timeout=tmo, auth=auth)
        except urllib.error.HTTPError as e:
            if e.code == 409:
                new_sid = e.headers.get("X-Transmission-Session-Id", "")
                with SID_LOCK:
                    if new_sid and SID["v"] == sid:
                        SID["v"] = new_sid
                continue
            if e.code == 401:
                raise RuntimeError("Transmission не принял логин или пароль")
            raise
    raise RuntimeError("Transmission не выдал ключ сессии")


def tr_remove_safe(tid, h, delete_data=True):
    """Удаление раздачи с увеличенным таймаутом (90 с): если роутер долго удалял большой файл
    и ответил таймаутом, проверяем, не пропал ли торрент уже — иначе ложная ошибка в замене."""
    try:
        return transmission("torrent-remove", {"ids": [tid], "delete-local-data": delete_data}, timeout=90)
    except (TimeoutError, OSError, urllib.error.URLError) as e:
        log("Transmission torrent-remove %s: %s — проверяю, удалилась ли раздача" % (h[:8], e))
        time.sleep(5)
        ts = torrents_status_now()
        if ts is not None and h.lower() not in ts:
            log("Transmission torrent-remove %s: раздача уже удалена после таймаута" % h[:8])
            return {"result": "success"}
        raise


# ---------------------------------------------------------------- выдача
def human_size(b):
    return "%.1f ГБ" % (b / 2**30) if b else ""


def release_view(r):
    ff = json.loads(r["ffprobe"] or "[]")
    t = {"title": r["title"], "voices": json.loads(r["voices"] or "[]"),
         "quality": r["quality"], "videotype": r["videotype"], "size": r["size"]}
    fl = classify(t, ff)
    aud = fl["aud"]
    aud.sort(key=lambda a: (not (is_ru(a) and voice_ok(a)), not is_ru(a), -(a["ch"] or 0)))
    # перевод из названия раздачи — для неподписанных русских дорожек, если он там один
    rv_kinds = [k for k, rx in (("dub", r"\bДБ\b|\bDub\b"), ("mvo", r"\bПМ\b|\bMVO\b")) if re.search(rx, r["title"] or "")]
    rel_voice = rv_kinds[0] if len(rv_kinds) == 1 else ""
    badges = []
    if r["film_key"] in CONCERT_KEYS:
        ca, ctr, cnm = concert_audio(aud, r["title"] or "")
        if cnm:
            badges.append(["accent" if ca >= 3 else "", cnm + ("" if ctr or not ca else " (по названию)")])
    if fl["ru_atmos"]:
        top = [a for a in aud if is_ru(a) and voice_ok(a) and (a["dtsx"] or (a["raw"] == "truehd" and a["atmos"]))]
        sure = any(a["lang"].split("-")[0] in ("rus", "ru") for a in top)     # язык указан в файле, а не угадан по названию
        badges.append(["accent", ("RU " if sure or not top else "RU? ") +
                       ("Atmos" if any(a["atmos"] for a in top) else "DTS:X" if any(a["dtsx"] for a in top) else "TrueHD 7.1")
                       + next((" · " + ("Custom Atmos" if b == "Custom" else b) for b in map(lambda a: track_build(a["title"]), top) if b), "")])
    if r["quality"] >= 2160:
        badges.append(["", "2160p" + (" DV" if fl["dv"] else (" HDR" if fl["hdr"] else ""))])
    else:
        badges.append(["", "%sp" % r["quality"]])
    if fl["remux"]:
        badges.append(["", "Remux"])
    elif fl["webdl"]:
        badges.append(["", "WEB-DL"])
    if not fl["ru_atmos"] and any(is_ru(a) and voice_ok(a) and a["atmos"] and a["raw"] == "eac3" for a in aud):
        badges.append(["", "RU DD+ Atmos"])          # Atmos есть, но звук сжатый
    if not fl["ru_atmos"]:
        ru_ll = [a for a in aud if is_ru(a) and voice_ok(a) and audio_rank(a) == 3]
        if ru_ll:
            has_dub_ll = any((track_voice(a["title"]) or rel_voice) == "dub" for a in ru_ll)
            has_mvo_ll = any((track_voice(a["title"]) or rel_voice) == "mvo" for a in ru_ll)
            if has_dub_ll:
                badges.append(["accent", "RU Lossless"])
            elif has_mvo_ll:
                badges.append(["", "RU MVO Lossless"])
            else:
                badges.append(["", "RU Lossless"])
    if fl["en_atmos"]:
        badges.append(["", "EN " + ("Atmos" if any(a["atmos"] for a in aud if not is_ru(a)) else "TrueHD 7.1")])
    vi = video_info(ff, r["size"])
    dl_flag = r["downloaded"]
    if dl_flag and not BLACKROOM:
        ts = torrents_status()
        if ts is not None:
            t = ts.get(r["hash"])
            now = time.time()
            added = (r["downloaded_at"] if "downloaded_at" in r.keys() else 0) or 0
            if t is not None:
                done_at = t.get("doneDate") or 0
                if (t.get("percentDone") or 0) >= 1 and done_at and now - done_at > 3 * 86400:
                    dl_flag = 0
            elif now - added >= 120:
                dl_flag = 0
    return {
        "magnet": r["magnet"], "size_gb": round((r["size"] or 0) / 2**30, 1),
        "hash": r["hash"], "title": r["title"], "size": human_size(r["size"]),
        "trackers": json.loads(r["trackers"] or "[]"), "url": r["url"], "sid": r["sid"],
        "created": r["created"], "score": r["score"], "why": json.loads(r["why"] or "[]"),
        "downloaded": dl_flag, "badges": badges, "video": vi,
        "audio": [{"ru": is_ru(a) and voice_ok(a), "codec": a["codec"], "ch": a["chl"], "kbps": a["kbps"],
                   "title": a["title"], "lang": a["lang"],
                   "nice": track_nice(a, rel_voice if is_ru(a) else "") if is_ru(a) else ""} for a in aud],
    }


# ---------------------------------------------------------------- качество и медиатека
# Общая шкала для раздач и для фильмов из медиатеки (её же считает опись на Маке):
#   видео  = 10*уровень разрешения (2160→3, 1080→2, 720→1) + 2 за DV / 1 за HDR + 1 за Remux
#   звук   = лучшая русская дорожка: 4 Atmos/DTS:X, 3 без потерь, 2 многоканальная, 1 стерео, 0 нет
def res_level(h):
    return 3 if h >= 1600 else 2 if h >= 1000 else 1 if h >= 700 else 0


def audio_rank(a):
    raw, title = a["raw"], a["title"]
    # Atmos поверх сжатого DD+ (веб-раздачи) — не TrueHD: считаем обычным многоканальным
    if a["dtsx"] or (raw == "truehd" and a["atmos"]):
        return 4
    lossless = raw in ("truehd", "flac", "mlp") or raw.startswith("pcm") or \
        (raw == "dts" and (re.search(r"MA|HD|X", a.get("profile") or "") or re.search(r"\bMA\b|DTS-HD", title, re.I)
                          or (a["kbps"] or 0) >= 1600))
    if lossless and a["ch"] >= 6:
        return 3
    return 2 if a["ch"] >= 6 else 1


def main_ru_track(aud, rel_title=""):
    """Русская дорожка, по которой судим о звуке: сначала класс звука (Atmos > Lossless 5.1 > 5.1 > 2.0),
    при равном классе дубляж главнее многоголосого, затем Blu-Ray/лицензия, Atmos, каналы и битрейт.
    Авторские (AVO) и двухголосые (DVO) переводы не учитываются."""
    ru = [a for a in aud if is_ru(a) and voice_ok(a)]
    dub = [a for a in ru if track_voice(a["title"]) == "dub"]
    mvo = [a for a in ru if track_voice(a["title"]) == "mvo"]
    pool = (dub + mvo) if (dub or mvo) else ru
    if not pool:
        return None, ""
    tr = max(pool, key=lambda a: (
        audio_rank(a),
        1 if track_voice(a["title"]) == "dub" else 0,
        1 if re.search(r"blu-?ray|\bbd\b|лиценз|license", a["title"] or "", re.I) else 0,
        a["atmos"],
        a["ch"],
        a["kbps"] or 0,
    ))
    tv = track_voice(tr["title"])
    kind = "дубляж" if tv == "dub" else "многоголосый" if tv == "mvo" else ""
    if not kind:
        # у дорожки не подписан перевод — берём из названия раздачи
        kind = "дубляж" if re.search(r"\bДБ\b|дубляж|\bDub\b", rel_title, re.I) else \
            "многоголосый" if re.search(r"\bПМ\b|\bMVO\b", rel_title) else \
            "одноголосый" if re.search(r"\bАП\b|\bAVO\b|\bПД\b|\bDVO\b", rel_title) else ""
        if kind == "одноголосый":
            return None, kind
    return tr, kind


def track_name(a):
    raw = a["raw"]
    if a["dtsx"]:
        return "DTS:X"
    if a["atmos"]:
        return "TrueHD Atmos" if raw == "truehd" else a["codec"] + " Atmos" + (" (сжатый)" if raw == "eac3" else "")
    if raw == "dts" and audio_rank(a) == 3:
        return "DTS-HD MA " + a["chl"]
    return "%s %s" % (a["codec"], a["chl"])


def rank_tf(t, fl):
    v = 10 * res_level(t.get("quality") or 0) + (2 if fl["dv"] else 1 if fl["hdr"] else 0) + (1 if fl["remux"] else 0)
    if fl.get("concert"):
        return v, concert_audio(fl["aud"], t.get("title") or "")[0]
    tr, _ = main_ru_track(fl["aud"], t.get("title") or "")
    # дорожки неизвестны — считаем скромно: дубляж/многоголосый как обычный многоканальный
    a = audio_rank(tr) if tr else (2 if fl["dub"] or fl["mvo"] else 0)
    return v, a


def release_rank(r):
    return r["rv"] or 0, r["ra"] or 0


TRANSLIT = dict(zip("абвгдежзийклмнопрстуфхцчшщъыьэюя",
                    ["a", "b", "v", "g", "d", "e", "zh", "z", "i", "i", "k", "l", "m", "n", "o", "p", "r", "s", "t",
                     "u", "f", "h", "ts", "ch", "sh", "sch", "", "y", "", "e", "yu", "ya"]))
ROMAN = {"ii": "2", "iii": "3", "iv": "4", "v": "5", "vi": "6", "vii": "7", "viii": "8", "ix": "9", "x": "10"}
WORDNUM = {"one": "1", "two": "2", "three": "3", "four": "4", "five": "5", "первая": "1", "вторая": "2", "третья": "3"}


def norm_title(s):
    """Название к общему виду: латиница, без знаков, римские и словесные номера частей — цифрами."""
    s = (s or "").lower().replace("ё", "е").replace("&", " and ")
    words = re.findall(r"[0-9a-zа-я]+", s)
    words = [ROMAN.get(w, WORDNUM.get(w, w)) for w in words if w not in ("the", "a", "an", "part", "часть")]
    s = "".join(words)
    s = "".join(TRANSLIT.get(ch, ch) for ch in s)
    return s.replace("kh", "h").replace("j", "i").replace("y", "i").replace("w", "v")


def library():
    lib = json.loads(state_get("library", "[]"))
    by_tmdb, by_name = {}, {}
    for x in lib:
        if x.get("tmdb"):
            by_tmdb.setdefault(int(x["tmdb"]), []).append(x)
        for k in {norm_title(n) for n in (x.get("orig"), x.get("title")) if n}:
            if x.get("year"):
                by_name.setdefault((k, int(x["year"])), []).append(x)
    return by_tmdb, by_name


def owned(f, lib):
    by_tmdb, by_name = lib
    if f["tmdb_id"] and f["tmdb_kind"] == "movie" and f["tmdb_id"] in by_tmdb:
        return by_tmdb[f["tmdb_id"]]
    for n in (f["orig"], f["name"]):
        for dy in (0, -1, 1):
            k = (norm_title(n), (f["year"] or 0) + dy)
            if n and f["year"] and k in by_name:
                return by_name[k]
    return []


def film_rejected(f, kind="movie"):
    """Жёсткие правила: жанры, слабые комедии, старое кино кроме признанной классики."""
    if kind == "concert" or not f["tmdb_done"]:
        return False
    genres = [g.strip().lower() for g in (f["genres"] or "").split(",") if g.strip()]
    if any(g.lower() in genres for g in OPT["exclude_genres"]):
        return True
    r, v = f["rating"] or 0, f["votes"] or 0
    if "комедия" in genres and r < OPT["comedy_min_rating"]:
        return True
    if kind == "movie" and f["year"] and f["year"] < OPT["min_year"] and not (r >= OPT["classic_min_rating"] and v >= OPT["classic_min_votes"]):
        return True
    return False


def season_label(ss):
    if not ss:
        return ""
    if len(ss) == 1:
        return "Сезон %d" % ss[0]
    return "Сезоны %d–%d" % (ss[0], ss[-1]) if ss == list(range(ss[0], ss[-1] + 1)) else "Сезоны " + ", ".join(map(str, ss))


def episodes_label(ep, total_tmdb):
    if not ep:
        return ""
    a, b, n = ep
    n = n or total_tmdb or 0
    txt = ("серия %d" % a if a == b else "серии %d–%d" % (a, b)) + (" из %d" % n if n else "")
    if a > 1:
        txt += " — не весь сезон"
    elif n and b < n:
        txt += " — сезон ещё не полный"
    return txt


def quality_key(r):
    """Качество: сезон целиком (если известно), приоритет — лучший русский звук, затем видео."""
    ep = json.loads(r["episodes"] or "null") if "episodes" in r.keys() else None
    complete = 0 if (ep and (ep[0] > 1 or (ep[2] and ep[1] < ep[2]))) else 1
    v, a = release_rank(r)
    return (complete, a, v)


def rel_key(r):
    """Чем лучше раздача: качество, наличие реального ffprobe, оценка, живые сиды, размер."""
    return quality_key(r) + (1 if len(r["ffprobe"] or "") > 2 else 0, r["score"] or 0, 1 if (r["sid"] or 0) > 0 else 0, r["size"] or 0)


CONCERT_KEYS = set()      # картины-концерты: звук по лучшей дорожке любого языка, без «RUS»


def load_concert_keys():
    with db() as c:
        CONCERT_KEYS.clear()
        CONCERT_KEYS.update(r[0] for r in c.execute("SELECT key FROM films WHERE kind='concert'"))


def release_label(r):
    """Коротко о качестве раздачи: «4K DV Remux, RUS Atmos/DTS:X» (у концертов — «4K DV Remux, TrueHD Atmos 7.1»)."""
    t = {"title": r["title"], "voices": json.loads(r["voices"] or "[]"), "quality": r["quality"],
         "videotype": r["videotype"], "size": r["size"]}
    fl = classify(t, json.loads(r["ffprobe"] or "[]"))
    v, a = release_rank(r)
    vid = "%s%s%s" % ({3: "4K", 2: "1080p", 1: "720p"}.get(res_level(r["quality"] or 0), "SD"),
                      " DV" if fl["dv"] else " HDR" if fl["hdr"] else "", " Remux" if fl["remux"] else "")
    if r["film_key"] in CONCERT_KEYS:
        nm = concert_audio(fl["aud"], r["title"] or "")[2]
        return "%s, %s" % (vid, nm or "звук не указан")
    tr, kind = main_ru_track(fl["aud"], r["title"] or "")
    if tr:
        vk = {"дубляж": "dub", "многоголосый": "mvo"}.get(kind, "")
        st = track_studio(tr["title"], vk) if vk else ""
        b = track_build(tr["title"])
        kind = ("проф. многоголосый" if kind == "многоголосый" else kind) + (" " + st if st else "")
        b = " (%s)" % ("RusAtmos" if b == "RusAtmos" else "Custom Atmos") if b and audio_rank(tr) == 4 else \
            " (%s)" % b if b else ""
    snd = ("%s %s%s" % (kind, track_name(tr), b)).strip() if tr else \
        {4: "Atmos/DTS:X", 3: "без потерь", 2: "5.1", 1: "стерео", 0: "?"}[a]
    return "%s, RUS %s" % (vid, snd)


TR_CACHE = {"ts": 0, "data": None}


def torrents_status():
    """Состояние торрентов для страницы: из копии, которую фоновый поток обновляет раз в 10 с.
    Страница никогда не ждёт Transmission (когда роутер занят диском, он отвечает по 20+ с).
    None — Transmission не отвечает дольше 3 минут."""
    if time.time() - TR_CACHE["ts"] < 180:
        return TR_CACHE["data"]
    return None


def tr_cache_worker():
    while True:
        d = torrents_status_now()
        if d is not None:
            TR_CACHE.update(ts=time.time(), data=d)
        try:
            play_guard_tick()
        except Exception as e:
            log("Zidoo-запас:", e)
        time.sleep(10)


# ---------- Запас под фильм на Zidoo (решение Димы 07.12) ----------
# Пока на Zidoo идёт фильм (играет или на паузе) — фильму оставляем полосу: UHD Blu-ray до 128 Мбит/с ≈ 16 МБ/с.
# Перенос на компьютер важнее закачек: перенос — до 30 МБ/с (вместо 50), Transmission — до 8 МБ/с на приём
# (вместо его обычного лимита; обычный запоминается и возвращается, когда фильм выключили).
# Признак — HTTP-ответ самого Zidoo (:9529 getPlayStatus): HA-сущность Zidoo врёт (07.12 «пауза» при идущем фильме).
PLAY = {"on": False, "ts": 0, "path": "", "last_seen": 0}
PLAY_COPY_RATE, PLAY_TR_DOWN, PLAY_TR_UP = 12e6, 3000, 1000    # байт/с; КБ/с для Transmission (07.12: при 50+8 фильм с SSD роутера тормозил — iowait 66%)


def zidoo_playing():
    """Фильм на Zidoo открыт (играет или пауза)? Zidoo в режиме ожидания не отвечает — значит, нет."""
    try:
        req = urllib.request.Request(ZIDOO_API.replace("ZidooPoster/", "ZidooVideoPlay/getPlayStatus"))
        with urllib.request.urlopen(req, timeout=3) as r:
            d = json.loads(r.read().decode("utf-8", "replace"))
    except Exception:
        return False, ""
    v = d.get("video") if isinstance(d, dict) else None
    if isinstance(v, dict) and v.get("path") and (v.get("duration") or 0) > 0:
        PLAY["pos"], PLAY["st"] = v.get("currentPosition") or 0, v.get("status")
        return True, v.get("path")
    return False, ""


def pc_rate():
    """Потолок переноса. Во время фильма — из настройки play_copy_rate (МБ/с, подобрана замером), иначе 50 МБ/с."""
    with PLAY_LOCK:
        if not PLAY["on"]:
            return PC_RATE_LIMIT
        if time.time() - PLAY.get("rate_ts", 0) > 15:
            PLAY["rate"] = float(state_get("play_copy_rate", "0") or 0) * 1e6 or PLAY_COPY_RATE
            PLAY["rate_ts"] = time.time()
        return PLAY.get("rate") or PLAY_COPY_RATE


def play_guard_tick():
    now = time.time()
    if now - PLAY["ts"] < 20:
        return
    PLAY["ts"] = now
    on, path = zidoo_playing()
    missed = False
    if on:
        PLAY["last_seen"] = now
        PLAY["missed"] = False
    elif PLAY["on"] and now - PLAY["last_seen"] < 120:
        on = True             # пропуск одного ответа или переключение фильма — лимиты не дёргаем
        missed = True
        PLAY["missed"] = True
    saved = state_get("tr_limit_saved", "")
    if on and not saved:
        tb = turbo_get()
        if tb and tb.get("tr_saved"):
            tr_save = dict(tb["tr_saved"])
        else:
            s = (transmission("session-get", {}).get("arguments") or {})
            en_down = bool(s.get("speed-limit-down-enabled"))
            if en_down and (s.get("speed-limit-down") or 0) <= PLAY_TR_DOWN:
                s.update({"speed-limit-down-enabled": True, "speed-limit-down": 30000, "speed-limit-up-enabled": True, "speed-limit-up": 3000})
            tr_save = {
                "en": bool(s.get("speed-limit-down-enabled")), "down": int(s.get("speed-limit-down") or 30000),
                "uen": bool(s.get("speed-limit-up-enabled", True)), "up": int(s.get("speed-limit-up") or 3000),
                "alt_en": bool(s.get("alt-speed-enabled")),
            }
        state_set("play_copy_rate", int(PLAY_COPY_RATE / 1e6))
        with PLAY_LOCK:
            PLAY["rate"] = PLAY_COPY_RATE
            PLAY["rate_ts"] = now
        if not (tb and tb.get("force")):
            transmission("session-set", {"speed-limit-down-enabled": True, "speed-limit-down": PLAY_TR_DOWN,
                                         "speed-limit-up-enabled": True, "speed-limit-up": PLAY_TR_UP,
                                         "alt-speed-enabled": False})
        state_set("tr_limit_saved", json.dumps(tr_save))
        log("Zidoo: идёт фильм (%s) — запас под него: перенос до %d МБ/с, закачки до %d МБ/с, отдача до %d МБ/с"
            % (path.rsplit("/", 1)[-1][:60], int(PLAY_COPY_RATE / 1e6), PLAY_TR_DOWN // 1000, PLAY_TR_UP // 1000))
    elif not on and saved:
        x = json.loads(saved)
        transmission("session-set", {"speed-limit-down-enabled": bool(x.get("en")), "speed-limit-down": int(x.get("down") or 30000),
                                     "speed-limit-up-enabled": bool(x.get("uen", True)), "speed-limit-up": int(x.get("up") or 3000),
                                     "alt-speed-enabled": bool(x.get("alt_en", False))})
        state_set("tr_limit_saved", "")
        state_set("play_copy_rate", "")
        with PLAY_LOCK:
            PLAY["rate_ts"] = 0
        log("Zidoo: фильм выключили — обычные скорости (закачки до %s КБ/с, перенос до 50 МБ/с)" % x.get("down"))
    with PLAY_LOCK:
        PLAY["on"], PLAY["path"] = on, path
    if on:
        if not missed:
            auto_tune(now)
    else:
        PLAY.pop("tune", None)
        PLAY["missed"] = False


# Автоподбор скоростей во время фильма (Дима 07.12: «алгоритм шагами — в Витрину»).
# Признаки перегрузки SSD роутера (Витрина не видит iowait роутера напрямую):
#  1) фильм идёт рывками — позиция Zidoo растёт медленнее часов (буферизация);
#  2) перенос не дотягивает до своего потолка — диск/роутер не успевает.
# Нагрузка растёт → сначала режем закачки, потом перенос. Всё в норме 5 мин после снижения → поднимаем
# сначала перенос, потом закачки. Пределы: перенос 8–30 МБ/с, закачки 1–8 МБ/с. Замер 07.12: при фильме
# роутер даёт переносу ~20 МБ/с (потолок 25 — всё равно 20), iowait 10–25%.
TUNE_COPY = (8, 30)
TUNE_TR = (1000, 8000)


def auto_tune(now):
    copying = bool(REPLACE) or "переношу" in (STATUS.get("moving") or "")
    t = PLAY.setdefault("tune", {"ts": now, "bytes": PLAY.get("bytes", 0), "pos": PLAY.get("pos", 0),
                                 "down": now, "up": now, "tr": PLAY_TR_DOWN, "copying": copying})
    dt = now - t["ts"]
    if dt < 60:
        return
    moved = (PLAY.get("bytes", 0) - t["bytes"]) / dt
    adv = (PLAY.get("pos", 0) - t["pos"]) / 1000.0
    cap = float(state_get("play_copy_rate", "0") or 0) or PLAY_COPY_RATE / 1e6
    st = PLAY.get("st")
    # Рывки: фильм играет (st == 1) и отстаёт от часов, или буферизация (st не 0 и не 1) при отсутствии прогресса
    stutter = (st == 1 and adv < dt * 0.9 and adv >= 0) or (st not in (None, 0, 1) and adv == 0)
    # Не режем за неполное окно, если перенос стартовал уже после начала минутного интервала
    short = copying and t.get("copying", True) and moved < cap * 1e6 * 0.85
    new_cap, new_tr, why = cap, t["tr"], ""
    if stutter:
        new_tr, new_cap, why = TUNE_TR[0], max(TUNE_COPY[0], cap - 6), "фильм идёт рывками"
    elif short and t["tr"] > TUNE_TR[0]:
        new_tr, why = TUNE_TR[0], "перенос не успевает — сначала закачки"
    elif short and moved < cap * 1e6 * 0.7:
        new_cap, why = max(TUNE_COPY[0], cap - 4), "перенос не успевает"
    elif st == 1 and now - t["down"] > 300 and now - t.get("up", 0) > 300 and (not copying or moved >= cap * 1e6 * 0.95):
        if copying and cap < TUNE_COPY[1]:
            new_cap, why = min(TUNE_COPY[1], cap + 2), "всё в норме — перенос быстрее"
        elif t["tr"] < TUNE_TR[1]:
            new_tr, why = min(TUNE_TR[1], t["tr"] + 1000), "всё в норме — закачки быстрее"
    tb = turbo_get()
    if tb and tb.get("force"):
        new_tr = t["tr"]
    if new_tr != t["tr"]:
        transmission("session-set", {"speed-limit-down-enabled": True, "speed-limit-down": int(new_tr), "alt-speed-enabled": False})
    if new_cap != cap:
        state_set("play_copy_rate", new_cap)
        with PLAY_LOCK:
            PLAY["rate"] = new_cap * 1e6
            PLAY["rate_ts"] = now
    if why and (new_cap != cap or new_tr != t["tr"]):
        log("скорость при фильме: %s → перенос %g МБ/с, закачки %d МБ/с (перенос шёл %.1f МБ/с, фильм %.0f с за %.0f с)"
            % (why, new_cap, new_tr // 1000, moved / 1e6, adv, dt))
    down = now if (new_cap < cap or new_tr < t["tr"]) else t["down"]
    up = now if (new_cap > cap or new_tr > t["tr"]) else t.get("up", t["down"])
    PLAY["tune"] = {"ts": now, "bytes": PLAY.get("bytes", 0), "pos": PLAY.get("pos", 0),
                    "down": down, "up": up, "tr": new_tr, "copying": copying}


def torrents_status_now():
    """Состояние торрентов в Transmission по хешу (запрос сейчас); None — Transmission не ответил."""
    try:
        res = transmission("torrent-get", {"fields": ["id", "hashString", "percentDone", "rateDownload", "eta", "status",
                                                      "error", "errorString", "peersSendingToUs", "doneDate",
                                                      "addedDate", "leftUntilDone", "totalSize", "sizeWhenDone"]})
    except Exception as e:
        log("Transmission:", e)
        return None
    return {t["hashString"].lower(): t for t in (res.get("arguments") or {}).get("torrents") or []}


# ---------------------------------------------------------------- Турборежим для одного фильма/сериала
# Временно ставит остальные активные закачки на паузу (отдельно от space_paused/paused_ids),
# даёт выбранному максимальный приоритет и снимает лимит скорости. Для сериала mode="one"
# качает строго 1 ближайшую недокачанную серию (todo[:1]) с проверкой каждые 10 с.
TURBO_LOCK = threading.Lock()


def turbo_get():
    raw = state_get("turbo_state", "")
    if not raw:
        return None
    try:
        d = json.loads(raw)
        return d if isinstance(d, dict) and d.get("hash") else None
    except Exception:
        return None


def _turbo_stop_locked(reason="выключен"):
    st = turbo_get()
    if not st:
        return False
    h = st["hash"]
    paused = st.get("paused") or []
    space_wait = set(json.loads(state_get("space_paused", "[]") or "[]"))
    try:
        res = transmission("torrent-get", {"fields": ["id", "hashString", "status"]})
        by = {t["hashString"].lower(): t for t in (res.get("arguments") or {}).get("torrents") or []}
        if h in by:
            transmission("torrent-set", {"ids": [by[h]["id"]], "bandwidthPriority": 0})
        resume_ids = [by[px]["id"] for px in paused if px in by and px not in space_wait and by[px]["status"] == 0]
        if resume_ids:
            transmission("torrent-start", {"ids": resume_ids})
            TR_WATCH["ours"] -= set(resume_ids)
        saved = st.get("tr_saved")
        if saved and not state_get("tr_limit_saved", ""):
            transmission("session-set", {
                "speed-limit-down-enabled": bool(saved.get("en")),
                "speed-limit-down": int(saved.get("down") or 30000),
                "speed-limit-up-enabled": bool(saved.get("uen", True)),
                "speed-limit-up": int(saved.get("up") or 3000),
                "alt-speed-enabled": bool(saved.get("alt_en", False)),
            })
        elif state_get("tr_limit_saved", ""):
            transmission("session-set", {
                "speed-limit-down-enabled": True, "speed-limit-down": PLAY_TR_DOWN,
                "speed-limit-up-enabled": True, "speed-limit-up": PLAY_TR_UP,
                "alt-speed-enabled": False,
            })
    except Exception as e:
        log("турбо: ошибка восстановления:", e)
        return False
    state_set("turbo_state", "")
    log("турборежим: остановлен для %s (%s)" % (h[:8], reason))
    return True


def turbo_stop(reason="выключен", run_ep=True):
    with TURBO_LOCK:
        ok = _turbo_stop_locked(reason)
    if ok and run_ep:
        try:
            if OPT["transmission_password"]:
                episodes_tick()
        except Exception:
            pass
    return ok


def turbo_start(h, mode="one", force=False):
    h = (h or "").lower()
    if not h:
        raise ValueError("не указан торрент")
    if PLAY.get("on") and not force:
        return {"confirm_zidoo": True}
    with TURBO_LOCK:
        cur = turbo_get()
        if cur and cur["hash"] != h:
            _turbo_stop_locked("переключён на другую загрузку")
        elif cur and cur["hash"] == h:
            cur["mode"] = "one" if mode != "all" else "all"
            cur["force"] = bool(force)
            state_set("turbo_state", json.dumps(cur))
            out = {"ok": True, "active": True, "hash": h, "mode": cur["mode"]}
            run_ep_after = True
        else:
            run_ep_after = False
            out = None
        if out is None:
            res = transmission("torrent-get", {"fields": ["id", "hashString", "status", "percentDone", "name", "files"]})
            ts = (res.get("arguments") or {}).get("torrents") or []
            by = {t["hashString"].lower(): t for t in ts}
            target = by.get(h)
            if not target:
                raise LookupError("раздача не найдена в Transmission")
            ep_active = bool((EPISODES.get(h) or {}).get("active"))
            if not ep_active and target.get("files"):
                vfiles = [f for f in target["files"] if f["name"].lower().endswith(VIDEO_EXT)]
                if len(vfiles) >= 2 and any((f.get("bytesCompleted") or 0) < (f.get("length") or 0) for f in vfiles):
                    ep_active = True
            if (target.get("percentDone") or 0) >= 1 and not ep_active:
                raise RuntimeError("уже скачано — турборежим не нужен")
            other = [t for t in ts if t["hashString"].lower() != h and t["status"] in (1, 2, 3, 4)]
            other_ids = [t["id"] for t in other]
            other_hashes = [t["hashString"].lower() for t in other]
            s = (transmission("session-get", {}).get("arguments") or {})
            tr_saved = {
                "en": bool(s.get("speed-limit-down-enabled")),
                "down": int(s.get("speed-limit-down") or 30000),
                "uen": bool(s.get("speed-limit-up-enabled", True)),
                "up": int(s.get("speed-limit-up") or 3000),
                "alt_en": bool(s.get("alt-speed-enabled")),
            }
            if other_ids:
                TR_WATCH["ours"] |= set(other_ids)
                transmission("torrent-stop", {"ids": other_ids})
            transmission("queue-move-top", {"ids": [target["id"]]})
            transmission("torrent-set", {"ids": [target["id"]], "bandwidthPriority": 1})
            transmission("torrent-start", {"ids": [target["id"]]})
            transmission("session-set", {"speed-limit-down-enabled": False, "alt-speed-enabled": False})
            mode = "one" if mode != "all" else "all"
            state_set("turbo_state", json.dumps({
                "hash": h, "mode": mode, "force": bool(force), "paused": other_hashes,
                "tr_saved": None if state_get("tr_limit_saved", "") else tr_saved, "ts": time.time(),
            }))
            log("турборежим: включён для «%s» (%s), на паузе других: %d" % (target["name"][:40], mode, len(other_hashes)))
            out = {"ok": True, "active": True, "hash": h, "mode": mode, "paused": len(other_hashes)}
            run_ep_after = True
    if run_ep_after:
        try:
            episodes_tick()
        except Exception:
            pass
    return out


# ---------------------------------------------------------------- серии по порядку
VIDEO_EXT = (".mkv", ".mp4", ".m4v", ".ts", ".m2ts", ".avi", ".mov", ".webm")
EPISODES = {}   # хеш -> {"ready": N, "total": M, "active": bool}


def natural_key(name):
    return [int(x) if x.isdigit() else x.lower() for x in re.split(r"(\d+)", name)]


def episodes_tick():
    """Сериалы из Витрины качаем по сериям: обычно 2 ближайшие недокачанные (первая с высоким приоритетом),
    а в турборежиме (mode='one') — строго 1 ближайшая, чтобы 100% канала ушло в неё."""
    with db() as c:
        hashes = {r["hash"] for r in c.execute(
            "SELECT hash FROM releases WHERE downloaded=1 AND seasons IS NOT NULL AND seasons NOT IN ('', '[]')")}
    turbo = turbo_get()
    if not hashes:
        if turbo:
            ts_ = torrents_status_now()
            if ts_ is not None:
                tt = ts_.get(turbo["hash"])
                if not tt or ((tt.get("totalSize") or 0) > 0 and (tt.get("sizeWhenDone") or 0) >= (tt.get("totalSize") or 0) and (tt.get("percentDone") or 0) >= 1):
                    turbo_stop("готово 100%" if tt else "раздача пропала", run_ep=False)
        return
    res = transmission("torrent-get", {"fields": ["id", "hashString", "files", "fileStats", "percentDone", "totalSize", "sizeWhenDone"]})
    ts_list = (res.get("arguments") or {}).get("torrents") or []
    if turbo and turbo["hash"] not in hashes:
        tt = next((x for x in ts_list if x["hashString"].lower() == turbo["hash"]), None)
        if not tt or ((tt.get("totalSize") or 0) > 0 and (tt.get("sizeWhenDone") or 0) >= (tt.get("totalSize") or 0) and (tt.get("percentDone") or 0) >= 1):
            turbo_stop("готово 100%" if tt else "раздача пропала", run_ep=False)
            turbo = None
    elif turbo and turbo["hash"] in hashes:
        if not any(x["hashString"].lower() == turbo["hash"] for x in ts_list):
            turbo_stop("раздача пропала", run_ep=False)
            turbo = None
    for t in ts_list:
        h = t["hashString"].lower()
        if h not in hashes or not t.get("files"):
            continue
        files, stats = t["files"], t["fileStats"]
        eps = sorted([i for i, f in enumerate(files) if f["name"].lower().endswith(VIDEO_EXT)],
                     key=lambda i: natural_key(files[i]["name"]))
        if len(eps) < 2:
            if turbo and turbo["hash"] == h and (t.get("totalSize") or 0) > 0 and (t.get("sizeWhenDone") or 0) >= (t.get("totalSize") or 0) and (t.get("percentDone") or 0) >= 1:
                turbo_stop("готово 100%", run_ep=False)
                turbo = None
            continue
        done = [i for i, f in enumerate(files) if i in eps and f["bytesCompleted"] >= f["length"]]
        done_set = set(done)
        todo = [i for i in eps if i not in done_set]
        strict_one = bool(turbo and turbo["hash"] == h and turbo.get("mode", "one") == "one")
        window = set(todo[:1 if strict_one else 2])
        want = set(range(len(files))) - set(eps) | done_set | window if todo else set(range(len(files)))
        cur_pct = 0
        if todo:
            f0 = files[todo[0]]
            cur_pct = int((f0["bytesCompleted"] or 0) * 100 / max(f0["length"] or 1, 1))
        EPISODES[h] = {"ready": len(done), "total": len(eps), "active": bool(todo),
                       "cur_pct": cur_pct, "strict": strict_one}
        cur = {i for i, st in enumerate(stats) if st.get("wanted")}
        args = {}
        if cur != want:
            args["files-wanted"] = sorted(want)
            unwanted = sorted(set(range(len(files))) - want)
            if unwanted:
                args["files-unwanted"] = unwanted
        if todo:
            if stats[todo[0]].get("priority") != 1:
                args["priority-high"] = [todo[0]]
            others = [i for i in window if i != todo[0] and stats[i].get("priority") != 0]
            if others:
                args["priority-normal"] = others
        if args:
            args["ids"] = [t["id"]]
            transmission("torrent-set", args)
            log("серии по порядку%s: %s — готово %d из %d, качаю %s" % (
                " [турбо]" if strict_one else "", h[:8], len(done), len(eps),
                ", ".join(files[i]["name"].split("/")[-1] for i in sorted(window, key=lambda i: natural_key(files[i]["name"])))))
        if turbo and turbo["hash"] == h and not todo:
            turbo_stop("готово 100%", run_ep=False)
            turbo = None


def episodes_worker():
    while True:
        try:
            if OPT["transmission_password"]:
                episodes_tick()
        except Exception as e:
            log("серии по порядку:", e)
        time.sleep(10 if turbo_get() else 60)


# ---------------------------------------------------------------- замена копии в медиатеке
# «Заменить»: новая версия качается на роутер; когда готова — переносится на место старой копии
# (на компьютер — по сети, рядом с постером и описанием), размер сверяется, и только потом старая удаляется.
# Ночью (23:00–8:00 МСК) компьютер не будим и на нём ничего не делаем — он в детской.
# Днём компьютер только будим (никогда не выключаем и не усыпляем): за ним могут работать дочь или жена.
PC_IP, PC_MAC = "192.168.1.142", "f4:b5:20:29:eb:31"
LOCS = {"pc:Films1": ("192.168.1.142", "Films1", ""),
        "pc:1 5Gb": ("192.168.1.142", "1 5Gb", ""),
        "pc:Films SSD": ("192.168.1.142", "Films SSD", ""),
        "router:download": ("192.168.1.1", "EXT4-6gxQUz90", "Transmision/download")}
DISKS = ["pc:Films1", "pc:1 5Gb", "pc:Films SSD"]      # куда класть на компьютере: 6 ТБ, потом 1,5 ТБ, потом SSD
MARGIN = 20 * 2**30                                    # диск не забиваем под завязку
OFFLOAD_LOW, OFFLOAD_TARGET = 200 * 2**30, 300 * 2**30  # на роутере меньше 200 ГБ — освобождаем до 300 ГБ
MSK = timezone(timedelta(hours=3))
REPLACE = {}    # хеш -> {"pct": N} — ход переноса для «Загрузок»
SMB_LOCK = threading.Lock()


def is_night(now=None):
    n = now or datetime.now(MSK)
    m = n.hour * 60 + n.minute
    return m >= 23 * 60 or m < 8 * 60


PC_SPEED_DEFAULT = 110e6        # байт/с роутер -> компьютер (замер 05–06.12); уточняется по каждой копии
PC_RATE_LIMIT = 50e6            # потолок переноса (решение Димы 06.12): за компьютером могут работать — сеть не забиваем
PC_MARGIN = 600                 # запас 10 минут


def pc_time_left(now=None):
    """Сколько секунд осталось до 23:00 (ночью — 0)."""
    n = now or datetime.now(MSK)
    if is_night(n):
        return 0
    return (n.replace(hour=23, minute=0, second=0, microsecond=0) - n).total_seconds()


def pc_need(nbytes):
    """Сколько секунд займёт работа с компьютером: перенос nbytes по реальной скорости + 10 минут запаса."""
    sp = min(float(state_get("pc_speed", "0") or 0) or PC_SPEED_DEFAULT, pc_rate())
    return nbytes / sp + PC_MARGIN


def pc_fits(nbytes, now=None):
    """Успеем ли до 23:00. Не успеваем — компьютер не будим и не начинаем, всё откладывается на 8:00."""
    return pc_need(nbytes) <= pc_time_left(now)


def pc_may_wake(now=None):
    """С 8:00 до 23:00 компьютер можно будить всегда, когда нужно (решение Димы 07.12: правило
    «выключили — до завтра не будить» убрано). Экран гасит задача «VitrinaScreenAuto» на самом компьютере,
    если за ним никого нет; выключать и усыплять компьютер Витрина не умеет и не будет."""
    return True


def pc_lost(what):
    """Сбой посреди работы с компьютером: если он пропал из сети и полторы минуты не появился — его выключили
    (или он сам перезагрузился). Попытку не считаем, через 10 минут Витрина разбудит его снова."""
    for _ in range(9):
        if pc_online():
            return False
        time.sleep(10)
    if not pc_online():
        log("компьютер пропал из сети во время «%s» — разбужу снова через 10 минут" % what)
        return True
    return False


def pc_online():
    import socket
    try:
        socket.create_connection((PC_IP, 445), 2).close()
        return True
    except OSError:
        return False


def wake_pc():
    tok = os.environ.get("SUPERVISOR_TOKEN")
    if not tok:
        raise RuntimeError("нет доступа к Home Assistant для включения компьютера")
    http_json("http://supervisor/core/api/services/wake_on_lan/send_magic_packet",
              {"mac": PC_MAC, "broadcast_address": "192.168.1.255"},
              headers={"Authorization": "Bearer " + tok}, timeout=20)


def smb(srv):
    """Гостевая сессия SMB. SMB 3.0.2: роутер рвёт соединение на 3.1.1."""
    import smbclient
    from smbclient import _pool
    from smbprotocol.connection import Connection, Dialects
    with SMB_LOCK:
        smbclient.ClientConfig(require_secure_negotiate=False)
        key = "%s:445" % srv
        c = _pool._SMB_CONNECTIONS.get(key)
        if not c or not c.transport.connected:
            c = Connection(smbclient.ClientConfig().client_guid, srv, 445, require_signing=False)
            c.connect(dialect=Dialects.SMB_3_0_2, timeout=15)
            _pool._SMB_CONNECTIONS[key] = c
        smbclient.register_session(srv, username="guest", password="", require_signing=False,
                                   auth_protocol="ntlm", encrypt=False, connection_timeout=15)
    return smbclient


def smb_drop(srv):
    with SMB_LOCK:
        try:
            from smbclient import _pool
            c = _pool._SMB_CONNECTIONS.pop("%s:445" % srv, None)
            if c:
                c.disconnect(close=True)
        except Exception:
            pass


def unc(loc, rel):
    srv, share, base = LOCS[loc]
    import unicodedata
    rel = unicodedata.normalize("NFC", rel)     # Мак пишет «й»/«ё» разложенными, Windows — составными
    parts = [x for x in (base + "/" + rel).replace("\\", "/").split("/") if x]
    return "\\\\%s\\%s" % (srv, share) + "".join("\\" + x for x in parts)


def disk_free(loc):
    return smb(LOCS[loc][0]).stat_volume(unc(loc, "")).caller_available_size


def pick_disk(need):
    frees = []
    for loc in DISKS:
        free = disk_free(loc)
        if free >= need + MARGIN:
            return loc
        frees.append("%s %.0f ГБ" % (LOCS[loc][1], free / 2**30))
    raise RuntimeError("на всех дисках компьютера мало места (нужно %.0f ГБ; свободно: %s)" % (need / 2**30, ", ".join(frees)))


def sidecars(loc, d, base):
    """Постер, фон, описание рядом с видео: «<имя>-poster.jpg», «<имя>.nfo» и т. п."""
    try:
        names = smb(LOCS[loc][0]).listdir(unc(loc, d))
    except OSError:
        return []
    # «Alpha-poster.jpg» — постер «Alpha.mkv», но «Alpha.2160p-poster.jpg» — постер соседнего «Alpha.2160p.mkv»
    longer = [os.path.splitext(nm)[0] for nm in names if nm.lower().endswith(VIDEO_EXT)]
    longer = [vb for vb in longer if len(vb) > len(base) and vb.startswith(base)]
    return [nm for nm in names if nm.startswith(base) and len(nm) > len(base) and nm[len(base)] in "-."
            and not nm.lower().endswith(VIDEO_EXT) and not nm.lower().endswith(".deleted")
            and not any(nm.startswith(vb) and len(nm) > len(vb) and nm[len(vb)] in "-." for vb in longer)]


def move_small(src_loc, src_rel, dst_loc, dst_rel):
    """Переложить небольшой файл (постер, nfo): в той же папке — переименованием, иначе копией."""
    sc = smb(LOCS[src_loc][0])
    sc_dst = smb(LOCS[dst_loc][0])
    if src_loc == dst_loc:
        sc.rename(unc(src_loc, src_rel), unc(dst_loc, dst_rel))
        return
    dst = unc(dst_loc, dst_rel)
    if "/" in dst_rel:
        sc_dst.makedirs(dst.rsplit("\\", 1)[0], exist_ok=True)
    with sc.open_file(unc(src_loc, src_rel), "rb") as f:
        data = f.read()
    with sc_dst.open_file(dst, "wb") as w:
        w.write(data)
    sc.remove(unc(src_loc, src_rel))


def unit_of(rel):
    """Что удалять у старой копии: папку диска Blu-ray целиком или один видеофайл."""
    p = rel.replace("\\", "/")
    if "/BDMV/" in p:
        return p.split("/BDMV/")[0], True
    return p, False


def smb_rmtree(sc, path):
    for root, dirs, files in list(sc.walk(path, topdown=False)):
        for f in files:
            sc.remove(root + "\\" + f)
        for d in dirs:
            sc.rmdir(root + "\\" + d)
    sc.rmdir(path)


def _caller():
    st = traceback.extract_stack()[:-2]
    return " < ".join(f.name for f in reversed(st[-3:]))


# 07.12: Transmission на время переноса на ПК больше НЕ останавливаем. Раньше пауза давала 118 МБ/с вместо 43,
# но перенос теперь и так не быстрее 50 МБ/с, а утренняя очередь замен держала все загрузки на паузе часами.
PAUSE_TR_DURING_COPY = False
# Кнопка возврата на странице Transmission: Витрина на экране «Домой» айфона открыта без панели Safari,
# своей кнопки «назад» там нет — без неё из Transmission в Витрину не вернуться.
TR_BACK = ('<a href="/#dl" style="position:fixed;right:12px;bottom:calc(64px + env(safe-area-inset-bottom));'
           'z-index:2147483647;background:#e8a33d;color:#1b1306;padding:11px 16px;border-radius:22px;'
           'font:600 15px -apple-system,system-ui,sans-serif;text-decoration:none;'
           'box-shadow:0 4px 14px rgba(0,0,0,.4)">‹ Витрина</a>')


def tr_pause_all():
    if not PAUSE_TR_DURING_COPY:
        return []
    res = transmission("torrent-get", {"fields": ["id", "status"]})
    ids = [t["id"] for t in (res.get("arguments") or {}).get("torrents") or [] if t["status"] in (3, 4, 5, 6)]
    if ids:
        state_set("paused_ids", json.dumps(ids))
        transmission("torrent-stop", {"ids": ids})
    log("Transmission: Витрина ставит на паузу %d раздач (%s) ids=%s" % (len(ids), _caller(), ids))
    TR_WATCH["ours"] = set(ids)
    return ids


def tr_resume():
    ids = json.loads(state_get("paused_ids", "[]") or "[]")
    if ids:
        transmission("torrent-start", {"ids": ids})
        state_set("paused_ids", "[]")
        log("Transmission: Витрина снимает паузу с %d раздач (%s) ids=%s" % (len(ids), _caller(), ids))
        TR_WATCH["ours"] -= set(ids)


TR_WATCH = {"prev": None, "ours": set()}


def tr_watch():
    """Раз в минуту: если раздачи остановились не по воле Витрины — запись в журнал (кто-то другой поставил паузу)."""
    res = transmission("torrent-get", {"fields": ["id", "status", "name"]})
    ts = (res.get("arguments") or {}).get("torrents") or []
    now = {t["id"]: t["status"] for t in ts}
    prev = TR_WATCH["prev"]
    if prev is None:
        stopped = [t["id"] for t in ts if t["status"] == 0]
        log("Transmission при запуске Витрины: раздач %d, остановлено %d %s; paused_ids=%s" %
            (len(ts), len(stopped), stopped, state_get("paused_ids", "[]")))
    else:
        new = [t for t in ts if t["status"] == 0 and prev.get(t["id"], 0) != 0 and t["id"] not in TR_WATCH["ours"]]
        if new:
            log("Transmission: остановлено НЕ Витриной %d раздач: %s" %
                (len(new), "; ".join("%s «%s»" % (t["id"], t["name"][:40]) for t in new[:10])))
        TR_WATCH["ours"] -= {t["id"] for t in ts if t["status"] == 0 or (t["status"] != 0 and prev.get(t["id"]) == 0)}
        back = [t for t in ts if t["status"] != 0 and prev.get(t["id"]) == 0]
        if len(back) >= 3:
            log("Transmission: запущено %d раздач (не обязательно Витриной)" % len(back))
    TR_WATCH["prev"] = now


# ---- место на SSD роутера: загрузки не должны забить диск (ночью на ПК ничего не уносим)
SPACE_RESERVE = 30 * 2**30


def space_guard_tick():
    """Раз в минуту: если всё, что качается и ждёт в очереди, не влезет на роутер с запасом 30 ГБ, —
    последние в очереди ставим на паузу; когда место появится (утром часть унесут на ПК) — запускаем сами."""
    res = transmission("torrent-get", {"fields": ["id", "hashString", "status", "leftUntilDone", "queuePosition",
                                                  "metadataPercentComplete", "downloadDir", "name"]})
    ts = (res.get("arguments") or {}).get("torrents") or []
    mine = [t for t in ts if t["downloadDir"].rstrip("/").endswith("/Transmision/download")]
    if not mine:
        return
    free = (transmission("free-space", {"path": mine[0]["downloadDir"]}).get("arguments") or {}).get("size-bytes")
    if free is None:
        return
    STATUS["ssd_free_gb"] = round(free / 2**30, 1)
    if json.loads(state_get("paused_ids", "[]") or "[]") or turbo_get():
        return                      # идёт перенос на ПК или турборежим — очередь временно под их управлением
    paused = json.loads(state_get("space_paused", "[]") or "[]")
    with db() as c:
        sizes = {r["hash"]: r["size"] or 0 for r in c.execute("SELECT hash, size FROM releases WHERE downloaded=1")}

    def need(t):
        if (t.get("metadataPercentComplete") or 0) >= 1:
            return t["leftUntilDone"] or 0
        return sizes.get(t["hashString"].lower()) or 70 * 2**30     # magnet без сведений — по размеру раздачи
    room = free - SPACE_RESERVE
    act = sorted([t for t in mine if t["status"] in (3, 4)], key=lambda t: t["queuePosition"])
    used, stop = 0, []
    for t in act:
        if used + need(t) <= room:
            used += need(t)
        else:
            stop.append(t)
    if stop:
        transmission("torrent-stop", {"ids": [t["id"] for t in stop]})
        paused_set = set(paused)
        for t in stop:
            hx = t["hashString"].lower()
            if hx not in paused_set:
                paused.append(hx)
                paused_set.add(hx)
        state_set("space_paused", json.dumps(paused))
        TR_WATCH["ours"] |= {t["id"] for t in stop}
        log("место на роутере: свободно %.0f ГБ, нужно ещё %.0f ГБ — пауза до освобождения места: %s" % (
            free / 2**30, (used + sum(need(t) for t in stop)) / 2**30, "; ".join(t["name"][:40] for t in stop)))
        return
    if paused:
        by = {t["hashString"].lower(): t for t in mine}
        start = []
        for h in paused:
            t = by.get(h)
            if t is None or t["status"] != 0:
                continue
            if used + need(t) <= room:
                used += need(t)
                start.append(t)
        started = {t["hashString"].lower() for t in start}
        keep = [h for h in paused if h in by and by[h]["status"] == 0 and h not in started]
        if start:
            transmission("torrent-start", {"ids": [t["id"] for t in start]})
            log("место на роутере: свободно %.0f ГБ — продолжаю: %s" % (free / 2**30, "; ".join(t["name"][:40] for t in start)))
        if keep != paused:
            state_set("space_paused", json.dumps(keep))


def copy_file(src, dst, size, h, done_before, total):
    """Копия роутер -> компьютер: чтение и запись параллельно, сначала во временный файл."""
    import queue
    sc = smb(LOCS["router:download"][0])
    sc_dst = smb(PC_IP)
    part = dst + ".part"
    q = queue.Queue(4)
    err = []
    try:                    # прерванный перенос продолжаем с места обрыва (07.12: 35 из 96 ГБ не начинать заново)
        off = sc_dst.stat(part).st_size
    except OSError:
        off = 0
    if not 0 < off < size:
        off = 0
    elif off:
        log("перенос: продолжаю %s с %.1f ГБ из %.1f" % (dst.rsplit("\\", 1)[-1][:60], off / 2**30, size / 2**30))

    stop = threading.Event()
    to_pc = dst.startswith("\\\\" + PC_IP + "\\")

    def _put_end():
        while not stop.is_set():
            try:
                q.put(b"", timeout=1)
                return
            except queue.Full:
                pass

    def reader():
        try:
            with sc.open_file(src, "rb", buffering=0) as f:
                f.seek(off)
                while not stop.is_set():
                    b = f.read(8 * 2**20)
                    while not stop.is_set():
                        try:
                            q.put(b, timeout=5)
                            break
                        except queue.Full:
                            pass
                    if not b:
                        return
        except Exception as e:
            err.append(e)
            _put_end()
    threading.Thread(target=reader, daemon=True).start()
    n = off
    ts0 = t0 = time.time()  # t0 — «виртуальные часы» переноса: когда закончится уже отправленное при допустимой скорости
    gb = n // 2**30
    try:
        with sc_dst.open_file(part, "ab" if off else "wb", buffering=0) as w:
            while True:
                if to_pc and is_night():
                    raise RuntimeError("наступила ночь (23:00) — продолжу утром")
                b = q.get(timeout=90)
                if not b:
                    break
                mv = memoryview(b)
                while mv:                   # SMB пишет кусками не больше max_write_size
                    k = w.write(mv)
                    mv = mv[k:]
                n += len(b)
                with PLAY_LOCK:
                    PLAY["bytes"] = PLAY.get("bytes", 0) + len(b)
                # не быстрее 50 МБ/с; пока на Zidoo идёт фильм — ограничение из play_copy_rate
                t0 = max(t0, time.time() - 2) + len(b) / pc_rate()
                if t0 > time.time():
                    time.sleep(t0 - time.time())
                REPLACE[h] = {"pct": int((done_before + n) * 100 / max(total, 1))}
                if n // 2**30 != gb:
                    gb = n // 2**30
                    state_set("copied:" + h, done_before + n)      # для расчёта «успеем ли до 23:00»
    finally:
        stop.set()
    if err:
        raise err[0]
    st_sz = sc_dst.stat(part).st_size
    if st_sz != size or n != size:
        if st_sz > size or n > size:
            sc_dst.remove(part)
        raise RuntimeError("размер копии не совпал")
    sc_dst.rename(part, dst)
    if size - off >= 2**30 and not PLAY["on"]:   # реальная скорость — для расчёта «успеем ли до 23:00»
        sp = (size - off) / max(time.time() - ts0, 1)
        old = float(state_get("pc_speed", "0") or 0)
        state_set("pc_speed", round(sp if not old else old * 0.5 + sp * 0.5))


# ---- безопасная замена (решение Димы 06.12, вариант «в»): перед заменой сравниваем дорожки.
# В новой есть всё, что было в старой, — замена, старая в «Корзину» на 30 дней («Вернуть старую»).
# В старой есть перевод/студия, которых нет в новой, или её дорожки не подписаны — новая качается РЯДОМ,
# в «Коллекции» обе копии и выбор «Оставить новую / старую / обе». Без выбора Димы ничего не удаляется.
REPLACE_TRASH_DAYS, PAIR_WAIT_DAYS = 30, 14
LANG_PREP = {"en": "английском", "fr": "французском", "de": "немецком", "it": "итальянском", "es": "испанском",
             "ja": "японском", "ko": "корейском", "zh": "китайском", "uk": "украинском", "hi": "хинди", "te": "телугу"}


STUDIO_GENERIC = set("""дублированный дублированная дубляж дублирование dublyazh dub license licence лицензия лицензионный
cee eur kbps studio studios студия video видео int film films фильм movie pictures records production канал kanal ac
ненормативная лексика mvo rus russian русский многоголосый профессиональный""".split())


def studio_words(st):
    """Значимые слова названия студии: «Kbps Дублированный CEE» → [], «CEE / Мост Видео» → ["мост"]."""
    ws = re.findall(r"[a-zа-я0-9]+", (st or "").lower().replace("ё", "е"))
    out = []
    for w in ws:
        if len(w) < 2 or w.isdigit() or w in STUDIO_GENERIC:
            continue
        if re.fullmatch(r"[a-z]+b", w) and w[:-1] in STUDIO_GENERIC:     # «StudioB» — хвост от склейки подписи
            continue
        out.append(w)
    return out


def item_ff(x):
    """Дорожки копии из медиатеки: из описи файла или из раздачи, с которой файл совпал по размеру."""
    if x.get("ff"):
        return x["ff"], x.get("trel") or ""
    sz = (x.get("gb") or 0) * 2**30
    if not sz:
        return [], ""
    keys = []
    if x.get("tmdb"):
        with db() as c:
            keys = [r[0] for r in c.execute("SELECT key FROM films WHERE tmdb_kind='movie' AND tmdb_id=?", (x["tmdb"],))]
    if not keys:
        return [], ""
    with db() as c:
        for r in c.execute("SELECT title, size, ffprobe FROM releases WHERE film_key IN (%s)" % ",".join("?" * len(keys)),
                           keys):
            if abs((r["size"] or 0) - sz) <= max(0.15 * 2**30, sz * 0.003) and len(r["ffprobe"] or "") > 2:
                return json.loads(r["ffprobe"]), r["title"]
    return [], ""


def voices_of(ff, rel_title=""):
    """Что за переводы в копии: {(вид, студия)}, имена авторов, языки, есть ли неподписанные дорожки."""
    aud = audio_tracks(ff)
    rvk = [k for k, rx in (("dub", r"\bДБ\b|\bDub\b"), ("mvo", r"\bПМ\b|\bMVO\b")) if re.search(rx, rel_title or "")]
    rel_voice = rvk[0] if len(rvk) == 1 else ""
    voices, authors, langs, unsigned, names = set(), set(), set(), 0, {}
    for a in aud:
        if not a["lang"] and not a["title"]:
            unsigned += 1
            continue
        for m in AUTHOR_RE.finditer(a["title"] or ""):
            authors.add(m.group(0).lower().replace("ё", "е")[:6])
        if not is_ru(a):
            if a["lang"] and a["lang"] not in ("und", "unk", "mul", "zxx"):
                langs.add(a["lang"].split("-")[0][:2])
            continue
        if not voice_ok(a):
            continue
        v = track_voice(a["title"]) or rel_voice
        if not v:
            unsigned += 1          # русская, но какой перевод — не подписано
            continue
        st = track_studio(a["title"], v)
        names[st.lower().replace("ё", "е")] = st
        voices.add((v, st.lower().replace("ё", "е")))
    text = " ".join([a["title"] or "" for a in aud] + [rel_title or ""]).lower().replace("ё", "е")
    return {"voices": voices, "authors": authors, "langs": langs, "unsigned": unsigned, "n": len(aud), "names": names,
            "text": text}


def replace_plan(olds, rel):
    """('replace' | 'side', почему) — заменить старую копию или скачать новую рядом."""
    new_ff = json.loads(rel["ffprobe"] or "[]") if rel else []
    if not audio_tracks(new_ff):
        return "side", "дорожки новой раздачи неизвестны — проверить, что в ней есть все ваши переводы, нельзя"
    nv = voices_of(new_ff, rel["title"])
    for o in olds:
        ff, trel = item_ff(o)
        ov = voices_of(ff, trel)
        if not ov["n"]:
            return "side", "дорожки вашей копии неизвестны — проверить, что в новой есть все её переводы, нельзя"
        if ov["unsigned"]:
            return "side", "дорожки вашей копии не подписаны — не понять, какой в ней перевод"
        for v, st in sorted(ov["voices"]):
            if v not in {k for k, _ in nv["voices"]}:
                return "side", "в вашей копии есть %s, в новой его нет" % VOICE_NAME[v]
            ws = studio_words(ov["names"].get(st, st))
            if ws and not any(w in nv["text"] or (re.fullmatch(r"[a-z]{3,}b", w) and w[:-1] in nv["text"]) for w in ws):
                return "side", "в вашей копии есть %s «%s», в новой его нет" % (VOICE_NAME[v], ov["names"].get(st, st))
        for au in sorted(ov["authors"]):
            if au not in nv["authors"]:
                return "side", "в вашей копии есть авторский перевод (%s…), в новой его нет" % au.capitalize()
        for lg in sorted(ov["langs"]):
            if lg not in nv["langs"] and lg != "ru":
                return "side", "в вашей копии есть дорожка на %s, в новой её нет" % LANG_PREP.get(lg, "языке «%s»" % lg)
    have = ", ".join(sorted({(VOICE_NAME[v] + (" " + nv["names"].get(st, st) if st else "")) for v, st in nv["voices"]})) or "все дорожки"
    return "replace", "в новой есть всё, что было в вашей копии (%s)" % have


def replace_job(j, t, rel):
    h = j["hash"]
    olds = json.loads(j["old"])
    pcs = [o for o in olds if o["loc"].startswith("pc:")]
    main = pcs[0] if pcs else olds[0]
    ddir = t["downloadDir"].rstrip("/")
    if not ddir.endswith("/Transmision/download"):
        raise RuntimeError("раздача лежит не в папке загрузок роутера: " + ddir)
    files = [f for f in t["files"]]
    if not files:
        raise RuntimeError("у раздачи нет списка файлов")
    EXTRA_EXT = (".srt", ".ass", ".ssa", ".vtt", ".sub", ".idx", ".mka", ".ac3", ".dts")
    vids = [f for f in files if f["name"].lower().endswith(VIDEO_EXT) and f["length"] >= 500 * 2**20]
    single = len(vids) == 1 and len(files) <= 6
    srv_r = LOCS["router:download"][0]
    sc = smb(srv_r)
    mode, why = j["mode"], j["why"]
    if mode not in ("replace", "side"):          # задачи, поставленные до 0.1.52
        mode, why = replace_plan(olds, rel)
        with LOCK, db() as c:
            c.execute("UPDATE replace_jobs SET mode=?, why=? WHERE hash=?", (mode, why, h))
    old_rel, _ = unit_of(main["path"])
    old_dir = old_rel.rsplit("/", 1)[0] if "/" in old_rel else ""
    old_base = os.path.splitext(old_rel.rsplit("/", 1)[-1])[0]

    def _free_alt(loc, ddir_, top_):
        for k in range(1, 20):
            suf = " (новая)" if k == 1 else " (новая %d)" % k
            b, e = (os.path.splitext(top_) if single else (top_, ""))
            cand = b + suf + e
            try:
                smb(PC_IP).stat(unc(loc, (ddir_ + "/" if ddir_ else "") + cand))
            except OSError:
                return cand
        return ""

    if main["loc"].startswith("pc:"):
        # 1. перенос на компьютер, в папку старой копии
        extras = [f for f in files if f is not vids[0] and f["name"].lower().endswith(EXTRA_EXT)] if single else []
        todo = ([vids[0]] + extras) if single else files
        total = sum(f["length"] for f in todo)
        sc_pc = smb(PC_IP)
        # куда: в папку старой копии; не влезает — на следующий диск по очереди (выбор запоминаем для повторов)
        top = (vids[0]["name"].rsplit("/", 1)[-1] if single else files[0]["name"].split("/")[0]) if (vids or files) else ""
        copied_prev = min(total, int(float(state_get("copied:" + h, "0") or 0)))
        if j["dest"]:
            dest_loc, dest_dir, alt = (j["dest"].split("|") + ["", ""])[:3]
            if disk_free(dest_loc) < max(0, total - copied_prev) + MARGIN:
                dest_loc, dest_dir, alt = pick_disk(total), "", ""
                try:
                    sc_pc.stat(unc(dest_loc, top))
                    alt = _free_alt(dest_loc, dest_dir, top)
                except OSError:
                    pass
                with LOCK, db() as c:
                    c.execute("UPDATE replace_jobs SET dest=? WHERE hash=?", (dest_loc + "|" + dest_dir + "|" + alt, h))
        else:
            dest_loc, dest_dir, alt = main["loc"], old_dir, ""
            if disk_free(dest_loc) < total + MARGIN:
                dest_loc, dest_dir = pick_disk(total), ""
            # имя новой совпало с уже лежащим там файлом/папкой (например, со старой копией) — не затираем: «… (новая)»
            try:
                sc_pc.stat(unc(dest_loc, (dest_dir + "/" if dest_dir else "") + top))
                alt = _free_alt(dest_loc, dest_dir, top)
            except OSError:
                pass
            with LOCK, db() as c:
                c.execute("UPDATE replace_jobs SET dest=? WHERE hash=?", (dest_loc + "|" + dest_dir + "|" + alt, h))

        def place(name):
            """Путь файла раздачи на компьютере (от папки назначения), с учётом замены имени при совпадении."""
            if alt:
                if single and name == top:
                    return alt
                if single and "." in name:
                    vb = os.path.splitext(top)[0]
                    ab = os.path.splitext(alt)[0]
                    if name.startswith(vb):
                        return ab + name[len(vb):]
                if not single and (name == top or name.startswith(top + "/")):
                    return alt + name[len(top):]
            return name
        new_rels = []
        tr_pause_all()
        try:
            STATUS["moving"] = "замена: переношу «%s» на компьютер" % (rel["title"] or h).split(" / ")[0][:40]
            done = 0
            for f in todo:
                name = place(f["name"].rsplit("/", 1)[-1] if single else f["name"])
                dst_rel = (dest_dir + "/" if dest_dir else "") + name
                dst = unc(dest_loc, dst_rel)
                if "/" in dst_rel:
                    sc_pc.makedirs(dst.rsplit("\\", 1)[0], exist_ok=True)
                try:
                    have = sc_pc.stat(dst).st_size
                except OSError:
                    have = -1
                if have != f["length"]:
                    copy_file(unc("router:download", f["name"]), dst, f["length"], h, done, total)
                done += f["length"]
                new_rels.append(dst_rel)
                zidoo_note("router:download", f["name"], dest_loc, dst_rel, t.get("doneDate"))
        finally:
            STATUS["moving"] = ""
            tr_resume()
        new_loc = dest_loc
        new_video = (dest_dir + "/" if dest_dir else "") + place(vids[0]["name"].rsplit("/", 1)[-1] if single else vids[0]["name"]) if vids else new_rels[0]
        # постер и описание новой версии (их кладёт Витрина при докачке) — туда же
        router_side = torrent_sidecars(files)
        nd = new_video.rsplit("/", 1)[0] if "/" in new_video else ""
        nb = os.path.splitext(new_video.rsplit("/", 1)[-1])[0]
        rb = os.path.splitext(main_video(files)["name"].rsplit("/", 1)[-1])[0] if main_video(files) else ""
        for sp in router_side:
            with sc.open_file(unc("router:download", sp), "rb") as fr:
                data = fr.read()
            sn = sp.rsplit("/", 1)[-1]
            if rb and sn.startswith(rb):        # под новое имя видео (если пришлось взять «… (новая)»)
                sn = nb + sn[len(rb):]
            with sc_pc.open_file(unc(dest_loc, (nd + "/" if nd else "") + sn), "wb") as w:
                w.write(data)
    else:
        new_loc = "router:download"
        new_video = vids[0]["name"] if vids else files[0]["name"]

    # 2. постер и описание старой копии — под имя новой (Zidoo находит их по имени файла)
    new_dir = new_video.rsplit("/", 1)[0] if "/" in new_video else ""
    new_base = os.path.splitext(new_video.rsplit("/", 1)[-1])[0]
    if mode == "replace" and (main["loc"], old_dir, old_base) != (new_loc, new_dir, new_base):
        have_new = set(sidecars(new_loc, new_dir, new_base))
        if not have_new and single:
            for nm in sidecars(main["loc"], old_dir, old_base):
                src = (old_dir + "/" if old_dir else "") + nm
                move_small(main["loc"], src, new_loc, (new_dir + "/" if new_dir else "") + new_base + nm[len(old_base):])

    # 3. старые копии не удаляем: при замене они уходят в «Корзину» на 30 дней (ниже, после медиатеки),
    #    при «рядом» остаются на месте до выбора Димы
    # 4. раздача перенесена на компьютер — с роутера убираем (и её постер с описанием)
    if new_loc.startswith("pc:"):
        tr_remove_safe(t["id"], h, True)
        router_leftovers(files)

    # 5. медиатека: старые копии долой, новая — на их место
    with LIB_LOCK:
        lib = json.loads(state_get("library", "[]"))
        gone = {(o["loc"], o["path"]) for o in olds}
        same = {(o["loc"], o["path"]) for o in olds if (o["loc"], o["path"]) == (new_loc, new_video)}
        now = time.time()
        if mode == "replace":
            lib = [x for x in lib if (x.get("loc"), x.get("path")) not in gone]
        else:
            for x in lib:
                if (x.get("loc"), x.get("path")) in gone:
                    x.update(pair=h, pair_role="old", pair_ts=now, pair_why=why)
        with db() as c:
            f = c.execute("SELECT * FROM films WHERE key=?", (rel["film_key"],)).fetchone()
        v, a = release_rank(rel)
        lib.append({"tmdb": f["tmdb_id"] if f and f["tmdb_kind"] == "movie" else main.get("tmdb"),
                    "title": main.get("title") or (f["name"] if f else ""), "orig": main.get("orig") or (f["orig"] if f else ""),
                    "year": main.get("year") or (f["year"] if f else None), "v": v, "a": a, "label": release_label(rel),
                    "gb": round((rel["size"] or 0) / 2**30, 1), "path": new_video, "loc": new_loc,
                    # дорожки новой копии — это дорожки раздачи (для карточки «Коллекции»)
                    "ff": json.loads(rel["ffprobe"] or "[]"), "tsrc": "раздача", "trel": rel["title"],
                    **({"pair": h, "pair_role": "new", "pair_ts": now, "pair_why": why} if mode == "side" else {})})
        lib = [x for x in lib if not ((x.get("loc"), x.get("path")) in same and x.get("pair_role") == "old")]
        state_set("library", json.dumps(lib, ensure_ascii=False))
    state_set("copied:" + h, "")
    if mode == "replace":
        # старые копии — в «Корзину» на 30 дней (переносит trash_tick; «Вернуть старую» — там же, в «Коллекции»)
        with LOCK, db() as c:
            for o in olds:
                if (o["loc"], o["path"]) in same:
                    continue
                c.execute("INSERT INTO trash(ts,state,loc,path,item,unhide,moves,msg,moved,days) "
                          "VALUES(?,?,?,?,?,?,?,?,?,?)",
                          (now, "pending", o["loc"], o["path"], json.dumps(dict(o, replaced=1), ensure_ascii=False),
                           "[]", "[]", "", 0, REPLACE_TRASH_DAYS))
    # Zidoo: новая копия встаёт на место старой — с её датой добавления (не «новинкой» в начале списка)
    for o in olds:
        zidoo_note(o["loc"], o["path"], new_loc, new_video, 0)
    where = "на компьютере" if new_loc.startswith("pc:") else "на роутере"
    if mode == "replace":
        return "Заменено ✓ · %s · старая копия в «Корзине» 30 дней, её можно вернуть в «Корзине»" % where
    return "Скачано рядом ✓ · %s · %s. В «Коллекции» выберите, какую оставить" % (where, why)


# ---------------------------------------------------------------- имена и описания для Zidoo
# Докачанный через Витрину фильм: файл (или папка раздачи) — «Русское название (год) качество»,
# рядом описание в формате Zidoo/Kodi (<имя>.nfo с номером TMDB), постер (<имя>-poster.jpg) и фон (<имя>-fanart.jpg).
# Переименование — через Transmission (torrent-rename-path), раздача продолжает работать.
def safe_name(s):
    s = s.replace(":", " -").replace("/", "-").replace(chr(92), "-")
    s = re.sub(r'[*?"<>|«»]', "", s)
    s = re.sub(r"\s+", " ", s).strip(" .")
    return s[:120].rstrip(" .")


def main_video(files):
    vids = [f for f in files if f["name"].lower().endswith(VIDEO_EXT)]
    return max(vids, key=lambda f: f["length"]) if vids else None


def torrent_sidecars(files):
    """Постер/описание главного видео раздачи на роутере: [(путь от папки загрузок)]."""
    mv = main_video(files)
    if not mv:
        return []
    d = mv["name"].rsplit("/", 1)[0] if "/" in mv["name"] else ""
    base = os.path.splitext(mv["name"].rsplit("/", 1)[-1])[0]
    return [(d + "/" if d else "") + nm for nm in sidecars("router:download", d, base)]


def nfo_xml(d, f):
    from xml.sax.saxutils import escape as x
    cr = d.get("credits") or {}
    ext = d.get("external_ids") or {}
    imdb = d.get("imdb_id") or ext.get("imdb_id") or ""
    L = ['<?xml version="1.0" encoding="UTF-8" standalone="yes"?>', "<movie>",
         "<title>%s</title>" % x(d.get("title") or f["name"] or ""),
         "<originaltitle>%s</originaltitle>" % x(d.get("original_title") or f["orig"] or ""),
         "<year>%s</year>" % ((d.get("release_date") or "")[:4] or f["year"] or ""),
         "<premiered>%s</premiered>" % x(d.get("release_date") or ""),
         "<ratings><rating name=\"tmdb\" max=\"10\" default=\"true\"><value>%s</value><votes>%s</votes></rating></ratings>" % (
             d.get("vote_average") or "", d.get("vote_count") or ""),
         "<plot>%s</plot>" % x(d.get("overview") or f["overview"] or ""),
         "<tagline>%s</tagline>" % x(d.get("tagline") or ""),
         "<runtime>%s</runtime>" % (d.get("runtime") or "")]
    if d.get("poster_path"):
        L.append('<thumb aspect="poster">%s/original%s</thumb>' % (TMDB_IMG, d["poster_path"]))
    if d.get("backdrop_path"):
        L.append("<fanart><thumb>%s/original%s</thumb></fanart>" % (TMDB_IMG, d["backdrop_path"]))
    L.append('<uniqueid type="tmdb" default="true">%s</uniqueid>' % d["id"])
    if imdb:
        L += ['<uniqueid type="imdb" default="false">%s</uniqueid>' % imdb, "<id>%s</id>" % imdb]
    L.append("<tmdbid>%s</tmdbid>" % d["id"])
    L += ["<genre>%s</genre>" % x(g["name"]) for g in d.get("genres") or []]
    L += ["<country>%s</country>" % x(c["name"]) for c in d.get("production_countries") or []]
    L += ["<director>%s</director>" % x(p["name"]) for p in (cr.get("crew") or []) if p.get("job") == "Director"]
    for p in sorted(cr.get("cast") or [], key=lambda p: p.get("order", 99))[:15]:
        L.append("<actor><name>%s</name><role>%s</role>%s</actor>" % (
            x(p.get("name") or ""), x(p.get("character") or ""),
            "<thumb>%s/original%s</thumb>" % (TMDB_IMG, p["profile_path"]) if p.get("profile_path") else ""))
    L.append("</movie>")
    return "\n".join(L)


def tmdb_image(path, size="original"):
    req = urllib.request.Request("%s/%s%s" % (TMDB_IMG, size, path), headers={"User-Agent": UA})
    with urllib.request.urlopen(req, timeout=60) as r:
        return r.read()


def free_title(title, ext, cur, tid):
    """Две копии одного фильма рядом («скачано рядом») не должны получить одно имя: иначе Transmission
    считает новой раздачей файл старой (07.12 так было с «Хищником»). Занято — «… (2)», «… (3)»."""
    sc = smb(LOCS["router:download"][0])
    res = transmission("torrent-get", {"fields": ["id", "name", "downloadDir"]})
    taken = {x["name"] for x in (res.get("arguments") or {}).get("torrents") or []
             if x["id"] != tid and x["downloadDir"].rstrip("/").endswith("/Transmision/download")}
    for n in range(1, 10):
        cand = title if n == 1 else "%s (%d)" % (title, n)
        if cand + ext == cur:
            return cand
        if cand + ext in taken:
            continue
        try:
            sc.stat(unc("router:download", cand + ext))
        except OSError:
            return cand
    raise RuntimeError("все имена «%s (2…9)» заняты" % title)


def lib_rename(old, new, folder=False):
    """Медиатека Витрины: путь фильма на роутере после переименования (иначе «Коллекция» его не найдёт)."""
    with LIB_LOCK:
        lib = json.loads(state_get("library", "[]"))
        n = 0
        for x in lib:
            p = x.get("path") or ""
            if x.get("loc") != "router:download":
                continue
            if not folder and p == old:
                x["path"] = new
                n += 1
            elif folder and p.startswith(old + "/"):
                x["path"] = new + p[len(old):]
                n += 1
        if n:
            state_set("library", json.dumps(lib, ensure_ascii=False))


def _extract_part_num(filename):
    """Номер части из имени файла фильма в сборнике: 'Железный Человек 2.UHD...' -> 2, 'Iron Man 3' -> 3, 'Matrix IV' -> 4."""
    stem = os.path.splitext(filename.rsplit("/", 1)[-1])[0]
    stem = re.sub(r"\b(?:by\s*\d+|p[578]|x26[45]|h\.?26[45]|2160p|1080[pi]|720p|4k|uhd|dv|hdr10\+?|hdr|"
                  r"remux|bdremux|bluray|blu-?ray|web-?dl|hevc|10-?bit)\b", " ", stem, flags=re.I)
    stem = re.sub(r"\b(?:19|20)\d{2}\b", " ", stem)
    stem = re.sub(r"[._\-]+", " ", stem)
    stem = re.sub(r"\s+", " ", stem).strip()
    m = re.search(r"\b([1-9])\s*$", stem)
    if m:
        return int(m.group(1))
    mr = re.search(r"\b(ii|iii|iv|v|vi)\s*$", stem, re.I)
    if mr:
        return {"ii": 2, "iii": 3, "iv": 4, "v": 5, "vi": 6}[mr.group(1).lower()]
    return None


def _match_pack_tmdb(filename, parts):
    """Подбирает конкретный фильм из TMDB-коллекции для файла сборника (никогда не возвращает наугад 1-ю часть)."""
    if not parts:
        return None
    stem = os.path.splitext(filename.rsplit("/", 1)[-1])[0]
    stem_clean = re.sub(r"\b(?:by\s*\d+|p[578]|x26[45]|h\.?26[45]|2160p|1080[pi]|720p|4k|uhd|dv|hdr10\+?|hdr|"
                        r"remux|bdremux|bluray|blu-?ray|web-?dl|hevc|10-?bit)\b", " ", stem, flags=re.I)
    nstem = norm_title(stem_clean)
    # 1) точное или подстрочное совпадение названия (предпочитаем самое длинное, чтобы «Iron Man 2» бил «Iron Man»)
    best = None
    for p in parts:
        for nm in (p.get("title") or "", p.get("original_title") or ""):
            nn = norm_title(nm)
            if len(nn) >= 3 and nn in nstem:
                score = (len(nn), p.get("release_date") or "")
                if best is None or score > best[0]:
                    best = (score, p)
    if best:
        # если в названии файла есть явный номер части, а совпало базовое имя 1-й части (без номера) — проверяем номер ниже
        num = _extract_part_num(filename)
        bn = norm_title(best[1].get("title") or "")
        bo = norm_title(best[1].get("original_title") or "")
        has_num_in_match = bool(re.search(r"\d", bn) or re.search(r"\d", bo))
        if not (num and num > 1 and not has_num_in_match and num <= len(parts)):
            return best[1]
    # 2) явный номер части (1..len(parts))
    num = _extract_part_num(filename)
    if num and 1 <= num <= len(parts):
        return parts[num - 1]
    return None


def _write_movie_sidecars(loc, video_rel, d, f_meta, overwrite_wrong_tmdb=False):
    """Кладёт рядом с фильмом его собственный .nfo, -poster.jpg и -fanart.jpg.
    Если overwrite_wrong_tmdb=True и в существующем .nfo другой <tmdbid>, перезаписывает все 3 файла."""
    vdir = video_rel.rsplit("/", 1)[0] if "/" in video_rel else ""
    nm_ = os.path.splitext(video_rel.rsplit("/", 1)[-1])[0]
    base = (vdir + "/" if vdir else "") + nm_
    sc = smb(LOCS[loc][0])
    have = set(sidecars(loc, vdir, nm_))
    force = False
    if overwrite_wrong_tmdb and nm_ + ".nfo" in have:
        try:
            with sc.open_file(unc(loc, base + ".nfo"), "rb") as fr:
                cur_tm = _parse_nfo(fr.read(16384).decode("utf-8", "ignore")).get("tmdb")
            if cur_tm and int(cur_tm) != int(d["id"]):
                force = True
        except OSError:
            pass
    if force or nm_ + ".nfo" not in have:
        with sc.open_file(unc(loc, base + ".nfo"), "w", encoding="utf-8") as w:
            w.write(nfo_xml(d, f_meta))
    for key, suf in (("poster_path", "-poster.jpg"), ("backdrop_path", "-fanart.jpg")):
        if d.get(key) and (force or nm_ + suf not in have):
            data = tmdb_image(d[key])
            with sc.open_file(unc(loc, base + suf), "wb") as w:
                w.write(data)
    return force


def _collection_parts(tmdb_id):
    d0 = tmdb("/movie/%s" % tmdb_id)
    bc = d0.get("belongs_to_collection") or {}
    if not bc.get("id"):
        return "", [d0]
    coll = tmdb("/collection/%s" % bc["id"])
    parts = sorted(coll.get("parts") or [], key=lambda p: p.get("release_date") or "9999")
    return coll.get("name") or bc.get("name") or "", parts


def _pack_base_query(text):
    """Очищает название сборника до базового имени франшизы: 'Матрица. Квадрология' -> 'Матрица'."""
    s = re.sub(r"[\(\[].*?[\)\]]", " ", text or "")
    s = re.sub(r"\b(?:квадролог\w*|трилог\w*|дилог\w*|пенталог\w*|антолог\w*|коллекц\w*|сага|все\s+части|"
               r"quadrilogy|trilogy|anthology|collection|saga|complete)\b", " ", s, flags=re.I)
    s = re.sub(r"\b\d+\s*[-–]\s*\d+\b", " ", s)
    s = re.sub(r"\b(?:uhd|dv|dovi|dolby|vision|hdr10\+?|hdr|4k|2160p|1080[pi]|720p|"
               r"blu-?ray|remux|bdremux|web-?dl|hevc|x26[45]|by\s*\S+)\b", " ", s, flags=re.I)
    s = re.sub(r"\b(?:19|20)\d{2}\b", " ", s)
    s = re.sub(r"[.:/\"'«»—–_\-]+", " ", s)
    return re.sub(r"\s+", " ", s).strip()


def _find_collection_tmdb(name, orig, folder, n_vids=2):
    """Находит TMDB-коллекцию для сборника без tmdb_id (например, 'Матрица. Квадрология')."""
    cands = []
    for raw in (name, orig, folder):
        q = _pack_base_query(raw)
        if q and len(q) >= 2 and q.lower() not in {c.lower() for c in cands}:
            cands.append(q)
    for q in cands:
        try:
            res = (tmdb("/search/collection", query=q).get("results") or [])
            if res:
                # сначала проверяем коллекцию, у которой хватает частей
                for c_hit in res[:3]:
                    coll = tmdb("/collection/%s" % c_hit["id"])
                    parts = sorted(coll.get("parts") or [], key=lambda p: p.get("release_date") or "9999")
                    if len(parts) >= n_vids:
                        return coll.get("name") or c_hit.get("name") or "", parts
        except Exception as e:
            log("сборник TMDB /search/collection '%s': %s" % (q, e))
    for q in cands:
        try:
            res = (tmdb("/search/movie", query=q).get("results") or [])
            for hit in res[:3]:
                cn, parts = _collection_parts(hit["id"])
                if len(parts) >= n_vids:
                    return cn, parts
        except Exception as e:
            log("сборник TMDB /search/movie '%s': %s" % (q, e))
    return "", []


def _pack_movie_name(dp, q, ext):
    p_title = dp.get("title") or dp.get("original_title") or ""
    p_year = (dp.get("release_date") or "")[:4]
    if p_year:
        return safe_name("%s (%s) %s" % (p_title, p_year, q)) + ext
    return safe_name("%s %s" % (p_title, q)) + ext


def _apply_release_meta(entry, rel):
    """Привязывает описание, ffprobe и ранги видео/звука скачанной раздачи (включая сборники) к файлу в коллекции."""
    rget = (lambda k, d=None: rel.get(k, d)) if isinstance(rel, dict) else (lambda k, d=None: rel[k] if k in rel.keys() else d)
    entry["v"] = max(entry.get("v") or 0, rget("rv") or 0)
    if rget("ra"):
        entry["a"] = rget("ra")
    entry["tsrc"] = "раздача"
    if rget("title"):
        entry["trel"] = rget("title")
    if rget("hash"):
        entry["thash"] = rget("hash")
    ff_raw = rget("ffprobe") or ""
    if len(ff_raw) > 2:
        entry["ff"] = json.loads(ff_raw)
        rl_ = release_label(rel)
        if "?" not in rl_:
            entry["label"] = rl_
    return entry


def _find_torrent_rel_for_path(path, tor_by_top, rel_by_hash):
    """Находит запись releases по имени верхней папки/файла завершённой раздачи Transmission."""
    top = (path or "").split("/")[0]
    h = tor_by_top.get(top)
    return rel_by_hash.get(h) if h else None


def name_pack(t, rel, f, vids):
    """Сборник из нескольких фильмов (трилогия/квадрология): каждый файл получает СВОЁ однозначное имя,
    СВОЙ .nfo и СВОЮ обложку из TMDB-коллекции (никогда не вешаем обложку 1-й части на 2-ю)."""
    q = release_label(rel).split(",")[0]
    top = vids[0]["name"].split("/")[0]
    if f["tmdb_id"] and f["tmdb_kind"] == "movie":
        coll_name, parts = _collection_parts(f["tmdb_id"])
    else:
        coll_name, parts = _find_collection_tmdb(f["name"] or "", f["orig"] or "", top, len(vids))
    if not parts:
        return "не найдена коллекция в TMDB"
    folder_now = top
    # Папку сборника НЕ переименовываем в «Железный человек (2008)»; если в имени нет признака сборника — ставим имя коллекции
    if coll_name and not re.search(r"1[-–]\d|трилог|квадролог|коллекц|антолог|дилог|trilogy|quadrilogy|collection|saga", top, re.I):
        cand = free_title(safe_name(coll_name), "", top, t["id"])
        if cand != top:
            transmission("torrent-rename-path", {"ids": [t["id"]], "path": top, "name": cand})
            lib_rename(top, cand, folder=True)
            for f_ in t["files"]:
                zidoo_note("router:download", f_["name"], "router:download", cand + f_["name"][len(top):], t.get("doneDate"))
            folder_now = cand
    done = []
    for vf in sorted(vids, key=lambda x: x["name"]):
        cur_rel = folder_now + vf["name"][len(top):] if folder_now != top else vf["name"]
        pt = _match_pack_tmdb(cur_rel, parts)
        if not pt:
            log("сборник для Zidoo: не удалось однозначно определить часть для «%s»" % cur_rel)
            continue
        dp = tmdb("/movie/%s" % pt["id"], append_to_response="credits,external_ids")
        ext = os.path.splitext(cur_rel)[1]
        new_fn = _pack_movie_name(dp, q, ext)
        cur_dir = cur_rel.rsplit("/", 1)[0] if "/" in cur_rel else ""
        cur_bn = cur_rel.rsplit("/", 1)[-1]
        new_rel = (cur_dir + "/" if cur_dir else "") + new_fn
        if cur_bn != new_fn:
            try:
                transmission("torrent-rename-path", {"ids": [t["id"]], "path": cur_rel, "name": new_fn})
                lib_rename(cur_rel, new_rel)
                zidoo_note("router:download", cur_rel, "router:download", new_rel, t.get("doneDate"))
                # переименовать старые sidecar-файлы если были
                old_base = os.path.splitext(cur_bn)[0]
                for sn in sidecars("router:download", cur_dir, old_base):
                    try:
                        smb(LOCS["router:download"][0]).rename(
                            unc("router:download", (cur_dir + "/" if cur_dir else "") + sn),
                            unc("router:download", (cur_dir + "/" if cur_dir else "") + os.path.splitext(new_fn)[0] + sn[len(old_base):]),
                        )
                    except OSError:
                        pass
                cur_rel = new_rel
            except Exception as e:
                log("сборник для Zidoo: не переименовал «%s» -> «%s»: %s" % (cur_rel, new_fn, e))
        f_meta = {"name": dp.get("title") or f["name"], "orig": dp.get("original_title") or "", "overview": dp.get("overview") or ""}
        _write_movie_sidecars("router:download", cur_rel, dp, f_meta, overwrite_wrong_tmdb=True)
        done.append(cur_rel.rsplit("/", 1)[-1])
    # привязываем реальный ffprobe/ранг/описание родительского сборника ко всем файлам в медиатеке
    with LIB_LOCK:
        lib = json.loads(state_get("library", "[]"))
        changed = False
        for x in lib:
            xp = x.get("path") or ""
            if x.get("loc") == "router:download" and (xp == folder_now or xp.startswith(folder_now + "/")):
                _apply_release_meta(x, rel)
                changed = True
        if changed:
            state_set("library", json.dumps(lib, ensure_ascii=False))
            COL_BEST["ts"] = 0
    return "коллекция (%d/%d): %s" % (len(done), len(vids), ", ".join(done))


def repair_pack(loc, folder, tmdb_id, rename=False):
    """Чинит обложки и .nfo (и при rename=True, когда Zidoo не играет, — имена .mkv) у существующей папки-сборника."""
    if loc not in LOCS:
        return {"ok": False, "error": "неизвестный диск"}
    if loc.startswith("pc:") and not pc_online():
        return {"ok": False, "error": "компьютер выключен"}
    coll_name, parts = _collection_parts(tmdb_id)
    sc = smb(LOCS[loc][0])
    vids = []
    for e in sc.scandir(unc(loc, folder)):
        if not e.is_dir() and e.name.lower().endswith(VIDEO_EXT) and e.stat().st_size >= 5 * 2**30:
            vids.append(e.name)
    if not vids:
        return {"ok": False, "error": "крупных видеофайлов не найдено"}
    q_m = re.search(r"((?:4K|1080p)(?:\s+DV|\s+HDR)?(?:\s+Remux)?)", folder, re.I)
    q = q_m.group(1) if q_m else "4K DV Remux"
    fixed = []
    for fn in sorted(vids):
        pt = _match_pack_tmdb(fn, parts)
        if not pt:
            fixed.append({"file": fn, "status": "unmatched"})
            continue
        dp = tmdb("/movie/%s" % pt["id"], append_to_response="credits,external_ids")
        rel_path = folder + "/" + fn
        renamed_to = None
        if rename and not PLAY.get("on"):
            ext = os.path.splitext(fn)[1]
            new_fn = _pack_movie_name(dp, q, ext)
            if new_fn != fn:
                new_rel = folder + "/" + new_fn
                try:
                    sc.rename(unc(loc, rel_path), unc(loc, new_rel))
                    old_base = os.path.splitext(fn)[0]
                    new_base = os.path.splitext(new_fn)[0]
                    for sn in sidecars(loc, folder, old_base):
                        try:
                            sc.rename(unc(loc, folder + "/" + sn), unc(loc, folder + "/" + new_base + sn[len(old_base):]))
                        except OSError:
                            pass
                    with LIB_LOCK:
                        lib = json.loads(state_get("library", "[]"))
                        for x in lib:
                            if x.get("loc") == loc and x.get("path") == rel_path:
                                x["path"] = new_rel
                                x["tmdb"] = dp["id"]
                                x["title"] = dp.get("title") or x.get("title")
                                x["orig"] = dp.get("original_title") or x.get("orig")
                                if (dp.get("release_date") or "")[:4].isdigit():
                                    x["year"] = int(dp["release_date"][:4])
                        state_set("library", json.dumps(lib, ensure_ascii=False))
                    zidoo_note(loc, rel_path, loc, new_rel, 0)
                    rel_path, renamed_to = new_rel, new_fn
                except OSError as e:
                    log("repair_pack rename error:", e)
        f_meta = {"name": dp.get("title") or "", "orig": dp.get("original_title") or "", "overview": dp.get("overview") or ""}
        overwrote = _write_movie_sidecars(loc, rel_path, dp, f_meta, overwrite_wrong_tmdb=True)
        fixed.append({"file": fn, "tmdb": dp["id"], "title": dp.get("title"), "year": (dp.get("release_date") or "")[:4],
                      "overwrote": overwrote, **({"renamed_to": renamed_to} if renamed_to else {})})
    return {"ok": True, "collection": coll_name, "fixed": fixed}


def name_one(t, rel, f):
    """Переименовать докачанный фильм (или каждый фильм в сборнике) и положить рядом правильные описание, постер и фон."""
    files = t["files"]
    mv = main_video(files)
    if not mv:
        return "нет видео"
    vids = [x for x in files if x["name"].lower().endswith(VIDEO_EXT) and x["length"] >= 5 * 2**30]
    if "/BDMV/" not in mv["name"] and len(vids) > 1:
        return name_pack(t, rel, f, vids)
    if not (f["tmdb_id"] and f["tmdb_kind"] == "movie"):
        return "нет tmdb_id"
    q = release_label(rel).split(",")[0]
    title = safe_name("%s (%s) %s" % (f["name"] or f["orig"], f["year"] or "", q)) if f["year"] else safe_name("%s %s" % (f["name"], q))
    top = files[0]["name"].split("/")[0]
    inner = mv["name"][len(top):]          # путь фильма внутри папки — до переименования
    # описание/постер, которые Zidoo уже мог положить рядом под старым именем, — переименуем вместе с фильмом
    old_dir = mv["name"].rsplit("/", 1)[0] if "/" in mv["name"] else ""
    old_base = os.path.splitext(mv["name"].rsplit("/", 1)[-1])[0]
    old_side = sidecars("router:download", old_dir, old_base) if "/" not in mv["name"] else []
    if "/" not in mv["name"] and len(files) == 1:
        ext = os.path.splitext(mv["name"])[1]
        title = free_title(title, ext, mv["name"], t["id"])
        if mv["name"] != title + ext:
            transmission("torrent-rename-path", {"ids": [t["id"]], "path": mv["name"], "name": title + ext})
            lib_rename(mv["name"], title + ext)
            zidoo_note("router:download", mv["name"], "router:download", title + ext, t.get("doneDate"))
            for nm in old_side:
                try:
                    smb(LOCS["router:download"][0]).rename(unc("router:download", nm), unc("router:download", title + nm[len(old_base):]))
                except OSError:
                    pass
        video = title + ext
    else:
        title = free_title(title, "", top, t["id"])
        if top != title:
            transmission("torrent-rename-path", {"ids": [t["id"]], "path": top, "name": title})
            lib_rename(top, title, folder=True)
            for f_ in files:
                zidoo_note("router:download", f_["name"], "router:download", title + f_["name"][len(top):], t.get("doneDate"))
        video = title + inner
    if "/BDMV/" in video:
        return "папка диска Blu-ray переименована"       # описание к диску Zidoo берёт по имени папки
    d = tmdb("/movie/%s" % f["tmdb_id"], append_to_response="credits,external_ids")
    _write_movie_sidecars("router:download", video, d, f, overwrite_wrong_tmdb=False)
    return video


# ---------- Zidoo: перенесённый или переименованный файл сохраняет «дату добавления» ----------
# Zidoo ставит «дату добавления» в момент, когда сам находит файл, — переезд на компьютер или новое имя
# делают старый фильм «новым». Правим базу «Кинотеатра» через его же «Резервная копия» → «Восстановление»:
# новой записи — дата старой (или время докачки). Только когда Zidoo в заставке (никто им не пользуется).
ZIDOO_ENT = "media_player.android_tv_192_168_1_34"
ZIDOO_API = "http://192.168.1.34:9529/ZidooPoster/"
ZD = {"last": 0}
ZD_TAP = {"settings": (1770, 75), "library": (225, 628), "backup": (1417, 329), "ok": (960, 675),
          "dir": (1043, 329), "dir_memory": (420, 275), "dir_ok": (1562, 530),
          "pick": (1043, 477), "memory": (585, 275), "last": (740, 837), "restore": (1417, 477)}


def ha_api(method, path, data=None, timeout=60):
    tok = os.environ.get("SUPERVISOR_TOKEN")
    if not tok:
        raise RuntimeError("нет доступа к Home Assistant")
    base = os.environ.get("HA_API", "http://supervisor/core/api")
    req = urllib.request.Request(base + path, data=json.dumps(data).encode() if data is not None else None,
                                 headers={"Authorization": "Bearer " + tok, "Content-Type": "application/json"},
                                 method=method)
    with urllib.request.urlopen(req, timeout=timeout) as r:
        raw = r.read()
    return json.loads(raw) if raw else None


def zadb(cmd, wait=40):
    """Команда в оболочке Zidoo через ADB Home Assistant; возвращает вывод."""
    mark = "VZ%d" % random.randint(10**8, 10**9)
    ha_api("POST", "/services/androidtv/adb_command", {"entity_id": ZIDOO_ENT, "command": "echo %s; %s" % (mark, cmd)},
           timeout=180)
    for _ in range(wait):
        st = ha_api("GET", "/states/" + ZIDOO_ENT)
        out = (st.get("attributes") or {}).get("adb_response") or ""
        if out.startswith(mark):
            return "\n".join(l for l in out.split("\n")[1:] if not l.startswith(("FORTIFY", "Aborted"))).strip()
        time.sleep(1)
    raise RuntimeError("Zidoo не ответил на команду")


ZD_TV_ENT, ZD_AVR_ENT = "media_player.gostinaia_lg_webos_tv_oled65c2rla", "media_player.tx_rz50"


def zidoo_tv_ok():
    """Можно ли трогать Zidoo: ТВ включён и стоит на входе Zidoo («AV Receiver»), ресивер на BD/DVD.
    Схема 06.12: Zidoo при ЛЮБОМ пробуждении/Home шлёт One Touch Play — включает ТВ и переключает его вход.
    Поэтому ни будить, ни жать Home, если ТВ выключен или на другом входе, нельзя."""
    try:
        tv = ha_api("GET", "/states/" + ZD_TV_ENT)
        avr = ha_api("GET", "/states/" + ZD_AVR_ENT)
    except Exception:
        return False
    return (tv.get("state") == "on" and (tv.get("attributes") or {}).get("source") == "AV Receiver"
            and avr.get("state") == "on" and (avr.get("attributes") or {}).get("source") == "DVD ··· BD/DVD")


def zidoo_home():
    """Выход из меню Zidoo: Home — только если ТВ всё ещё на входе Zidoo, иначе лишь «Назад»."""
    return "input keyevent 3" if zidoo_tv_ok() else "input keyevent 4; input keyevent 4"


def zidoo_idle():
    """ТВ включён на входе Zidoo, Zidoo в заставке и не воспроизводит — им никто не пользуется."""
    if not zidoo_tv_ok():
        return False
    try:
        socket.create_connection(("192.168.1.34", 5555), 2).close()
    except OSError:
        return False
    out = zadb("dumpsys power | grep -m1 mWakefulness=; dumpsys media_session | grep -c 'state=PlaybackState {state=3'")
    return "Dreaming" in out and out.strip().endswith("0") and zidoo_tv_ok()


def zidoo_focus(want=None, secs=15):
    """Какое окно сейчас на экране Zidoo; с want — ждём его до secs секунд."""
    end = time.time() + secs
    while True:
        f = zadb("dumpsys window | grep -m1 mCurrentFocus")
        if not want or want in f or time.time() > end:
            return f
        time.sleep(2)


def ztap(name, pause=3):
    x, y = ZD_TAP[name]
    zadb("input tap %d %d; echo ok" % (x, y))
    time.sleep(pause)


def zidoo_open_library():
    if not zidoo_tv_ok():           # перед пробуждением — ещё раз: ТВ мог выключиться за эти секунды
        raise RuntimeError("ТВ выключен или не на входе Zidoo — Zidoo не трогаю")
    zadb("input keyevent 224; echo ok")
    time.sleep(1)
    zadb("am start -n com.zidoo.poster/.main.WelcomeActivity >/dev/null; echo ok")
    time.sleep(6)
    if "HomeActivity" not in zidoo_focus("HomeActivity"):
        raise RuntimeError("не открылся «Кинотеатр»")
    ztap("settings", 4)
    if "SettingActivity" not in zidoo_focus("SettingActivity"):
        raise RuntimeError("не открылись настройки «Кинотеатра»")
    ztap("library", 2)


def zidoo_fetch(path):
    size = int(zadb("stat -c %%s %s" % path) or 0)
    parts, chunk = [], 262144
    for i in range((size + chunk - 1) // chunk):
        b64 = zadb("dd if=%s bs=%d skip=%d count=1 2>/dev/null | base64 -w0" % (path, chunk, i), wait=60)
        parts.append(base64.b64decode("".join(b64.split())))
    data = b"".join(parts)
    if len(data) != size or hashlib.md5(data).hexdigest() != zadb("md5sum %s" % path).split()[0]:
        raise RuntimeError("копия базы Zidoo скачалась с ошибкой")
    return data


def zidoo_push(path, data):
    b64 = base64.b64encode(data).decode()
    zadb("rm -rf %s %s.parts; mkdir -p %s.parts; echo ok" % (path, path, path))
    n = 0
    for i in range(0, len(b64), 90000):
        part = "%s.parts/%04d" % (path, n)
        for _ in range(3):                      # кусок пишется целиком в свой файл — повтор безопасен
            try:
                if zadb("echo %s | base64 -d > %s; echo ok" % (b64[i:i + 90000], part), wait=60) == "ok":
                    break
            except RuntimeError:
                pass
        else:
            raise RuntimeError("копия базы не загрузилась в Zidoo")
        n += 1
    got = zadb("cat {0}.parts/* > {0} && rm -rf {0}.parts && md5sum {0}".format(path), wait=60)
    if not got or got.split()[0] != hashlib.md5(data).hexdigest():
        raise RuntimeError("копия базы в Zidoo повреждена")


def zidoo_loc_dev(db_, loc):
    srv, share, base = LOCS[loc]
    for _id, url in db_.execute("SELECT _id, URL FROM DEVICE_INFO"):
        u = urllib.parse.unquote(url or "")
        if u.startswith("smb://%s/%s?" % (srv, share)) or u.startswith("smb://%s/%s/?" % (srv, share)):
            return _id, "/" + (base + "/" if base else "")
    return None, None


def zidoo_fix_db(raw_db, moves, extra_sql=""):
    """Правка theater.db: новой записи — дата старой (или время докачки). Возвращает (новая база, сделанные id)."""
    import sqlite3, tempfile
    fd, p = tempfile.mkstemp(suffix=".db")
    os.write(fd, raw_db)
    os.close(fd)
    done = []
    try:
        z = sqlite3.connect(p)
        for m in moves:
            sd, sp = zidoo_loc_dev(z, m["src_loc"])
            dd, dp = zidoo_loc_dev(z, m["dst_loc"])
            if dd is None:
                continue
            new = z.execute("SELECT _id, ADDED_TIME, LAST_WATCH_TIME FROM VIDEO_INFO WHERE DEVICE_ID=? AND URI=? "
                            "ORDER BY _id DESC LIMIT 1", (dd, dp + m["dst_path"])).fetchone()
            if not new:
                continue                    # Zidoo ещё не нашёл файл на новом месте — в следующий раз
            old = None
            if sd:
                # Blu-ray Zidoo хранит папкой диска (…/Фильм), а не путём к m2ts
                for src in dict.fromkeys([m["src_path"], unit_of(m["src_path"])[0]]):
                    old = z.execute("SELECT _id, ADDED_TIME, LAST_WATCH_TIME, PLAY_POINT FROM VIDEO_INFO WHERE DEVICE_ID=? "
                                    "AND URI=? AND _id<>? ORDER BY ADDED_TIME ASC LIMIT 1",
                                    (sd, (sp or "") + src, new[0])).fetchone()
                    if old:
                        break
            when = old[1] if old else int((m["done_ts"] or 0) * 1000)
            if when and (not new[1] or when < new[1] or m.get("force")):
                z.execute("UPDATE VIDEO_INFO SET ADDED_TIME=? WHERE _id=?", (when, new[0]))
            if old and (old[2] or 0) > 0 and (new[2] or 0) <= 0:       # где остановились при просмотре — тоже переносим
                z.execute("UPDATE VIDEO_INFO SET LAST_WATCH_TIME=?, PLAY_POINT=? WHERE _id=?", (old[2], old[3], new[0]))
            done.append(m["id"])
        if extra_sql:
            z.executescript(extra_sql)
        z.commit()
        z.close()
        return open(p, "rb").read(), done
    finally:
        os.remove(p)


def zidoo_sync(moves, extra_sql=""):
    """Резервная копия → правка → восстановление. Возвращает id обработанных переносов."""
    import zipfile
    zidoo_open_library()
    before = set(zadb("ls /sdcard/ | grep '^BACKUP-.*\\.ztb$'").split())
    ztap("dir", 3)              # папку копии Zidoo не запоминает: каждый раз «Память»
    ztap("dir_memory", 3)
    ztap("dir_ok", 2)
    ztap("backup", 12)
    after = set(zadb("ls /sdcard/ | grep '^BACKUP-.*\\.ztb$'").split())
    new = sorted(after - before)
    if not new:
        raise RuntimeError("Zidoo не сделал резервную копию")
    ztap("ok", 2)
    src_name = new[-1]
    data = zidoo_fetch("/sdcard/" + src_name)
    zin = zipfile.ZipFile(io.BytesIO(data))
    stem = src_name[:-4]
    dbns = [n for n in zin.namelist() if n.endswith("databases//theater.db") or n.endswith("databases/theater.db")]
    if not dbns:
        raise RuntimeError("в бэкапе Zidoo нет theater.db")
    dbn = dbns[0]
    fixed, done = zidoo_fix_db(zin.read(dbn), moves, extra_sql)
    if not done:
        zadb("rm -f /sdcard/BACKUP-*.ztb; %s; echo ok" % zidoo_home())
        return []
    # та же упаковка, другое имя (на секунду позже — Zidoo проверяет имя папки внутри)
    t = datetime.strptime(stem[7:], "%Y%m%d-%H%M%S") + timedelta(seconds=1)
    stem2 = "BACKUP-" + t.strftime("%Y%m%d-%H%M%S")
    out = io.BytesIO()
    zo = zipfile.ZipFile(out, "w", zipfile.ZIP_DEFLATED)
    for i in zin.infolist():
        body = fixed if i.filename == dbn else (b"" if i.filename.endswith("/") else zin.read(i.filename))
        if i.filename.endswith("README.TXT"):
            body = body.replace(stem[7:].encode(), stem2[7:].encode())
        zi = zipfile.ZipInfo(i.filename.replace(stem, stem2), i.date_time)
        zi.compress_type, zi.external_attr = zipfile.ZIP_DEFLATED, i.external_attr
        zo.writestr(zi, body)
    zo.comment = zin.comment
    zo.close()
    # в памяти Zidoo оставляем только нашу копию — в списке выбора она последняя
    zadb("mkdir -p /sdcard/backups/vitrina; mv /sdcard/BACKUP-*.ztb /sdcard/backups/vitrina/ 2>/dev/null; "
         "ls -t /sdcard/backups/vitrina/*.ztb | tail -n +4 | xargs rm -f; echo ok")
    zidoo_push("/sdcard/%s.ztb" % stem2, out.getvalue())
    if "SettingActivity" not in zidoo_focus("SettingActivity", 4):
        raise RuntimeError("Zidoo ушёл с экрана настроек")
    ztap("pick", 3)
    ztap("memory", 3)
    zadb("for i in 1 2 3 4 5 6; do input swipe 960 800 960 250 300; done; echo ok")
    time.sleep(2)
    ztap("last", 3)
    ztap("restore", 30)
    zadb("rm -f /sdcard/%s.ztb; %s; echo ok" % (stem2, zidoo_home()))
    return done


def zidoo_note(src_loc, src_path, dst_loc, dst_path, done_ts):
    if not src_path.lower().endswith(VIDEO_EXT) or (src_loc, src_path) == (dst_loc, dst_path):
        return
    with LOCK, db() as c:
        c.execute("INSERT INTO zidoo_moves(ts, src_loc, src_path, dst_loc, dst_path, done_ts, state, tries) "
                  "VALUES(?,?,?,?,?,?,'new',0)", (time.time(), src_loc, src_path, dst_loc, dst_path, done_ts or 0))


def fix_predator_trash():
    """Разово (07.12): старая копия «Хищника» (83 ГБ) перенесена в корзину вручную — у записи №7 был старый путь,
    потому что 05.12 файл переименовали, а медиатеку не поправили. Возврат — под старым именем, чтобы не задеть новую."""
    if state_get("fix_predator7"):
        return
    with LOCK, db() as c:
        t = c.execute("SELECT * FROM trash WHERE id=7").fetchone()
        if t and t["state"] == "error" and t["loc"] == "router:download":
            dst = trash_unc("router:download", "7 PREDATOR") + "\\Хищник (1987) 4K HDR Remux.mkv"
            c.execute("UPDATE trash SET state='trash', moved=?, msg=?, moves=? WHERE id=7",
                      (time.time(), "7 PREDATOR", json.dumps([["PREDATOR (1987).mkv", dst]], ensure_ascii=False)))
    state_set("fix_predator7", "1")
    log("коллекция: №7 «PREDATOR» — в корзине (перенесено вручную)")


def purge_trash_once():
    """Разово (07.12 ~20:20, Дима: «удалите всё из корзины, освободите SSD»): всё, что в корзине или ещё
    переносится в неё (№ ≤ 11), — удалить навсегда сразу, не ждать срока."""
    if state_get("purge_upto"):
        return
    with LOCK, db() as c:
        c.execute("UPDATE trash SET moved=1 WHERE state='trash' AND id<=11")
    state_set("purge_upto", "11")
    log("коллекция: по просьбе — всё из корзины (№ ≤ 11) удаляю навсегда")


def seed_opp_copied():
    """Разово (07.12 21:08): перенос «Оппенгеймера» прервала выкатка на ~36 ГБ — учесть их в «успеем ли до 23:00»."""
    k = "copied:f81a22449431963302bb72a9bc1a438aea30ba42"
    if not state_get(k):
        state_set(k, 36e9)


def zidoo_fix_old_replacements():
    """Разово: замены, сделанные до 0.1.30, — новой копии дата старой (Звёздные войны 4 и 6, Дюна 2)."""
    if state_get("zidoo_replace_fix1"):
        return
    lib = json.loads(state_get("library", "[]"))
    n = 0
    with db() as c:
        jobs = c.execute("SELECT * FROM replace_jobs WHERE state='done'").fetchall()
        for j in jobs:
            f = c.execute("SELECT tmdb_id FROM films WHERE key=?", (j["film_key"],)).fetchone()
            olds = json.loads(j["old"] or "[]")
            tm = (f["tmdb_id"] if f else None) or next((o.get("tmdb") for o in olds if o.get("tmdb")), None)
            new = [x for x in lib if tm and x.get("tmdb") == tm and (x.get("loc"), x.get("path")) not in
                   {(o["loc"], o["path"]) for o in olds}]
            if not new:
                continue
            for o in olds:
                zidoo_note(o["loc"], o["path"], new[0]["loc"], new[0]["path"], 0)
                n += 1
    state_set("zidoo_replace_fix1", "1")
    log("Zidoo: старые замены — дата старой копии будет перенесена (%d)" % n)


def zidoo_tick():
    """Раз в 20 минут: есть переносы — и Zidoo в заставке — правим даты одним заходом."""
    if time.time() - ZD["last"] < 1200 or state_get("zidoo_tick_off"):
        return
    zidoo_fix_old_replacements()
    with db() as c:
        moves = [dict(r) for r in c.execute("SELECT * FROM zidoo_moves WHERE state='new' AND ts < ?",
                                            (time.time() - 300,)).fetchall()]
    if not moves or not os.environ.get("SUPERVISOR_TOKEN"):
        return
    if time.time() < ZD.get("next", 0) and not any(m["ts"] > ZD["last"] for m in moves):
        return                              # пауза 6 ч, но новый перенос — повод зайти сразу
    ZD["last"] = time.time()
    if not zidoo_idle():
        return
    try:
        done = zidoo_sync(moves)
    except Exception:
        try:
            zadb("input keyevent 4; input keyevent 4; %s; echo ok" % zidoo_home())
        except Exception:
            pass
        raise
    finally:
        with LOCK, db() as c:
            c.executemany("UPDATE zidoo_moves SET tries=tries+1 WHERE id=?", [(m["id"],) for m in moves])
    with LOCK, db() as c:
        c.executemany("UPDATE zidoo_moves SET state='done' WHERE id=?", [(i,) for i in done])
        # Zidoo так и не нашёл файл за 4 захода — не мучаем
        c.execute("UPDATE zidoo_moves SET state='gave_up' WHERE state='new' AND tries>=4")
    # заход виден на экране — если ничего не поправили (Zidoo ещё не нашёл файл), не мельтешим каждые 20 минут
    ZD["next"] = 0 if done else time.time() + 6 * 3600
    log("Zidoo: дата добавления сохранена у %d перенесённых файлов" % len(done))


def naming_tick():
    if not OPT["tmdb_api_key"]:
        return
    with db() as c:
        rows = c.execute("""SELECT r.*, f.name fname FROM releases r JOIN films f ON f.key=r.film_key
                            WHERE r.downloaded=1 AND f.kind='movie'
                              AND (r.seasons IS NULL OR r.seasons IN ('', '[]'))
                              AND r.hash NOT IN (SELECT hash FROM named)""").fetchall()
    if not rows:
        return
    res = transmission("torrent-get", {"fields": ["id", "hashString", "name", "downloadDir", "files", "percentDone",
                                                  "doneDate"]})
    ts = {t["hashString"].lower(): t for t in (res.get("arguments") or {}).get("torrents") or []}
    for r in rows:
        t = ts.get(r["hash"])
        if not t or (t.get("percentDone") or 0) < 1 or not t["downloadDir"].rstrip("/").endswith("/Transmision/download"):
            continue
        with db() as c:
            f = c.execute("SELECT * FROM films WHERE key=?", (r["film_key"],)).fetchone()
        try:
            out = name_one(t, r, f)
            log("имя для Zidoo:", t["name"], "->", out)
        except Exception as e:
            log("имя для Zidoo:", t["name"], "ошибка:", e)
            continue          # попробуем в следующую минуту
        with LOCK, db() as c:
            c.execute("INSERT OR REPLACE INTO named(hash, ts, result) VALUES(?,?,?)", (r["hash"], time.time(), out))


def replace_tick():
    with db() as c:
        jobs = c.execute("SELECT * FROM replace_jobs WHERE state NOT IN ('done','error')").fetchall()
    if not jobs:
        return
    res = transmission("torrent-get", {"fields": ["id", "hashString", "percentDone", "downloadDir", "files", "status",
                                                  "doneDate"]})
    ts = {t["hashString"].lower(): t for t in (res.get("arguments") or {}).get("torrents") or []}

    def _upd(hx, ts_now, state=None, msg=None, **kw):
        sets = {"updated": ts_now}
        if state:
            sets["state"] = state
        if msg is not None:
            sets["msg"] = msg
        sets.update(kw)
        with LOCK, db() as c:
            c.execute("UPDATE replace_jobs SET %s WHERE hash=?" % ",".join(k + "=?" for k in sets),
                      list(sets.values()) + [hx])

    ready = []
    for j in jobs:
        h, now = j["hash"], time.time()
        t = ts.get(h)
        if t is None:
            _upd(h, now, "error", "Раздача пропала из Transmission — замена отменена, старая копия не тронута")
            continue
        if (t.get("percentDone") or 0) < 1:
            continue
        olds = json.loads(j["old"])
        if any(o["loc"].startswith("pc:") for o in olds):
            if is_night():
                _upd(h, now, "wait", "Скачано ✓ · перенос утром после 8:00 (ночью компьютер не включаю)")
                continue
            nbytes = sum(f["length"] for f in t.get("files") or [])
            nbytes -= min(nbytes, int(float(state_get("copied:" + h, "0") or 0)))   # часть уже перенесена до обрыва
            if not pc_fits(nbytes):
                _upd(h, now, "wait", "Скачано ✓ · до 23:00 не успеть перенести (~%d мин) — перенесу утром после 8:00"
                     % (pc_need(nbytes) // 60))
                continue
            if not pc_online():
                if not pc_may_wake():
                    _upd(h, now, "wait", "Скачано ✓ · жду компьютер")
                    continue
                if now - (j["woke"] or 0) > 600:
                    try:
                        wake_pc()
                        _upd(h, now, "wait", "Скачано ✓ · включаю компьютер…", woke=now, tries=(j["tries"] or 0) + 1)
                    except Exception as e:
                        _upd(h, now, "wait", "Скачано ✓ · не получилось включить компьютер: %s" % e, woke=now)
                elif (j["tries"] or 0) >= 3:
                    _upd(h, now, "wait", "Скачано ✓ · компьютер не включается — попробую ещё через 10 минут")
                continue
        ready.append((j, t))

    now = time.time()
    for j, _ in ready[1:]:
        _upd(j["hash"], now, "wait", "Скачано ✓ · компьютер включён, жду очереди переноса…")

    for j, t in ready:
        h, now = j["hash"], time.time()
        with db() as c:
            rel = c.execute("SELECT * FROM releases WHERE hash=?", (h,)).fetchone()
        _upd(h, now, "copy", "Скачано ✓ · переношу на место старой копии…")
        REPLACE[h] = {"pct": 0}
        try:
            msg = replace_job(j, t, rel)
            _upd(h, time.time(), "done", msg)
            log("замена:", h[:8], msg)
        except Exception as e:
            smb_drop(PC_IP)
            smb_drop(LOCS["router:download"][0])
            if "наступила ночь" in str(e):
                _upd(h, time.time(), "wait", "Скачано ✓ · наступила ночь (23:00) — продолжу перенос утром после 8:00")
                continue
            fails = (j["fails"] or 0) + 1
            log("замена:", h[:8], "ошибка:", e)
            traceback.print_exc()
            if pc_lost("замена"):        # компьютер выключили — это не сбой замены, попытку не считаем
                _upd(h, time.time(), "wait", "Скачано ✓ · компьютер выключили во время переноса — включу снова и продолжу",
                     fails=j["fails"] or 0)
                continue
            if fails >= 3:
                state_set("copied:" + h, "")
                _upd(h, time.time(), "error", "Замена не удалась: %s. Старая копия не тронута" % e, fails=fails)
            else:
                _upd(h, time.time(), "wait", "Скачано ✓ · сбой переноса (%s) — повторю через минуту" % e, fails=fails)
        finally:
            REPLACE.pop(h, None)


def router_leftovers(files):
    """После удаления раздачи с данными: её постер/описание и опустевшую папку — тоже."""
    if not files:
        return
    sc = smb(LOCS["router:download"][0])
    for sp in torrent_sidecars(files):
        try:
            sc.remove(unc("router:download", sp))
        except OSError:
            pass
    top = files[0]["name"].split("/")[0] if "/" in files[0]["name"] else ""
    if top:
        try:
            smb_rmtree(sc, unc("router:download", top))
        except OSError:
            pass


def torrent_unregistered(t):
    """Раздача снята с трекера (Torrent not registered) и отдаваться больше не может."""
    if (t.get("error") or 0) != 2:
        return False
    err = (t.get("errorString") or "").lower()
    if "not registered" not in err and "unregistered" not in err:
        return False
    stats = t.get("trackerStats") or []
    if not stats:
        return True
    results = [(s.get("lastAnnounceResult") or "").strip().lower() for s in stats]
    if any(r == "success" for r in results):
        return False
    return any("not registered" in r or "unregistered" in r for r in results)


def offload_candidates(ts, now):
    """Докачанное на роутере, старше 3 дней, не в работе у замены и не играющее сейчас на Zidoo."""
    with db() as c:
        busy = {r["hash"] for r in c.execute("SELECT hash FROM replace_jobs WHERE state NOT IN ('done','error')")}
    playing_path = (PLAY.get("path") or "").replace("\\", "/") if PLAY.get("on") else ""
    out = []
    for t in ts:
        if (t.get("percentDone") or 0) < 1 or not t["downloadDir"].rstrip("/").endswith("/Transmision/download"):
            continue
        if playing_path:
            files = t.get("files") or []
            if t.get("name") and ("/" + t["name"] in playing_path or playing_path.endswith("/" + t["name"])):
                continue
            if any(f.get("name") and playing_path.endswith("/" + f["name"].replace("\\", "/")) for f in files):
                continue
        if t["hashString"].lower() in busy or now - (t.get("doneDate") or t.get("addedDate") or now) < 3 * 86400:
            continue
        days = max((now - (t.get("doneDate") or t.get("addedDate"))) / 86400, 1)
        lc = max([s.get("leecherCount", -1) for s in t.get("trackerStats") or []] or [-1])
        dead = torrent_unregistered(t)
        out.append(((t.get("uploadedEver") or 0) / days, max(lc, 0), dead, t))
    out.sort(key=lambda x: (0 if x[2] else 1, x[0], x[1]))
    return [(upd_, lc, t) for upd_, lc, _, t in out]


def offload_one(t, upd_, lc):
    """Раздачу с роутера — на компьютер (диск по очереди), с постерами; сверка размера; потом с роутера долой."""
    h = t["hashString"].lower()
    files = t.get("files") or []
    if not files:
        raise RuntimeError("у раздачи нет списка файлов")
    total = sum(f["length"] for f in files)
    sc = smb(PC_IP)
    top = files[0]["name"].split("/")[0] if "/" in files[0]["name"] else files[0]["name"]
    is_dir = "/" in files[0]["name"]
    saved_dest = state_get("offload_dest:" + h, "")
    copied_prev = min(total, int(float(state_get("copied:" + h, "0") or 0)))

    def _offload_alt(loc, top_):
        for k in range(1, 20):
            suf = " (новая)" if k == 1 else " (новая %d)" % k
            b, e = ((top_, "") if is_dir else os.path.splitext(top_))
            cand = b + suf + e
            try:
                sc.stat(unc(loc, cand))
            except OSError:
                return cand
        return ""

    if saved_dest:
        dest, alt = (saved_dest.split("|") + [""])[:2]
        if disk_free(dest) < max(0, total - copied_prev) + MARGIN:
            dest, alt = pick_disk(total), ""
            try:
                sc.stat(unc(dest, top))
                alt = _offload_alt(dest, top)
            except OSError:
                pass
            state_set("offload_dest:" + h, dest + "|" + alt)
    else:
        dest, alt = pick_disk(total), ""
        try:
            sc.stat(unc(dest, top))
            alt = _offload_alt(dest, top)
        except OSError:
            pass
        state_set("offload_dest:" + h, dest + "|" + alt)

    def place(rel_name):
        if alt and (rel_name == top or rel_name.startswith(top + "/")):
            return alt + rel_name[len(top):]
        return rel_name

    STATUS["moving"] = "переношу «%s» на компьютер" % t["name"][:40]
    STATUS["mv_hash"] = h
    tr_pause_all()
    try:
        done = 0
        for f in files:
            dst_rel = place(f["name"])
            dst = unc(dest, dst_rel)
            if "/" in dst_rel:
                sc.makedirs(dst.rsplit("\\", 1)[0], exist_ok=True)
            try:
                have = sc.stat(dst).st_size
            except OSError:
                have = -1
            if have != f["length"]:
                REPLACE[h] = {"pct": int(done * 100 / max(total, 1))}
                copy_file(unc("router:download", f["name"]), dst, f["length"], h, done, total)
            done += f["length"]
        # постер и описание главного видео — рядом с ним на компьютере
        for sp in torrent_sidecars(files):
            with smb(LOCS["router:download"][0]).open_file(unc("router:download", sp), "rb") as fr:
                data = fr.read()
            sp_rel = place(sp)
            if alt and not is_dir:
                rb = os.path.splitext(top)[0]
                ab = os.path.splitext(alt)[0]
                sn = sp.rsplit("/", 1)[-1]
                if sn.startswith(rb):
                    sp_rel = ab + sn[len(rb):]
            with sc.open_file(unc(dest, sp_rel), "wb") as w:
                w.write(data)
        with LIB_LOCK:
            lib = json.loads(state_get("library", "[]"))
            for x in lib:
                xp = x.get("path") or ""
                if x.get("loc") == "router:download" and (xp == t["name"] or xp.startswith(t["name"] + "/")):
                    x["loc"] = dest
                    if alt:
                        x["path"] = place(xp)
            state_set("library", json.dumps(lib, ensure_ascii=False))
        tr_remove_safe(t["id"], h, True)
        for f in files:
            zidoo_note("router:download", f["name"], dest, place(f["name"]), t.get("doneDate"))
        router_leftovers(files)
        state_set("offload_dest:" + h, "")
        state_set("copied:" + h, "")
    finally:
        tr_resume()
        REPLACE.pop(h, None)
        STATUS["mv_hash"] = ""
        STATUS["moving"] = ""
    res_note = "снята с трекера" if torrent_unregistered(t) else "ok"
    with LOCK, db() as c:
        c.execute("INSERT INTO offload_log(ts,name,gb,dest,up_per_day,leechers,result) VALUES(?,?,?,?,?,?,?)",
                  (time.time(), t["name"], round(total / 2**30, 1), LOCS[dest][1], round(upd_ / 2**30, 1), lc, res_note))
    log("уборка роутера: «%s» (%.0f ГБ, отдавала %.1f ГБ/день%s) -> %s" % (
        t["name"], total / 2**30, upd_ / 2**30, ", снята с трекера" if res_note != "ok" else "", LOCS[dest][1]))
    return total


def offload_tick():
    """На SSD роутера < 200 ГБ — переносим на ПК до 300 ГБ; раздачи со статусом 'Torrent not registered' (>3 дн.) убираем сразу."""
    if is_night():
        return
    try:
        free = disk_free("router:download")
    except Exception:
        smb_drop(LOCS["router:download"][0])
        raise
    need_space = free < OFFLOAD_LOW
    now = time.time()
    res = transmission("torrent-get", {"fields": ["id", "hashString", "name", "downloadDir", "files", "percentDone",
                                                  "doneDate", "addedDate", "uploadedEver", "trackerStats", "status",
                                                  "error", "errorString"]})
    cands = offload_candidates((res.get("arguments") or {}).get("torrents") or [], now)
    if not need_space:
        cands = [c for c in cands if torrent_unregistered(c[2])]
        if not cands:
            if not REPLACE:
                STATUS["moving"] = ""
            return
    elif not cands:
        STATUS["moving"] = "на роутере мало места, а переносить нечего"
        return

    def _rem(tor):
        hx = tor["hashString"].lower()
        tot = sum(f["length"] for f in tor.get("files") or [])
        return max(0, tot - min(tot, int(float(state_get("copied:" + hx, "0") or 0))))

    cands = [c for c in cands if pc_fits(_rem(c[2]))]
    if not cands:
        if need_space:
            STATUS["moving"] = "на роутере мало места — перенос на компьютер утром (до 23:00 не успеть)"
        return
    if not pc_online():
        if not pc_may_wake():
            if need_space:
                STATUS["moving"] = "на роутере мало места — жду компьютер"
            return
        if now - float(state_get("offload_woke", "0")) > 600:
            if need_space:
                STATUS["moving"] = "на роутере мало места — включаю компьютер, чтобы перенести фильмы"
            state_set("offload_woke", now)
            try:
                wake_pc()
            except Exception as e:
                log("уборка роутера: не включить компьютер:", e)
        return
    for upd_, lc, t in cands:
        dead = torrent_unregistered(t)
        if free >= OFFLOAD_TARGET and not dead:
            break
        if is_night() or not pc_fits(_rem(t)):
            continue
        try:
            free += offload_one(t, upd_, lc)
        except Exception as e:
            STATUS["moving"] = "уборка роутера: %s" % e
            log("уборка роутера: «%s»: %s" % (t["name"], e))
            pc_lost("уборка роутера")
            traceback.print_exc()
            smb_drop(PC_IP)
            smb_drop(LOCS["router:download"][0])
            return
    STATUS["moving"] = ""


def replace_worker():
    try:
        tr_resume()     # если Витрина перезапускалась посреди переноса — вернуть остановленные раздачи
    except Exception as e:
        log("замена: возврат раздач:", e)
    while True:
        try:
            tr_watch()
        except Exception as e:
            log("Transmission: проверка паузы:", e)
        try:
            if OPT["transmission_password"]:
                naming_tick()
        except Exception as e:
            log("имя для Zidoo:", e)
        try:
            if OPT["transmission_password"]:
                replace_tick()
        except Exception as e:
            log("замена:", e)
        try:
            fix_predator_trash()
            purge_trash_once()
            seed_opp_copied()
            trash_tick()
        except Exception as e:
            log("коллекция:", e)
        try:
            space_guard_tick()
        except Exception as e:
            log("место на роутере:", e)
        try:
            library_sync()
        except Exception as e:
            log("сверка дисков:", e)
        try:
            lib_dates_tick()
        except Exception as e:
            log("даты коллекции:", e)
        try:
            lib_posters_tick()
            if time.time() - COL_BEST["ts"] > 240:      # «Коллекция» открывается сразу, без 15 с расчёта
                col_best(json.loads(state_get("library", "[]")), True)
        except Exception as e:
            log("постеры коллекции:", e)
        try:
            if OPT["transmission_password"]:
                offload_tick()
        except Exception as e:
            log("уборка роутера:", e)
        try:
            zidoo_tick()
        except Exception as e:
            log("Zidoo:", e)
        time.sleep(60)


# ---------------------------------------------------------------- «Коллекция»: удаление своих фильмов
# Удалённый фильм сначала уходит в «Корзину» на том же диске (папка «.Корзина Витрины» в корне общей папки,
# видеофайлы с припиской .deleted — Zidoo их не видит). Через 7 дней удаляется навсегда; до этого — «Вернуть».
# Компьютер ночью (23:00–8:00) не трогаем и не будим; днём, если спит, — будим, как при замене.
TRASH_DIR = ".Корзина Витрины"
TRASH_DAYS = 7
WHERE = {"pc:Films1": "Компьютер · Films1", "pc:1 5Gb": "Компьютер · 1 5Gb",
         "pc:Films SSD": "Компьютер · Films SSD", "router:download": "SSD роутера"}
TRASH_VIDEO = VIDEO_EXT + (".iso",)


def trash_unc(loc, name=""):
    srv, share, _ = LOCS[loc]
    return "\\\\%s\\%s\\%s" % (srv, share, TRASH_DIR) + ("\\" + name if name else "")


def col_key(x):
    return "%s|%s" % (x.get("loc") or "", x.get("path") or "")


LIB_SYNC_LOCK = threading.Lock()
LIB_SYNC_TS = 0.0
LIB_SKIP_DIRS = {TRASH_DIR, "Музыка", "Music", "System Volume Information", "$RECYCLE.BIN", "@eaDir"}
LIB_SKIP_DIR_RE = re.compile(r"\bdemos?\b|сэмпл|трейлер", re.I)
LIB_MIN_BYTES = 1 * 2**30
LIB_SERIAL_DIR_RE = re.compile(r"\bS\d{1,2}\b|сезон\s*\d|\bseason\s*\d", re.I)
LIB_STOP_WORDS = {
    "the", "and", "of", "for", "with", "from", "part", "edition", "cut", "extended", "imax", "directors",
    "director", "unrated", "special", "remastered", "collection", "trilogy", "quadrilogy", "anthology", "saga",
    "complete", "movie", "film", "uhd", "hdr", "hdr10", "dv", "dovi", "dolby", "vision", "remux", "bdremux",
    "bluray", "web", "dl", "hevc", "x265", "x264", "2160p", "1080p", "1080i", "720p", "4k", "by", "rus", "eng",
    "трилогия", "квадрология", "дилогия", "пенталогия", "антология", "коллекция", "сага", "часть", "фильм",
    "версия", "расширенная", "режиссерская", "издание", "сезон", "из", "по", "на", "и", "в", "с", "3d",
}
LIB_PACK_RE = re.compile(
    r"трилог|квадролог|коллекц|антолог|дилог|пенталог|сага|trilogy|quadrilogy|collection|anthology|saga|"
    r"\b(?:19|20)\d{2}\s*[-–]\s*(?:19|20)\d{2}\b",
    re.I,
)


def _sig_words(s):
    s = (s or "").lower().replace("ё", "е").replace("&", " and ")
    return {w for w in re.findall(r"[0-9a-zа-я]{2,}", s) if w not in LIB_STOP_WORDS and not w.isdigit()}


def _rel_title_parts(rel_row):
    out = []
    for k in ("name", "orig"):
        v = (rel_row.get(k) if isinstance(rel_row, dict) else rel_row[k]) or ""
        if v:
            out.append(v)
    raw = (rel_row.get("title") if isinstance(rel_row, dict) else rel_row["title"]) or ""
    head = re.split(r"[\(\[]", raw, 1)[0]
    for part in head.split("/"):
        p = part.strip()
        if p and not re.fullmatch(r"\d{4}", p):
            out.append(p)
    return out


def _title_matches_release(path, meta, rel_row):
    """Проверяет, что файл на диске действительно относится к раздаче (защита от ложного совпадения по размеру)."""
    rt_tmdb = rel_row.get("tmdb_id") if isinstance(rel_row, dict) else rel_row["tmdb_id"]
    rt_kind = rel_row.get("tmdb_kind") if isinstance(rel_row, dict) else rel_row["tmdb_kind"]
    if meta.get("tmdb") and rt_tmdb and rt_kind == "movie":
        return int(meta["tmdb"]) == int(rt_tmdb)
    raw_title = (rel_row.get("title") if isinstance(rel_row, dict) else rel_row["title"]) or ""
    is_pack = bool(LIB_PACK_RE.search(raw_title))
    fy = meta.get("year") or 0
    ry = (rel_row.get("year") if isinstance(rel_row, dict) else rel_row["year"]) or 0
    if not ry:
        ym = re.search(r"[\(\[/\s]((?:19|20)\d{2})[\)\]/\s]", " " + raw_title + " ")
        ry = int(ym.group(1)) if ym else 0
    if not is_pack and 1900 <= fy <= 2100 and 1900 <= ry <= 2100 and abs(int(fy) - int(ry)) > 1:
        return False
    fcands = [c for c in (meta.get("title") or "", meta.get("orig") or "", _guess_meta_from_name(path)["title"]) if c]
    rcands = _rel_title_parts(rel_row)
    fnorms = {norm_title(c) for c in fcands if len(norm_title(c)) >= 2}
    rnorms = {norm_title(c) for c in rcands if len(norm_title(c)) >= 2}
    if not fnorms or not rnorms:
        return False
    if fnorms & rnorms:
        return True
    for fn in fnorms:
        for rn in rnorms:
            short_, long_ = (fn, rn) if len(fn) <= len(rn) else (rn, fn)
            if len(short_) >= 5 and short_ in long_:
                if not is_pack:
                    fp = _extract_part_num(path)
                    rp = _extract_part_num(rcands[0]) if rcands else None
                    if fp and rp and fp != rp:
                        continue
                return True
    fwords = {norm_title(w) for c in fcands for w in _sig_words(c)} - {""}
    rwords = {norm_title(w) for c in rcands for w in _sig_words(c)} - {""}
    common = fwords & rwords
    if common and (len(common) >= 2 or len(common) / max(1, min(len(fwords), len(rwords))) >= 0.5):
        return True
    return False


def lib_clean_mismatch_v1():
    """Разовая чистка state['library']: сбрасывает записи tsrc='раздача', где размер совпал с чужим фильмом."""
    if state_get("lib_clean_mismatch_v1"):
        return
    fixed = 0
    with LIB_LOCK:
        lib = json.loads(state_get("library", "[]"))
        for x in lib:
            if x.get("tsrc") != "раздача" or not x.get("trel"):
                continue
            path = x.get("path") or ""
            meta = _guess_meta_from_name(path)
            rel_r = {"title": x["trel"], "name": "", "orig": "", "year": 0, "tmdb_id": None, "tmdb_kind": "movie"}
            if not _title_matches_release(path, meta, rel_r):
                x["title"] = meta["title"]
                x["orig"] = ""
                x["year"] = meta["year"] or None
                x["tmdb"] = None
                x["trel"] = ""
                x["tsrc"] = "диск"
                x["v"] = meta["v"]
                x["a"] = meta["a"]
                x["label"] = meta["label"]
                x.pop("ff", None)
                fixed += 1
        if fixed:
            state_set("library", json.dumps(lib, ensure_ascii=False))
            COL_BEST["ts"] = 0
            with FV_LOCK:
                FV_CACHE.clear()
        state_set("lib_clean_mismatch_v1", "1")
    if fixed:
        log("чистка коллекции (v1): сброшено %d ложных совпадений по размеру" % fixed)


def _parse_nfo(xml_text):
    """Извлекает title, orig, year, tmdb из Kodi NFO (без падения на кривом XML)."""
    out = {}
    if not xml_text:
        return out
    def tag(name):
        m = re.search(r"<%s(?:\s[^>]*)?>([^<]+)</%s>" % (name, name), xml_text, re.I)
        return m.group(1).strip() if m else ""
    t = tag("title")
    o = tag("originaltitle")
    y = tag("year")
    tm = tag("tmdbid") or (re.search(r'<uniqueid[^>]+type=["\']tmdb["\'][^>]*>(\d+)</uniqueid>', xml_text, re.I) or [None, ""])[1]
    if t:
        out["title"] = t
    if o:
        out["orig"] = o
    if y.isdigit() and 1900 <= int(y) <= 2100:
        out["year"] = int(y)
    if str(tm).isdigit() and int(tm) > 0:
        out["tmdb"] = int(tm)
    return out


def _guess_meta_from_name(rel_path):
    """Грубый разбор (title, year, v, a, label) по имени файла/папки."""
    base = os.path.splitext(rel_path.rsplit("/", 1)[-1])[0]
    parent = rel_path.rsplit("/", 1)[0] if "/" in rel_path else ""
    src = base if not re.fullmatch(r"\d{5}", base) else parent.split("/")[0]
    low = (src + " " + parent).lower()
    ym = re.search(r"[\(\.\[\s]((?:19|20)\d{2})[\)\.\]\s_]", " " + src + " ")
    year = int(ym.group(1)) if ym else 0
    clean = re.sub(r"[\(\[].*?[\)\]]", " ", src)
    clean = re.sub(r"\b(?:2160p|1080[pi]|720p|4k|uhd|bdremux|blu-?ray|remux|hdr10\+?|hdr|dv|dovi|dolby|vision|"
                   r"web-?dl|hevc|x265|x264|h\.?26[45]|rusatmos|atmos|truehd|dts-?hd|dts|ma|dd\+?|ac3|eac3|by\s+\S+)\b",
                   " ", clean, flags=re.I)
    if ym:
        clean = clean.replace(ym.group(1), " ")
    clean = re.sub(r"[._]+", " ", clean)
    clean = re.sub(r"\s+", " ", clean).strip(" -–—") or src
    q = 2160 if re.search(r"\b(?:2160p|4k|uhd)\b", low) else 1080 if re.search(r"\b1080[pi]\b", low) else 720 if "720p" in low else 0
    dv = bool(re.search(r"dolby\s*vision|\bdv\b|dovi", low))
    hdr = bool(re.search(r"\bhdr\b", low))
    remux = bool(re.search(r"remux|bdemux", low))
    v = 10 * res_level(q) + (2 if dv else 1 if hdr else 0) + (1 if remux else 0)
    if re.search(r"atmos|rusatmos|dts[:\- ]?x\b", low):
        a, snd = 4, "Atmos/DTS:X"
    elif re.search(r"truehd|dts-?hd|\bma\b|lpcm|flac", low):
        a, snd = 3, "без потерь"
    elif re.search(r"\b5\.1\b|\bdd\+?\b|\bac3\b|\bdts\b", low):
        a, snd = 2, "5.1"
    else:
        a, snd = 0, "?"
    vid = "%s%s%s" % ({3: "4K", 2: "1080p", 1: "720p"}.get(res_level(q), "HD"),
                      " DV" if dv else " HDR" if hdr else "", " Remux" if remux else "")
    return {"title": clean, "year": year, "v": v, "a": a, "label": "%s, RUS %s" % (vid, snd)}


def _scan_loc_files(loc):
    """Сканирует корень общей папки (глубина до 2 + крупнейший .m2ts в BDMV/STREAM). Возвращает {rel_path: size}."""
    sc = smb(LOCS[loc][0])
    root = unc(loc, "")
    found = {}

    def walk(sub, depth):
        cur = unc(loc, sub) if sub else root
        for ent in sc.scandir(cur):
            nm = ent.name
            if not nm or nm.startswith(".") or nm in LIB_SKIP_DIRS:
                continue
            rel = (sub + "/" + nm) if sub else nm
            if ent.is_dir():
                if LIB_SERIAL_DIR_RE.search(nm) or LIB_SKIP_DIR_RE.search(nm):
                    continue
                if depth == 0:
                    try:
                        stream_dir = unc(loc, rel + "/BDMV/STREAM")
                        best = max(
                            ((e.name, e.stat().st_size) for e in sc.scandir(stream_dir)
                             if not e.is_dir() and e.name.lower().endswith(".m2ts")),
                            key=lambda x: x[1], default=None,
                        )
                        if best and best[1] >= LIB_MIN_BYTES:
                            found[rel + "/BDMV/STREAM/" + best[0]] = best[1]
                            continue
                    except OSError:
                        pass
                if depth < 2:
                    try:
                        walk(rel, depth + 1)
                    except OSError:
                        pass
            else:
                low = nm.lower()
                if low.endswith((".part", ".tmp", ".deleted")) or not low.endswith(TRASH_VIDEO):
                    continue
                if re.search(r"\b(?:sample|trailer)\b", low):
                    continue
                sz = ent.stat().st_size
                if sz >= LIB_MIN_BYTES:
                    found[rel] = sz

    walk("", 0)
    return found


def library_sync(force=False):
    """Автосверка state['library'] с реальными файлами на SSD роутера и ПК (если ПК уже включён; не будим!)."""
    global LIB_SYNC_TS
    if STATUS.get("moving"):
        return {"ok": False, "skipped": "moving"}
    now = time.time()
    if not force and now - LIB_SYNC_TS < 15 * 60:
        return {"ok": False, "skipped": "cooldown"}
    if not LIB_SYNC_LOCK.acquire(blocking=False):
        return {"ok": False, "skipped": "busy"}
    try:
        LIB_SYNC_TS = now
        active_dl = set()
        done_tor = {}
        rel_by_hash = {}
        if OPT.get("transmission_password"):
            try:
                res = transmission("torrent-get", {"fields": ["name", "percentDone", "hashString"]})
                for t in (res.get("arguments") or {}).get("torrents") or []:
                    nm_ = t.get("name")
                    if not nm_:
                        continue
                    if (t.get("percentDone") or 0) < 1:
                        active_dl.add(nm_)
                    elif t.get("hashString"):
                        done_tor[nm_] = t["hashString"].lower()
            except Exception as e:
                log("сверка дисков (Transmission):", e)
        if done_tor:
            hs_ = sorted(set(done_tor.values()))
            with db() as c:
                for r in c.execute(
                    "SELECT r.hash, r.film_key, r.title, r.size, r.rv, r.ra, r.ffprobe, r.voices, r.quality, r.videotype, "
                    "f.tmdb_id, f.tmdb_kind, f.name, f.orig, f.year "
                    "FROM releases r LEFT JOIN films f ON f.key=r.film_key WHERE r.hash IN (%s)" % ",".join("?" * len(hs_)),
                    hs_,
                ).fetchall():
                    rel_by_hash[r["hash"]] = r

        online = pc_online()
        targets = ["router:download"] + (DISKS if online else [])
        scanned, skipped = [], []
        disk_map = {}
        for loc in targets:
            try:
                disk_map[loc] = _scan_loc_files(loc)
                scanned.append(loc)
            except Exception as e:
                skipped.append(loc)
                log("сверка дисков (%s): %s" % (loc, e))
        if not online:
            skipped.extend(DISKS)

        added = removed = kept = 0
        with LIB_LOCK:
            lib = json.loads(state_get("library", "[]"))
            by_loc_cnt = {}
            for x in lib:
                l = x.get("loc") or ""
                by_loc_cnt[l] = by_loc_cnt.get(l, 0) + 1

            # Защита от временного отвала/пустого монтирования
            safe_scanned = set()
            for loc in scanned:
                if len(disk_map[loc]) == 0 and by_loc_cnt.get(loc, 0) >= 5:
                    skipped.append(loc)
                    continue
                safe_scanned.add(loc)

            new_lib = []
            seen_keys = set()
            for x in lib:
                loc, path = x.get("loc") or "", x.get("path") or ""
                if loc in safe_scanned:
                    if path in disk_map[loc]:
                        if not x.get("gb"):
                            x["gb"] = round(disk_map[loc][path] / 2**30, 1)
                        # если ранее не было tmdb (например, после чистки или переименования сборника) — подтянем свежий .nfo
                        if not x.get("tmdb"):
                            try:
                                sc = smb(LOCS[loc][0])
                                nfo_rel = os.path.splitext(path)[0] + ".nfo"
                                with sc.open_file(unc(loc, nfo_rel), "rb") as fr:
                                    nm = _parse_nfo(fr.read(16384).decode("utf-8", "ignore"))
                                if nm.get("tmdb"):
                                    x.update(nm)
                                    added += 1   # сохраняем обновлённую медиатеку
                            except OSError:
                                pass
                        # прямая привязка к скачанной раздаче Transmission (в т.ч. для файлов внутри сборников)
                        if loc == "router:download" and not x.get("thash") and (not x.get("ff") or x.get("tsrc") != "раздача"):
                            trel_row = _find_torrent_rel_for_path(path, done_tor, rel_by_hash)
                            if trel_row:
                                _apply_release_meta(x, trel_row)
                                added += 1
                        new_lib.append(x)
                        seen_keys.add((loc, path))
                        kept += 1
                    else:
                        removed += 1
                else:
                    new_lib.append(x)
                    seen_keys.add((loc, path))

            # Новые файлы, найденные на дисках, но отсутствующие в описи
            to_add = []
            for loc in sorted(safe_scanned):
                for path, sz in sorted(disk_map[loc].items()):
                    if (loc, path) in seen_keys:
                        continue
                    if loc == "router:download" and any(path == dn or path.startswith(dn + "/") for dn in active_dl):
                        continue
                    to_add.append((loc, path, sz))

            if to_add:
                with db() as c:
                    all_rels = c.execute(
                        "SELECT r.film_key, r.title, r.size, r.rv, r.ra, r.ffprobe, r.voices, r.quality, r.videotype, "
                        "f.tmdb_id, f.tmdb_kind, f.name, f.orig, f.year "
                        "FROM releases r LEFT JOIN films f ON f.key=r.film_key WHERE r.size > 0"
                    ).fetchall()
                for loc, path, sz in to_add:
                    meta = _guess_meta_from_name(path)
                    # sidecar .nfo (если лежит рядом)
                    try:
                        sc = smb(LOCS[loc][0])
                        nfo_rel = os.path.splitext(path)[0] + ".nfo"
                        with sc.open_file(unc(loc, nfo_rel), "rb") as fr:
                            meta.update(_parse_nfo(fr.read(16384).decode("utf-8", "ignore")))
                    except OSError:
                        pass
                    entry = {
                        "tmdb": meta.get("tmdb"), "title": meta.get("title") or path, "orig": meta.get("orig") or "",
                        "year": meta.get("year") or None, "v": meta["v"], "a": meta["a"], "label": meta["label"],
                        "gb": round(sz / 2**30, 1), "path": path, "loc": loc, "tsrc": "диск",
                    }
                    trel_row = _find_torrent_rel_for_path(path, done_tor, rel_by_hash) if loc == "router:download" else None
                    if trel_row:
                        _apply_release_meta(entry, trel_row)
                        if not entry.get("tmdb") and trel_row["tmdb_id"] and trel_row["tmdb_kind"] == "movie":
                            entry["tmdb"] = trel_row["tmdb_id"]
                        if not entry.get("orig") and trel_row["orig"]:
                            entry["orig"] = trel_row["orig"]
                        if not entry.get("year") and trel_row["year"]:
                            entry["year"] = trel_row["year"]
                    else:
                        # точное совпадение по размеру с раздачей в БД (только для полнометражных >= 5 ГБ и совпавшего названия!)
                        tol = max(0.15 * 2**30, sz * 0.003)
                        matches = [r for r in all_rels if abs((r["size"] or 0) - sz) <= tol and _title_matches_release(path, meta, r)] if sz >= 5 * 2**30 else []
                        if matches:
                            bm = max(matches, key=lambda r: (len(r["ffprobe"] or "") > 2, r["ra"] or 0, r["rv"] or 0))
                            _apply_release_meta(entry, bm)
                            if not entry.get("tmdb") and bm["tmdb_id"] and bm["tmdb_kind"] == "movie":
                                entry["tmdb"] = bm["tmdb_id"]
                            if not entry.get("orig") and bm["orig"]:
                                entry["orig"] = bm["orig"]
                            if not entry.get("year") and bm["year"]:
                                entry["year"] = bm["year"]
                    new_lib.append(entry)
                    added += 1

            if added or removed:
                state_set("library", json.dumps(new_lib, ensure_ascii=False))
                COL_BEST["ts"] = 0
                with FV_LOCK:
                    FV_CACHE.clear()
                log("сверка дисков: +%d добавлено, -%d удалено, осталось %d (проверены: %s)" % (
                    added, removed, len(new_lib), ", ".join(sorted(safe_scanned))))
        return {"ok": True, "added": added, "removed": removed, "kept": kept,
                "total": len(new_lib), "scanned": sorted(safe_scanned), "skipped": sorted(set(skipped))}
    finally:
        LIB_SYNC_LOCK.release()


def lib_posters_tick():
    """Постеры своих фильмов, которых нет в ленте (старые, без свежих раздач): берём из TMDB по номеру фильма.
    Только для Витрины — файлов рядом с фильмом не создаём (Zidoo свои постеры уже имеет)."""
    if not OPT["tmdb_api_key"]:
        return
    lib = json.loads(state_get("library", "[]"))
    cache = json.loads(state_get("lib_posters", "{}"))
    tm = {x.get("tmdb") for x in lib if x.get("tmdb")}
    with db() as c:
        have = {r[0] for r in c.execute("SELECT tmdb_id FROM films WHERE tmdb_kind='movie' AND poster<>''")}
    names = json.loads(state_get("lib_names", "{}"))
    todo = [t for t in tm if (t not in have and str(t) not in cache) or str(t) not in names][:40]
    for t in todo:
        try:
            d = tmdb("/movie/%s" % t)
            e = tmdb("/movie/%s" % t, language="en-US")
        except Exception as e:
            log("постер TMDB", t, e)
            continue
        cache[str(t)] = d.get("poster_path") or ""
        names[str(t)] = {"t": d.get("title") or "", "o": d.get("original_title") or "", "e": e.get("title") or "",
                         "y": int((d.get("release_date") or "0")[:4] or 0)}
        time.sleep(0.2)
    if todo:
        state_set("lib_posters", json.dumps(cache))
        state_set("lib_names", json.dumps(names, ensure_ascii=False))
        COL_BEST["ts"] = 0


# ---- когда скачан ваш файл (просьба Димы 06.12): «скачан 12.11.2026 14:30».
# Источники по надёжности: Transmission (doneDate) → журнал переносов Витрины (исходная дата докачки до переноса
# на компьютер) → дата изменения файла на диске (копия по сети её не сохраняет — поэтому она последняя).
LIB_DATES = {"ts": 0}


def dl_of(x, dates=None):
    """(время, откуда) — когда скачан файл этой копии, или (0, "")."""
    d = (dates if dates is not None else json.loads(state_get("lib_dates", "{}"))).get(col_key(x))
    return (d[0], d[1]) if d else (0, "")


def dl_txt(ts):
    return datetime.fromtimestamp(ts, MSK).strftime("%d.%m.%Y %H:%M") if ts else ""


def have_label(x, dates=None):
    ts, _ = dl_of(x, dates)
    return (x.get("label") or "") + (" · скачан " + dl_txt(ts) if ts else "")


def lib_dates_tick(force=False):
    """Раз в 30 минут: даты скачивания для копий, у которых их ещё нет. Компьютер не будим — только если он включён."""
    if not force and time.time() - LIB_DATES["ts"] < 1800:
        return
    LIB_DATES["ts"] = time.time()
    lib = json.loads(state_get("library", "[]"))
    dates = json.loads(state_get("lib_dates", "{}"))
    # на роутере дата файла — запасная: когда Transmission ответит, уточняем по нему
    todo = [x for x in lib if x.get("loc") and x.get("path") and (col_key(x) not in dates or (
        x["loc"] == "router:download" and dates[col_key(x)][1] == "дата файла на диске"))]
    if not todo:
        return
    n0 = json.dumps(dates)
    # 1. журнал переносов: исходная дата докачки (замена, уборка роутера, переименование)
    with db() as c:
        mv = {(r["dst_loc"], r["dst_path"]): r["done_ts"] for r in c.execute(
            "SELECT dst_loc, dst_path, done_ts FROM zidoo_moves WHERE done_ts > 0 ORDER BY id")}
    # 2. Transmission: раздачи, которые сейчас лежат на роутере
    tor = {}
    try:
        res = transmission("torrent-get", {"fields": ["name", "downloadDir", "doneDate", "addedDate"]})
        for t in (res.get("arguments") or {}).get("torrents") or []:
            if t["downloadDir"].rstrip("/").endswith("/Transmision/download"):
                tor[t["name"]] = t.get("doneDate") or t.get("addedDate") or 0
    except Exception as e:
        log("даты коллекции: Transmission:", e)
    pc_ok = not is_night() and pc_online()
    for x in todo:
        k, loc, path = col_key(x), x["loc"], x["path"].replace("\\", "/")
        if loc == "router:download" and tor.get(path.split("/")[0]):
            dates[k] = [tor[path.split("/")[0]], "Transmission"]
        elif mv.get((loc, x["path"])):
            dates[k] = [mv[(loc, x["path"])], "Transmission, до переноса на компьютер" if loc.startswith("pc:")
                        else "Transmission"]
        elif k in dates:
            continue
        elif loc.startswith("pc:") and pc_ok or loc == "router:download":
            try:
                st = smb(LOCS[loc][0]).stat(unc(loc, path))
                dates[k] = [st.st_mtime, "дата файла на диске"]
            except Exception:
                pass
    if json.dumps(dates) != n0:
        state_set("lib_dates", json.dumps(dates, ensure_ascii=False))
        COL_BEST["ts"] = 0
        log("даты коллекции: всего %d из %d" % (len(dates), len(lib)))


COL_BEST = {"ts": 0, "sig": "", "data": {}}


def col_best(lib, wait=False):
    """Для каждого своего фильма — лучшая раздача за всё время (как в поиске: все записи этой картины)
    и сравнение с вашей копией. Кэш 5 минут или до смены медиатеки."""
    sig = hashlib.md5(json.dumps([col_key(x) for x in lib]).encode()).hexdigest()
    if COL_BEST["sig"] == sig and time.time() - COL_BEST["ts"] < 300:
        return COL_BEST["data"]
    if COL_BEST["sig"] == sig and not wait:
        # устарело — отдаём прежнее, пересчёт в фоне (первый расчёт ~15 с: индекс всех картин)
        if not COL_BEST.get("busy"):
            COL_BEST["busy"] = True
            threading.Thread(target=lambda: (col_best(lib, True), COL_BEST.update(busy=False)), daemon=True).start()
        return COL_BEST["data"]
    if not SEARCH_IDX["rows"] or (wait and time.time() - SEARCH_IDX["ts"] > 300):
        SEARCH_IDX.update(rows=_search_index(), ts=time.time())
    L = library()
    # названия из TMDB (в описи бывают кривые: «Убить Билла 2 Kill Bill - Vol 2»)
    names = json.loads(state_get("lib_names", "{}"))
    for x in lib:
        nm = names.get(str(x.get("tmdb")))
        if nm and nm["y"]:
            for n in {nm["t"], nm["o"], nm["e"]} - {""}:
                lst = L[1].setdefault((norm_title(n), nm["y"]), [])
                if x not in lst:
                    lst.append(x)
    by_key = {col_key(x): x for x in lib}
    grp = {}      # ключ коллекции -> (главная запись, все записи картины)
    for g in SEARCH_IDX["rows"]:
        if g["kind"] not in ("movie", "concert"):
            continue
        for h in owned(dict(g["f"], year=g["year"]), L):
            k = col_key(h)
            if k in by_key:
                old = grp.get(k)
                if old is None:
                    grp[k] = (g["f"]["key"], list(g["keys"]))
                else:
                    old[1].extend(g["keys"])
    keys = list({k for _, ks in grp.values() for k in ks})
    rels = {}
    with db() as c:
        for i in range(0, len(keys), 500):
            part = keys[i:i + 500]
            for r in c.execute("SELECT * FROM releases WHERE hidden=0 AND film_key IN (%s)" % ",".join("?" * len(part)), part):
                rels.setdefault(r["film_key"], []).append(r)
    now, out = time.time(), {}
    dates = json.loads(state_get("lib_dates", "{}"))
    for k, (main, ks) in grp.items():
        rs = [r for fk in set(ks) for r in rels.get(fk, [])]
        if not rs:
            continue
        x = by_key[k]
        hv, ha = x.get("v") or 0, x.get("a") or 0
        conc = any(fk in CONCERT_KEYS for fk in ks)
        if not conc and x.get("ff"):
            tr_, _ = main_ru_track(audio_tracks(x["ff"]), x.get("trel") or "")
            if tr_:
                ha = max(ha, audio_rank(tr_))
        # Если у файла уже привязана точная скачанная раздача (в т.ч. из сборника) — не перетираем её случайным совпадением по размеру!
        has_exact_rel = bool(x.get("thash")) or (x.get("tsrc") == "раздача" and bool(x.get("ff")))
        real_label = ""
        sz = (x.get("gb") or 0) * 2**30
        if has_exact_rel:
            th_ = x.get("thash") or ""
            if th_:
                rs = [r for r in rs if r["hash"] != th_]
        elif sz:
            tol = max(0.15 * 2**30, sz * 0.003)
            same = [r for r in rs if abs((r["size"] or 0) - sz) <= tol]
            if same:
                sm = max(same, key=lambda r: ((r["ra"] or ha) if conc else (r["ra"] or 0), r["rv"] or 0, len(r["ffprobe"] or "")))
                hv = max(hv, max((r["rv"] or 0) for r in same))
                ha = max(ha, max(((r["ra"] or ha) if conc else (r["ra"] or 0)) for r in same))
                if len(sm["ffprobe"] or "") > 2:
                    rl_ = release_label(sm)
                    if "?" not in rl_:
                        real_label = rl_
                rs = [r for r in rs if abs((r["size"] or 0) - sz) > tol]
                if not rs:
                    ent = {"bkey": main, "vs": "У вас лучшая", "vcls": "ok", "nrel": len(same),
                           "fresh": int((now - max(r["created"] or 0 for r in same)) // 86400),
                           "keys": sorted(set(ks)), "hv": hv, "ha": ha}
                    if real_label:
                        ent["real_label"] = real_label
                    out[k] = ent
                    continue
        if not rs:
            out[k] = {"bkey": main, "vs": "У вас лучшая", "vcls": "ok", "nrel": 1, "fresh": 999,
                      "keys": sorted(set(ks)), "hv": hv, "ha": ha}
            continue
        # у концертов звук в раздаче часто не указан — тогда сравниваем только видео
        rank_fn = (lambda r: (r["rv"] or 0, (r["ra"] or ha) if conc else (r["ra"] or 0)))
        # сначала — улучшение по звуку (без ухудшения видео, затем с любым видео);
        # иначе — улучшение по видео (без ухудшения звука, затем с любым); иначе — лучшая вообще
        up_a = [r for r in rs if rank_fn(r)[1] > ha and rank_fn(r)[0] >= hv]
        mix_a = [r for r in rs if rank_fn(r)[1] > ha]
        up_v = [r for r in rs if rank_fn(r)[0] > hv and rank_fn(r)[1] >= ha]
        mix_v = [r for r in rs if rank_fn(r)[0] > hv]
        b = max(up_a or mix_a or up_v or mix_v or rs, key=rel_key)
        bv, ba = rank_fn(b)
        short = re.sub(r", (?:RUS )?", " · ", release_label(b), count=1)
        if conc and not b["ra"] and "звук не указан" in short:
            short = short.replace(" · звук не указан", "") + " (звук не указан)"
        if ba > ha and bv > hv:
            vs, cls = "На трекере лучше звук и видео: " + short, "up"
        elif ba > ha and bv == hv:
            vs, cls = "На трекере лучше звук: " + short, "up"
        elif ba > ha and bv < hv:
            vs, cls = "На трекере лучше звук (хуже видео): " + short, "mix"
        elif bv > hv:
            cur_l = (real_label or x.get("label") or "").lower()
            new_l = short.lower()
            vdiff = []
            if "4k" in new_l and "4k" not in cur_l:
                vdiff.append("4K")
            if "dv" in new_l and "dv" not in cur_l:
                vdiff.append("Dolby Vision")
            elif "hdr" in new_l and "hdr" not in cur_l and "dv" not in cur_l:
                vdiff.append("HDR")
            if "remux" in new_l and "remux" not in cur_l:
                vdiff.append("Remux")
            vd = ", ".join(vdiff) or "выше битрейт"
            if ba == ha:
                vs, cls = "По звуку то же самое · лучше видео (%s)" % vd, "vid"
            else:
                vs, cls = "У вас звук лучше · есть видео (%s)" % vd, "vid"
        else:
            vs, cls = "У вас лучшая", "ok"
        fresh = max(r["created"] or 0 for r in rs)
        days = int((now - fresh) // 86400) if fresh else 999
        n = len(rs)
        out[k] = {"bkey": main, "vs": vs, "vcls": cls, "nrel": n, "fresh": days, "keys": sorted(set(ks)),
                  "hv": hv, "ha": ha, **({"real_label": real_label} if real_label else {})}
        dts, _ = dl_of(x, dates)
        if cls in ("up", "mix") and dts and (b["created"] or 0) > dts:
            out[k]["after"] = 1         # лучшая по звуку раздача вышла уже после того, как вы скачали свою
    COL_BEST.update(ts=time.time(), sig=sig, data=out)
    return out


def col_card(cid):
    """Карточка своего фильма: все раздачи этой картины и сравнение каждой с вашей копией."""
    lib = json.loads(state_get("library", "[]"))
    x = next((y for y in lib if col_key(y) == cid), None)
    if not x:
        return {"error": "фильм не найден в коллекции"}
    e = col_best(lib).get(cid)
    if not e:
        return {"error": "Раздач этого фильма на трекерах нет"}
    pp = json.loads(state_get("lib_posters", "{}")).get(str(x.get("tmdb"))) or ""
    nm = json.loads(state_get("lib_names", "{}")).get(str(x.get("tmdb"))) or {}
    kind = "concert" if any(fk in CONCERT_KEYS for fk in e["keys"]) else "movie"
    x_have = dict(x, v=e.get("hv", x.get("v")), a=e.get("ha", x.get("a")))
    d = person_card(set(e["keys"]), kind, x.get("year") or nm.get("y") or 0,
                    {"title": x.get("title"), "poster_path": pp} if pp else {"title": x.get("title")}, [x_have], True)
    if not d:
        return {"error": "Раздач этого фильма на трекерах нет"}
    d["col"] = cid
    sz = (x.get("gb") or 0) * 2**30
    # ваши дорожки: из самого файла (опись) или из раздачи, с которой файл совпал по размеру (также если в MKV пустые теги)
    cur_aud = audio_tracks(x.get("ff") or [])
    cur_unsigned = not cur_aud or not any(a["lang"] or a["title"] for a in cur_aud)
    has_exact_rel = bool(x.get("thash")) or (x.get("tsrc") == "раздача" and not cur_unsigned)
    if cur_unsigned and sz and not has_exact_rel:
        with db() as c:
            q = ",".join("?" * len(e["keys"]))
            matches = []
            for r in c.execute("SELECT title, size, ffprobe, rv, ra FROM releases WHERE film_key IN (%s)" % q, e["keys"]):
                if abs((r["size"] or 0) - sz) <= max(0.15 * 2**30, sz * 0.003) and len(r["ffprobe"] or "") > 2:
                    ra_ = audio_tracks(json.loads(r["ffprobe"]))
                    if any(a["lang"] or a["title"] for a in ra_):
                        matches.append(r)
            if matches:
                bm = max(matches, key=lambda r: (r["ra"] or 0, r["rv"] or 0, len(r["ffprobe"] or "")))
                x = dict(x, ff=json.loads(bm["ffprobe"]),
                         tsrc="раздача_теги" if cur_aud else "раздача", trel=bm["title"])
    if x.get("ff"):
        aud = audio_tracks(x["ff"])
        trel = x.get("trel") or ""
        rvk = [k for k, rx in (("dub", r"\bДБ\b|\bDub\b"), ("mvo", r"\bПМ\b|\bMVO\b")) if re.search(rx, trel)]
        rel_voice = rvk[0] if len(rvk) == 1 else ""
        aud.sort(key=lambda a: (not (is_ru(a) and voice_ok(a)), not is_ru(a), -(a["ch"] or 0)))
        d["have_audio"] = [{"ru": is_ru(a) and voice_ok(a), "codec": a["codec"], "ch": a["chl"], "kbps": a["kbps"],
                            "title": a["title"], "lang": a["lang"],
                            "nice": track_nice(a, rel_voice if is_ru(a) else "") if is_ru(a) else ""} for a in aud]
        d["have_src"] = ("Дорожки уточнены по точной раздаче (в самом MKV теги не заполнены)" if x.get("tsrc") == "раздача_теги"
                         else "Дорожки — из описания скачанной раздачи" if x.get("thash")
                         else "Дорожки — по раздаче, с которой ваш файл совпал по размеру" if x.get("tsrc") == "раздача"
                         else "Дорожки — из самого файла") + \
            ((". Раздача: «%s»" if x.get("tsrc") in ("раздача", "раздача_теги") else ". По размеру совпадает с раздачей «%s»") % trel if trel else "") + \
            (". В файле язык и перевод не подписаны" if aud and not any(a["lang"] or a["title"] for a in aud) else "")
    dts, dsrc = dl_of(x)
    show_lbl = e.get("real_label") or x.get("label") or ""
    d["have"] = ["%s · %s ГБ · %s" % (show_lbl, x.get("gb"), WHERE.get(x.get("loc"), x.get("loc") or "")) +
                 (" · скачан " + dl_txt(dts) if dts else "")]
    if dts:
        d["have_dl"] = "Дата скачивания — " + dsrc + (
            ". Лучшая раздача вышла уже после вашей загрузки" if (e.get("after")) else "")
    hs = [v["hash"] for v in d["releases"]]
    with db() as c:
        sizes = {r["hash"]: r["size"] or 0 for r in c.execute(
            "SELECT hash, size FROM releases WHERE hash IN (%s)" % ",".join("?" * len(hs)), hs)} if hs else {}
    for v in d["releases"]:
        if (x.get("thash") and v["hash"] == x.get("thash")) or (
                not x.get("thash") and sz and abs(sizes.get(v["hash"], 0) - sz) <= max(0.15 * 2**30, sz * 0.003)):
            v["vs"] = "Это ваша копия"
    return d


def _pair_badge(role, new_a, new_v, old_a, old_v):
    """Прямая понятная плашка сравнения двух копий одного фильма (new vs old) без путаницы с трекером."""
    new_a, new_v, old_a, old_v = new_a or 0, new_v or 0, old_a or 0, old_v or 0
    if role == "new":
        if new_a > old_a:
            suf = " · видео проще (HDR vs DV)" if (old_v == 33 and new_v == 32) else (" · видео проще" if new_v < old_v else "")
            return "Новая копия: лучше по звуку" + suf, "ok"
        if new_a == old_a:
            if new_v > old_v:
                return "Новая копия: звук такой же · лучше видео", "vid"
            if new_v < old_v:
                return "Новая копия: звук такой же · видео проще", "vid"
            return "Новая копия: звук и видео такие же", "vid"
        return "Новая копия: хуже по звуку, чем старая!", "mix"
    if new_a > old_a:
        return "Старая копия: хуже по звуку, чем новая", "vid"
    if new_a < old_a:
        return "Старая копия: лучше по звуку, чем новая", "ok"
    return "Старая копия", "vid"


def _apply_dup_badges(items, raw_by_id):
    """Для всех не-pair дублей одного фильма: слабые копии указывают на лучшую локальную копию вместо трекера."""
    by_grp = {}
    for x in items:
        if x.get("pair"):
            continue
        gk = x.get("bkey") or (
            (norm_title(x.get("orig") or x.get("title") or "") + "|" + str(x.get("year") or 0))
            if (x.get("orig") or x.get("title")) and x.get("year") else ""
        )
        if gk:
            by_grp.setdefault(gk, []).append(x)

    def _ha(it):
        return it.get("ha") if it.get("ha") is not None else (raw_by_id.get(it.get("id"), {}).get("a") or 0)

    def _hv(it):
        return it.get("hv") if it.get("hv") is not None else (raw_by_id.get(it.get("id"), {}).get("v") or 0)

    for grp in by_grp.values():
        if len(grp) < 2:
            continue
        best_x = max(grp, key=lambda it: (_ha(it), _hv(it), it.get("gb") or 0))
        b_ha, b_hv = _ha(best_x), _hv(best_x)
        short_best = re.sub(r", (?:RUS )?", " · ", best_x.get("label") or "", count=1)
        b_gb = best_x.get("gb") or 0
        for it in grp:
            if it is best_x:
                continue
            i_ha, i_hv = _ha(it), _hv(it)
            if i_ha < b_ha:
                it["vs"] = "Есть дубль лучше: %s (%.1f ГБ)" % (short_best, b_gb)
                it["vcls"] = "vid"
                it["after"] = None
                it["fresh"] = 999
            elif i_ha == b_ha and i_hv < b_hv:
                it["vs"] = "Есть дубль с видео лучше (%.1f ГБ)" % b_gb
                it["vcls"] = "vid"
                it["after"] = None
                it["fresh"] = 999


def collection_view():
    lib = json.loads(state_get("library", "[]"))
    dates = json.loads(state_get("lib_dates", "{}"))
    raw_by_id = {col_key(x): x for x in lib}
    tm = {x.get("tmdb") for x in lib if x.get("tmdb")}
    posters = {int(k): "/poster/w342" + v for k, v in json.loads(state_get("lib_posters", "{}")).items() if v}
    if tm:
        with db() as c:
            for f in c.execute("SELECT tmdb_id, poster, key FROM films WHERE tmdb_kind='movie' AND tmdb_id IN (%s)"
                               % ",".join("?" * len(tm)), tuple(tm)):
                if f["poster"] and f["tmdb_id"] not in posters:
                    posters[f["tmdb_id"]] = "/poster/w342" + f["poster"]
    items = [{"id": col_key(x), "title": x.get("title") or x.get("path"), "orig": x.get("orig") or "",
              "year": x.get("year") or 0, "gb": x.get("gb") or 0, "label": x.get("label") or "",
              "where": WHERE.get(x.get("loc"), x.get("loc") or "?"), "poster": posters.get(x.get("tmdb"), ""),
              "dl": dl_txt(dl_of(x, dates)[0])[:10],
              **({"pair": x["pair"], "pair_role": x.get("pair_role"), "pair_why": x.get("pair_why") or "",
                  "pair_days": int((time.time() - (x.get("pair_ts") or time.time())) // 86400)} if x.get("pair") else {})}
             for x in lib if x.get("loc") and x.get("path")]
    # пара, от которой осталась одна копия (вторую удалили обычной кнопкой), — уже не пара
    pc = {}
    for x in items:
        if x.get("pair"):
            pc[x["pair"]] = pc.get(x["pair"], 0) + 1
    for x in items:
        if x.get("pair") and pc[x["pair"]] < 2:
            for k in ("pair", "pair_role", "pair_why", "pair_days"):
                x.pop(k, None)
    # две копии одного фильма (новая скачана рядом) — наверху, ждут выбора; внутри пары сначала новая
    items.sort(key=lambda x: (not x.get("pair"), (x["title"] or "").lower().replace("ё", "е"), x.get("pair_role") != "new"))
    best = col_best(lib)
    for x in items:
        be = best.get(x["id"]) or {}
        x.update({k: v for k, v in be.items() if k not in ("keys", "real_label")})
        if be.get("real_label"):
            x["label"] = be["real_label"]
    # Для активных пар показываем прямое сравнение «новая vs старая» вместо сравнения каждой с трекером
    by_pair = {}
    for x in items:
        if x.get("pair"):
            by_pair.setdefault(x["pair"], {})[x.get("pair_role")] = x
    for pr in by_pair.values():
        nw, od = pr.get("new"), pr.get("old")
        if not (nw and od):
            continue
        na = nw.get("ha") if nw.get("ha") is not None else (raw_by_id.get(nw["id"], {}).get("a") or 0)
        nv = nw.get("hv") if nw.get("hv") is not None else (raw_by_id.get(nw["id"], {}).get("v") or 0)
        oa = od.get("ha") if od.get("ha") is not None else (raw_by_id.get(od["id"], {}).get("a") or 0)
        ov = od.get("hv") if od.get("hv") is not None else (raw_by_id.get(od["id"], {}).get("v") or 0)
        nw["vs"], nw["vcls"] = _pair_badge("new", na, nv, oa, ov)
        od["vs"], od["vcls"] = _pair_badge("old", na, nv, oa, ov)
        nw["after"] = od["after"] = None
        nw["fresh"] = od["fresh"] = 999
    _apply_dup_badges(items, raw_by_id)
    now = time.time()
    kept_tmdb, kept_ny = {}, {}
    for lx in lib:
        if not (lx.get("loc") and lx.get("path")):
            continue
        if lx.get("tmdb"):
            kept_tmdb.setdefault(int(lx["tmdb"]), []).append(lx)
        for nm_ in (lx.get("orig"), lx.get("title")):
            if nm_ and lx.get("year"):
                kept_ny.setdefault((norm_title(nm_), int(lx["year"])), []).append(lx)
    with db() as c:
        tr = c.execute("SELECT * FROM trash WHERE state IN ('pending','trash','restore','error') ORDER BY ts DESC").fetchall()
    trash = []
    for t in tr:
        x = json.loads(t["item"])
        cand = kept_tmdb.get(int(x["tmdb"]), []) if x.get("tmdb") else []
        if not cand and x.get("year"):
            for nm_ in (x.get("orig"), x.get("title")):
                if nm_:
                    cand = kept_ny.get((norm_title(nm_), int(x["year"])), [])
                    if cand:
                        break
        kept_str = ""
        if cand:
            kc = max(cand, key=lambda c_: (c_.get("a") or 0, c_.get("v") or 0, c_.get("gb") or 0))
            klbl = (best.get(col_key(kc)) or {}).get("real_label") or kc.get("label") or ""
            kept_str = ("%s · %s ГБ" % (klbl, kc.get("gb") or 0)).strip(" ·")
        st = {"pending": "удаляю…" if not (t["loc"].startswith("pc:") and is_night()) else
              "удалю утром после 8:00 (ночью компьютер не трогаю)",
              "restore": "возвращаю…", "error": "не получилось: %s" % (t["msg"] or "")}.get(t["state"])
        if t["state"] == "trash" and t["moved"] < 1000:
            st = "удаляю навсегда…" if not (t["loc"].startswith("pc:") and is_night()) else \
                "удалю навсегда утром после 8:00 (ночью компьютер не трогаю)"
        elif t["state"] == "trash":
            left = max(0, int((t["moved"] + (t["days"] or TRASH_DAYS) * 86400 - now) // 86400) + 1)
            st = "в корзине · удалится навсегда через %d дн." % left
        if x.get("replaced"):
            st = "старая копия после замены · " + st
        elif x.get("dropped_new"):
            st = "новая копия (оставили старую) · " + st
        trash.append({"id": t["id"], "title": x.get("title") or x.get("path"), "year": x.get("year") or 0,
                      "replaced": bool(x.get("replaced")),
                      "old_label": x.get("label") or "", "kept": kept_str,
                      "gb": x.get("gb") or 0, "where": WHERE.get(t["loc"], t["loc"]), "state": st,
                      "can_restore": t["state"] in ("pending", "error") or (t["state"] == "trash" and t["moved"] >= 1000),
                      "can_purge": t["state"] == "trash" and t["moved"] >= 1000})
    return {"items": items, "trash": trash, "total_gb": round(sum(x["gb"] for x in items), 1)}


def col_delete(key, hide=True, days=None, note=None):
    """Убрать фильм из коллекции: из медиатеки сразу, файлы — в корзину (делает trash_tick).
    hide=False — фильм в лентах не скрываем (выбор между двумя копиями: сам фильм нужен)."""
    with LIB_LOCK:
        lib = json.loads(state_get("library", "[]"))
        x = next((x for x in lib if col_key(x) == key), None)
        if not x:
            raise LookupError("фильм не найден в коллекции")
        if x.get("loc") not in LOCS:
            raise LookupError("не знаю, где лежит этот фильм — нужна новая опись медиатеки")
        hid = []
        item = dict(x, **(note or {}))
        for k in ("pair", "pair_role", "pair_ts", "pair_why"):
            item.pop(k, None)
        with LOCK, db() as c:
            if hide and x.get("tmdb"):
                hid = [r["key"] for r in c.execute("SELECT key FROM films WHERE kind='movie' AND tmdb_kind='movie' "
                                                   "AND tmdb_id=? AND hidden=0", (x["tmdb"],))]
                c.execute("UPDATE films SET hidden=1 WHERE kind='movie' AND tmdb_kind='movie' AND tmdb_id=?", (x["tmdb"],))
            c.execute("INSERT INTO trash(ts,state,loc,path,item,unhide,moves,msg,moved,days) VALUES(?,?,?,?,?,?,?,?,?,?)",
                      (time.time(), "pending", x["loc"], x["path"], json.dumps(item, ensure_ascii=False),
                       json.dumps(hid), "[]", "", 0, days))
            tid = c.execute("SELECT last_insert_rowid()").fetchone()[0]
        lib = [y for y in lib if col_key(y) != key]
        state_set("library", json.dumps(lib, ensure_ascii=False))
    log("коллекция: «%s» (%s ГБ, %s) — в корзину, №%d" % (x.get("title"), x.get("gb"), x.get("loc"), tid))
    return tid


def col_pair(pair, keep):
    """Выбор Димы между двумя копиями одного фильма: keep = new | old | both."""
    with LIB_LOCK:
        lib = json.loads(state_get("library", "[]"))
        grp = [x for x in lib if x.get("pair") == pair]
        if not grp:
            raise LookupError("выбор уже сделан")
        if keep not in ("new", "old", "both"):
            raise LookupError("непонятный выбор")
        drop = [] if keep == "both" else [x for x in grp if x.get("pair_role") != keep]
        if keep != "both" and len(drop) == len(grp):
            raise LookupError("нет такой копии")
        if keep == "both":
            for x in lib:
                if x.get("pair") == pair:
                    for k in ("pair", "pair_role", "pair_ts", "pair_why"):
                        x.pop(k, None)
            state_set("library", json.dumps(lib, ensure_ascii=False))
        else:
            for x in drop:
                col_delete(col_key(x), hide=False, days=REPLACE_TRASH_DAYS,
                           note={"replaced": 1} if x.get("pair_role") == "old" else {"dropped_new": 1})
            lib = json.loads(state_get("library", "[]"))
            for x in lib:
                if x.get("pair") == pair:
                    for k in ("pair", "pair_role", "pair_ts", "pair_why"):
                        x.pop(k, None)
            state_set("library", json.dumps(lib, ensure_ascii=False))
    with LOCK, db() as c:
        msg_done = {"new": "Заменено ✓ · оставили новую копию",
                    "old": "Оставили старую копию ✓ · новая убрана",
                    "both": "Скачано ✓ · оставили обе копии"}[keep]
        c.execute("UPDATE replace_jobs SET msg=? WHERE hash=? AND state='done'", (msg_done, pair))
    COL_BEST["ts"] = 0
    log("коллекция: две копии (%s) — оставить %s" % (pair[:8], {"new": "новую", "old": "старую", "both": "обе"}[keep]))
    return len(drop)


def col_restore(tid):
    with LOCK, db() as c:
        t = c.execute("SELECT * FROM trash WHERE id=?", (tid,)).fetchone()
        if not t or t["state"] not in ("pending", "trash", "error"):
            raise LookupError("в корзине такого нет")
        if t["state"] == "pending" or (t["state"] == "error" and t["moves"] == "[]"):
            c.execute("UPDATE trash SET state='restored', msg='отменено до переноса' WHERE id=?", (tid,))
            restored = True
        else:
            c.execute("UPDATE trash SET state='restore' WHERE id=?", (tid,))
            restored = False
    if restored:
        trash_back_to_library(t)
    log("коллекция: №%d — вернуть" % tid)


def col_purge(tid):
    """«Удалить прямо сейчас»: срок корзины считаем истёкшим (moved=1) — trash_tick удалит навсегда на ближайшем шаге."""
    with LOCK, db() as c:
        t = c.execute("SELECT * FROM trash WHERE id=?", (tid,)).fetchone()
        if not t or t["state"] != "trash":
            raise LookupError("в корзине такого нет")
        c.execute("UPDATE trash SET moved=1 WHERE id=?", (tid,))
    log("коллекция: №%d «%s» — удалить навсегда сейчас" % (tid, json.loads(t["item"]).get("title")))


def col_purge_all():
    """Кнопка «Удалить всё навсегда» в «Корзине»: и то, что уже в корзине, и то, что ещё туда переносится."""
    with LOCK, db() as c:
        n = c.execute("SELECT COUNT(*) n, COALESCE(MAX(id),0) m FROM trash WHERE state IN ('trash','pending')").fetchone()
        c.execute("UPDATE trash SET moved=1 WHERE state='trash'")
    state_set("purge_upto", str(max(int(state_get("purge_upto", "0") or 0), n["m"])))
    log("коллекция: «Удалить всё навсегда» — %d" % n["n"])
    return n["n"]


def trash_back_to_library(t):
    with LIB_LOCK:
        lib = json.loads(state_get("library", "[]"))
        x = json.loads(t["item"])
        for k in ("replaced", "dropped_new", "pair", "pair_role", "pair_ts", "pair_why"):
            x.pop(k, None)
        if not any(col_key(y) == col_key(x) for y in lib):
            lib.append(x)
            state_set("library", json.dumps(lib, ensure_ascii=False))
    keys = json.loads(t["unhide"] or "[]")
    if keys:
        with LOCK, db() as c:
            c.executemany("UPDATE films SET hidden=0 WHERE key=?", [(k,) for k in keys])


def trash_units(loc, path, lib):
    """Что переносить в корзину: папку фильма целиком (если в ней нет других фильмов и посторонних файлов),
    иначе — сам фильм (файл или папку Blu-ray) и его постер/описание рядом."""
    others = [y["path"].replace("\\", "/") for y in lib if y.get("loc") == loc and y.get("path") and y["path"] != path]
    urel, is_dir = unit_of(path)
    d = urel.rsplit("/", 1)[0] if "/" in urel else ""
    base = urel.rsplit("/", 1)[-1]
    base_noext = os.path.splitext(base)[0] if not is_dir else base
    if loc == "router:download":
        cand = path.split("/")[0] if "/" in path else ""
    else:
        cand = d
    if cand and not any((o + "/").startswith(cand + "/") for o in others):
        sc = smb(LOCS[loc][0])
        own_prefix = unc(loc, urel)
        allowed_side = set(sidecars(loc, d, base_noext)) if not is_dir else set()
        allowed_side |= {"poster.jpg", "fanart.jpg", "banner.jpg", "logo.png", "clearart.png", "disc.png",
                         base_noext + ".nfo", "movie.nfo"}
        try:
            alien = []
            cand_unc = unc(loc, cand)
            for r_, _, fs in sc.walk(cand_unc):
                for f in fs:
                    fp = r_ + "\\" + f
                    if (fp + "\\").startswith(own_prefix + "\\"):
                        continue
                    if r_ == unc(loc, d) and f in allowed_side:
                        continue
                    alien.append(fp)
                    break
                if alien:
                    break
        except OSError:
            alien = [1]
        if not alien:
            return [cand]
    return [urel] + [(d + "/" if d else "") + nm for nm in sidecars(loc, d, base_noext)]


def trash_move(t):
    loc, path = t["loc"], t["path"]
    lib = json.loads(state_get("library", "[]"))
    sc = smb(LOCS[loc][0])
    units = trash_units(loc, path, lib)
    if loc == "router:download":
        # раздача этого фильма — из Transmission (без данных: файлы уходят в корзину)
        res = transmission("torrent-get", {"fields": ["id", "name", "downloadDir"]})
        tops = {u.split("/")[0] for u in units}
        for tt in (res.get("arguments") or {}).get("torrents") or []:
            if tt["downloadDir"].rstrip("/").endswith("/Transmision/download") and tt["name"] in tops:
                transmission("torrent-remove", {"ids": [tt["id"]], "delete-local-data": False})
                log("коллекция: раздача «%s» убрана из Transmission" % tt["name"])
        time.sleep(2)
    box = ("%d %s" % (t["id"], safe_name(json.loads(t["item"]).get("title") or "фильм")))[:80].rstrip(" .")
    sc.makedirs(trash_unc(loc, box), exist_ok=True)
    moves = []
    for u in units:
        src = unc(loc, u)
        try:
            sc.stat(src)
        except OSError:
            continue
        dst = trash_unc(loc, box) + "\\" + u.rsplit("/", 1)[-1]
        sc.rename(src, dst)
        moves.append([u, dst])
        with LOCK, db() as c:          # записываем сразу: при сбое посередине будет понятно, что вернуть
            c.execute("UPDATE trash SET moves=? WHERE id=?", (json.dumps(moves, ensure_ascii=False), t["id"]))
    if not moves:
        raise RuntimeError("файлы фильма не найдены на диске")
    # видео в корзине — с припиской .deleted, чтобы Zidoo их не показывал
    for root, _, files in list(sc.walk(trash_unc(loc, box))):
        for f in files:
            if f.lower().endswith(TRASH_VIDEO):
                sc.rename(root + "\\" + f, root + "\\" + f + ".deleted")
    return box


def trash_restore_files(t):
    loc = t["loc"]
    sc = smb(LOCS[loc][0])
    moves = json.loads(t["moves"] or "[]")
    for m in moves:
        dst = m[1]
        try:
            st = sc.stat(dst)
        except OSError:
            continue
        import stat as _st
        if _st.S_ISDIR(st.st_mode):
            for root, _, files in list(sc.walk(dst)):
                for f in files:
                    if f.endswith(".deleted"):
                        sc.rename(root + "\\" + f, root + "\\" + f[:-8])
        elif dst.endswith(".deleted"):
            pass
    for m in moves:
        dst = m[1]
        cur = dst + ".deleted" if dst.lower().endswith(TRASH_VIDEO) else dst
        try:
            sc.stat(cur)
        except OSError:
            cur = dst
        back = unc(loc, m[0])
        if "/" in m[0]:
            sc.makedirs(back.rsplit("\\", 1)[0], exist_ok=True)
        sc.rename(cur, back)
    box = moves[0][1].rsplit("\\", 1)[0] if moves else ""
    try:
        if box and not sc.listdir(box):
            sc.rmdir(box)
    except OSError:
        pass


def trash_tick():
    now = time.time()
    with db() as c:
        rows = c.execute("SELECT * FROM trash WHERE state IN ('pending','restore','trash')").fetchall()
    for t in rows:
        if t["state"] == "trash" and now - t["moved"] < (t["days"] or TRASH_DAYS) * 86400:
            continue
        loc = t["loc"]
        if loc.startswith("pc:"):
            if is_night() or not pc_fits(0):        # переносы внутри диска быстрые — нужен лишь запас 10 мин до 23:00
                continue
            if not pc_online():
                if (t["state"] != "trash" or t["moved"] < 1000) and pc_may_wake() \
                        and now - float(state_get("trash_woke", "0")) > 600:
                    state_set("trash_woke", now)
                    try:
                        wake_pc()
                    except Exception as e:
                        log("коллекция: не включить компьютер:", e)
                continue
        try:
            if t["state"] == "pending":
                box = trash_move(t)
                purge = t["id"] <= int(state_get("purge_upto", "0") or 0)     # просили удалить сразу
                with LOCK, db() as c:
                    cur_s = c.execute("SELECT state FROM trash WHERE id=?", (t["id"],)).fetchone()
                    if cur_s and cur_s["state"] == "pending":
                        c.execute("UPDATE trash SET state='trash', moved=?, msg=? WHERE id=?", (1 if purge else now, box, t["id"]))
                log("коллекция: №%d «%s» — в корзине (%s)" % (t["id"], json.loads(t["item"]).get("title"), loc))
            elif t["state"] == "restore":
                trash_restore_files(t)
                trash_back_to_library(t)
                with LOCK, db() as c:
                    c.execute("UPDATE trash SET state='restored' WHERE id=?", (t["id"],))
                log("коллекция: №%d возвращён на место" % t["id"])
            else:
                sc = smb(LOCS[loc][0])
                box = trash_unc(loc, t["msg"]) if t["msg"] else ""
                if box:
                    try:
                        smb_rmtree(sc, box)
                    except FileNotFoundError:
                        pass
                with LOCK, db() as c:
                    c.execute("UPDATE trash SET state='purged' WHERE id=?", (t["id"],))
                log("коллекция: №%d удалён навсегда (%s ГБ)" % (t["id"], json.loads(t["item"]).get("gb")))
        except Exception as e:
            log("коллекция: №%d ошибка: %s" % (t["id"], e))
            traceback.print_exc()
            smb_drop(LOCS[loc][0])
            if t["state"] in ("pending", "restore"):
                with LOCK, db() as c:
                    c.execute("UPDATE trash SET state='error', msg=? WHERE id=?", (str(e)[:200], t["id"]))


def replace_status(h, active_pairs=None, trash_active=None):
    """Строка для «Загрузок»: (текст, проблема, готово) или None, если это обычная загрузка."""
    with db() as c:
        j = c.execute("SELECT * FROM replace_jobs WHERE hash=?", (h,)).fetchone()
    if not j:
        return None
    rinfo = REPLACE.get(h)
    if j["state"] == "copy" and rinfo is not None:
        return "Скачано ✓ · переношу на компьютер · %d%%" % rinfo["pct"], False, False
    if j["state"] == "done":
        msg = j["msg"] or ""
        where = "на компьютере" if "на компьютере" in msg else "на роутере"
        if active_pairs is not None and "В «Коллекции» выберите, какую оставить" in msg and h not in active_pairs:
            return "Заменено ✓ · %s · выбор сделан" % where, False, True
        if trash_active is not None and "в «Корзине»" in msg:
            olds = json.loads(j["old"] or "[]")
            if not any((o.get("loc"), o.get("path")) in trash_active for o in olds):
                return "Заменено ✓ · %s, старая копия удалена" % where, False, True
        return msg, False, True
    if j["state"] == "error":
        return j["msg"], True, False
    if j["state"] in ("wait", "copy"):
        return j["msg"], False, False
    return None


def dl_state(t):
    """Понятное состояние загрузки и признак «что-то не так»."""
    if t is None:
        return "Нет в Transmission (удалена?)", True, False
    if t.get("error") == 3:     # 1–2 — временные сбои трекера, загрузка от них не встаёт
        return "Ошибка: " + (t.get("errorString") or "неизвестная"), True, False
    ep = EPISODES.get(t["hashString"].lower()) if t.get("hashString") else None
    if ep and ep["active"]:
        # сериал качается по сериям: percentDone считает только текущие серии — смотрим на число готовых
        rate = (t.get("rateDownload") or 0) / 1e6
        txt = "Готово серий: %d из %d" % (ep["ready"], ep["total"])
        if ep["ready"]:
            txt += " — можно смотреть"
        if t.get("status") == 0:
            return txt + " · остановлена", True, False
        if not t.get("peersSendingToUs") and rate < 0.01:
            stalled = time.time() - (t.get("addedDate") or time.time()) > 3600
            return txt + " · нет раздающих", stalled, False
        return txt + " · качается %d-я · %.1f МБ/с" % (ep["ready"] + 1, rate), False, False
    pct = int((t.get("percentDone") or 0) * 100)
    if (t.get("percentDone") or 0) >= 1:
        return "Скачано ✓", False, True
    st = t.get("status")
    if st == 0:
        return "Остановлена · %d%%" % pct, True, False
    if st in (1, 2):
        return "Проверка файлов · %d%%" % pct, False, False
    if st == 3:
        return "В очереди · %d%%" % pct, False, False
    rate = (t.get("rateDownload") or 0) / 1e6
    if not t.get("peersSendingToUs") and rate < 0.01:
        stalled = time.time() - (t.get("addedDate") or time.time()) > 3600
        return "Нет раздающих · %d%%" % pct, stalled, False
    eta = t.get("eta") or -1
    left = (" · осталось ~%d мин" % max(1, eta // 60) if eta < 3600 else " · осталось ~%.1f ч" % (eta / 3600)) if eta > 0 else ""
    return "Качается · %d%% · %.1f МБ/с%s" % (pct, rate, left), False, False


def downloads_view():
    with db() as c:
        rows = c.execute("""SELECT r.*, f.name fname, f.orig forig, f.year fyear, f.poster fposter, f.rating frating,
                              f.kind fkind, f.tmdb_id ftmdb, f.trailer ftrailer, f.hidden fhidden FROM releases r JOIN films f ON f.key=r.film_key
                            WHERE r.downloaded=1""").fetchall()
        tvs = {(x["tmdb_id"], x["season"]): x for x in c.execute("SELECT * FROM tv_seasons")}
        trash_active = {(x["loc"], x["path"]) for x in c.execute(
            "SELECT loc, path FROM trash WHERE state IN ('pending','trash','restore','error')").fetchall()}
    ts = torrents_status()
    now = time.time()
    out = []
    space_wait = set(json.loads(state_get("space_paused", "[]") or "[]"))
    turbo = turbo_get()
    turbo_h = turbo["hash"] if turbo else ""
    turbo_paused = set(turbo.get("paused") or []) if turbo else set()
    pc = {}
    for x in json.loads(state_get("library", "[]")):
        if x.get("pair"):
            pc[x["pair"]] = pc.get(x["pair"], 0) + 1
    active_pairs = {p for p, n in pc.items() if n >= 2}
    for r in rows:
        t = ts.get(r["hash"]) if ts is not None else None
        if t is None and ts is not None and r["fhidden"]:
            continue            # фильм скрыт и удалён из Transmission по вашей просьбе — не ошибка
        added = r["downloaded_at"] or (t or {}).get("addedDate") or 0
        dl_kind = "dl"
        if ts is None:
            state, problem, done, dl_kind = "Transmission не отвечает", False, False, "err"
        elif t is None and now - added < 120:
            state, problem, done, dl_kind = "Добавляю в Transmission…", False, False, "queue"
        elif t is not None and r["hash"] == turbo_h and (t.get("percentDone") or 0) < 1:
            state, problem, done = dl_state(t)
            state = "⚡ Турбо · " + state
            dl_kind = "turbo"
        elif t is not None and t.get("status") == 0 and r["hash"] in turbo_paused:
            state, problem, done, dl_kind = "Ждёт турборежима — продолжится сама", False, False, "pause"
        elif t is not None and t.get("status") == 0 and r["hash"] in space_wait:
            state, problem, done, dl_kind = "Ждёт места на роутере — продолжится сама, когда готовое унесу на компьютер", False, False, "space"
        else:
            state, problem, done = dl_state(t)
            if done:
                dl_kind = "done"
            elif t is not None and t.get("status") == 0:
                dl_kind = "pause"
            elif problem or (t is not None and t.get("error") == 3):
                dl_kind = "err"
            elif t is not None and t.get("status") in (1, 2, 3):
                dl_kind = "queue"
        rs_ = replace_status(r["hash"], active_pairs, trash_active)
        if rs_ is not None:
            state, problem, done = rs_
            if "утром после 8:00" in state or "жду" in state.lower():
                dl_kind = "wait_move"
            elif "переношу" in state.lower():
                dl_kind = "moving"
            elif done:
                dl_kind = "done"
            elif problem:
                dl_kind = "err"
            with db() as c:
                jj = c.execute("SELECT state, updated FROM replace_jobs WHERE hash=?", (r["hash"],)).fetchone()
            if jj and jj["state"] in ("done", "error") and now - (jj["updated"] or now) > 3 * 86400:
                continue
        else:
            with db() as c:
                jj = c.execute("SELECT state FROM replace_jobs WHERE hash=?", (r["hash"],)).fetchone()
            if jj and not done and not problem:
                state += " · потом замена"
            # скачанное держим во вкладке ещё 3 дня, пропавшее из Transmission — 3 дня с момента добавления
            if done and now - ((t or {}).get("doneDate") or now) > 3 * 86400:
                continue
            if t is None and ts is not None and now - added > 3 * 86400:
                continue
        v = release_view(r)
        v["tag"] = ""
        ss = json.loads(r["seasons"] or "[]")
        serial = r["fkind"] == "serial" or bool(ss)
        ep_info = None
        if serial:
            tv = tvs.get((r["ftmdb"], ss[0])) if len(ss) == 1 and r["ftmdb"] else None
            v["episodes"] = episodes_label(json.loads(r["episodes"] or "null"), tv["episodes"] if tv else 0)
            ep_raw = EPISODES.get(r["hash"])
            if ep_raw:
                ep_info = dict(ep_raw)
        pct = 100 if done else int(((t or {}).get("percentDone") or 0) * 100)
        tot_b = (t or {}).get("sizeWhenDone") or (t or {}).get("totalSize") or (r["size"] or 0)
        left_b = 0 if done else ((t or {}).get("leftUntilDone") if t is not None else tot_b)
        if not done and not ((t or {}).get("sizeWhenDone") or (t or {}).get("totalSize")):
            got_gb = 0
        else:
            got_gb = round(max(0, tot_b - (left_b or 0)) / 2**30, 1) if tot_b else 0
        tot_gb = round(tot_b / 2**30, 1) if tot_b else 0
        releases = [v]
        if problem:
            # Предлагаем ТОЛЬКО замены с не худшим звуком (ra >= текущей):
            # если выбран хороший звук, а сидов нет — ждём раздающих, не даунгрейдим.
            min_a = r["ra"] or 0
            with db() as c:
                alts = c.execute("SELECT * FROM releases WHERE film_key=? AND hidden=0 AND downloaded=0",
                                 (r["film_key"],)).fetchall()
            alts = [a for a in alts if (a["ra"] or 0) >= min_a and (
                json.loads(a["seasons"] or "[]") == ss if serial
                else not (r["fyear"] and a["year"] and abs(a["year"] - r["fyear"]) > 1))]
            alts.sort(key=lambda a: (1 if (a["sid"] or 0) > 0 else 0,) + rel_key(a), reverse=True)
            for a in alts[:3]:
                av = release_view(a)
                av["tag"] = "Другая раздача"
                releases.append(av)
        out.append({
            "key": r["film_key"], "name": r["fname"], "orig": r["forig"], "year": r["fyear"],
            "kind": "serial" if serial else ("concert" if r["fkind"] == "concert" else "movie"),
            "poster": ("/poster/w342" + r["fposter"]) if r["fposter"] else "", "rating": r["frating"],
            "directors": [], "why": [], "have": [], "overview": "",
            "season": season_label(ss) if serial else "", "new_season": False,
            "dl": {"state": state, "problem": problem, "done": done, "hash": r["hash"],
                   "kind": dl_kind, "pct": pct, "got_gb": got_gb, "tot_gb": tot_gb,
                   "turbo": r["hash"] == turbo_h,
                   "turbo_mode": turbo.get("mode", "one") if r["hash"] == turbo_h else "",
                   "can_turbo": not done and t is not None and (t.get("percentDone") or 0) < 1,
                   "serial": serial, "ep": ep_info,
                   "cancel": not done and not (rs_ is not None and rs_[0].startswith("Скачано"))},
            "added": added, "trailer": r["ftrailer"] or "",
            "releases": releases,
        })
    out.sort(key=lambda x: (0 if x["dl"]["turbo"] else 1, -x["added"]))
    return out


FV_CACHE = {}
FV_BUSY = set()


def fv_build(ck):
    t0 = time.time()
    data = json.dumps(films_view(*ck), ensure_ascii=False).encode()
    with FV_LOCK:
        FV_CACHE[ck] = (time.time(), data)
    if time.time() - t0 > 0.7:
        log("медленно: лента %s/%s собрана за %.1f с (%d КБ)" % (ck[0], ck[1], time.time() - t0, len(data) // 1024))
    return data


def fv_refresh(ck):
    with FV_LOCK:
        if ck in FV_BUSY:
            return
        FV_BUSY.add(ck)

    def run():
        try:
            fv_build(ck)
        except Exception:
            log("лента:", traceback.format_exc())
        finally:
            with FV_LOCK:
                FV_BUSY.discard(ck)
    threading.Thread(target=run, daemon=True).start()


def fv_warm():
    """Главные ленты держим собранными: открываются сразу."""
    time.sleep(60)
    while True:
        for ck in (("top", "movie"), ("week", "movie"), ("month", "movie"), ("top", "serial"), ("week", "serial"), ("week", "concert"), ("top", "concert")):
            with FV_LOCK:
                hit = FV_CACHE.get(ck)
            if not hit or time.time() - hit[0] > 1800:
                try:
                    fv_build(ck)
                except Exception:
                    log("лента:", traceback.format_exc())
        time.sleep(60)


def films_view(tab, kind):
    # «Топ» — за всё время: лучшие картины, которых у вас нет в таком качестве
    dates = json.loads(state_get("lib_dates", "{}"))
    since = 0 if tab == "top" else time.time() - {"week": 7, "month": 30}.get(tab, 7) * 86400
    with db() as c:
        keys = [r["film_key"] for r in c.execute(
            """SELECT DISTINCT r.film_key FROM releases r JOIN films f ON f.key=r.film_key
               WHERE r.hidden=0 AND f.hidden=0 AND f.kind=? AND r.created>=?""", (kind, since))]
        if not keys:
            return []
        q = ",".join("?" * len(keys))
        films = {f["key"]: f for f in c.execute("SELECT * FROM films WHERE key IN (%s)" % q, keys)}
        rels = c.execute("SELECT * FROM releases WHERE hidden=0 AND film_key IN (%s)" % q, keys).fetchall()
        hidden_s = {}
        for x in c.execute("SELECT film_key, season FROM hidden_seasons WHERE film_key IN (%s)" % q, keys):
            hidden_s.setdefault(x["film_key"], set()).add(x["season"])
        tvs = {(x["tmdb_id"], x["season"]): x for x in c.execute("SELECT * FROM tv_seasons")}
        dls = c.execute("SELECT * FROM releases WHERE downloaded=1 AND film_key IN (%s)" % q, keys).fetchall()
        hidden_tmdb = {(x["tmdb_kind"], x["tmdb_id"]) for x in c.execute(
            "SELECT tmdb_kind, tmdb_id FROM films WHERE hidden=1 AND tmdb_id IS NOT NULL AND tmdb_id!=0")}
    # одна картина под разными английскими названиями («Captain America» и «… The First Avenger») — одна карточка
    canon = {}
    if kind in ("movie", "concert"):
        nrel = {}
        for r in rels:
            nrel[r["film_key"]] = nrel.get(r["film_key"], 0) + 1
        by_tmdb = {}
        for k, f in films.items():
            if f["tmdb_id"]:
                by_tmdb.setdefault((f["tmdb_kind"], f["tmdb_id"]), []).append(k)
        for tk, ks in by_tmdb.items():
            if tk in hidden_tmdb:
                for k in ks:
                    canon[k] = None            # скрыта под другим названием — скрыта и эта
                continue
            main = max(ks, key=lambda k: (bool(films[k]["poster"]), nrel.get(k, 0), k))
            for k in ks:
                canon[k] = main
    # скачанное через Витрину считается вашим, как фильмы на дисках
    dl_have, dl_seasons = {}, {}
    for r in dls:
        f = films[r["film_key"]]
        if kind in ("movie", "concert"):
            if f["year"] and r["year"] and abs(r["year"] - f["year"]) > 1:
                continue
            v, a = release_rank(r)
            dl_have.setdefault(canon.get(r["film_key"], r["film_key"]), []).append({"v": v, "a": a, "label": "скачано " + release_label(r)})
        else:
            dl_seasons.setdefault(r["film_key"], set()).update(json.loads(r["seasons"] or "[]") or [0])
    groups = {}
    for r in rels:
        f = films[r["film_key"]]
        if kind in ("movie", "concert"):
            # у JacRed ремейки с тем же названием в одной карточке — разводим по году
            if f["year"] and r["year"] and abs(r["year"] - f["year"]) > 1:
                continue
            sig = ()
        else:
            ss = json.loads(r["seasons"] or "[]")
            ep = json.loads(r["episodes"] or "null")
            if not ss:
                if ep is not None:
                    ss = [1]
                else:
                    continue
            sig = tuple(ss)
        fk = canon.get(r["film_key"], r["film_key"])
        if fk is None:
            continue
        groups.setdefault((fk, sig), []).append(r)
    lib = library()
    cands = []
    for (key, sig), rs in groups.items():
        f = films[key]
        if film_rejected(f, kind):
            continue
        if tab == "top" and kind != "concert" and not (f["tmdb_done"] and f["tmdb_id"]):
            continue           # без TMDB нет ни рейтинга, ни жанров — во «Все времена» не берём
        if kind == "serial":
            if f["tmdb_done"] and ((f["rating"] or 0) < 7.8 or (f["votes"] or 0) < 500):
                continue
            hs = hidden_s.get(key, set())
            # скрыт сезон N — прячем и его, и более ранние; показываем только следующие
            if set(sig or (0,)) <= hs or (sig and max(sig) <= max(hs - {0}, default=0)):
                continue
            if set(sig or (0,)) <= dl_seasons.get(key, set()):
                continue           # этот сезон уже скачан
        have = (owned(f, lib) + dl_have.get(key, [])) if kind in ("movie", "concert") else []
        hv = ha = 0
        if have:
            # раздача того же размера, что ваш файл, — это он и есть
            sizes = [x["gb"] * 2**30 for x in have if x.get("gb")]
            rs = [r for r in rs if not any(abs(r["size"] - sz) <= max(0.15 * 2**30, sz * 0.003) for sz in sizes)]
            hv = max(x["v"] for x in have)
            ha = max(x["a"] for x in have)
            rs = [r for r in rs if release_rank(r)[0] >= hv and release_rank(r)[1] >= ha and release_rank(r) != (hv, ha)]
        fresh = [r for r in rs if r["created"] >= since]
        if not fresh:
            continue
        rs.sort(key=rel_key, reverse=True)
        fresh.sort(key=rel_key, reverse=True)
        best = rs[0]
        if quality_key(fresh[0]) == quality_key(best):
            best = fresh[0]          # свежая не хуже лучшей — её и показываем первой
        total = (f["film_score"] or 0) + best["score"]
        if total < OPT["min_score"] and tab != "month" and kind != "concert":
            continue
        newest = max(r["created"] for r in fresh)
        if tab == "top" and kind == "concert":
            skey = (-release_rank(best)[1], -release_rank(best)[0], -(f["rating"] or 0), -newest)
        else:
            skey = (-total, -(f["rating"] or 0)) if tab == "top" else (-newest,)
        cands.append((skey, key, sig, f, rs, fresh, best, total, newest, have, hv, ha))

    cands.sort(key=lambda x: x[0])
    out = []
    for _, key, sig, f, rs, fresh, best, total, newest, have, hv, ha in cands[:150]:
        best_is_fresh = best["created"] >= since
        pic = max(rs, key=lambda r: (release_rank(r)[0], release_rank(r)[1], r["sid"] or 0))
        pic = pic if release_rank(pic)[0] > release_rank(best)[0] else None
        order = [best] + ([pic] if pic else []) + fresh + rs[1:4]
        seen, uniq = set(), []
        for r in order:
            sz = round(r["size"] / 2**20)
            if r["hash"] in seen or sz in seen:
                continue
            seen.update((r["hash"], sz))
            uniq.append(r)
        season = list(sig)
        tv = tvs.get((f["tmdb_id"], season[0])) if len(season) == 1 and f["tmdb_id"] else None
        views = []
        for r in uniq[:8]:
            v = release_view(r)
            if r is best:
                v["tag"] = ("Лучшая версия" if best_is_fresh else "Лучшая за всё время") + (" по звуку" if pic else "")
            elif r is pic:
                v["tag"] = "Лучшая картинка"
            elif tab == "top":
                v["tag"] = ""
            elif r["created"] >= since:
                v["tag"] = "Новая, качество как у лучшей" if quality_key(r) == quality_key(best) else "Новая раздача — хуже лучшей"
            else:
                v["tag"] = ""
            if have:
                rv_, ra_ = release_rank(r)
                better = [w for w, ok in (("видео", rv_ > hv), ("звуку", ra_ > ha)) if ok]
                worse = [w for w, ok in (("видео", rv_ < hv), ("звуку", ra_ < ha)) if ok]
                v["vs"] = "Эта: %s — %s" % (release_label(r), "; ".join(
                    (["лучше вашей по " + " и ".join(better)] if better else []) +
                    (["хуже по " + " и ".join(worse)] if worse else [])) or "как ваша")
            if kind == "serial":
                ss = json.loads(r["seasons"] or "[]")
                ep = json.loads(r["episodes"] or "null")
                v["episodes"] = episodes_label(ep, tv["episodes"] if tv and len(ss) == 1 else 0)
            views.append(v)
        hs = (hidden_s.get(key, set()) | dl_seasons.get(key, set())) - {0}
        card_year = (int(tv["air"][:4]) if (tv and (tv["air"] or "")[:4].isdigit()) else (best["year"] or f["year"])) \
            if kind == "serial" else f["year"]
        out.append({
            "key": key + ("#" + "-".join(map(str, sig)) if kind == "serial" else ""),
            "name": f["name"], "orig": f["orig"], "year": card_year,
            "poster": ("/poster/w342" + f["poster"]) if f["poster"] else "",
            "rating": f["rating"], "votes": f["votes"],
            "directors": json.loads(f["directors"] or "[]"), "genres": f["genres"],
            "overview": (tv["overview"] if tv and tv["overview"] else f["overview"]), "collection": f["collection"],
            "season": season_label(season) + (" · %d серий" % tv["episodes"] if tv and tv["episodes"] else ""),
            "new_season": bool(hs and season and min(season) > max(hs)),
            "trailer": (tv["trailer"] if tv and tv["trailer"] else None) or f["trailer"] or "",
            "people": json.loads(f["people"] or "[]"),
            "score": total, "why": json.loads(f["why"] or "[]") + json.loads(best["why"] or "[]"),
            "have": [have_label(x, dates) for x in have][:3],
            "newest": newest,
            "releases": views,
        })
    return out


# ---------------------------------------------------------------- самопроверка
def audit(days=45):
    """Противоречия в разборе дорожек у свежих раздач: чтобы ловить ложные «RU TrueHD» и упущенный русский звук."""
    since = time.time() - days * 86400
    with db() as c:
        rows = c.execute("""SELECT r.hash, r.title, r.voices, r.quality, r.videotype, r.size, r.ffprobe, f.name
                            FROM releases r JOIN films f ON f.key=r.film_key WHERE r.created>=?""", (since,)).fetchall()
    out = []
    for r in rows:
        ff = json.loads(r["ffprobe"] or "[]")
        if not ff:
            continue
        t = {"title": r["title"], "voices": json.loads(r["voices"] or "[]"), "quality": r["quality"],
             "videotype": r["videotype"], "size": r["size"]}
        fl = classify(t, ff)
        probs = []
        for a in fl["aud"]:
            if a["lang"] in ("rus", "ru") and NOT_RU_WORDS.search(a["title"]):
                probs.append("дорожка помечена русской, но названа «%s»" % a["title"])
            if is_ru(a) and a["lang"] not in ("rus", "ru") and (a["raw"] == "truehd" or a["atmos"] or a["dtsx"]):
                probs.append("русский язык угадан по названию: %s %s «%s»" % (a["codec"], a["chl"], a["title"]))
        if re.search(r"rus\s*atmos|русск\w*\s+atmos|RU\s*TrueHD", r["title"], re.I) and not fl["ru_atmos"]:
            probs.append("в названии раздачи есть русский Atmos/TrueHD, а в дорожках не нашёлся")
        if probs:
            out.append({"film": r["name"], "title": r["title"], "hash": r["hash"], "problems": probs,
                        "audio": [(a["lang"], a["codec"], a["chl"], a["title"]) for a in fl["aud"]]})
    return out


# ---------------------------------------------------------------- фильмография человека
PERSON_CACHE = {}
INDEX = {"ts": 0}
JOBS = {"Director": "режиссёр", "Producer": "продюсер", "Screenplay": "сценарист", "Writer": "сценарист",
        "Creator": "автор"}


def films_index():
    """Все фильмы и сериалы, о которых знает Витрина (вся история JacRed): по TMDB и по названию."""
    if time.time() - INDEX["ts"] < 600:
        return INDEX
    by_tmdb, by_name, by_sname = {}, {}, {}
    with db() as c:
        for f in c.execute("SELECT key, kind, name, orig, year, tmdb_id, tmdb_kind FROM films WHERE hidden=0"):
            if f["tmdb_id"]:
                by_tmdb.setdefault((f["tmdb_kind"], f["tmdb_id"]), set()).add(f["key"])
            for n in {norm_title(f["name"]), norm_title(f["orig"])} - {""}:
                if f["kind"] == "serial":
                    by_sname.setdefault(n, set()).add(f["key"])
                elif f["year"]:
                    by_name.setdefault((n, f["year"]), set()).add(f["key"])
    INDEX.update(ts=time.time(), by_tmdb=by_tmdb, by_name=by_name, by_sname=by_sname)
    return INDEX


def person_view(pid):
    hit = PERSON_CACHE.get(pid)
    if hit and time.time() - hit[0] < 600:
        return hit[1]
    d = tmdb("/person/%d" % pid, append_to_response="combined_credits")
    cc = d.get("combined_credits") or {}
    items = {}
    for x in (cc.get("cast") or []):
        ch = x.get("character") or ""
        if re.search(r"\bself\b|himself|herself|себя|камео|uncredited|archive footage|архивн", ch, re.I) or \
                set(x.get("genre_ids") or []) & {10767, 10763, 10764}:
            continue
        items.setdefault((x["media_type"], x["id"]), [x, []])[1].append(ch or "актёр")
    for x in (cc.get("crew") or []):
        if x.get("job") in JOBS:
            items.setdefault((x["media_type"], x["id"]), [x, []])[1].append(JOBS[x["job"]])
    idx = films_index()
    lib = library()
    rows = []
    for (media, tid), (x, roles) in items.items():
        date = x.get("release_date") or x.get("first_air_date") or ""
        year = int(date[:4]) if date[:4].isdigit() else 0
        title = x.get("title") or x.get("name") or ""
        orig = x.get("original_title") or x.get("original_name") or ""
        if not year and not x.get("vote_count"):
            continue          # анонсы без даты и оценок
        kind = "serial" if media == "tv" else "movie"
        keys = set(idx["by_tmdb"].get((media, tid), set()))
        for n in {norm_title(title), norm_title(orig)} - {""}:
            if kind == "movie":
                for dy in (0, -1, 1):
                    keys |= idx["by_name"].get((n, year + dy), set()) if year else set()
            else:
                keys |= idx["by_sname"].get(n, set())
        fake = {"tmdb_id": tid, "tmdb_kind": media, "orig": orig, "name": title, "year": year}
        have = owned(fake, lib) if kind == "movie" else []
        genres = set(x.get("genre_ids") or [])
        note = "ужасы" if 27 in genres else "слабая комедия" if 35 in genres and (x.get("vote_average") or 0) < OPT["comedy_min_rating"] and (x.get("vote_count") or 0) >= 50 else ""
        row = {"year": year, "title": title, "orig": orig if orig != title else "", "media": kind,
               "rating": round(x.get("vote_average") or 0, 1) if (x.get("vote_count") or 0) >= 20 else None,
               "role": ", ".join(dict.fromkeys(roles)), "have": [h.get("label") for h in have][:2], "note": note,
               "rel": "", "card": None, "pop": x.get("popularity") or 0}
        if keys:
            row["card"] = person_card(keys, kind, year, x, have)
            if row["card"]:
                row["rel"] = row["card"]["rel_short"]
        rows.append(row)
    rows.sort(key=lambda r: (-(r["year"] or 9999), -r["pop"]))
    out = {"id": pid, "name": d.get("name") or "", "photo": d.get("profile_path") or "",
           "dept": {"Acting": "актёр", "Directing": "режиссёр", "Production": "продюсер", "Writing": "сценарист"}.get(
               d.get("known_for_department"), ""),
           "rows": rows}
    PERSON_CACHE[pid] = (time.time(), out)
    return out


def person_card(keys, kind, year, x, have, full=False):
    """Карточка фильма из фильмографии: лучшие раздачи за всё время (и сравнение с вашей копией).
    full — для поиска: все раздачи (по качеству, затем по сидам), без отсева хуже вашей копии."""
    q = ",".join("?" * len(keys))
    with db() as c:
        rs = c.execute("SELECT * FROM releases WHERE hidden=0 AND film_key IN (%s)" % q, tuple(keys)).fetchall()
        if full and not rs:
            rs = c.execute("SELECT * FROM releases WHERE film_key IN (%s)" % q, tuple(keys)).fetchall()
        films = {f["key"]: f for f in c.execute("SELECT * FROM films WHERE key IN (%s)" % q, tuple(keys))}
    if kind == "movie" and year:
        rs = [r for r in rs if not r["year"] or abs(r["year"] - year) <= 1]
    if not rs:
        return None
    if have:
        sizes = [h["gb"] * 2**30 for h in have if h.get("gb")]
        hv, ha = max(h["v"] for h in have), max(h["a"] for h in have)
        if not full:
            rs = [r for r in rs if not any(abs(r["size"] - sz) <= max(0.15 * 2**30, sz * 0.003) for sz in sizes)]
            rs = [r for r in rs if release_rank(r)[0] >= hv and release_rank(r)[1] >= ha and release_rank(r) != (hv, ha)]
        if not rs:
            return None
    if full:
        rs.sort(key=lambda r: quality_key(r) + (1 if len(r["ffprobe"] or "") > 2 else 0, r["sid"] or 0, r["size"] or 0), reverse=True)
    else:
        rs.sort(key=rel_key, reverse=True)
    # лучшая картинка и лучший звук могут быть в разных раздачах — покажем обе
    pic = max(rs, key=lambda r: (release_rank(r)[0], release_rank(r)[1], r["sid"] or 0))
    if release_rank(pic)[0] > release_rank(rs[0])[0]:
        rs.remove(pic)
        rs.insert(1, pic)
    else:
        pic = None
    seen, uniq = set(), []
    for r in rs:
        sz = round(r["size"] / 2**20)
        if sz in seen:
            continue
        seen.add(sz)
        uniq.append(r)
    best = uniq[0]
    f = films[best["film_key"]]
    views = []
    for r in uniq[:60 if full else 4]:
        v = release_view(r)
        v["tag"] = "Лучшая версия по звуку" if (r is best and pic) else "Лучшая картинка" if r is pic else "Лучшая версия" if r is best else ""
        ss = json.loads(r["seasons"] or "[]")
        if kind == "serial":
            v["tag"] = (season_label(ss) + (" · " + v["tag"] if v["tag"] else "")) if ss else v["tag"]
            v["episodes"] = episodes_label(json.loads(r["episodes"] or "null"), 0)
        if have:
            rv_, ra_ = release_rank(r)
            unk = r["film_key"] in CONCERT_KEYS and not ra_       # концерт без сведений о звуке
            if unk:
                ra_ = ha
            better = [w for w, ok in (("видео", rv_ > hv), ("звуку", ra_ > ha)) if ok]
            worse = [w for w, ok in (("видео", rv_ < hv), ("звуку", ra_ < ha)) if ok]
            v["vs"] = "Эта: %s — %s" % (release_label(r), "; ".join(
                (["лучше вашей по " + " и ".join(better)] if better else []) +
                (["хуже по " + " и ".join(worse)] if worse else [])) or ("по видео как ваша" if unk else "как ваша"))
        views.append(v)
    sig = json.loads(best["seasons"] or "[]")
    lab = release_label(best)
    return {
        "key": best["film_key"] + ("#" + "-".join(map(str, sig)) if kind == "serial" else ""),
        "name": x.get("title") or x.get("name") or f["name"], "orig": f["orig"], "year": year or f["year"],
        "poster": ("/poster/w342" + (x.get("poster_path") or f["poster"] or "")) if (x.get("poster_path") or f["poster"]) else "",
        "rating": x.get("vote_average") or f["rating"], "votes": x.get("vote_count") or f["votes"],
        "directors": json.loads(f["directors"] or "[]"), "genres": f["genres"], "overview": x.get("overview") or f["overview"],
        "collection": f["collection"], "season": "", "new_season": False, "why": [],
        "have": [have_label(h) for h in have][:3], "trailer": f["trailer"] or "",
        "people": json.loads(f["people"] or "[]"), "releases": views,
        "kind": kind,
        "rel_short": lab.replace(", RUS ", " · ") + (" | или " + release_label(pic).replace(", RUS ", " · ") if pic else ""),
    }


def sound_view(level, sort, kind):
    any_atmos = level == "a"
    level = 2 if any_atmos else int(level)
    """Все фильмы (за всё время) с русским дубляжом/многоголосым не хуже уровня: 4 — Atmos/DTS:X, 3 — без потерь."""
    with db() as c:
        rows = c.execute("""SELECT r.film_key, r.year, r.ra, r.rv, r.size, r.sid, r.hash, r.title, r.voices, r.quality,
                                   r.videotype, r.ffprobe, r.score, r.episodes, r.seasons
                            FROM releases r JOIN films f ON f.key=r.film_key
                            WHERE (r.ra>=?
                                   OR (? AND lower(r.ffprobe) LIKE '%atmos%')
                                   OR (? AND f.kind='concert' AND (lower(r.title) LIKE '%atmos%' OR lower(r.title) LIKE '%dts:x%' OR lower(r.title) LIKE '%dts-x%'))
                                   OR (? AND f.kind='concert' AND (lower(r.title) LIKE '%remux%' OR lower(r.title) LIKE '%blu-ray%' OR lower(r.title) LIKE '%bluray%' OR lower(r.title) LIKE '%bdmv%')))
                              AND r.hidden=0 AND f.hidden=0 AND f.kind=?""",
                         (4 if any_atmos else level, any_atmos, any_atmos or level == 4, (not any_atmos and level == 3), kind)).fetchall()
        keys = {r["film_key"] for r in rows}
        films = {f["key"]: f for f in c.execute("SELECT * FROM films WHERE key IN (%s)" % ",".join("?" * len(keys)),
                                                   tuple(keys))} if keys else {}
    lib = library()
    groups = {}
    for r in rows:
        f = films[r["film_key"]]
        if kind in ("movie", "concert") and f["year"] and r["year"] and abs(r["year"] - f["year"]) > 1:
            continue
        # во вкладке «Звук» считаем только дубляж и профессиональный многоголосый (для концертов — лучшая дорожка любого языка)
        t = {"title": r["title"], "voices": json.loads(r["voices"] or "[]"), "quality": r["quality"],
             "videotype": r["videotype"], "size": r["size"]}
        aud = classify(t, json.loads(r["ffprobe"] or "[]"))["aud"]
        if kind == "concert":
            ca, ctr, cnm = concert_audio(aud, r["title"] or "")
            if any_atmos:
                good = [a for a in aud if a["atmos"] or audio_rank(a) == 4]
                if not good and ca < 4:
                    continue
            elif ca < level and not (level == 3 and cnm == "звук с диска (обычно без потерь)"):
                continue
        else:
            tr, tkind = main_ru_track(aud, r["title"] or "")
            if any_atmos:
                # любой Atmos у дубляжа/многоголосого: TrueHD Atmos, DTS:X или сжатый DD+ Atmos
                good = [a for a in aud if is_ru(a) and (a["atmos"] or audio_rank(a) == 4)
                        and track_voice(a["title"]) in ("dub", "mvo")]
                if not good and not (tr and tkind in ("дубляж", "многоголосый") and audio_rank(tr) == 4):
                    continue
            elif not tr or tkind not in ("дубляж", "многоголосый") or audio_rank(tr) < level:
                continue
        groups.setdefault(r["film_key"], []).append(r)
    out = []
    for key, rs in groups.items():
        f = films[key]
        if film_rejected(f, kind):
            continue
        have = owned(f, lib) if kind in ("movie", "concert") else []
        if have:
            sizes = [h["gb"] * 2**30 for h in have if h.get("gb")]
            hv, ha = max(h["v"] for h in have), max(h["a"] for h in have)
            rs = [r for r in rs if not any(abs(r["size"] - sz) <= max(0.15 * 2**30, sz * 0.003) for sz in sizes)
                  and r["rv"] >= hv and r["ra"] >= ha and (r["rv"], r["ra"]) != (hv, ha)]
            if not rs:
                continue
        best = max(rs, key=lambda r: (r["ra"], "atmos" in (r["ffprobe"] or "").lower(), r["rv"],
                                      1 if (r["sid"] or 0) > 0 else 0, r["size"]))
        out.append({"key": key, "year": f["year"] or 0, "title": f["name"], "orig": f["orig"] if f["orig"] != f["name"] else "",
                    "rating": round(f["rating"], 1) if f["rating"] and (f["votes"] or 0) >= 20 else None,
                    "votes": f["votes"] or 0, "rel": release_label(best).replace(", RUS ", " · "),
                    "have": [h.get("label") for h in have][:2], "kind": kind})
    if sort == "year":
        out.sort(key=lambda x: (-x["year"], -(x["rating"] or 0)))
    else:
        out.sort(key=lambda x: (-(x["rating"] or 0), -x["votes"]))
    return out


SEARCH_IDX = {"ts": 0, "rows": []}
JR_SEARCH = {"lock": threading.Lock(), "ts": {}}


def _enrich_keys(keys):
    if not keys or not OPT.get("tmdb_api_key"):
        return
    try:
        with db() as c:
            todo = c.execute("SELECT * FROM films WHERE tmdb_done=0 AND hidden=0 AND key IN (%s)" %
                             ",".join("?" * len(keys)), list(keys)).fetchall()
        if todo:
            enrich_batch(todo)
            SEARCH_IDX.update(ts=0)
    except Exception as e:
        log("поиск JacRed TMDB:", e)


def jacred_search_pull(q, nq):
    """Дозагружает подходящие Remux/4K-раздачи из JacRed при неполном поиске (кэш 10 мин)."""
    if BLACKROOM or len(nq) < 3 or not OPT.get("jacred_url"):
        return False
    now = time.time()
    with JR_SEARCH["lock"]:
        if now - JR_SEARCH["ts"].get(nq, 0) < 600:
            return False
        if len(JR_SEARCH["ts"]) > 200:
            JR_SEARCH["ts"] = {k: v for k, v in JR_SEARCH["ts"].items() if now - v < 600}
        JR_SEARCH["ts"][nq] = now
    try:
        items = http_json("%s/api/v1.0/torrents?search=%s" % (OPT["jacred_url"], urllib.parse.quote(q)), timeout=5)
    except Exception as e:
        log("поиск JacRed:", e)
        return False
    if not isinstance(items, list) or not items:
        return False
    with db() as c:
        existing = {r["key"]: (r["year"] or 0) for r in c.execute("SELECT key, year FROM films")}
    rows = []
    for t in items:
        if not t.get("title") or not t.get("magnet"):
            continue
        created = parse_dt(t.get("createTime"))
        kind = detect_kind(t)
        if kind == "concert":
            t["concert"] = True
        ff = t.get("ffprobe") or []
        f = classify(t, ff)
        if not wanted(t, f, kind):
            continue
        h = btih(t["magnet"])
        if not h:
            continue
        bn, bo = norm_title(t.get("name") or ""), norm_title(t.get("originalname") or "")
        base = "%s:%s" % (bn, bo) if (bn or bo) else norm_title(t["title"])[:40]
        yr = t.get("relased") or 0
        eyr = existing.get(base)
        if eyr is not None and eyr and yr and abs(eyr - yr) > 1:
            key = "%s:%d" % (base, yr)
        else:
            key = base
            existing.setdefault(base, yr)
        sc, why = release_score(t, f)
        rows.append((key, kind, t, ff, h, created, sc, why))
    if not rows:
        return False
    store(rows)
    with LOCK, db() as c:
        for key, kind, t, ff, h, created, sc, why in rows:
            yr = t.get("relased") or 0
            if yr:
                c.execute("""UPDATE releases SET film_key=? WHERE hash=? AND film_key<>? AND EXISTS(
                               SELECT 1 FROM films f WHERE f.key=releases.film_key AND f.year>0 AND abs(f.year-?)>1)""",
                          (key, h, key, yr))
    SEARCH_IDX.update(ts=0)
    with FV_LOCK:
        FV_CACHE.clear()
    keys = list({r[0] for r in rows})
    threading.Thread(target=_enrich_keys, args=(keys,), daemon=True).start()
    log("поиск JacRed «%s»: добавлено раздач %d" % (q, len(rows)))
    return True


SEARCH_GROUPS = {}


def _search_index():
    """Группы «одна картина»: записи с тем же названием и годом ±1 склеиваются; записи без года
    (нераспознанные раздачи) — год из названия раздачи, иначе к единственной одноимённой картине."""
    with db() as c:
        stat = {r["film_key"]: (r["n"], r["sid"] or 0) for r in c.execute(
            "SELECT film_key, COUNT(*) n, MAX(sid) sid FROM releases WHERE hidden=0 GROUP BY film_key")}
        ents = []
        for f in c.execute("SELECT key, kind, name, orig, year, rating, votes, hidden, tmdb_id, tmdb_kind FROM films"):
            if f["key"] not in stat:
                continue
            f = dict(f)
            y, orig = f["year"] or 0, f["orig"] or ""
            if " / " in orig:  # нераспознанная раздача: в orig целиком название раздачи
                parts = [x.strip() for x in orig.split(" / ")]
                if not y:
                    m = re.search(r"\b(19[2-9]\d|20[0-3]\d)\b", orig)
                    y = int(m.group(1)) if m else 0
                orig = next((x for x in parts[1:] if re.search(r"[A-Za-z]", x) and not re.fullmatch(r"[\d\s]+", x)), "")
                orig = re.sub(r"\s*\(.*?\)\s*$", "", orig)
            ents.append((f, y, orig, stat[f["key"]]))
    ents.sort(key=lambda e: (bool(e[0]["year"]), bool(e[0]["tmdb_id"]), e[3][0]), reverse=True)
    by_name, groups = {}, []
    for f, y, orig, (n, sid) in ents:
        nn, no = norm_title(f["name"]), norm_title(orig)
        cand = by_name.get(nn, [])
        g = None
        if y:
            g = next((g for g in cand if g["year"] and abs(g["year"] - y) <= 1 and g["kind"] == f["kind"]), None)
        elif len(cand) == 1:
            g = cand[0]
        if g is None:
            g = {"f": f, "kind": f["kind"], "year": y, "orig": orig, "keys": [], "norms": set(), "n": 0, "sid": 0,
                 "hidden": True}
            groups.append(g)
            by_name.setdefault(nn, []).append(g)
        g["keys"].append(f["key"])
        g["norms"].update(x for x in (nn, no) if x)
        g["n"] += n
        g["sid"] = max(g["sid"], sid)
        g["hidden"] = g["hidden"] and bool(f["hidden"])
        if not g["orig"] and orig:
            g["orig"] = orig
    SEARCH_GROUPS.clear()
    for g in groups:
        SEARCH_GROUPS[g["f"]["key"]] = set(g["keys"])
    return groups


def search_view(q):
    """Поиск по всем фильмам и сериалам за всё время: русское или английское название (любой регистр, ё/е,
    римские/словесные номера частей, транслит). Скрытые тоже находятся — с пометкой."""
    nq = norm_title(q)
    if len(nq) < 2:
        return []
    if time.time() - SEARCH_IDX["ts"] > 300:
        SEARCH_IDX.update(rows=_search_index(), ts=time.time())
    def _find_hits():
        res = []
        for g in SEARCH_IDX["rows"]:
            if any(nq in x for x in g["norms"]):
                f = g["f"]
                exact = nq in g["norms"]
                prefix = any(x.startswith(nq) for x in g["norms"])
                res.append(((exact, prefix, bool(g["year"]), (f["votes"] or 0) >= 50, f["rating"] or 0, g["n"]), g))
        res.sort(key=lambda h: h[0], reverse=True)
        return [h[1] for h in res[:40]]
    hits = _find_hits()
    if not BLACKROOM and len(nq) >= 3 and len(hits) < 5 and jacred_search_pull(q, nq):
        SEARCH_IDX.update(rows=_search_index(), ts=time.time())
        hits = _find_hits()
    if not hits:
        return []
    keys = [k for g in hits for k in g["keys"]]
    with db() as c:
        rels = c.execute("SELECT * FROM releases WHERE hidden=0 AND film_key IN (%s)" % ",".join("?" * len(keys)), keys).fetchall()
    owner = {k: g["f"]["key"] for g in hits for k in g["keys"]}
    best = {}
    for r in rels:
        k = owner[r["film_key"]]
        if k not in best or rel_key(r) > rel_key(best[k]):
            best[k] = r
    lib = library()
    out = []
    for g in hits:
        f, n = g["f"], g["n"]
        have = owned(dict(f, year=g["year"]), lib) if f["kind"] in ("movie", "concert") else []
        b = best.get(f["key"])
        out.append({"key": f["key"], "kind": f["kind"], "year": g["year"], "title": f["name"],
                    "orig": g["orig"] if g["orig"] and norm_title(g["orig"]) != norm_title(f["name"]) else "",
                    "rating": round(f["rating"], 1) if f["rating"] and (f["votes"] or 0) >= 20 else None,
                    "rel": (release_label(b).replace(", RUS ", " · ") if b else "") + " · %d %s" % (
                        n, "раздача" if n % 10 == 1 and n % 100 != 11 else "раздачи" if 2 <= n % 10 <= 4 and not 12 <= n % 100 <= 14 else "раздач"),
                    "have": list(dict.fromkeys(h.get("label") for h in have))[:2], "hidden": g["hidden"]})
    return out


def film_card(key, full=False):
    key = (key or "").split("#", 1)[0]
    with db() as c:
        f = c.execute("SELECT * FROM films WHERE key=?", (key,)).fetchone()
    if not f:
        return None
    x = {"title": f["name"], "overview": f["overview"], "vote_average": f["rating"], "vote_count": f["votes"],
         "poster_path": f["poster"]}
    have = owned(f, library()) if f["kind"] in ("movie", "concert") else []
    if full and not SEARCH_IDX["rows"]:
        SEARCH_IDX.update(rows=_search_index(), ts=time.time())
    keys = SEARCH_GROUPS.get(key, {key}) if full else {key}
    return person_card(keys, f["kind"], f["year"] or 0, x, have, full)


POSTER_SEM = threading.Semaphore(4)


def poster(path):
    m = re.fullmatch(r"/poster/(w\d+|original)/([A-Za-z0-9_\-]+\.(?:jpg|png))", path)
    if not m:
        return None
    fn = os.path.join(POSTERS, m[1] + "_" + m[2])
    if not os.path.exists(fn):
        url = "%s/%s/%s" % (TMDB_IMG, m[1], m[2])
        last_err = None
        with POSTER_SEM:
            if not os.path.exists(fn):
                for attempt in range(3):
                    try:
                        req = urllib.request.Request(url, headers={"User-Agent": UA})
                        with urllib.request.urlopen(req, timeout=15) as r:
                            data = r.read()
                        if not data:
                            raise ValueError("empty poster response")
                        tmp = "%s.%d.tmp" % (fn, threading.get_ident())
                        with open(tmp, "wb") as f:
                            f.write(data)
                        os.replace(tmp, fn)
                        last_err = None
                        break
                    except urllib.error.HTTPError as e:
                        if e.code == 404:
                            return None
                        last_err = e
                    except Exception as e:
                        last_err = e
                    if attempt < 2:
                        time.sleep(0.4 * (attempt + 1))
                if last_err is not None and not os.path.exists(fn):
                    raise last_err
    with open(fn, "rb") as f:
        return f.read()


def make_icon(n=180):
    """Иконка для экрана «Домой»: тёмный фон, янтарная плашка с треугольником «плей»."""
    bg, acc, dark = (18, 20, 26), (232, 163, 61), (18, 20, 26)
    rows = []
    r = n * 0.22
    for y in range(n):
        row = bytearray([0])
        for x in range(n):
            col = bg
            cx, cy = x - n / 2, y - n / 2
            if abs(cx) < n * 0.34 and abs(cy) < n * 0.24:
                col = acc
                tx, ty = cx + n * 0.06, cy
                if tx > -n * 0.09 and abs(ty) < (n * 0.12 - (tx + n * 0.09) * 0.62):
                    col = dark
            row += bytes(col) + b"\xff"
        rows.append(bytes(row))
    raw = zlib.compress(b"".join(rows), 9)

    def chunk(t, d):
        return struct.pack(">I", len(d)) + t + d + struct.pack(">I", zlib.crc32(t + d) & 0xffffffff)
    return b"\x89PNG\r\n\x1a\n" + chunk(b"IHDR", struct.pack(">IIBBBBB", n, n, 8, 6, 0, 0, 0)) + \
        chunk(b"IDAT", raw) + chunk(b"IEND", b"")


ICON = make_icon()
MANIFEST = json.dumps({"name": "Витрина", "short_name": "Витрина", "start_url": "/", "display": "standalone",
                       "background_color": "#121419", "theme_color": "#121419",
                       "icons": [{"src": "/icon.png", "sizes": "180x180", "type": "image/png"}]},
                      ensure_ascii=False).encode()


class H(BaseHTTPRequestHandler):
    timeout = 60

    def log_message(self, *a):
        pass

    def send(self, code, body, ctype="application/json; charset=utf-8", cache=None):
        if isinstance(body, (dict, list)):
            body = json.dumps(body, ensure_ascii=False).encode()
        elif isinstance(body, str):
            body = body.encode()
        gz = len(body) > 2048 and "gzip" in (self.headers.get("Accept-Encoding") or "") and \
            (ctype.startswith("application/json") or ctype.startswith("text/"))
        if gz:
            body = gzip.compress(body, 5)
        try:
            self.send_response(code)
            self.send_header("Content-Type", ctype)
            if gz:
                self.send_header("Content-Encoding", "gzip")
                self.send_header("Vary", "Accept-Encoding")
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", cache or "no-store")
            self.end_headers()
            self.wfile.write(body)
        except (BrokenPipeError, ConnectionResetError):
            return
        dt = time.time() - getattr(self, "_t0", time.time())
        if dt > 1.5 and not self.path.startswith("/poster/"):
            log("медленно: %s — %.1f с, %d КБ" % (self.path.split("?")[0], dt, len(body) // 1024))

    TR_STATIC = {}
    TR_STATIC_TTL = 86400

    @staticmethod
    def _tr_is_static(method, path):
        return method == "GET" and path.startswith("/transmission/web/")

    def tr_proxy(self, method, body=None):
        """Веб-страница Transmission через Витрину: логин подставляет Витрина (пароль вводить не нужно).
        Статика /transmission/web/* кэшируется в памяти (24 ч) + Cache-Control, чтобы занятый transmissiond
        не тормозил открытие окна; /transmission/rpc всегда идёт вживую."""
        is_static = self._tr_is_static(method, self.path)
        if is_static:
            hit = self.TR_STATIC.get(self.path)
            if hit and time.time() - hit[0] < self.TR_STATIC_TTL:
                _, code, ctype, data = hit
                self.send_response(code)
                if ctype:
                    self.send_header("Content-Type", ctype)
                self.send_header("Cache-Control", "public, max-age=%d" % self.TR_STATIC_TTL)
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)
                return
        base = OPT["transmission_url"].split("/transmission/")[0]
        hdr = {h: self.headers.get(h) for h in ("X-Transmission-Session-Id", "Content-Type", "Accept", "If-Modified-Since") if self.headers.get(h)}
        if OPT["transmission_password"]:
            hdr["Authorization"] = "Basic " + base64.b64encode(
                ("%s:%s" % (OPT["transmission_user"], OPT["transmission_password"])).encode()).decode()
        if body and b'"method"' in body:
            try:
                rq = json.loads(body)
                if rq.get("method") not in ("torrent-get", "session-get", "session-stats", "free-space"):
                    log("Transmission (веб-страница, %s): %s %s" % (self.client_address[0], rq.get("method"),
                                                                  json.dumps(rq.get("arguments") or {})[:200]))
            except Exception:
                pass
        req = urllib.request.Request(base + self.path, data=body, headers=hdr, method=method)
        try:
            with urllib.request.urlopen(req, timeout=45 if is_static else 30) as r:
                code, data, rh = r.status, r.read(), r.headers
        except urllib.error.HTTPError as e:
            code, data, rh = e.code, e.read(), e.headers
        except Exception as e:
            code, data, rh = 502, ("Transmission не отвечает: %s" % e).encode(), {"Content-Type": "text/plain; charset=utf-8"}
        ctype = rh.get("Content-Type") or ""
        if code == 200 and "text/html" in ctype and b"</body>" in data:
            data = data.replace(b"</body>", TR_BACK.encode() + b"</body>", 1)
        if is_static and code == 200 and len(data) <= 2 * 1024 * 1024 and len(self.TR_STATIC) < 100:
            self.TR_STATIC[self.path] = (time.time(), code, ctype, data)
        self.send_response(code)
        for h in ("Content-Type", "X-Transmission-Session-Id", "Last-Modified"):
            if rh.get(h):
                self.send_header(h, rh.get(h))
        self.send_header("Cache-Control", ("public, max-age=%d" % self.TR_STATIC_TTL) if (is_static and code == 200) else "no-store")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        u = urllib.parse.urlparse(self.path)
        self._t0 = time.time()
        if BLACKROOM:
            qs0 = dict(urllib.parse.parse_qsl(u.query))
            if not (u.path in BR_GET or u.path.startswith("/poster/")) or \
                    (u.path == "/api/films" and qs0.get("tab", "week") not in ("week", "month", "top")):
                return self.send(404, {"error": "not found"})
            if u.path in ("/", "/index.html"):
                return self.send(200, PAGE_BR, "text/html; charset=utf-8")
            if u.path == "/manifest.webmanifest":
                return self.send(200, MANIFEST_BR, "application/manifest+json", "max-age=86400")
            if u.path == "/api/status":
                with db() as c:
                    n = c.execute("SELECT COUNT(*) n FROM releases").fetchone()["n"]
                return self.send(200, {"last_sync": STATUS["last_sync"], "syncing": False, "moving": "",
                                       "last_error": None, "releases": n})
        if u.path in ("/transmission", "/transmission/", "/tr"):
            return self._redir("/transmission/web/")
        if u.path.startswith("/transmission/"):
            return self.tr_proxy("GET")
        qs = dict(urllib.parse.parse_qsl(u.query))
        try:
            if u.path in ("/", "/index.html"):
                return self.send(200, PAGE, "text/html; charset=utf-8")
            if u.path == "/manifest.webmanifest":
                return self.send(200, MANIFEST, "application/manifest+json", "max-age=86400")
            if u.path in ("/icon.png", "/apple-touch-icon.png"):
                return self.send(200, ICON, "image/png", "max-age=86400")
            if u.path == "/api/films":
                if qs.get("tab") == "dl":
                    return self.send(200, downloads_view())
                ck = (qs.get("tab", "week"), qs.get("kind", "movie"))
                with FV_LOCK:
                    hit = FV_CACHE.get(ck)
                if hit:
                    if time.time() - hit[0] > 90:
                        fv_refresh(ck)              # отдаём сразу, свежую собираем в фоне
                    return self.send(200, hit[1], "application/json; charset=utf-8")
                return self.send(200, fv_build(ck), "application/json; charset=utf-8")
            if u.path == "/api/sound":
                return self.send(200, sound_view(qs.get("level") or "4", qs.get("sort", "rating"), qs.get("kind", "movie")))
            if u.path == "/api/card":
                return self.send(200, film_card(qs.get("key") or "", qs.get("full") == "1") or {"error": "нет раздач"})
            if u.path == "/api/library":
                return self.send(200, {"items": json.loads(state_get("library", "[]"))})
            if u.path == "/api/replace_plan":
                # что будет по кнопке «Заменить»: заменить (старая в «Корзину») или скачать рядом — и почему
                with db() as c:
                    rr = c.execute("SELECT * FROM releases WHERE hash=?", (qs.get("hash") or "",)).fetchone()
                    f = c.execute("SELECT * FROM films WHERE key=?", (rr["film_key"],)).fetchone() if rr else None
                if not rr:
                    return self.send(404, {"error": "раздача не найдена"})
                olds = owned(f, library()) if f else []
                col = qs.get("col") or ""
                if col:
                    olds = [y for y in json.loads(state_get("library", "[]")) if col_key(y) == col] or olds
                if not olds:
                    return self.send(404, {"error": "не нашёл вашу копию этого фильма"})
                mode, why = replace_plan(olds, rr)
                return self.send(200, {"mode": mode, "why": why})
            if u.path == "/api/col_card":
                return self.send(200, col_card(qs.get("id") or ""))
            if u.path == "/api/collection":
                return self.send(200, collection_view())
            if u.path == "/api/replace_check":
                out = {"night": is_night(), "pc_online": pc_online(), "ha_token": bool(os.environ.get("SUPERVISOR_TOKEN"))}
                with db() as c:
                    out["zidoo_moves"] = [dict(r) for r in c.execute(
                        "SELECT * FROM zidoo_moves ORDER BY id DESC LIMIT 20").fetchall()]
                for loc in LOCS:
                    if loc.startswith("pc:") and not out["pc_online"]:
                        continue
                    try:
                        out[loc] = len(smb(LOCS[loc][0]).listdir(unc(loc, "")))
                    except Exception as e:
                        out[loc] = "ошибка: %s" % e
                try:
                    out["free_gb"] = {LOCS[l][1]: round(disk_free(l) / 2**30) for l in LOCS if out["pc_online"] or not l.startswith("pc:")}
                except Exception as e:
                    out["free_gb"] = str(e)
                with db() as c:
                    out["jobs"] = [dict(x) for x in c.execute("SELECT hash,film_key,state,msg,dest,mode,why,updated FROM replace_jobs ORDER BY created DESC LIMIT 30")]
                    out["offload"] = [dict(x) for x in c.execute("SELECT * FROM offload_log ORDER BY id DESC LIMIT 20")]
                    out["trash"] = [{k: (json.loads(x["item"]).get("title") if k == "item" else x[k]) for k in x.keys()}
                                    for x in c.execute("SELECT * FROM trash ORDER BY id DESC LIMIT 20")]
                out["moving"] = STATUS["moving"]
                return self.send(200, out)
            if u.path == "/api/search":
                return self.send(200, search_view(qs.get("q") or ""))
            if u.path == "/api/audit":
                return self.send(200, audit(int(qs.get("days") or 45)))
            if u.path == "/api/person":
                return self.send(200, person_view(int(qs.get("id") or 0)))
            if u.path == "/api/hidden_count":
                with db() as c:
                    n = (c.execute("SELECT COUNT(*) n FROM films WHERE hidden=1").fetchone()["n"] +
                         c.execute("SELECT COUNT(*) n FROM releases WHERE hidden=1").fetchone()["n"] +
                         c.execute("SELECT COUNT(*) n FROM hidden_seasons").fetchone()["n"])
                return self.send(200, {"n": n})
            if u.path == "/api/hidden":
                with db() as c:
                    hf = c.execute("SELECT * FROM films WHERE hidden=1").fetchall()
                    hr = c.execute("SELECT * FROM releases WHERE hidden=1").fetchall()
                    hs = c.execute("SELECT * FROM hidden_seasons").fetchall()
                    need_fk = list({r["film_key"] for r in hr} | {x["film_key"] for x in hs})
                    films_by = {r["key"]: r for r in c.execute(
                        "SELECT * FROM films WHERE key IN (%s)" % ",".join("?" * len(need_fk)), need_fk).fetchall()} if need_fk else {}
                    ts_film = {r["film_key"]: r["ts"] for r in c.execute(
                        "SELECT film_key, MAX(ts) ts FROM hide_log WHERE film_key IS NOT NULL AND what='film' GROUP BY film_key")}
                    ts_rel = {r["hash"]: r["ts"] for r in c.execute(
                        "SELECT hash, MAX(ts) ts FROM hide_log WHERE hash IS NOT NULL AND what='release' GROUP BY hash")}
                drop = lambda r, ks: {k: r[k] for k in r.keys() if k not in ks} if r else None
                out = [{"ts": ts_film.get(r["key"]), "what": "film", "film": drop(r, ("overview", "poster")), "release": None}
                       for r in hf]
                out += [{"ts": ts_rel.get(r["hash"]), "what": "release",
                         "film": drop(films_by.get(r["film_key"]), ("overview", "poster")),
                         "release": drop(r, ("magnet", "ffprobe"))} for r in hr]
                out += [{"ts": x["ts"], "what": "season %s" % (x["season"] or "?"),
                         "film": drop(films_by.get(x["film_key"]), ("overview", "poster")),
                         "release": None} for x in hs]
                out.sort(key=lambda x: x["ts"] or 0)
                return self.send(200, out)
            if u.path == "/api/status":
                with db() as c:
                    n = c.execute("SELECT COUNT(*) n FROM releases").fetchone()["n"]
                    nf = c.execute("SELECT COUNT(*) n FROM films").fetchone()["n"]
                    tr_rows = c.execute("SELECT item FROM trash WHERE state IN ('pending','trash','restore','error')").fetchall()
                trash_gb = round(sum((json.loads(r["item"] or "{}").get("gb") or 0) for r in tr_rows), 1)
                st = dict(STATUS)
                mv_h = st.get("mv_hash")
                rinfo = REPLACE.get(mv_h) if mv_h else None
                if rinfo is not None:
                    st["moving"] += " · %d%%" % rinfo["pct"]
                    st["moving_pct"] = rinfo["pct"]
                ts_ = torrents_status() or {}
                vals = [t for t in (ts_.values() if isinstance(ts_, dict) else ts_) if isinstance(t, dict)]
                act = sum(1 for t in vals if (t.get("percentDone") or 0) < 1)
                err_n = sum(1 for t in vals if (t.get("percentDone") or 0) < 1 and (
                    t.get("error") == 3 or (t.get("status") == 4 and not t.get("peersSendingToUs") and (t.get("rateDownload") or 0) < 10000 and time.time() - (t.get("addedDate") or time.time()) > 3600)))
                tb = turbo_get()
                play_on = bool(PLAY.get("on"))
                play_name = (PLAY.get("path") or "").replace("\\", "/").rsplit("/", 1)[-1][:50] if play_on else ""
                return self.send(200, dict(st, releases=n, films=nf, tmdb=bool(OPT["tmdb_api_key"]),
                                           dl_active=act, dl_err=err_n, trash_gb=trash_gb, trash_n=len(tr_rows),
                                           ssd_free_gb=STATUS.get("ssd_free_gb"), ssd_total_gb=1800,
                                           playing=play_on, play_name=play_name,
                                           play_copy_mb=round(pc_rate() / 1e6) if play_on else 50,
                                           turbo=({"hash": tb["hash"], "mode": tb.get("mode", "one"),
                                                   "paused": len(tb.get("paused") or [])} if tb else None)))
            if u.path.startswith("/poster/"):
                data = poster(u.path)
                if data is None:
                    return self.send(404, {"error": "not found"})
                return self.send(200, data, "image/jpeg", "max-age=2592000")
            return self.send(404, {"error": "not found"})
        except Exception as e:
            return self.send(500, {"error": str(e)})

    def _redir(self, to):
        self.send_response(302)
        self.send_header("Location", to)
        self.send_header("Content-Length", "0")
        self.end_headers()

    def do_POST(self):
        u = urllib.parse.urlparse(self.path)
        if BLACKROOM:
            if u.path == "/br/ingest":
                try:
                    return br_ingest(self)
                except Exception as e:
                    log("Blackroom: приём не удался:", e)
                    return self.send(500, {"error": str(e)})
            return self.send(404, {"error": "not found"})
        if u.path.startswith("/transmission/"):
            try:
                n = max(0, int(self.headers.get("Content-Length") or 0))
            except ValueError:
                return self.send(400, {"error": "bad Content-Length"})
            return self.tr_proxy("POST", self.rfile.read(n))
        try:
            n = max(0, int(self.headers.get("Content-Length") or 0))
            body = json.loads(self.rfile.read(n) or b"{}")
            if u.path != "/api/play_rate":
                with FV_LOCK:
                    FV_CACHE.clear()      # что-то скрыли/скачали — ленты собрать заново
            if u.path == "/api/download":
                h = body.get("hash")
                with db() as c:
                    r = c.execute("SELECT magnet FROM releases WHERE hash=?", (h,)).fetchone()
                if not r:
                    return self.send(404, {"error": "раздача не найдена"})
                job = None
                if body.get("replace"):
                    with db() as c:
                        rr = c.execute("SELECT * FROM releases WHERE hash=?", (h,)).fetchone()
                        if not rr:
                            return self.send(404, {"error": "раздача не найдена"})
                        active = c.execute("SELECT state FROM replace_jobs WHERE hash=? AND state IN ('new','wait','copy')",
                                           (h,)).fetchone()
                        if active:
                            return self.send(409, {"error": "замена этой раздачи уже в работе"})
                        f = c.execute("SELECT * FROM films WHERE key=?", (rr["film_key"],)).fetchone()
                    olds = owned(f, library()) if f else []
                    if body.get("col"):     # из «Коллекции»: заменяем именно эту копию
                        olds = [y for y in json.loads(state_get("library", "[]")) if col_key(y) == body["col"]] or olds
                    if not olds:
                        return self.send(400, {"error": "не нашёл вашу копию этого фильма"})
                    if any(o.get("loc") not in LOCS or not o.get("path") for o in olds):
                        return self.send(400, {"error": "не знаю, где лежит ваша копия — нужна новая опись медиатеки"})
                    mode, why = replace_plan(olds, rr)
                    job = (h, rr["film_key"], json.dumps(olds, ensure_ascii=False), mode, why)
                res = transmission("torrent-add", {"filename": r["magnet"]})
                if res.get("result") != "success":
                    return self.send(502, {"error": res.get("result")})
                if job:
                    with LOCK, db() as c:
                        c.execute("INSERT OR REPLACE INTO replace_jobs(hash,film_key,old,mode,why,state,msg,created,updated) "
                                  "VALUES(?,?,?,?,?,'new','',?,?)", job + (time.time(), time.time()))
                args = res.get("arguments") or {}
                threading.Thread(target=lambda: TR_CACHE.update(ts=time.time(), data=torrents_status_now() or TR_CACHE["data"]),
                                 daemon=True).start()
                with LOCK, db() as c:
                    c.execute("UPDATE releases SET downloaded=1, downloaded_at=? WHERE hash=?", (time.time(), h))
                return self.send(200, {"ok": True, "duplicate": "torrent-duplicate" in args})
            if u.path == "/api/col_delete":
                try:
                    return self.send(200, {"ok": True, "id": col_delete(body.get("id") or "")})
                except LookupError as e:
                    return self.send(404, {"error": str(e)})
            if u.path == "/api/col_pair":
                try:
                    return self.send(200, {"ok": True, "n": col_pair(body.get("pair") or "", body.get("keep") or "")})
                except LookupError as e:
                    return self.send(404, {"error": str(e)})
            if u.path == "/api/play_rate":       # скорость переноса во время фильма на Zidoo, МБ/с (5–50)
                try:
                    mb = max(5, min(50, float(body.get("mb") or 0)))
                except (ValueError, TypeError):
                    return self.send(400, {"error": "некорректная скорость"})
                state_set("play_copy_rate", mb)
                with PLAY_LOCK:
                    PLAY["rate_ts"] = 0
                log("перенос во время фильма: до %g МБ/с" % mb)
                return self.send(200, {"ok": True, "mb": mb})
            if u.path == "/api/col_purge_all":
                return self.send(200, {"ok": True, "n": col_purge_all()})
            if u.path == "/api/col_purge":
                try:
                    col_purge(int(body.get("id") or 0))
                    return self.send(200, {"ok": True})
                except LookupError as e:
                    return self.send(404, {"error": str(e)})
            if u.path == "/api/col_restore":
                try:
                    col_restore(int(body.get("id") or 0))
                    return self.send(200, {"ok": True})
                except LookupError as e:
                    return self.send(404, {"error": str(e)})
            if u.path == "/api/cancel":
                # отменить загрузку: раздачу из Transmission (с удалением файлов или только из очереди), задачу замены — долой.
                # Ваша старая копия (медиатека) не трогается: она в другом месте и в Transmission её нет.
                h = (body.get("hash") or "").lower()
                keep_files = bool(body.get("keep_files"))
                with db() as c:
                    rr = c.execute("SELECT hash FROM releases WHERE hash=?", (h,)).fetchone()
                    jj = c.execute("SELECT state FROM replace_jobs WHERE hash=?", (h,)).fetchone()
                if not rr:
                    return self.send(404, {"error": "раздача не найдена"})
                if jj and jj["state"] in ("copy", "done"):
                    return self.send(409, {"error": "замена уже идёт или сделана — отменять поздно"})
                ts = torrents_status_now()     # для отмены — только свежие сведения
                if ts is None:
                    return self.send(502, {"error": "Transmission недоступен — попробуйте позже"})
                t = ts.get(h)
                if t and (t.get("percentDone") or 0) >= 1 and not keep_files:
                    return self.send(409, {"error": "уже скачано — отмена удалила бы готовый фильм"})
                if t:
                    res = tr_remove_safe(t["id"], h, not keep_files)
                    if res.get("result") != "success":
                        return self.send(502, {"error": res.get("result") or "не удалось удалить раздачу в Transmission"})
                tb = turbo_get()
                if tb and tb["hash"] == h:
                    turbo_stop("загрузка отменена")
                with LOCK, db() as c:
                    c.execute("UPDATE releases SET downloaded=0, downloaded_at=NULL WHERE hash=?", (h,))
                    c.execute("DELETE FROM replace_jobs WHERE hash=?", (h,))
                    c.execute("DELETE FROM state WHERE k=?", ("copied:" + h,))
                EPISODES.pop(h, None)
                log("загрузка отменена:", h[:10], "(файлы оставлены)" if keep_files else "(была в Transmission)" if t else "(в Transmission не было)")
                return self.send(200, {"ok": True})
            if u.path == "/api/turbo":
                if body.get("stop"):
                    turbo_stop("выключен вручную")
                    return self.send(200, {"ok": True, "active": False})
                try:
                    out = turbo_start(body.get("hash") or "", body.get("mode") or "one", bool(body.get("force")))
                    if out.get("confirm_zidoo"):
                        return self.send(409, out)
                    return self.send(200, out)
                except LookupError as e:
                    return self.send(404, {"error": str(e)})
                except (ValueError, RuntimeError) as e:
                    return self.send(400, {"error": str(e)})
            if u.path == "/api/unhide":
                fk = body.get("film_key") or ""
                hx = (body.get("hash") or "").lower()
                with LOCK, db() as c:
                    n = 0
                    if fk:
                        fr = c.execute("SELECT tmdb_kind, tmdb_id FROM films WHERE key=?", (fk,)).fetchone()
                        n += c.execute("UPDATE films SET hidden=0 WHERE key=? AND hidden=1", (fk,)).rowcount
                        if fr and fr["tmdb_id"]:
                            n += c.execute("UPDATE films SET hidden=0 WHERE tmdb_kind=? AND tmdb_id=? AND hidden=1",
                                           (fr["tmdb_kind"], fr["tmdb_id"])).rowcount
                        n += c.execute("DELETE FROM hidden_seasons WHERE film_key=?", (fk,)).rowcount
                    if hx:
                        n += c.execute("UPDATE releases SET hidden=0 WHERE hash=? AND hidden=1", (hx,)).rowcount
                    if n:
                        c.execute("INSERT INTO hide_log(ts,what,film_key,hash) VALUES(?,?,?,?)",
                                  (time.time(), "unhide item", fk or None, hx or None))
                return self.send(200, {"ok": True, "n": n})
            if u.path == "/api/library":
                items = [x for x in body.get("items", []) if isinstance(x, dict) and "v" in x and "a" in x]
                with LIB_LOCK:
                    state_set("library", json.dumps(items, ensure_ascii=False))
                return self.send(200, {"ok": True, "items": len(items)})
            if u.path == "/api/library_sync":
                return self.send(200, library_sync(force=True))
            if u.path == "/api/repair_pack":
                return self.send(200, repair_pack(
                    body.get("loc") or "", body.get("folder") or "",
                    int(body.get("tmdb_id") or 0), bool(body.get("rename")),
                ))
            if u.path == "/api/unhide_all":
                with LOCK, db() as c:
                    n = (c.execute("UPDATE films SET hidden=0 WHERE hidden=1").rowcount +
                         c.execute("UPDATE releases SET hidden=0 WHERE hidden=1").rowcount +
                         c.execute("DELETE FROM hidden_seasons").rowcount)
                    c.execute("INSERT INTO hide_log(ts,what) VALUES(?,?)", (time.time(), "unhide all (%d)" % n))
                return self.send(200, {"ok": True, "n": n})
            if u.path == "/api/hide":
                film, _, sig = (body.get("film") or "").partition("#")
                seasons = [int(x) for x in sig.split("-") if x.isdigit()] if "#" in (body.get("film") or "") else None
                with LOCK, db() as c:
                    fr = c.execute("SELECT * FROM films WHERE key=?", (film,)).fetchone()
                    rr = c.execute("SELECT * FROM releases WHERE hash=?", (body.get("hash") or "",)).fetchone()
                    if fr is None and rr is not None:
                        fr = c.execute("SELECT * FROM films WHERE key=?", (rr["film_key"],)).fetchone()
                    snap = lambda r, drop=(): json.dumps({k: r[k] for k in r.keys() if k not in drop}, ensure_ascii=False) if r else None
                    c.execute("INSERT INTO hide_log(ts,what,film_key,hash,film,rel) VALUES(?,?,?,?,?,?)",
                              (time.time(), ("season %s" % (sig or "?")) if seasons is not None else
                               "film" if body.get("film") else "release",
                               fr["key"] if fr else None, body.get("hash"),
                               snap(fr, ("overview", "poster")), snap(rr, ("magnet", "ffprobe"))))
                    if seasons is not None:
                        for n in seasons or [0]:
                            c.execute("INSERT OR IGNORE INTO hidden_seasons(film_key, season, ts) VALUES(?,?,?)",
                                      (film, n, time.time()))
                    elif film:
                        c.execute("UPDATE films SET hidden=1 WHERE key=?", (film,))
                        if fr and fr["tmdb_id"] and fr["kind"] == "movie":      # та же картина под другим названием
                            c.execute("UPDATE films SET hidden=1 WHERE kind='movie' AND tmdb_kind=? AND tmdb_id=?",
                                      (fr["tmdb_kind"], fr["tmdb_id"]))
                    if body.get("hash"):
                        c.execute("UPDATE releases SET hidden=1 WHERE hash=?", (body["hash"],))
                return self.send(200, {"ok": True})
            return self.send(404, {"error": "not found"})
        except Exception as e:
            return self.send(500, {"error": str(e)})


PAGE = r"""<!doctype html>
<html lang="ru"><head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1, viewport-fit=cover">
<meta name="apple-mobile-web-app-capable" content="yes">
<meta name="apple-mobile-web-app-status-bar-style" content="black-translucent">
<meta name="apple-mobile-web-app-title" content="Витрина">
<meta name="theme-color" content="#121419">
<link rel="apple-touch-icon" href="/apple-touch-icon.png">
<link rel="manifest" href="/manifest.webmanifest">
<title>Витрина</title>
<style>
:root{--bg:#121419;--card:#1b1e25;--surf:#222630;--line:#2a2e37;--text:#eef0f3;--muted:#9aa1ad;--acc:#e8a33d;--acc2:#2b2214;--ok:#4caf7a;--ok2:rgba(76,175,122,.14);--bad:#e06c6c;--bad2:rgba(224,108,108,.14);--rad:16px}
*{box-sizing:border-box;-webkit-tap-highlight-color:transparent}
html,body{margin:0;background:var(--bg);color:var(--text);font:15px/1.4 -apple-system,BlinkMacSystemFont,"SF Pro Text",system-ui,sans-serif}
.tn{font-variant-numeric:tabular-nums}
header{position:sticky;top:0;z-index:5;background:rgba(18,20,25,.9);-webkit-backdrop-filter:blur(16px);backdrop-filter:blur(16px);
  padding:calc(env(safe-area-inset-top) + 10px) 14px 10px;border-bottom:1px solid var(--line)}
.hi,main,.ni,.pi,.plist{max-width:780px;margin:0 auto}
.top{display:flex;align-items:center;justify-content:space-between;gap:10px;margin-bottom:8px}
.hl{display:flex;align-items:center;gap:8px;min-width:0}
h1{font-size:22px;margin:0;letter-spacing:-.02em;white-space:nowrap;overflow:hidden;text-overflow:ellipsis}
.brpill{font-size:11px;font-weight:700;color:var(--acc);background:var(--acc2);border:1px solid rgba(232,163,61,.3);border-radius:7px;padding:2px 7px;flex:none}
#st{font-size:12px;color:var(--muted);text-align:right;max-width:170px;white-space:nowrap;overflow:hidden;text-overflow:ellipsis}
.tr{display:flex;align-items:center;gap:8px;flex:none}
.pill{border:1px solid var(--line);background:var(--surf);color:var(--muted);border-radius:999px;padding:4px 9px;font:600 11.5px/1.2 inherit;white-space:nowrap;cursor:pointer}
.pill.warn{border-color:rgba(232,163,61,.4);background:var(--acc2);color:var(--acc)}
.pill.ok{border-color:rgba(76,175,122,.4);background:var(--ok2);color:var(--ok)}
#sbtn{border:1px solid var(--line);background:var(--surf);color:var(--muted);width:34px;height:34px;border-radius:50%;display:flex;align-items:center;justify-content:center;padding:0;flex:none;cursor:pointer}
#sbtn:active{transform:scale(.94)}
#sbtn svg,.sq svg{width:17px;height:17px;stroke:currentColor;fill:none;stroke-width:2.2;stroke-linecap:round}
.sq{display:flex;align-items:center;gap:8px;background:var(--surf);border:1px solid var(--line);border-radius:12px;padding:0 12px;margin-top:6px;color:var(--muted)}
.sq input{flex:1;min-width:0;border:0;background:none;color:var(--text);font:16px/1.2 inherit;padding:10px 0;outline:none}
.sq input::placeholder{color:#6f7682}
.sq .clr{border:0;background:#3a3f4a;color:var(--text);width:20px;height:20px;border-radius:50%;font-size:12px;line-height:20px;padding:0;display:none;cursor:pointer}
.sq .jrwait{font-size:11.5px;color:var(--acc);display:none;align-items:center;gap:5px;white-space:nowrap}
.sq .jrwait.on{display:flex}
.dot{display:inline-block;width:7px;height:7px;border-radius:50%;flex:none}
.dot.g{background:var(--ok)}.dot.a{background:var(--acc)}.dot.m{background:#6f7682}.dot.r{background:var(--bad)}
@keyframes pulse{0%,100%{opacity:1}50%{opacity:.35}}
.pulse{animation:pulse 1.2s ease-in-out infinite}
.prow .hid{font-size:11px;color:var(--muted);border:1px solid var(--line);border-radius:6px;padding:0 5px;margin-left:6px}
.seg{display:flex;background:var(--surf);border-radius:10px;padding:2px;gap:2px}
.seg button{flex:1;border:0;background:none;color:var(--muted);font:600 13px/1 inherit;padding:8px 6px;border-radius:8px;white-space:nowrap;cursor:pointer;transition:background .15s,color .15s}
.seg button.on{background:#343946;color:var(--text);box-shadow:0 1px 2px rgba(0,0,0,.3)}
.row{display:flex;gap:8px;margin-top:8px;align-items:center;flex-wrap:wrap}
.row .seg{flex:1;min-width:155px}
.kseg{flex:none!important;min-width:0!important}
.kseg button{padding:8px 9px;font-size:12.5px}
.chips{display:flex;gap:6px;overflow-x:auto;margin-top:8px;padding-bottom:2px;scrollbar-width:none;-webkit-overflow-scrolling:touch}
.chips::-webkit-scrollbar{display:none}
.chip{flex:none;border:1px solid var(--line);background:var(--card);color:var(--muted);font:600 12px/1 inherit;padding:7px 11px;border-radius:999px;cursor:pointer;white-space:nowrap}
.chip.on{background:var(--acc2);border-color:rgba(232,163,61,.5);color:var(--acc)}
.sbar{background:rgba(26,34,48,.92);border-bottom:1px solid #2b3648;padding:7px 14px;font-size:12px}
.sbar.cine{background:rgba(26,38,32,.92);border-bottom-color:rgba(76,175,122,.28)}
.sbar.turbo{background:rgba(43,34,20,.95);border-bottom-color:rgba(232,163,61,.4)}
.sbar .si{max-width:780px;margin:0 auto;display:flex;align-items:center;justify-content:space-between;gap:10px}
.sbar .stxt{display:flex;align-items:center;gap:7px;min-width:0;overflow:hidden;text-overflow:ellipsis;white-space:nowrap;color:var(--text)}
.sbar button{border:0;background:none;color:var(--acc);font:600 12px/1 inherit;cursor:pointer;padding:2px 4px;white-space:nowrap}
main{padding:12px 12px calc(env(safe-area-inset-bottom) + 96px)}
#bnav{position:fixed;left:0;right:0;bottom:0;z-index:6;background:rgba(18,20,25,.92);-webkit-backdrop-filter:blur(16px);backdrop-filter:blur(16px);
  border-top:1px solid var(--line);padding:6px 4px calc(env(safe-area-inset-bottom) + 6px)}
.ni{display:flex;justify-content:space-around}
#bnav button{flex:1;border:0;background:none;color:var(--muted);font:500 11px/1.2 inherit;padding:2px 0;position:relative;cursor:pointer;transition:color .15s}
#bnav button i{display:block;font-style:normal;font-size:21px;line-height:27px;filter:grayscale(1);opacity:.65;transition:opacity .15s,filter .15s}
#bnav button.on{color:var(--acc)}#bnav button.on i{filter:none;opacity:1}
#dlcnt{position:absolute;top:0;left:calc(50% + 7px);background:var(--bad);color:#fff;border-radius:9px;font-size:10px;font-weight:700;line-height:16px;min-width:16px;padding:0 4px}
#dlcnt.warn{background:var(--acc);color:#1b1306}
#dlcnt:empty{display:none}
.empty{color:var(--muted);text-align:center;padding:42px 16px;font-size:14px}
@keyframes sh{0%{background-position:-200% 0}100%{background-position:200% 0}}
.skel-card{background:var(--card);border:1px solid var(--line);border-radius:var(--rad);padding:12px;margin-bottom:14px;display:flex;gap:12px}
.sk{border-radius:8px;background:linear-gradient(90deg,#1f232c 25%,#2a303b 50%,#1f232c 75%);background-size:200% 100%;animation:sh 1.3s ease-in-out infinite}
.card{background:var(--card);border:1px solid var(--line);border-radius:var(--rad);margin-bottom:14px;overflow:hidden;box-shadow:0 6px 22px rgba(0,0,0,.22)}
.card.is-dl{background:radial-gradient(circle at 12% 15%,rgba(232,163,61,.08),transparent 52%),var(--card)}
.card.is-turbo{background:radial-gradient(circle at 10% 15%,rgba(232,163,61,.18),transparent 55%),var(--card);border-color:rgba(232,163,61,.55)}
.head{display:flex;gap:12px;padding:12px}
.trl{display:inline-flex;align-items:center;gap:6px;margin:2px 4px 4px 0;padding:8px 13px;border-radius:10px;background:var(--surf);border:1px solid var(--line);color:var(--text);text-decoration:none;font-weight:600;font-size:13.5px}
.ssdbox{background:var(--card);border:1px solid var(--line);border-radius:14px;padding:11px 12px;margin:6px 0 12px}
.ssdtop{display:flex;justify-content:space-between;align-items:center;gap:8px;font-size:12.5px}
.ssdtop b{color:var(--text)}.ssdtop span{font-weight:600}
.ssdbar{height:6px;border-radius:99px;background:#2a2e37;overflow:hidden;margin:8px 0 6px}
.ssdbar i{display:block;height:100%;border-radius:99px;background:var(--ok);transition:width .3s}
.ssdbar i.warn{background:var(--acc)}.ssdbar i.crit{background:var(--bad)}
.ssdsub{display:flex;flex-wrap:wrap;justify-content:space-between;gap:6px;font-size:11.5px;color:var(--muted)}
.trhint{margin-top:8px;padding:8px 10px;border-radius:10px;background:var(--acc2);border:1px solid rgba(232,163,61,.3);display:flex;align-items:center;justify-content:space-between;gap:8px;font-size:12px;color:var(--acc)}
.trhint button{border:0;background:rgba(232,163,61,.18);color:var(--acc);border-radius:8px;padding:5px 9px;font:600 12px/1 inherit;cursor:pointer;white-space:nowrap}
.pst{width:94px;height:141px;border-radius:10px;object-fit:cover;background:#262a33;flex:none;display:block;border:1px solid rgba(255,255,255,.06)}
.pst.fb{display:flex;flex-direction:column;align-items:center;justify-content:center;padding:8px;text-align:center;background:linear-gradient(150deg,#302721,#191c24 60%,#111319);color:var(--text);font-size:11.5px;font-weight:600;line-height:1.25}
.pst.fb span{font-size:10.5px;color:var(--muted);font-weight:500;margin-top:4px}
.meta{min-width:0;flex:1}
.pw{position:relative;flex:none;display:block;border-radius:10px;overflow:hidden}
.play{position:absolute;left:50%;top:50%;transform:translate(-50%,-50%);width:38px;height:38px;border-radius:50%;
  background:rgba(0,0,0,.55);color:#fff;font-size:15px;display:flex;align-items:center;justify-content:center;padding-left:3px;border:1px solid rgba(255,255,255,.2)}
.pprog{position:absolute;left:0;right:0;bottom:0;height:3px;background:rgba(0,0,0,.55)}
.pprog i{display:block;height:100%;background:var(--acc)}
.pprog.done i{background:var(--ok)}.pprog.err i{background:var(--bad)}
.name{font-weight:700;font-size:17px;line-height:1.25}
.sub{color:var(--muted);font-size:12.5px;margin-top:2px}
.why{margin-top:5px;font-size:12px;color:var(--acc);font-weight:500}
.badges{display:flex;flex-wrap:wrap;gap:5px;margin-top:7px}
.b{font-size:11.5px;font-weight:600;padding:3px 7px;border-radius:6px;background:#262a34;color:#d0d4dc}
.b.accent{background:var(--acc2);color:var(--acc)}
.rel{border-top:1px solid var(--line);padding:10px 12px}
.rel.dim{opacity:.62}
.rel .t{font-size:12px;color:var(--muted);word-break:break-word;display:flex;flex-wrap:wrap;align-items:center;gap:6px;margin-top:4px}
.aud{margin:6px 0 2px;font-size:12.5px}
.aud div{display:flex;gap:6px;padding:1px 0}
.aud .l{flex:none;width:28px;color:var(--muted);font-size:11px;font-weight:700;padding-top:2px}
.aud .ru{color:var(--text)}
.aud .other{color:var(--muted)}
.aud b{font-weight:600}
.epgrid{display:flex;flex-wrap:wrap;gap:3px;margin:7px 0 4px}
.epgrid i{width:18px;height:6px;border-radius:2px;background:#2a2e37;display:block}
.epgrid i.ok{background:var(--ok)}.epgrid i.cur{background:var(--acc)}
.dlrow{display:flex;flex-wrap:wrap;align-items:center;gap:6px;margin-top:6px}
.dlchip{display:inline-flex;align-items:center;gap:5px;padding:3px 8px;border-radius:7px;font-size:11.5px;font-weight:700;background:var(--surf);color:var(--text)}
.dlchip.dl,.dlchip.turbo,.dlchip.moving{background:var(--acc2);color:var(--acc)}
.dlchip.done,.dlchip.wait_move{background:var(--ok2);color:var(--ok)}
.dlchip.err{background:var(--bad2);color:var(--bad)}
.dlchip.pause,.dlchip.space,.dlchip.queue{background:#262a34;color:#cfd3da}
.dlbar{height:4px;border-radius:99px;background:#2a2e37;overflow:hidden;margin-top:7px}
.dlbar i{display:block;height:100%;border-radius:99px;background:var(--acc)}
.dlbar.done i{background:var(--ok)}.dlbar.err i{background:var(--bad)}.dlbar.pause i,.dlbar.space i{background:#6f7682}
.dlacts{display:flex;flex-wrap:wrap;gap:6px;margin-top:8px}
.dlacts .btn{padding:8px 11px;font-size:13px;flex:none;border-radius:9px}
.btn.turbo{background:var(--acc2);color:var(--acc);border:1px solid rgba(232,163,61,.4)}
.btn.turbo.on{background:var(--acc);color:#1b1306;border-color:transparent}
.btn.cancel{color:var(--bad);background:var(--bad2)}
.colh{font-weight:700;font-size:16px;margin:10px 2px 6px;display:flex;align-items:center;justify-content:space-between;gap:8px}
.cfilt{display:flex;flex-wrap:wrap;gap:8px;margin:6px 0 10px}
.cfilt input{flex:1;min-width:150px;border:1px solid var(--line);background:var(--surf);color:var(--text);border-radius:10px;padding:8px 11px;font:16px/1.2 inherit;outline:none}
.cfilt input:focus{border-color:rgba(232,163,61,.55)}
.crow{display:flex;gap:10px;align-items:center;background:var(--card);border:1px solid var(--line);border-radius:13px;padding:8px;margin:0 0 8px}
.crow img,.crow .np{width:46px;height:69px;border-radius:7px;object-fit:cover;flex:none;background:#2a2d35}
.crow .ct{flex:1;min-width:0;font-size:14px}
.crow .ct .sub{font-size:12px}
.crow.trash{opacity:.9}
.crow[data-cid]{cursor:pointer}
.loc{display:inline-block;padding:1px 6px;border-radius:5px;font-size:11px;font-weight:600;background:#262a34;color:var(--text);margin-right:4px}
.loc.pc{background:#1f2430;color:var(--muted)}
.hvaud{margin:6px 0 4px;padding:8px 10px;border-radius:10px;background:var(--ok2)}
.hvaud .hvt{font-size:12px;font-weight:600;color:var(--ok);margin-bottom:4px}.hvaud .hvs{font-size:11.5px;color:var(--muted);margin-top:4px}
.cbadge{display:inline-block;margin-top:4px;font-size:11.5px;font-weight:600;line-height:1.3;padding:2px 7px;border-radius:6px;background:#262a34;color:var(--muted)}
.cbadge.up{background:var(--ok2);color:var(--ok)}.cbadge.mix{background:var(--acc2);color:var(--acc)}.cbadge.vid{background:#232732;color:#9aa1ad}
.cbtns{display:flex;flex-direction:column;gap:6px;flex:none}
.cbtns .btn{padding:8px 12px;font-size:13px}
.cpair{border-color:rgba(232,163,61,.5)}.cpair .pwtxt{font-size:12px;color:var(--acc);margin-top:3px;font-weight:600}
.pchoice{background:rgba(232,163,61,.08);border:1px solid rgba(232,163,61,.25);border-radius:12px;padding:9px 11px;margin:0 0 8px;font-size:13px}
.pchoice .pb{display:flex;gap:6px;flex-wrap:wrap;margin-top:7px}.pchoice .wait{color:var(--acc);font-weight:600}
.btn.del{color:var(--bad);background:var(--bad2);flex:none;padding:9px 12px;font-size:13px}
.hidbox{background:var(--card);border:1px solid var(--line);border-radius:14px;padding:11px 12px;margin-top:14px}
.hidbox .hh{display:flex;align-items:center;justify-content:space-between;gap:8px}
.hidlist{margin-top:8px;border-top:1px solid var(--line);padding-top:8px;display:none}
.hidlist.on{display:block}
.hrow{display:flex;align-items:center;justify-content:space-between;gap:8px;padding:7px 0;border-bottom:1px solid var(--line);font-size:13px}
.hrow:last-child{border-bottom:0}
.hrow .btn{flex:none;padding:6px 10px;font-size:12px}
.aud .raw{color:var(--muted);font-size:11px}
.vid{font-size:12px;color:var(--muted);margin-top:2px}
.acts{display:flex;gap:7px;margin-top:10px;flex-wrap:wrap}
.btn{flex:1;border:0;border-radius:11px;padding:11px 12px;font:600 14px/1 inherit;color:var(--text);background:#303542;cursor:pointer;white-space:nowrap;transition:transform .1s,opacity .15s}
.btn:active{transform:scale(.97)}.btn:disabled{opacity:.55;cursor:default}
.btn.dl{background:var(--acc);color:#1b1306}
.btn.done{background:var(--ok2);color:var(--ok)}
.btn.danger{background:var(--bad);color:#1a0e0e}
.btn.ico{flex:none;padding:11px 13px;background:var(--surf);border:1px solid var(--line)}
.more{display:block;width:100%;border:0;border-top:1px solid var(--line);background:none;color:var(--acc);
  font:600 13.5px/1 inherit;padding:11px;cursor:pointer}
.extra{display:none}.extra.open{display:block}
.ovw{font-size:13px;color:#c3c8d0;margin-top:6px;display:-webkit-box;-webkit-line-clamp:3;-webkit-box-orient:vertical;overflow:hidden;cursor:pointer}
.season{font-weight:700;font-size:14.5px;color:var(--acc);margin-top:3px}
.tag{font-size:12px;font-weight:700;color:var(--muted);margin-bottom:4px;display:flex;align-items:center;justify-content:space-between;gap:8px}
.tag.best{color:var(--ok)}
.eps{font-size:12.5px;color:var(--text);margin-bottom:4px}
.dlst{font-size:13px;font-weight:600;margin-top:5px;color:var(--text)}
.dlst.ok{color:var(--ok)}.dlst.bad{color:var(--bad)}
.vs{font-size:12.5px;color:var(--ok);margin-bottom:4px;font-weight:500}
.have{font-size:12px;color:var(--ok);margin-top:5px}
.ovw.full{display:block;-webkit-line-clamp:unset;overflow:visible}
.sheet{position:fixed;inset:0;background:rgba(0,0,0,.58);display:none;align-items:flex-end;justify-content:center;z-index:25;padding:0}
.sheet.on{display:flex}
.sheet .box{width:100%;max-width:480px;background:#1f232b;border:1px solid #313746;border-radius:18px 18px 0 0;padding:14px 14px calc(env(safe-area-inset-bottom) + 14px);box-shadow:0 -8px 32px rgba(0,0,0,.45)}
@media(min-width:640px){.sheet{align-items:center;padding:20px}.sheet .box{border-radius:18px;padding:16px}}
.sheet .sttl{font-size:16px;font-weight:700;margin:0 0 6px}
.sheet .ssub{font-size:13px;color:var(--muted);margin:0 0 12px;white-space:pre-line;line-height:1.45}
.sheet .sprev{background:#151922;border:1px solid var(--line);border-radius:12px;padding:10px 12px;font:12.5px/1.45 ui-monospace,SFMono-Regular,Menlo,monospace;color:#dbe6f5;white-space:pre-wrap;word-break:break-word;margin-bottom:10px}
.sheet button{display:block;width:100%;margin:7px 0 0;padding:13px 14px;border:0;border-radius:12px;background:#2d323c;color:var(--text);font:600 15px/1 inherit;cursor:pointer}
.sheet button.prim{background:var(--acc);color:#1b1306}
.sheet button.danger{background:var(--bad);color:#1a0e0e}
.sheet button.cancel{background:none;color:var(--muted);padding:11px}
#toast{position:fixed;left:50%;bottom:calc(env(safe-area-inset-bottom) + 82px);transform:translateX(-50%);
  background:#282d38;border:1px solid #3a4150;color:var(--text);padding:10px 15px;border-radius:12px;font-size:13.5px;
  opacity:0;pointer-events:none;transition:opacity .18s;z-index:35;max-width:92%;display:flex;align-items:center;gap:10px;box-shadow:0 8px 24px rgba(0,0,0,.4)}
#toast.on{opacity:1;pointer-events:auto}
#toast button{border:0;background:none;color:var(--acc);font:700 13px/1 inherit;padding:2px 0 2px 10px;border-left:1px solid #3a4150;cursor:pointer;white-space:nowrap}
a{color:inherit}
.ppl{display:flex;gap:10px;overflow-x:auto;padding:0 12px 12px;-webkit-overflow-scrolling:touch;scrollbar-width:none}
.ppl::-webkit-scrollbar{display:none}
.pp{flex:none;width:68px;border:0;background:none;color:var(--text);padding:0;text-align:center;font:inherit;cursor:pointer}
.pp img,.pp .ini{width:54px;height:54px;border-radius:50%;object-fit:cover;background:#2a2e37;display:block;margin:0 auto 4px;pointer-events:none}
.pp .ini{display:flex;align-items:center;justify-content:center;font-weight:700;color:var(--muted)}
.pp .pn{font-size:11.5px;line-height:1.2;pointer-events:none}
.pp .pr{font-size:10.5px;color:var(--muted);line-height:1.2;margin-top:2px;pointer-events:none;overflow:hidden;display:-webkit-box;-webkit-line-clamp:2;-webkit-box-orient:vertical}
.pv{position:fixed;inset:0;background:var(--bg);overflow-y:auto;-webkit-overflow-scrolling:touch;z-index:15}
.pvh{position:sticky;top:0;z-index:2;background:rgba(18,20,25,.94);-webkit-backdrop-filter:blur(16px);backdrop-filter:blur(16px);
  padding:calc(env(safe-area-inset-top) + 8px) 12px 10px;border-bottom:1px solid var(--line)}
.nav{display:flex;justify-content:space-between;align-items:center}
.nav button{border:0;background:none;color:var(--acc);font:600 15.5px/1 inherit;padding:8px 4px;max-width:74%;overflow:hidden;text-overflow:ellipsis;white-space:nowrap;text-align:left;cursor:pointer}
.nav .x{font-size:21px;color:var(--muted);padding:4px 8px}
.who{display:flex;gap:12px;align-items:center;margin:6px 0 10px}
.who img,.who .ini{width:60px;height:60px;border-radius:50%;object-fit:cover;background:#2a2e37;flex:none}
.who .nm{font-size:19px;font-weight:700}.who .dp{color:var(--muted);font-size:12.5px}
.plist{padding:6px 12px calc(env(safe-area-inset-bottom) + 40px)}
.prow{padding:10px 6px;border-bottom:1px solid var(--line);color:#6f7682;border-radius:8px}
.prow.has{color:var(--text);cursor:pointer}
.prow.has:hover{background:rgba(255,255,255,.03)}
.prow .l1{display:flex;gap:8px;align-items:baseline}
.prow .yr{flex:none;width:40px;font-size:13px;font-weight:700}
.prow .tt{flex:1;font-size:15px;font-weight:600}
.prow .rt{flex:none;font-size:12.5px;color:var(--muted)}
.prow .l2{margin-left:48px;font-size:12px;color:var(--muted)}
.prow .rl{margin-left:48px;font-size:12.5px;color:var(--acc);margin-top:3px}
.prow .hv{margin-left:48px;font-size:12px;color:var(--ok);margin-top:2px}
.prow .nt{margin-left:48px;font-size:12px;color:var(--bad);margin-top:2px}
.pcard{margin:8px 0 4px}
</style></head>
<body>
<header><div class="hi">
  <div class="top"><div class="hl"><h1 id="htitle">Витрина</h1></div><div class="tr"><div id="st"></div><button id="ssdpill" class="pill tn" style="display:none"></button><button id="sbtn" aria-label="Поиск"><svg viewBox="0 0 24 24"><circle cx="10.5" cy="10.5" r="6.5"/><path d="M15.5 15.5 20 20"/></svg></button></div></div>
  <div class="row" id="kindrow"><div class="seg" id="tabs"><button data-v="week" class="on">Неделя</button><button data-v="month">Месяц</button><button data-v="top">Топ</button></div>
    <div class="seg" id="srt" style="display:none"><button data-v="rating" class="on">★</button><button data-v="year">Год</button></div>
    <div class="seg kseg" id="kseg"><button data-k="movie" class="on">Фильмы</button><button data-k="serial">Сериалы</button><button data-k="concert">Концерты</button></div></div>
  <div class="chips" id="fchips" style="display:none"><button class="chip on" data-fc="all">Все</button><button class="chip" data-fc="dv">4K DV/HDR</button><button class="chip" data-fc="remux">4K Remux</button><button class="chip" data-fc="atmos">Atmos</button><button class="chip" data-fc="new">Нет у меня</button><button class="chip" data-fc="top">★ 7.8+</button></div>
  <div class="row" id="sndrow" style="display:none"><div class="seg" id="lvl"><button data-v="4" class="on">Atmos HD / DTS:X</button><button data-v="a">Любой Atmos</button><button data-v="3">Без потерь+</button></div></div>
</div></header>
<div id="topbars"></div>
<main id="list"><div class="skel-card"><div class="sk" style="width:94px;height:141px;flex:none"></div><div style="flex:1;padding-top:6px"><div class="sk" style="height:18px;width:72%;margin-bottom:10px"></div><div class="sk" style="height:12px;width:50%;margin-bottom:12px"></div><div class="sk" style="height:12px;width:92%;margin-bottom:6px"></div><div class="sk" style="height:12px;width:84%"></div></div></div></main>
<nav id="bnav"><div class="ni"><button data-nav="new" class="on"><i>✨</i>Новинки</button><button data-nav="snd"><i>🔊</i>Звук</button><button data-nav="dl"><i>⬇️</i><b id="dlcnt"></b>Загрузки</button><button data-nav="col"><i>🎞</i>Коллекция</button><button data-nav="trash"><i>🗑</i>Корзина</button></div></nav>
<div class="sheet" id="sheet"><div class="box">
  <button id="hideFilm">Скрыть фильм совсем</button>
  <button id="hideRel">Скрыть только эту раздачу</button>
  <button class="cancel" id="cancel">Отмена</button>
</div></div>
<div class="sheet" id="dlg"><div class="box" id="dlgBox"></div></div>
<div id="toast"></div>
<script>
const BR=0;
const BR_URL='https://blackroom-kino.duckdns.org';
const S={tab:'week',kind:'movie',lvl:'4',srt:'rating',dl:'dl'};let pend=null,FC='all',COLF='all',COLQ='',LAST_ST=null,HID_OPEN=false,DL_DONE_OPEN=false;
const esc=s=>String(s??'').replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
function toast(t,undoFn,ms){const e=document.getElementById('toast');e.innerHTML='';const sp=document.createElement('span');sp.textContent=t;e.appendChild(sp);
  if(undoFn){const b=document.createElement('button');b.textContent='Отменить';b.onclick=()=>{e.classList.remove('on');undoFn()};e.appendChild(b)}
  e.classList.add('on');clearTimeout(e._t);e._t=setTimeout(()=>e.classList.remove('on'),ms||(undoFn?5000:2600))}
let _dlgRes=null;
function closeDlg(){document.getElementById('dlg').classList.remove('on');if(_dlgRes){const r=_dlgRes;_dlgRes=null;r(null)}}
function openDlg(html,wire){const d=document.getElementById('dlg'),b=document.getElementById('dlgBox');b.innerHTML=html;d.classList.add('on');if(wire)wire(b)}
document.getElementById('dlg').onclick=e=>{if(e.target.id==='dlg')closeDlg()};
function askDlg(title,sub,buttons){return new Promise(res=>{
  if(_dlgRes){const r=_dlgRes;_dlgRes=null;r(null)}
  _dlgRes=res;
  const btns=buttons.map((x,i)=>`<button data-db="${i}" class="${x.cls||''}">${esc(x.label)}</button>`).join('')+'<button class="cancel" data-db="-1">Отмена</button>';
  openDlg(`<div class="sttl">${esc(title)}</div>${sub?`<div class="ssub">${esc(sub)}</div>`:''}${btns}`,box=>{
    box.querySelectorAll('[data-db]').forEach(b=>b.onclick=()=>{_dlgRes=null;closeDlg();const idx=+b.dataset.db;res(idx<0?null:buttons[idx].val)})})})}
function seg(id,key){document.querySelectorAll('#'+id+' button').forEach(b=>b.onclick=()=>{
  document.querySelectorAll('#'+id+' button').forEach(x=>x.classList.toggle('on',x===b));S[key]=b.dataset.v;load()})}
seg('tabs','tab');seg('lvl','lvl');seg('srt','srt');
document.querySelectorAll('#kseg button').forEach(b=>b.onclick=()=>{S.kind=b.dataset.k;
  if(S.kind==='concert'){FC='all';document.querySelectorAll('#fchips button').forEach(x=>x.classList.toggle('on',x.dataset.fc==='all'))}
  load()});
document.querySelectorAll('#fchips button').forEach(b=>b.onclick=()=>{FC=b.dataset.fc;
  document.querySelectorAll('#fchips button').forEach(x=>x.classList.toggle('on',x===b));
  if(DATA[curTK]&&!COL()&&S.tab!=='snd'&&S.tab!=='dl'){document.getElementById('list').innerHTML=filmsHTML(DATA[curTK].d);window.scrollTo(0,0)}});
let NEWTAB='week';
const NAV=()=>S.tab==='snd'?'snd':S.tab==='dl'?(S.dl==='dl'?'dl':S.dl):'new';
const TITLES={new:'Новинки',snd:'Звук',dl:'Загрузки',col:'Коллекция',trash:'Корзина'};
function go(n){if(n==='new')S.tab=NEWTAB;else if(n==='snd')S.tab='snd';else{S.tab='dl';S.dl=n}
  document.querySelectorAll('#tabs button').forEach(x=>x.classList.toggle('on',x.dataset.v===S.tab));load()}
document.querySelectorAll('#bnav button').forEach(b=>b.onclick=()=>{if(NAV()===b.dataset.nav){window.scrollTo({top:0,behavior:'smooth'});return}go(b.dataset.nav)});
document.getElementById('st').onclick=e=>{const t=e.currentTarget.title;if(t)toast(t)};
document.getElementById('ssdpill').onclick=()=>{if(!BR)go('dl')};
if(location.hash==='#dl'&&!BR){S.tab='dl';S.dl='dl';history.replaceState(null,'','/')}
function ago(ts){const d=Math.floor((Date.now()/1000-ts)/86400);return d<=0?'сегодня':d==1?'вчера':d<60?d+' дн. назад':d<730?Math.round(d/30.4)+' мес. назад':Math.floor(d/365)+' г. назад'}
function seedDot(n){const c=n>=25?'g':n>=5?'a':'m';return `<span class="dot ${c}"></span>`}
function audio(a){if(!a.length)return '<div class="aud"><div class="other">дорожки ещё не известны</div></div>';
  return '<div class="aud">'+a.slice(0,7).map(x=>`<div class="${x.ru?'ru':'other'}"><span class="l">${esc((x.lang||'?').slice(0,3).toUpperCase())}</span><span>${esc(x.codec)} ${esc(x.ch)}${x.kbps?' · '+x.kbps+' кбит/с':''}${x.nice?' — <b>'+esc(x.nice)+'</b>':''}${x.title&&x.title!==x.nice?(x.nice?' <span class="raw">('+esc(x.title)+')</span>':' — '+esc(x.title)):''}</span></div>`).join('')+(a.length>7?`<div class="other"><span class="l"></span><span>ещё ${a.length-7}…</span></div>`:'')+'</div>'}
const CARD_IDX={};
function openShare(f,r){
  const q=(r.badges||[]).map(b=>b[1]).join(' · ');
  const brKey=String(f.key||'').split('#')[0];
  const brLink=BR_URL+'/#f='+encodeURIComponent(brKey);
  const head='🎬 '+f.name+(f.year?' ('+f.year+')':'')+(f.rating?' · ★ '+f.rating.toFixed(1):'')+'\n'+[q,r.size].filter(Boolean).join(' · ');
  const modes={
    both:head+(r.url?'\n🔗 '+r.url:'')+(r.magnet?'\n🧲 '+r.magnet:''),
    url:head+(r.url?'\n🔗 '+r.url:''),
    br:'🎬 '+f.name+(f.year?' ('+f.year+')':'')+' в Blackroom\n'+brLink
  };
  let cur='both';
  openDlg(`<div class="sttl">Поделиться фильмом</div>
    <div class="seg" id="shseg" style="margin-bottom:10px">
      <button data-sm="both" class="on">TG: всё</button>
      <button data-sm="url">TG: ссылка</button>
      <button data-sm="br">Blackroom</button>
    </div>
    <div class="sprev" id="shprev">${esc(modes.both)}</div>
    <button class="prim" id="shtg">Отправить в Telegram</button>
    <button id="shcp">Копировать текст</button>
    <button class="cancel" id="shx">Закрыть</button>`,box=>{
      const pv=box.querySelector('#shprev');
      box.querySelectorAll('[data-sm]').forEach(b=>b.onclick=()=>{cur=b.dataset.sm;box.querySelectorAll('[data-sm]').forEach(x=>x.classList.toggle('on',x===b));pv.textContent=modes[cur]});
      box.querySelector('#shtg').onclick=()=>{const tgUrl=cur==='br'?brLink:(r.url||brLink);const tgTxt=cur==='br'?('🎬 '+f.name+(f.year?' ('+f.year+')':'')+' в Blackroom'):cur==='url'?head:(head+(r.magnet?'\n🧲 '+r.magnet:''));window.open('https://t.me/share/url?url='+encodeURIComponent(tgUrl)+'&text='+encodeURIComponent(tgTxt),'_blank','noopener');closeDlg()};
      box.querySelector('#shcp').onclick=async()=>{const ok=await copyText(modes[cur]);closeDlg();toast(ok?'Скопировано':'Не удалось скопировать')};
      box.querySelector('#shx').onclick=closeDlg})}
function rel(f,r){
  const v=r.video||{};const vid=[v.codec,v.avg_mbps?('~'+v.avg_mbps+' Мбит/с'):'',v.minutes?(v.minutes+' мин'):''].filter(Boolean).join(' · ');
  const dead=r.sid===0&&!(f.dl&&f.dl.done);
  const rk=r.hash||'';CARD_IDX[rk]={f,r};
  return `<div class="rel${dead?' dim':''}">
   ${r.tag||dead?`<div class="tag ${r.tag&&r.tag.startsWith('Лучшая')?'best':''}"><span>${esc(r.tag||'')}</span>${dead?'<span style="color:var(--bad)">нет сидов</span>':''}</div>`:''}
   ${r.vs?`<div class="vs">${esc(r.vs)}</div>`:''}
   ${r.episodes?`<div class="eps">${esc(r.episodes)}</div>`:''}
   <div class="badges">${r.badges.map(b=>`<span class="b ${b[0]}">${esc(b[1])}</span>`).join('')}<span class="b tn">${esc(r.size)}</span></div>
   ${audio(r.audio)}
   ${vid?`<div class="vid tn">${esc(vid)}</div>`:''}
   <div class="t tn">${seedDot(r.sid||0)} <span>${r.sid||0} сид · ${esc(r.trackers.join(', '))} · ${ago(r.created)}</span></div>
   <div class="acts">${BR?brActs(r):(f.dl&&r.tag!=='Другая раздача'?(f.dl.state&&f.dl.state.includes('Коллекции')?'<button class="btn dl" data-gocol="1">В Коллекцию ›</button>':''):(r.vs==='Это ваша копия'?'':`<button class="btn dl ${r.downloaded?'done':''}" data-dl="${r.hash}" ${f.col?`data-col="${esc(f.col)}"`:''} ${r.vs&&f.have&&f.have.length?`data-repl="${esc(f.have.join('; '))}"`:''}>${r.downloaded?'В загрузках ✓':r.vs&&f.have&&f.have.length?'Заменить':'Скачать'}</button>`))+
   `<button class="btn ico" data-share="${esc(rk)}" title="Поделиться" aria-label="Поделиться">↗</button>`+
   (BR||f.dl?'':`<button class="btn" data-hide="${r.hash}" data-film="${esc(f.key)}">Неинтересно</button>`)}</div></div>`}
function brActs(r){return `<button class="btn dl" data-mag="${esc(r.magnet||'')}">Ссылка</button>`+
  (r.url?`<a class="btn" href="${esc(r.url)}" target="_blank" rel="noopener noreferrer" style="display:block;text-align:center;text-decoration:none">Открыть</a>`:'')}
async function copyText(x){try{await navigator.clipboard.writeText(x);return true}catch(e){}
  const a=document.createElement('textarea');a.value=x;a.setAttribute('readonly','');a.style.cssText='position:fixed;top:0;left:0;opacity:0';
  document.body.appendChild(a);a.focus();a.setSelectionRange(0,x.length);let ok=false;try{ok=document.execCommand('copy')}catch(e){}a.remove();return ok}
function trailer(f){return f.trailer?'https://www.youtube.com/watch?v='+encodeURIComponent(f.trailer):
  'https://www.youtube.com/results?search_query='+encodeURIComponent([f.name,f.season||'',f.year||'','трейлер'].filter(Boolean).join(' '))}
function pstErr(img){
  if(!img.dataset.retried){img.dataset.retried='1';setTimeout(()=>{img.src=img.src.split('?')[0]+'?_r=1'},900);return}
  const d=document.createElement('div');d.className='pst fb';d.textContent=img.dataset.fbname||'';
  if(img.dataset.fbyear){const sp=document.createElement('span');sp.textContent=img.dataset.fbyear;d.appendChild(sp)}img.replaceWith(d)}
function phErr(img){
  if(!img.dataset.retried){img.dataset.retried='1';setTimeout(()=>{img.src=img.src.split('?')[0]+'?_r=1'},800);return}
  const d=document.createElement('div');d.className='ini '+(img.dataset.cls||'');d.textContent=img.dataset.ini||'?';img.replaceWith(d)}
const ph=(p,cls)=>{const ini=(p.name||'?').split(' ').map(w=>w[0]).slice(0,2).join('');
  return p.photo?`<img class="${cls||''}" loading="lazy" src="/poster/w185${esc(p.photo)}" alt="" data-ini="${esc(ini)}" data-cls="${esc(cls||'')}" onerror="phErr(this)">`:`<div class="ini ${cls||''}">${esc(ini)}</div>`};
function people(ps){if(!ps||!ps.length)return '';
  return '<div class="ppl">'+ps.map(p=>`<button class="pp" data-person="${p.id}" data-pname="${esc(p.name)}">${ph(p)}<div class="pn">${esc(p.name)}</div><div class="pr">${esc(p.role)}</div></button>`).join('')+'</div>'}
const PV=[];let feedY=0;history.replaceState({pv:0},'');
function pvTop(){return PV[PV.length-1]}
async function openPerson(id,name){
  if(!PV.length){feedY=window.scrollY;document.body.style.overflow='hidden'}
  const back=PV.length?pvTop().name:(BR?'Blackroom':'Витрина');
  const el=document.createElement('div');el.className='pv';el.style.zIndex=15+PV.length;
  el.innerHTML=`<div class="pvh"><div class="pi"><div class="nav"><button data-back>‹ ${esc(back)}</button><button class="x" data-close aria-label="Закрыть">✕</button></div>
    <div class="who"><div class="ini"></div><div><div class="nm">${esc(name)}</div><div class="dp">загружаю…</div></div></div>
    <div class="seg pf"><button data-pf="all" class="on">Все фильмы</button><button data-pf="rel">С раздачами</button></div></div></div>
    <div class="plist"><div class="empty">Загрузка…</div></div>`;
  document.body.appendChild(el);
  const L={id,name,el,rows:[],only:false};PV.push(L);history.pushState({pv:PV.length},'');
  try{const d=await (await fetch('/api/person?id='+id)).json();if(d.error)throw new Error(d.error);
    L.rows=d.rows;L.name=d.name||name;
    el.querySelector('.who').innerHTML=`${ph(d)}<div><div class="nm">${esc(d.name)}</div><div class="dp">${esc(d.dept)}${d.dept?' · ':''}${d.rows.length} работ, с раздачами ${d.rows.filter(r=>r.card).length}</div></div>`;
    renderRows(L)}
  catch(e){el.querySelector('.plist').innerHTML='<div class="empty">Не получилось загрузить: '+esc(e.message)+'</div>'}}
async function openFilm(id,title,back,byKey){
  if(!PV.length){feedY=window.scrollY;document.body.style.overflow='hidden'}
  const el=document.createElement('div');el.className='pv';el.style.zIndex=15+PV.length;
  el.innerHTML=`<div class="pvh"><div class="pi"><div class="nav"><button data-back>‹ ${esc(PV.length?pvTop().name:back)}</button><button class="x" data-close aria-label="Закрыть">✕</button></div></div></div>
    <div class="plist"><div class="empty">Загрузка…</div></div>`;
  document.body.appendChild(el);
  const L={name:title||'Карточка',el,rows:[]};PV.push(L);history.pushState({pv:PV.length},'');
  try{const url=byKey?('/api/card?key='+encodeURIComponent(id)+'&full=1'):('/api/col_card?id='+encodeURIComponent(id));
    const d=await (await fetch(url)).json();
    el.querySelector('.plist').innerHTML=d.error?'<div class="empty">'+esc(d.error)+'</div>':card(d)}
  catch(e){el.querySelector('.plist').innerHTML='<div class="empty">Не получилось загрузить: '+esc(e.message)+'</div>'}}
const LUPA='<svg viewBox="0 0 24 24"><circle cx="10.5" cy="10.5" r="6.5"/><path d="M15.5 15.5 20 20"/></svg>';
function openSearch(prefill){
  if(!PV.length){feedY=window.scrollY;document.body.style.overflow='hidden'}
  const el=document.createElement('div');el.className='pv';el.style.zIndex=15+PV.length;
  el.innerHTML=`<div class="pvh"><div class="pi"><div class="nav"><button data-back>‹ ${BR?'Blackroom':'Витрина'}</button><button class="x" data-close aria-label="Закрыть">✕</button></div>
    <label class="sq">${LUPA}<input type="search" enterkeyhint="search" autocomplete="off" autocorrect="off" spellcheck="false" placeholder="Название — по-русски или по-английски"><span class="jrwait"><span class="dot a pulse"></span>JacRed…</span><button class="clr" aria-label="Очистить">✕</button></label></div></div>
    <div class="plist"><div class="empty">Найдётся всё, что когда-либо было на трекерах в хорошем качестве — и фильмы, и сериалы</div></div>`;
  document.body.appendChild(el);
  const L={name:'Поиск',el,rows:[],search:true};PV.push(L);history.pushState({pv:PV.length},'');
  const inp=el.querySelector('input'),clr=el.querySelector('.clr'),jr=el.querySelector('.jrwait'),out=el.querySelector('.plist');let tm,seq=0;
  const run=async()=>{const q=inp.value.trim(),my=++seq;clr.style.display=q?'block':'none';
    if(q.length<2){jr.classList.remove('on');out.innerHTML='<div class="empty">Найдётся всё, что когда-либо было на трекерах в хорошем качестве — и фильмы, и сериалы</div>';return}
    if(q.length>=3&&!BR)jr.classList.add('on');
    try{const d=await (await fetch('/api/search?q='+encodeURIComponent(q))).json();if(my!==seq)return;jr.classList.remove('on');
      out.innerHTML=d.length?d.map(r=>`<div class="prow has" data-skey="${esc(r.key)}" data-full="1">
        <div class="l1"><span class="yr tn">${r.year||'—'}</span><span class="tt">${esc(r.title)}${r.kind==='serial'?'<span class="hid">сериал</span>':''}${r.hidden?'<span class="hid">скрыт</span>':''}</span><span class="rt tn">${r.rating?'★ '+r.rating.toFixed(1):''}</span></div>
        ${r.orig?`<div class="l2">${esc(r.orig)}</div>`:''}
        <div class="rl">${esc(r.rel)}</div>${r.have&&r.have.length?`<div class="hv">У вас есть: ${esc(r.have.join('; '))}</div>`:''}</div><div class="pcard" hidden></div>`).join('')
        :'<div class="empty">Ничего не нашлось. Попробуйте другое написание или оригинальное название</div>'}
    catch(e){if(my===seq){jr.classList.remove('on');out.innerHTML='<div class="empty">Нет связи с витриной</div>'}}};
  inp.addEventListener('input',()=>{clearTimeout(tm);tm=setTimeout(run,250)});
  inp.addEventListener('keydown',e=>{if(e.key==='Enter'){clearTimeout(tm);run();inp.blur()}});
  clr.onclick=e=>{e.preventDefault();inp.value='';run();inp.focus()};
  out.addEventListener('touchstart',()=>inp.blur(),{passive:true});
  if(prefill){inp.value=prefill;run()}else setTimeout(()=>inp.focus(),50)}
document.getElementById('sbtn').onclick=()=>openSearch('');
function renderRows(L){
  const rows=L.rows.map((r,i)=>[r,i]).filter(([r])=>!L.only||r.card);
  L.el.querySelector('.plist').innerHTML=rows.length?rows.map(([r,i])=>`<div class="prow ${r.card?'has':''}" data-row="${i}">
    <div class="l1"><span class="yr tn">${r.year||'—'}</span><span class="tt">${esc(r.title)}${r.media==='serial'?'<span class="hid">сериал</span>':''}</span><span class="rt tn">${r.rating?'★ '+r.rating.toFixed(1):''}</span></div>
    ${r.role?`<div class="l2">${esc(r.role)}${r.orig?' · '+esc(r.orig):''}</div>`:''}
    ${r.have&&r.have.length?`<div class="hv">У вас есть: ${esc(r.have.join('; '))}</div>`:''}
    ${r.rel?`<div class="rl">${esc(r.rel)}</div>`:''}
    ${r.note?`<div class="nt">${esc(r.note)}</div>`:''}</div><div class="pcard" data-pc="${i}" hidden></div>`).join('')
    :'<div class="empty">Раздач в хорошем качестве пока нет</div>'}
function closeTop(){const L=PV.pop();if(L)L.el.remove();
  if(!PV.length){document.body.style.overflow='';window.scrollTo(0,feedY)}}
window.addEventListener('popstate',e=>{const n=(e.state&&e.state.pv)||0;while(PV.length>n)closeTop()});
const DL_LBL={dl:'Качается',turbo:'⚡ Турбо',done:'Готово',err:'Ошибка / нет сидов',pause:'Пауза',space:'Пауза: место',queue:'В очереди',wait_move:'Ждёт переноса',moving:'Перенос на ПК'};
function epGrid(ep){if(!ep||!ep.total||ep.total>32)return '';
  let h='<div class="epgrid">';for(let i=0;i<ep.total;i++){h+=`<i class="${i<ep.ready?'ok':i===ep.ready?'cur':''}" title="Серия ${i+1}"></i>`}return h+'</div>'}
function card(f){
  const [best,...rest]=f.releases||[];if(!best)return '';
  const sub=[f.orig&&f.orig!==f.name?f.orig:'',f.year||'',f.rating?('★ '+f.rating.toFixed(1)):'',f.directors.length?(((f.kind||S.kind)==='serial'&&S.tab!=='dl'?'автор ':'реж. ')+f.directors.slice(0,2).join(', ')):''].filter(Boolean).join(' · ');
  const dl=f.dl;
  const ccls='card'+(dl?(dl.turbo?' is-turbo':' is-dl'):'');
  const pct=dl?(dl.pct||0):0;
  return `<article class="${ccls}" data-k="${esc(f.key)}">
   <div class="head"><a class="pw" target="_blank" rel="noopener" href="${trailer(f)}">${f.poster?`<img class="pst" loading="lazy" src="${f.poster}" alt="" data-fbname="${esc(f.name)}" data-fbyear="${esc(f.year||'')}" onerror="pstErr(this)">`:`<div class="pst fb">${esc(f.name)}${f.year?`<span>${esc(f.year)}</span>`:''}</div>`}<span class="play">▶</span>${dl?`<div class="pprog ${dl.kind==='done'?'done':dl.kind==='err'?'err':''}"><i style="width:${pct}%"></i></div>`:''}</a>
   <div class="meta"><div class="name">${esc(f.name)}</div>
   ${f.season?`<div class="season">${esc(f.season)}${f.new_season?' <span class="b accent">Новый сезон</span>':''}</div>`:''}
   <div class="sub tn">${esc(sub)}</div>
   ${dl?`<div class="dlrow"><span class="dlchip ${esc(dl.kind||'dl')}">${esc(DL_LBL[dl.kind]||'Статус')}</span>${dl.tot_gb?`<span class="sub tn" style="margin:0">${dl.done?(dl.tot_gb+' ГБ'):(dl.got_gb+' / '+dl.tot_gb+' ГБ')}</span>`:''}</div>
   <div class="dlst tn ${dl.done?'ok':dl.problem?'bad':''}">${esc(dl.state)}</div>
   ${epGrid(dl.ep)}
   ${dl.done?'':`<div class="dlbar ${esc(dl.kind||'dl')}"><i style="width:${pct}%"></i></div>`}
   <div class="dlacts">${dl.can_turbo?`<button class="btn turbo${dl.turbo?' on':''}" data-turbo="${esc(dl.hash)}" data-serial="${dl.serial?1:0}">${dl.turbo?'⚡ Стоп турбо':'⚡ Турбо'}</button>`:''}${dl.problem?`<button class="btn" data-findalt="${esc(f.name)}">↻ Найти замену</button>`:''}${dl.cancel?`<button class="btn cancel" data-cancel="${esc(dl.hash)}" data-cname="${esc(f.name)}" data-cgb="${dl.got_gb||0}">Отменить</button>`:''}</div>
   ${dl.problem?(f.releases.length>1?'<div class="sub">Ниже — только раздачи с не худшим звуком</div>':'<div class="sub">Жду раздающих — замены с худшим звуком не предлагаю</div>'):''}`:''}
   ${f.why.length?`<div class="why">${esc(f.why.slice(0,4).join(' · '))}</div>`:''}
   ${f.have&&f.have.length?`<div class="have">${f.col?'У вас':'У вас есть'}: ${esc(f.have.join('; '))}${f.have_dl?`<div class="sub" style="font-size:11px">${esc(f.have_dl)}</div>`:''}</div>`:''}
   ${f.have_audio?`<div class="hvaud"><div class="hvt">Ваши дорожки</div>${audio(f.have_audio)}${f.have_src?`<div class="hvs">${esc(f.have_src)}</div>`:''}</div>`:''}
   ${f.overview?`<div class="ovw" onclick="this.classList.toggle('full')">${esc(f.overview)}</div>`:''}</div></div>
   ${people(f.people)}
   ${rel(f,best)}
   ${rest.length?`<button class="more" data-more>Ещё ${rest.length} ${rest.length==1?'раздача':rest.length<5?'раздачи':'раздач'}</button><div class="extra">${rest.map(r=>rel(f,r)).join('')}</div>`:''}
  </article>`}
const COL=()=>S.tab==='dl'&&(S.dl==='col'||S.dl==='trash');
const TK=()=>COL()?S.dl:S.tab==='dl'?'dl':S.tab+'|'+S.kind+(S.tab==='snd'?'|'+S.lvl+'|'+S.srt:'');
let POS={};try{POS=JSON.parse(localStorage.getItem('pos')||'{}')}catch(e){}
const DATA={};let curTK=null,restoring=false,spt;
const hdrB=()=>{const h=document.querySelector('header');return h?Math.max(0,h.getBoundingClientRect().bottom):0};
const anchors=()=>document.querySelectorAll('#list > .card[data-k], #list > .prow[data-skey]');
function savePos(){if(PV.length||restoring||!curTK)return;const top=hdrB();let a=null;
  for(const el of anchors()){const r=el.getBoundingClientRect();if(r.bottom>top+4){a={k:el.dataset.k||el.dataset.skey,off:Math.round(r.top-top)};break}}
  POS[curTK]=window.scrollY<5?null:Object.assign({y:Math.round(window.scrollY)},a||{});
  try{localStorage.setItem('pos',JSON.stringify(POS))}catch(e){}}
window.addEventListener('scroll',()=>{clearTimeout(spt);spt=setTimeout(savePos,200)},{passive:true});
function restorePos(){const p=POS[curTK];restoring=true;
  if(!p)window.scrollTo(0,0);
  else{const el=p.k&&[...anchors()].find(e=>(e.dataset.k||e.dataset.skey)===p.k);
    window.scrollTo(0,el?el.getBoundingClientRect().top+window.scrollY-hdrB()-(p.off||0):(p.y||0))}
  setTimeout(()=>{restoring=false},400)}
function filmMatchChip(f){
  if(S.kind==='concert'||FC==='all')return true;
  if(FC==='new')return !(f.have&&f.have.length);
  if(FC==='top')return (f.rating||0)>=7.8;
  const txt=(f.releases||[]).map(r=>(r.badges||[]).map(b=>b[1]).join(' ')).join(' ').toLowerCase();
  if(FC==='dv')return /2160p|4k/.test(txt)&&/dv|hdr/.test(txt);
  if(FC==='remux')return /2160p|4k/.test(txt)&&/remux/.test(txt);
  if(FC==='atmos')return /atmos|dts:x/.test(txt);
  return true}
function sndHTML(d){return d.length?`<div class="sub tn" style="padding:0 4px 6px">${d.length} ${S.kind==='serial'?'сериалов':S.kind==='concert'?'концертов':'фильмов'}</div>`+d.map(r=>`<div class="prow has" data-skey="${esc(r.key)}">
        <div class="l1"><span class="yr tn">${r.year||'—'}</span><span class="tt">${esc(r.title)}</span><span class="rt tn">${r.rating?'★ '+r.rating.toFixed(1):''}</span></div>
        <div class="rl">${esc(r.rel)}</div>${r.have&&r.have.length?`<div class="hv">У вас есть: ${esc(r.have.join('; '))}</div>`:''}</div><div class="pcard" hidden></div>`).join('')
        :'<div class="empty">Ничего не нашлось</div>'}
const gbs=g=>g>=1000?(g/1024).toFixed(1).replace('.',',')+' ТБ':Math.round(g)+' ГБ';
function ssdBlock(){if(BR||!LAST_ST||LAST_ST.ssd_free_gb==null)return '';
  const free=LAST_ST.ssd_free_gb,tot=LAST_ST.ssd_total_gb||1800,used=Math.max(0,tot-free),pct=Math.min(100,Math.round(used*100/tot));
  const cls=free<80?'crit':free<200?'warn':'';
  const col=cls==='crit'?'var(--bad)':cls==='warn'?'var(--acc)':'var(--ok)';
  const trgb=LAST_ST.trash_gb||0;
  const hint=(free<200&&trgb>=5)?`<div class="trhint"><span class="tn">В Корзине лежит ${gbs(trgb)} — можно освободить сразу</span><button data-gotrash="1">В Корзину</button></div>`:'';
  return `<div class="ssdbox"><div class="ssdtop"><b>SSD роутера</b><span class="tn" style="color:${col}">свободно ${gbs(free)} из ${gbs(tot)}</span></div>
    <div class="ssdbar"><i class="${cls}" style="width:${pct}%"></i></div>
    <div class="ssdsub"><span>Автоперенос на ПК: &lt; 200 ГБ → до 300 ГБ</span><span>Днём 08:00–23:00</span></div>${hint}</div>`}
function filmsHTML(d){
  if(S.tab==='dl'){const tr='<a class="trl" href="/transmission/web/">Открыть Transmission ›</a><div class="sub" style="padding:0 4px 6px">Работает дома и с включённым WireGuard, пароль не нужен</div><div id="ssdslot">'+ssdBlock()+'</div>';
    const act=d.filter(x=>!(x.dl&&x.dl.done)),fin=d.filter(x=>x.dl&&x.dl.done);
    const doneBox=fin.length?`<button class="more" id="dldonetog" style="margin-top:8px;border:1px solid var(--line);border-radius:14px;background:var(--card)">Недавно завершено (${fin.length}) ${DL_DONE_OPEN?'▴':'▾'}</button><div class="extra${DL_DONE_OPEN?' open':''}" id="dldonelist" style="margin-top:10px">${fin.map(card).join('')}</div>`:'';
    return tr+(act.length?act.map(card).join(''):'<div class="empty">Активных загрузок нет.</div>')+doneBox}
  const list=d.filter(filmMatchChip);
  return list.length?list.map(card).join(''):(d.length?'<div class="empty">Под выбранный фильтр ничего не подошло.</div>':'<div class="empty">Пока ничего подходящего. Новые раздачи подтягиваются раз в полчаса.</div>')}
function colHTML(d){
  if(S.dl==='trash'){const g=d.trash.reduce((a,t)=>a+(+t.gb||0),0);
    const body=d.trash.length?`<div class="colh"><span>Корзина · ${d.trash.length} · <span class="tn">${gbs(g)}</span></span><button class="btn del" data-cpall="1" data-cg="${gbs(g)}" data-cn="${d.trash.length}">Очистить всё</button></div><div class="sub" style="padding:0 2px 10px">Удалённое лежит здесь на том же диске 7 дней (старые копии после замены — 30), потом удаляется навсегда.</div>`+trashHTML(d):'<div class="empty">Корзина пуста.</div>';
    return body+`<div class="hidbox" id="hidbox"><div class="hh"><div><b style="font-size:14px">Скрытые фильмы и раздачи</b><div class="sub" id="hidcnt">Загружаю…</div></div><button class="btn" id="hidtog" style="flex:none;padding:8px 12px;font-size:13px">${HID_OPEN?'Скрыть':'Показать'}</button></div><div class="hidlist${HID_OPEN?' on':''}" id="hidlist"></div></div>`}
  return colItems(d)}
function trashHTML(d){return d.trash.map(t=>`<div class="crow trash"><div class="ct"><b>${esc(t.title)}</b>${t.year?' <span class="tn">('+t.year+')</span>':''}<div class="sub tn">${esc(t.state)} · ${t.gb} ГБ · ${esc(t.where)}</div>${t.old_label?`<div class="sub">Удалённая: ${esc(t.old_label)}</div>`:''}${t.kept?`<div class="have tn" style="margin-top:3px">✓ На диске осталась: ${esc(t.kept)}</div>`:`<div class="sub" style="color:var(--acc);margin-top:3px">Замены в коллекции нет</div>`}</div><div class="cbtns">${t.can_restore?`<button class="btn" data-crest="${t.id}">${t.replaced?'Вернуть старую':'Вернуть'}</button>`:''}${t.can_purge?`<button class="btn del" data-cpurge="${t.id}" data-ct="${esc(t.title+(t.year?' ('+t.year+')':''))}" data-cg="${t.gb}" data-cw="${esc(t.where)}">Удалить</button>`:''}</div></div>`).join('')}
const dupKey=x=>((x.orig||x.title||'').toLowerCase().replace(/[^a-zа-яё0-9]/g,''))+'|'+(x.year||'');
function colImgErr(img){if(!img.dataset.retried){img.dataset.retried='1';setTimeout(()=>{img.src=img.src.split('?')[0]+'?_r=1'},900);return}img.style.visibility='hidden'}
function colListHTML(d){
  const cnt={};for(const x of d.items){const k=dupKey(x);cnt[k]=(cnt[k]||0)+1}
  const dups=d.items.filter(x=>cnt[dupKey(x)]>1).sort((a,b)=>dupKey(a).localeCompare(dupKey(b))||((+b.gb||0)-(+a.gb||0)));
  const ups=d.items.filter(x=>x.vcls==='up');
  const q=COLQ.trim().toLowerCase();
  const base=COLF==='dup'?dups:COLF==='up'?ups:d.items;
  const list=q?base.filter(x=>(x.title+' '+(x.orig||'')).toLowerCase().includes(q)):base;
  return list.length?list.map(x=>{const isPC=/Компьютер/.test(x.where||'');const ltag=isPC?'ПК':'SSD';
    return `${x.pair&&x.pair_role==='new'?`<div class="pchoice"><b>Две копии «${esc(x.title)}» — какую оставить?</b>${x.pair_days>=14?' <span class="wait">· ждёт решения</span>':''}<div class="sub">Новая скачана рядом: ${esc(x.pair_why)}. Ненужная уйдёт в «Корзину» на 30 дней.</div><div class="pb"><button class="btn" data-cpair="${esc(x.pair)}" data-keep="new">Оставить новую</button><button class="btn" data-cpair="${esc(x.pair)}" data-keep="old">Оставить старую</button><button class="btn" data-cpair="${esc(x.pair)}" data-keep="both">Оставить обе</button></div></div>`:''}<div class="crow${x.pair?' cpair':''}"${x.bkey?` data-cid="${esc(x.id)}" data-ctitle="${esc(x.title)}"`:''}>${x.poster?`<img src="${x.poster}" loading="lazy" alt="" onerror="colImgErr(this)">`:'<div class="np"></div>'}<div class="ct"><b>${esc(x.title)}</b>${x.year?' <span class="tn">('+x.year+')</span>':''}<div class="sub"><span class="loc${isPC?' pc':''}">${ltag}</span>${esc(x.label)}</div><div class="sub tn">${x.gb} ГБ · ${esc(x.where)}${x.dl?' · '+x.dl:''}</div>${x.pair&&!x.vs?`<div class="pwtxt">${x.pair_role==='new'?'Новая копия':'Старая копия'}</div>`:''}${x.vs?`<div class="cbadge ${x.vcls}">${esc(x.vs)}${!x.pair&&x.fresh<=30&&x.vcls!=='ok'&&x.vcls!=='vid'?' · '+(x.fresh?x.fresh+' дн.':'сегодня'):''}${x.after?' · после загрузки':''}${x.bkey?' ›':''}</div>`:''}</div><button class="btn del" data-cdel="${esc(x.id)}" data-ct="${esc(x.title+(x.year?' ('+x.year+')':''))}" data-cg="${x.gb}" data-cw="${esc(x.where)}">Удалить</button></div>`}).join(''):'<div class="empty">Ничего не нашлось.</div>'}
function colItems(d){
  const cnt={};for(const x of d.items){const k=dupKey(x);cnt[k]=(cnt[k]||0)+1}
  const dupFilms=Object.values(cnt).filter(v=>v>1).length;
  const ups=d.items.filter(x=>x.vcls==='up');
  const filt=`<div class="cfilt"><input id="colq" value="${esc(COLQ)}" placeholder="Поиск по коллекции…" autocomplete="off"><div class="seg" style="flex:none"><button class="${COLF==='all'?'on':''}" data-colf="all">Все (${d.items.length})</button><button class="${COLF==='dup'?'on':''}" data-colf="dup">Дубли${dupFilms?' ('+dupFilms+')':''}</button><button class="${COLF==='up'?'on':''}" data-colf="up">Лучше звук${ups.length?' ('+ups.length+')':''}</button></div></div>`;
  return `<div class="colh" style="display:flex;justify-content:space-between;align-items:center;gap:8px"><span>Мои фильмы · ${d.items.length} · <span class="tn">${gbs(d.total_gb)}</span></span><button class="btn" id="colsync" style="padding:4px 10px;font-size:12px;flex:none">⟳ Сверить диски</button></div>`+filt+`<div id="colitems">${colListHTML(d)}</div>`}
function wireCol(){const cq=document.getElementById('colq');if(cq)cq.oninput=e=>{COLQ=e.target.value;const ci=document.getElementById('colitems');if(ci&&DATA[curTK])ci.innerHTML=colListHTML(DATA[curTK].d)};
  const cs=document.getElementById('colsync');if(cs)cs.onclick=async()=>{cs.disabled=true;cs.textContent='Сверяю…';
    try{const r=await fetch('/api/library_sync',{method:'POST',body:'{}'});const d=await r.json();
      if(!d.ok)toast(d.skipped==='moving'?'Идёт перенос — попробуйте позже':'Сверка пропущена: '+(d.skipped||''));
      else{toast('Диски сверены: +'+d.added+' / −'+d.removed+' (всего '+d.total+')');if(d.added||d.removed)load(true)}}
    catch(e){toast('Ошибка сверки: '+e.message)}finally{cs.disabled=false;cs.textContent='⟳ Сверить диски'}};
  const hc=document.getElementById('hidcnt');if(hc)refreshHidden(HID_OPEN)}
async function refreshHidden(loadList){const hc=document.getElementById('hidcnt'),hl=document.getElementById('hidlist'),tg=document.getElementById('hidtog');if(!hc)return;
  try{const n=(await (await fetch('/api/hidden_count')).json()).n;hc.textContent=n?('Скрыто: '+n):'Скрытых позиций нет';
    if(!n){HID_OPEN=false;if(hl){hl.classList.remove('on');hl.innerHTML=''}if(tg){tg.style.display='none';tg.textContent='Показать'}return}
    if(tg){tg.style.display='';tg.textContent=HID_OPEN?'Скрыть':'Показать'}
    if(loadList&&hl){const rows=await (await fetch('/api/hidden')).json();
      const un=rows.filter(x=>(x.film&&x.film.key)||(x.release&&x.release.hash));
      const allBtn=`<button class="btn" id="unhidall" style="width:100%;margin-top:8px;padding:9px;font-size:13px;color:var(--acc)">Вернуть все (${n})</button>`;
      hl.innerHTML=(un.slice(-40).reverse().map(x=>{const nm=(x.film&&x.film.name)||(x.release&&x.release.title)||'Позиция';
        const fk=(x.film&&x.film.key)||'',hx=(x.release&&x.release.hash)||'';
        return `<div class="hrow"><span style="min-width:0;overflow:hidden;text-overflow:ellipsis;white-space:nowrap">${esc(nm)}</span><button class="btn" data-unhide-fk="${esc(fk)}" data-unhide-hx="${esc(hx)}">Вернуть</button></div>`}).join(''))+allBtn;
      const ab=document.getElementById('unhidall');if(ab)ab.onclick=async()=>{const ok=await askDlg('Вернуть всё скрытое?','Отменить возврат всех '+n+' позиций нельзя.',[{label:'Вернуть все',val:'yes',cls:'prim'}]);
        if(ok!=='yes')return;try{const r=await fetch('/api/unhide_all',{method:'POST',body:'{}'});if(!r.ok)throw new Error(r.status);toast('Скрытое возвращено');HID_OPEN=false;load(true)}catch(err){toast('Не получилось: '+err.message)}}}}catch(e){if(hc)hc.textContent='Не удалось загрузить'}}
function renderTopBars(s){const tb=document.getElementById('topbars');if(!tb)return;if(BR||!s){tb.innerHTML='';return}
  let h='';
  if(s.turbo)h+=`<div class="sbar turbo"><div class="si"><span class="stxt"><span class="dot a pulse"></span><span><b>Турборежим активен</b> · ${s.turbo.paused?('на паузе: '+s.turbo.paused):'максимальная скорость'}</span></span><button id="tbstoptop">Стоп</button></div></div>`;
  if(s.playing)h+=`<div class="sbar cine"><div class="si"><span class="stxt"><span class="dot g pulse"></span><span>Zidoo играет: ${esc(s.play_name||'фильм')} · перенос до ${s.play_copy_mb||12} МБ/с</span></span></div></div>`;
  if(s.moving)h+=`<div class="sbar"><div class="si"><span class="stxt"><span class="dot a pulse"></span><span>${esc(s.moving)}</span></span></div></div>`;
  tb.innerHTML=h;
  const sb=document.getElementById('tbstoptop');if(sb)sb.onclick=async()=>{try{const r=await fetch('/api/turbo',{method:'POST',body:JSON.stringify({stop:true})});if(!r.ok)throw new Error(r.status);toast('Турборежим выключен');load(true)}catch(err){toast('Ошибка: '+err.message)}}}
let LOADING=0;
async function load(force){
  const L=document.getElementById('list');
  if(!force&&LOADING&&Date.now()-LOADING<60000&&curTK===TK())return;
  LOADING=Date.now();
  try{await load1(L)}finally{LOADING=0}}
async function load1(L){
  if(curTK)savePos();
  const tk=TK(),first=curTK!==tk;curTK=tk;
  if(S.tab!=='snd'&&S.tab!=='dl')NEWTAB=S.tab;
  document.getElementById('kindrow').style.display=S.tab==='dl'?'none':'';
  document.getElementById('sndrow').style.display=S.tab==='snd'?'':'none';
  document.getElementById('tabs').style.display=S.tab==='snd'?'none':'';
  document.getElementById('srt').style.display=S.tab==='snd'?'':'none';
  document.getElementById('fchips').style.display=(S.tab!=='snd'&&S.tab!=='dl'&&S.kind!=='concert')?'':'none';
  document.querySelectorAll('#kseg button').forEach(b=>b.classList.toggle('on',b.dataset.k===S.kind));
  document.getElementById('htitle').textContent=TITLES[NAV()];
  document.querySelectorAll('#bnav button').forEach(x=>x.classList.toggle('on',x.dataset.nav===NAV()));
  const html=COL()?colHTML:S.tab==='snd'?sndHTML:filmsHTML;
  if(first){if(DATA[tk]){L.innerHTML=html(DATA[tk].d);wireCol();restorePos()}else{L.innerHTML='<div class="skel-card"><div class="sk" style="width:94px;height:141px;flex:none"></div><div style="flex:1;padding-top:6px"><div class="sk" style="height:18px;width:72%;margin-bottom:10px"></div><div class="sk" style="height:12px;width:50%;margin-bottom:12px"></div><div class="sk" style="height:12px;width:92%;margin-bottom:6px"></div><div class="sk" style="height:12px;width:84%"></div></div></div>';window.scrollTo(0,0)}}
  const ac=new AbortController(),tmo=setTimeout(()=>ac.abort(),45000);
  try{const r=await fetch(COL()?'/api/collection':S.tab==='snd'?`/api/sound?level=${S.lvl}&sort=${S.srt}&kind=${S.kind}`:`/api/films?tab=${S.tab}&kind=${S.kind}`,{signal:ac.signal});
    const txt=await r.text();clearTimeout(tmo);if(curTK!==tk)return;
    const open=L.querySelector('.pcard:not([hidden]), .extra.open:not(#dldonelist)');
    if(!DATA[tk]||DATA[tk].t!==txt){if(DATA[tk]&&open){DATA[tk]={t:txt,d:JSON.parse(txt)};return status()}
      if(!first||DATA[tk])savePos();
      DATA[tk]={t:txt,d:JSON.parse(txt)};L.innerHTML=html(DATA[tk].d);wireCol();restorePos()}
  }catch(e){clearTimeout(tmo);if(!DATA[tk]&&curTK===tk)L.innerHTML='<div class="empty">'+(e.name==='AbortError'?'Витрина долго не отвечает — повторю через 20 секунд':'Нет связи с витриной')+'</div>'}
  status()}
async function status(){try{const s=await (await fetch('/api/status')).json();LAST_ST=s;
  const up=s.syncing?'обновляю…':s.last_sync?('обн. '+new Date(s.last_sync*1000).toLocaleTimeString('ru',{hour:'2-digit',minute:'2-digit'})):'';
  const el=document.getElementById('st');
  el.innerHTML=s.last_error?'<span style="color:var(--bad)">⚠ ошибка</span>':esc(up);
  el.title=[up,s.moving,s.last_error].filter(Boolean).join(' · ');
  const sp=document.getElementById('ssdpill');
  if(!BR&&sp&&s.ssd_free_gb!=null){sp.style.display='';sp.textContent='SSD '+gbs(s.ssd_free_gb);
    sp.className='pill tn '+(s.ssd_free_gb<200?'warn':'ok')}
  renderTopBars(s);
  const sl=document.getElementById('ssdslot');if(sl)sl.innerHTML=ssdBlock();
  const dc=document.getElementById('dlcnt');if(dc&&s.dl_active!==undefined){dc.textContent=s.dl_active||'';dc.classList.toggle('warn',!!s.dl_err)}}catch(e){}}
document.addEventListener('click',async e=>{
  const t=e.target;
  if(t.id==='dldonetog'){DL_DONE_OPEN=!DL_DONE_OPEN;const l=document.getElementById('dldonelist');if(l)l.classList.toggle('open',DL_DONE_OPEN);t.textContent=t.textContent.replace(/[▾▴]/,DL_DONE_OPEN?'▴':'▾');return}
  if(t.id==='hidtog'){HID_OPEN=!HID_OPEN;document.getElementById('hidlist').classList.toggle('on',HID_OPEN);t.textContent=HID_OPEN?'Скрыть':'Показать';if(HID_OPEN)refreshHidden(true);return}
  if(t.dataset.gotrash){go('trash');return}
  if(t.dataset.gocol){go('col');return}
  if(t.dataset.findalt){openSearch(t.dataset.findalt);return}
  if(t.dataset.share){const entry=CARD_IDX[t.dataset.share];if(entry)openShare(entry.f,entry.r);return}
  if(t.dataset.unhideFk!==undefined||t.dataset.unhideHx!==undefined){
    t.disabled=true;try{const r=await fetch('/api/unhide',{method:'POST',body:JSON.stringify({film_key:t.dataset.unhideFk||'',hash:t.dataset.unhideHx||''})});if(!r.ok)throw new Error(r.status);toast('Возвращено');refreshHidden(true)}catch(err){t.disabled=false;toast('Ошибка: '+err.message)}return}
  if(t.dataset.turbo){const isOn=t.classList.contains('on'),h=t.dataset.turbo,isSer=t.dataset.serial==='1';
    if(isOn){t.disabled=true;try{const r=await fetch('/api/turbo',{method:'POST',body:JSON.stringify({stop:true})});if(!r.ok)throw new Error(r.status);toast('Турборежим выключен');load(true)}catch(err){t.disabled=false;toast('Ошибка: '+err.message)}return}
    let mode='one';
    if(isSer){mode=await askDlg('⚡ Турборежим для сериала','Остальные загрузки временно встанут на паузу до завершения.',[{label:'Строго по 1 серии (быстрее смотреть)',val:'one',cls:'prim'},{label:'Весь сериал',val:'all'}]);if(!mode)return}
    t.disabled=true;
    const goTurbo=async(force)=>{const r=await fetch('/api/turbo',{method:'POST',body:JSON.stringify({hash:h,mode,force})});const d=await r.json();
      if(r.status===409&&d.confirm_zidoo){const ok=await askDlg('На Zidoo идёт фильм','Снятие лимита скорости может вызвать рывки при просмотре. Всё равно включить турбо?',[{label:'Всё равно включить',val:'yes',cls:'prim'}]);if(ok==='yes')return goTurbo(true);return false}
      if(!r.ok)throw new Error(d.error||r.status);return d};
    try{const d=await goTurbo(false);if(d){toast('⚡ Турбо включён — после 100% всё вернётся само');load(true)}else t.disabled=false}
    catch(err){t.disabled=false;toast('Не получилось: '+err.message)}return}
  const pb=t.closest&&t.closest('[data-person]');
  if(pb){e.preventDefault();openPerson(pb.dataset.person,pb.dataset.pname);return}
  if(t.dataset.back!==undefined){history.back();return}
  if(t.dataset.close!==undefined){history.go(-PV.length);return}
  if(t.dataset.pf){const L=pvTop();L.only=t.dataset.pf==='rel';t.parentNode.querySelectorAll('button').forEach(b=>b.classList.toggle('on',b===t));renderRows(L);return}
  const cr=t.closest&&t.closest('[data-cid]');
  if(cr&&!t.closest('button')){openFilm(cr.dataset.cid,cr.dataset.ctitle,'Коллекция');return}
  const sr=t.closest&&t.closest('[data-skey]');
  if(sr){const box=sr.nextElementSibling;if(!box.innerHTML){box.hidden=false;box.innerHTML='<div class="empty">Загрузка…</div>';
      try{const r=await fetch('/api/card?key='+encodeURIComponent(sr.dataset.skey)+(sr.dataset.full?'&full=1':''));const d=await r.json();
        box.innerHTML=d.error?'<div class="empty">'+esc(d.error)+'</div>':card(d)}
      catch(err){box.innerHTML='<div class="empty">Не удалось загрузить: '+esc(err.message)+'</div>'}return}
    box.hidden=!box.hidden;return}
  const pr=t.closest&&t.closest('.prow.has');
  if(pr&&!t.closest('.pcard')){const L=pvTop(),i=pr.dataset.row,box=L.el.querySelector(`[data-pc="${i}"]`);
    if(!box.innerHTML)box.innerHTML=card(L.rows[i].card);box.hidden=!box.hidden;return}
  if(t.dataset.more!==undefined){const x=t.nextElementSibling;t._l=t._l||t.textContent;x.classList.toggle('open');t.textContent=x.classList.contains('open')?'Свернуть':t._l;return}
  if(t.dataset.mag!==undefined){const ok=t.dataset.mag&&await copyText(t.dataset.mag);
    toast(ok?'Ссылка скопирована — вставьте её в торрент-программу':'Не получилось скопировать');return}
  if(t.dataset.dl){if(t.classList.contains('done'))return;const repl=t.dataset.repl;
    if(repl){let p;t.disabled=true;
      try{const r=await fetch('/api/replace_plan?hash='+encodeURIComponent(t.dataset.dl)+'&col='+encodeURIComponent(t.dataset.col||''));p=await r.json();if(!r.ok)throw new Error(p.error||r.status)}
      catch(err){t.disabled=false;toast('Не получилось: '+err.message);return}
      t.disabled=false;
      const ttl=p.mode==='replace'?'Заменить вашу копию?':'Скачать рядом со старой?';
      const msg=p.mode==='replace'
        ?'Сейчас: '+repl+'\n\nПочему замена: '+p.why+'.\nСтарая копия уйдёт в «Корзину» на 30 дней.\nНочью (23:00–08:00) компьютер не включается.'
        :'Сейчас: '+repl+'\n\nПочему рядом: '+p.why+'.\nВ «Коллекции» будут обе копии — выберете сами.\nНочью (23:00–08:00) компьютер не включается.';
      const ok=await askDlg(ttl,msg,[{label:p.mode==='replace'?'Заменить':'Скачать рядом',val:'yes',cls:'prim'}]);if(ok!=='yes')return}
    t.disabled=true;t.textContent='Отправляю…';
    try{const r=await fetch('/api/download',{method:'POST',body:JSON.stringify({hash:t.dataset.dl,replace:!!repl,col:t.dataset.col||''})});const d=await r.json();
      if(!r.ok)throw new Error(d.error||r.status);t.classList.add('done');t.textContent='В загрузках ✓';toast(d.duplicate?'Эта раздача уже была в Transmission':'Добавлено во вкладку «Загрузки»');
      const c=t.closest('.card');if(!t.closest('.pv'))setTimeout(()=>{if(S.tab==='dl')load(true);else if(c)c.remove()},1400)}
    catch(err){t.disabled=false;t.textContent=repl?'Заменить':'Скачать';toast('Не получилось: '+err.message)}return}
  if(t.dataset.colf){COLF=t.dataset.colf;if(DATA[curTK]){document.getElementById('list').innerHTML=colHTML(DATA[curTK].d);wireCol()}return}
  if(t.dataset.cdel){const ok=await askDlg('Убрать в корзину?','«'+t.dataset.ct+'» · '+t.dataset.cg+' ГБ · '+t.dataset.cw+'\nЧерез 7 дней удалится навсегда. До этого можно вернуть.',[{label:'Убрать в корзину',val:'yes',cls:'danger'}]);if(ok!=='yes')return;
    t.disabled=true;t.textContent='Удаляю…';
    try{const r=await fetch('/api/col_delete',{method:'POST',body:JSON.stringify({id:t.dataset.cdel})});const d=await r.json();
      if(!r.ok)throw new Error(d.error||r.status);const tid=d.id;
      toast('Убрано в корзину',async()=>{try{const rr=await fetch('/api/col_restore',{method:'POST',body:JSON.stringify({id:tid})});if(!rr.ok)throw new Error(rr.status);toast('Восстановлено');load(true)}catch(err){toast('Не получилось вернуть: '+err.message)}});load(true)}
    catch(err){t.disabled=false;t.textContent='Удалить';toast('Не получилось: '+err.message)}return}
  if(t.dataset.cpair){const k=t.dataset.keep,w={new:'Старая уйдёт в «Корзину» на 30 дней.',old:'Новая уйдёт в «Корзину» на 30 дней.',both:'Обе копии останутся, ничего не удалится.'}[k];
    const lbl={new:'Оставить новую',old:'Оставить старую',both:'Оставить обе'}[k];
    const ok=await askDlg(lbl+'?',w,[{label:lbl,val:'yes',cls:'prim'}]);if(ok!=='yes')return;t.disabled=true;
    try{const r=await fetch('/api/col_pair',{method:'POST',body:JSON.stringify({pair:t.dataset.cpair,keep:k})});const d=await r.json();
      if(!r.ok)throw new Error(d.error||r.status);toast(k==='both'?'Оставлены обе':'Готово, ненужная — в «Корзине»');load(true)}
    catch(err){t.disabled=false;toast('Не получилось: '+err.message)}return}
  if(t.dataset.cpall){const ok=await askDlg('Очистить всю корзину?','Удалятся '+t.dataset.cn+' поз. · освободится '+t.dataset.cg+' навсегда.',[{label:'Очистить ('+t.dataset.cg+')',val:'yes',cls:'danger'}]);if(ok!=='yes')return;
    t.disabled=true;t.textContent='Удаляю…';
    try{const r=await fetch('/api/col_purge_all',{method:'POST',body:'{}'});const d=await r.json();
      if(!r.ok)throw new Error(d.error||r.status);toast('Удаляю навсегда — несколько минут');load(true)}
    catch(err){t.disabled=false;t.textContent='Очистить всё';toast('Не получилось: '+err.message)}return}
  if(t.dataset.cpurge){const ok=await askDlg('Удалить навсегда?','«'+t.dataset.ct+'» · освободится '+t.dataset.cg+' ГБ ('+t.dataset.cw+').\nОтменить будет нельзя.',[{label:'Удалить навсегда',val:'yes',cls:'danger'}]);if(ok!=='yes')return;
    t.disabled=true;t.textContent='Удаляю…';
    try{const r=await fetch('/api/col_purge',{method:'POST',body:JSON.stringify({id:t.dataset.cpurge})});const d=await r.json();
      if(!r.ok)throw new Error(d.error||r.status);toast('Удаляю навсегда');load(true)}
    catch(err){t.disabled=false;t.textContent='Удалить';toast('Не получилось: '+err.message)}return}
  if(t.dataset.crest){t.disabled=true;t.textContent='Возвращаю…';
    try{const r=await fetch('/api/col_restore',{method:'POST',body:JSON.stringify({id:t.dataset.crest})});const d=await r.json();
      if(!r.ok)throw new Error(d.error||r.status);toast('Фильм вернётся на место');load(true)}
    catch(err){t.disabled=false;t.textContent='Вернуть';toast('Не получилось: '+err.message)}return}
  if(t.dataset.cancel){const gb=+(t.dataset.cgb||0);
    const ch=await askDlg('Отменить загрузку?','«'+(t.dataset.cname||'')+'»'+(gb?(' · скачано '+gb+' ГБ'):'')+'.\nВаши фильмы в медиатеке не тронутся.',[
      {label:'Удалить из Transmission и с диска'+(gb?(' (+'+gb+' ГБ)'):''),val:'rm',cls:'danger'},
      {label:'Только убрать из очереди (файлы оставить)',val:'keep'}]);
    if(!ch)return;
    t.disabled=true;t.textContent='Отменяю…';
    try{const r=await fetch('/api/cancel',{method:'POST',body:JSON.stringify({hash:t.dataset.cancel,keep_files:ch==='keep'})});const d=await r.json();
      if(!r.ok)throw new Error(d.error||r.status);toast(ch==='keep'?'Убрано из очереди':'Загрузка отменена');const c=t.closest('.card');if(c)c.remove();status()}
    catch(err){t.disabled=false;t.textContent='Отменить';toast('Не получилось: '+err.message)}return}
  if(t.dataset.hide){pend={hash:t.dataset.hide,film:t.dataset.film,el:t.closest('.card'),rel:t.closest('.rel')};
    document.getElementById('hideFilm').textContent=pend.film.includes('#')?'Скрыть этот сезон':'Скрыть фильм совсем';
    document.getElementById('sheet').classList.add('on')}});
async function hide(body,el){document.getElementById('sheet').classList.remove('on');
  const box=el&&el.closest('.pcard'),row=box&&box.previousElementSibling&&box.previousElementSibling.dataset.skey?box.previousElementSibling:null;
  try{const r=await fetch('/api/hide',{method:'POST',body:JSON.stringify(body)});if(!r.ok){const d=await r.json().catch(()=>({}));throw new Error(d.error||r.status)}}
  catch(err){toast('Не получилось скрыть: '+err.message);return}
  if(el)el.remove();
  toast('Скрыто',async()=>{try{const rr=await fetch('/api/unhide',{method:'POST',body:JSON.stringify({film_key:body.film?body.film.split('#')[0]:'',hash:body.hash||''})});if(!rr.ok)throw new Error(rr.status);toast('Возвращено');load(true)}catch(err){toast('Не получилось вернуть: '+err.message)}});
  if(!row)return;
  if(body.film){row.remove();box.remove();return}
  try{const d=await (await fetch('/api/card?key='+encodeURIComponent(row.dataset.skey)+(row.dataset.full?'&full=1':''))).json();
    if(d.error){row.remove();box.remove()}else box.innerHTML=card(d)}catch(e){}}
document.getElementById('hideFilm').onclick=()=>hide({film:pend.film,hash:pend.hash},pend.el);
document.getElementById('hideRel').onclick=()=>{const card=pend.el,relEl=pend.rel;hide({hash:pend.hash},relEl);
  setTimeout(()=>{if(!card.querySelector('.rel'))card.remove()},50)};
document.getElementById('cancel').onclick=()=>document.getElementById('sheet').classList.remove('on');
document.getElementById('sheet').onclick=e=>{if(e.target.id==='sheet')e.target.classList.remove('on')};
document.addEventListener('keydown',e=>{if(e.key!=='Escape')return;
  if(document.getElementById('dlg').classList.contains('on')){closeDlg();return}
  if(document.getElementById('sheet').classList.contains('on')){document.getElementById('sheet').classList.remove('on');return}
  if(PV.length)history.back()});
document.addEventListener('visibilitychange',()=>{if(!document.hidden&&!PV.length)load()});
if(location.hash.startsWith('#f=')){try{const fk=decodeURIComponent(location.hash.slice(3)).split('#')[0];history.replaceState(null,'','/');if(fk)setTimeout(()=>openFilm(fk,'Карточка',BR?'Blackroom':'Витрина',true),200)}catch(e){history.replaceState(null,'','/')}}
load();setInterval(status,20000);setInterval(()=>{if(S.tab==='dl'&&!COL()&&!document.hidden)load()},15000);
</script></body></html>"""


def on_stop(sig, frame):
    """Дополнение останавливают посреди копирования — раздачи с паузы снять сразу, не дожидаясь нового запуска."""
    log("Витрина останавливается (сигнал %s)" % sig)
    try:
        turbo_stop("остановка Витрины", run_ep=False)
    except Exception as e:
        log("турбо: остановить при остановке не вышло:", e)
    try:
        tr_resume()
    except Exception as e:
        log("Transmission: снять паузу при остановке не вышло:", e)
    os._exit(0)


PAGE_BR = (PAGE.replace("const BR=0;", "const BR=1;", 1)
           .replace("<title>Витрина</title>", "<title>Витрина Blackroom</title>", 1)
           .replace('content="Витрина">', 'content="Blackroom">', 1)
           .replace('<h1 id="htitle">Витрина</h1>', '<h1 id="htitle">Новинки</h1><span class="brpill">Blackroom</span>', 1)
           .replace('<button data-nav="dl"><i>⬇️</i><b id="dlcnt"></b>Загрузки</button><button data-nav="col"><i>🎞</i>Коллекция</button><button data-nav="trash"><i>🗑</i>Корзина</button>', "", 1)
           .replace('<button class="chip" data-fc="new">Нет у меня</button>', '', 1)
           .replace('<meta charset="utf-8">', '<meta charset="utf-8">\n<meta name="robots" content="noindex,nofollow">', 1))
MANIFEST_BR = json.dumps(dict(json.loads(MANIFEST), name="Витрина Blackroom", short_name="Blackroom"))


def recalc_rusatmos_ranks():
    """Разовый пересчёт (v4): сброс ложных концертов (драмы/мелодрамы без «музыка») и пересчёт rv/ra/score/why
    для всех раздач с ffprobe (TrueHD 7.1 без Atmos -> 3, новые фильтры DVO/AVO, латинские RUS-теги)."""
    if state_get("audio_recalc_v4"):
        return
    fixed_c = 0
    with LOCK, db() as c:
        bad_c = c.execute("SELECT key, genres FROM films WHERE kind='concert'").fetchall()
        for f in bad_c:
            gl = (f["genres"] or "").lower()
            if gl and "музык" not in gl and any(g in gl for g in ("мелодрам", "драм", "комед", "триллер", "боевик")):
                c.execute("UPDATE films SET kind='movie' WHERE key=?", (f["key"],))
                fixed_c += 1
    if fixed_c:
        load_concert_keys()
        log("исправление концертов (v4): переведено в фильмы %d" % fixed_c)
    n = 0
    with LOCK, db() as c:
        rows = c.execute(
            "SELECT hash, film_key, title, voices, quality, videotype, size, ffprobe, rv, ra, score, why "
            "FROM releases WHERE length(ffprobe) > 2"
        ).fetchall()
        for r in rows:
            t = {"title": r["title"], "voices": json.loads(r["voices"] or "[]"),
                 "quality": r["quality"], "videotype": r["videotype"], "size": r["size"],
                 "concert": r["film_key"] in CONCERT_KEYS}
            fl = classify(t, json.loads(r["ffprobe"] or "[]"))
            v, a = rank_tf(t, fl)
            sc, why = release_score(t, fl)
            why_j = json.dumps(why, ensure_ascii=False)
            if v != (r["rv"] or 0) or a != (r["ra"] or 0) or sc != (r["score"] or 0) or why_j != (r["why"] or "[]"):
                c.execute("UPDATE releases SET rv=?, ra=?, score=?, why=? WHERE hash=?", (v, a, sc, why_j, r["hash"]))
                n += 1
        c.execute("INSERT OR REPLACE INTO state(k,v) VALUES('audio_recalc_v4','1')")
    if n or fixed_c:
        log("пересчёт звука (v4): обновлено %d раздач, концертов исправлено %d" % (n, fixed_c))


def serial_clean_v1():
    """Разовая очистка сериалов (v1):
    1) kind='serial' + tmdb_kind='movie' без сезонов -> movie;
    2) разделение смешанных карточек (сезоны + несезонные фильмы) на сериал и '<key>:movie';
    3) проставление seasons='[1]' для односезонников с сериями без номера сезона."""
    if state_get("serial_clean_v1"):
        return
    moved_movies = split_films = fixed_s1 = 0
    now = time.time()
    with LOCK, db() as c:
        for f in c.execute("SELECT key FROM films WHERE kind='serial' AND tmdb_kind='movie'").fetchall():
            has_s = c.execute(
                "SELECT 1 FROM releases WHERE film_key=? AND seasons IS NOT NULL AND seasons!='[]' LIMIT 1",
                (f["key"],),
            ).fetchone()
            if not has_s:
                c.execute("UPDATE films SET kind='movie' WHERE key=?", (f["key"],))
                moved_movies += 1
        for f in c.execute("SELECT key, name, orig FROM films WHERE kind='serial'").fetchall():
            has_s = c.execute(
                "SELECT 1 FROM releases WHERE film_key=? AND seasons IS NOT NULL AND seasons!='[]' LIMIT 1",
                (f["key"],),
            ).fetchone()
            if not has_s:
                continue
            nos = c.execute(
                "SELECT hash, year FROM releases WHERE film_key=? AND (seasons IS NULL OR seasons='[]') "
                "AND (episodes IS NULL OR episodes='null')",
                (f["key"],),
            ).fetchall()
            if not nos:
                continue
            yrs = [r["year"] for r in nos if r["year"]]
            new_key = f["key"] + ":movie"
            c.execute(
                """INSERT INTO films(key,kind,name,orig,year,first_seen,tmdb_done)
                   VALUES(?,?,?,?,?,?,0) ON CONFLICT(key) DO NOTHING""",
                (new_key, "movie", f["name"], f["orig"], min(yrs) if yrs else 0, now),
            )
            for r in nos:
                c.execute("UPDATE releases SET film_key=? WHERE hash=?", (new_key, r["hash"]))
            split_films += 1
        fixed_s1 = c.execute(
            """UPDATE releases SET seasons='[1]'
               WHERE (seasons IS NULL OR seasons='[]') AND episodes IS NOT NULL AND episodes!='null'
                 AND film_key IN (SELECT key FROM films WHERE kind='serial')"""
        ).rowcount
        c.execute("INSERT OR REPLACE INTO state(k,v) VALUES('serial_clean_v1','1')")
    if moved_movies or split_films or fixed_s1:
        log("очистка сериалов (v1): в фильмы %d, разделено карточек %d, проставлен 1 сезон %d" % (
            moved_movies, split_films, fixed_s1))


def main_blackroom():
    init_db()
    load_concert_keys()
    recalc_rusatmos_ranks()
    serial_clean_v1()
    log("Витрина Blackroom: только просмотр, данные присылает домашняя Витрина; TMDB %s" %
        ("ключ есть" if OPT["tmdb_api_key"] else "БЕЗ КЛЮЧА"))
    threading.Thread(target=fv_warm, daemon=True).start()
    ThreadingHTTPServer((os.environ.get("VITRINA_HOST", "127.0.0.1"), PORT), H).serve_forever()


def main():
    if BLACKROOM:
        return main_blackroom()
    import signal
    signal.signal(signal.SIGTERM, on_stop)
    init_db()
    load_concert_keys()
    recalc_rusatmos_ranks()
    serial_clean_v1()
    lib_clean_mismatch_v1()
    log("Витрина: JacRed %s, Transmission %s, TMDB %s" % (
        OPT["jacred_url"], OPT["transmission_url"], "ключ есть" if OPT["tmdb_api_key"] else "БЕЗ КЛЮЧА"))
    threading.Thread(target=worker, daemon=True).start()
    threading.Thread(target=episodes_worker, daemon=True).start()
    threading.Thread(target=replace_worker, daemon=True).start()
    threading.Thread(target=tr_cache_worker, daemon=True).start()
    threading.Thread(target=fv_warm, daemon=True).start()
    threading.Thread(target=br_push_worker, daemon=True).start()
    ThreadingHTTPServer(("0.0.0.0", PORT), H).serve_forever()


if __name__ == "__main__":
    main()
