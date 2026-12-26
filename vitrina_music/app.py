#!/usr/bin/env python3
# Витрина Музыка: концерты и альбомы с хорошим звуком (Atmos, DTS-HD MA, TrueHD, многоканальный, Hi-Res)
# с Rutracker через Jackett, обложки и фото артистов — Deezer, скачивание — Transmission на роутере.
import base64, gzip, json, math, os, re, sqlite3, struct, threading, time, traceback, zlib
import urllib.error, urllib.parse, urllib.request
import xml.etree.ElementTree as ET
from email.utils import parsedate_to_datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

DATA = os.environ.get("VM_DATA", "/data")
OPT_PATH = os.path.join(DATA, "options.json")
DB_PATH = os.path.join(DATA, "music.db")
PORT = int(os.environ.get("VM_PORT", "8098"))

DEFAULTS = {
    "jackett_url": "http://192.168.1.117:9118",
    "jackett_api_key": "",
    "jackett_indexers": ["kinozal-magnet"],
    "transmission_url": "http://192.168.1.1:8090/transmission/rpc",
    "transmission_user": "vitrina",
    "transmission_password": "",
    "poll_minutes": 30,
    "artists_hours": 6,
    "artists": [],
    "genres": [],
    # вкус: что не показывать (кроме «моих» и keep_artists)
    "hide_genres": ["metal", "hard rock", "heavy", "thrash", "death", "doom", "grindcore", "metalcore", "deathcore", "djent", "sludge",
                    "stoner", "hardcore", "eurodance", "euro disco", "euro-disco", "eurodisco", "italo disco", "italo-disco", "europop",
                    "euro pop", "hi-nrg", "disco", "метал", "хард-рок", "хеви", "евродиско", "диско"],
    "hide_foreign_genres": ["rap", "hip-hop", "hip hop", "trap", "drill", "grime", "gangsta", "рэп", "хип-хоп"],
    "hide_artists": ["Modern Talking", "Ace of Base", "C.C. Catch", "Bad Boys Blue", "Blue System", "Dieter Bohlen", "Boney M.",
                     "Army of Lovers", "Dr. Alban", "E-Type", "Haddaway", "Captain Jack", "La Bouche", "Real McCoy", "Snap!",
                     "2 Unlimited", "Culture Beat", "Scooter", "Sandra", "Joy", "London Boys", "Arabesque", "Fancy", "Savage",
                     "Den Harrow", "Secret Service", "Eruption", "Baccara", "Silent Circle", "Twenty 4 Seven", "Corona", "Alexia"],
    "keep_artists": ["Metallica"],
    # страна аккаунта Apple Music (каталоги разные: в «ru» нет многих западных лейблов)
    "apple_country": "us",
}


def load_opts():
    o = dict(DEFAULTS)
    try:
        with open(OPT_PATH, encoding="utf-8") as f:
            o.update({k: v for k, v in json.load(f).items() if v is not None})
    except FileNotFoundError:
        pass
    o["jackett_url"] = o["jackett_url"].rstrip("/")
    return o


OPT = load_opts()
STATUS = {"last_sync": None, "syncing": "", "last_error": None}
LOCK = threading.Lock()
NOW = time.time


def log(*a):
    print(time.strftime("%Y-%m-%d %H:%M:%S"), *a, flush=True)


# ---------------------------------------------------------------- база
def db():
    c = sqlite3.connect(DB_PATH, timeout=30, check_same_thread=False)
    c.row_factory = sqlite3.Row
    return c


def init_db():
    os.makedirs(DATA, exist_ok=True)
    with db() as c:
        c.executescript("""
        CREATE TABLE IF NOT EXISTS rel(
          tid TEXT PRIMARY KEY, title TEXT, cat INT, kind TEXT, artist TEXT, akey TEXT, album TEXT,
          year INT, genre TEXT, src TEXT, res TEXT, hdr TEXT, snd TEXT, rank INT, sure INT, snd_text TEXT,
          size REAL, seeders INT, grabs INT, pub REAL, link TEXT, url TEXT, first_seen REAL, seen REAL,
          hidden INT DEFAULT 0, downloaded REAL, dl_hash TEXT, cover TEXT);
        CREATE INDEX IF NOT EXISTS rel_pub ON rel(pub);
        CREATE INDEX IF NOT EXISTS rel_akey ON rel(akey);
        CREATE TABLE IF NOT EXISTS artists(akey TEXT PRIMARY KEY, name TEXT, fav INT DEFAULT 0, blocked INT DEFAULT 0,
          photo TEXT, fans INT, checked REAL, searched REAL);
        CREATE TABLE IF NOT EXISTS state(k TEXT PRIMARY KEY, v TEXT);
        CREATE TABLE IF NOT EXISTS am_artist(akey TEXT PRIMARY KEY, name TEXT, amid INT, checked REAL);
        CREATE TABLE IF NOT EXISTS rel_am(tid TEXT PRIMARY KEY, am_id INT, checked REAL);
        CREATE TABLE IF NOT EXISTS am(id INT PRIMARY KEY, akey TEXT, artist TEXT, title TEXT, year INT, released TEXT,
          url TEXT, cover TEXT, genre TEXT, tracks INT, atmos INT, hires INT, lossless INT, checked REAL, first_seen REAL);
        CREATE INDEX IF NOT EXISTS am_akey ON am(akey);
        """)
        for sql in ("ALTER TABLE rel ADD COLUMN info TEXT", "ALTER TABLE artists ADD COLUMN ru INT",
                    "ALTER TABLE artists ADD COLUMN wiki TEXT", "ALTER TABLE artists ADD COLUMN wiki_ts REAL",
                    "ALTER TABLE artists ADD COLUMN about TEXT", "ALTER TABLE artists ADD COLUMN about_ts REAL"):
            try:
                c.execute(sql)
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
UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0 Safari/537.36"


def http_get(url, timeout=120, headers=None):
    h = {"User-Agent": UA, "Accept-Encoding": "gzip"}
    h.update(headers or {})
    with urllib.request.urlopen(urllib.request.Request(url, headers=h), timeout=timeout) as r:
        raw = r.read()
        if r.headers.get("Content-Encoding") == "gzip":
            raw = gzip.decompress(raw)
    return raw


def http_json(url, data=None, headers=None, timeout=60, auth=None):
    h = {"User-Agent": UA, "Accept": "application/json"}
    h.update(headers or {})
    body = None
    if data is not None:
        body = json.dumps(data).encode()
        h["Content-Type"] = "application/json"
    if auth:
        h["Authorization"] = "Basic " + base64.b64encode(("%s:%s" % auth).encode()).decode()
    with urllib.request.urlopen(urllib.request.Request(url, data=body, headers=h), timeout=timeout) as r:
        return json.loads(r.read().decode("utf-8"))


# ---------------------------------------------------------------- Rutracker через Jackett
TZ = "{http://torznab.com/schemas/2015/feed}"
CONCERTS_HD = [1812, 655, 1777, 2530, 2529, 1781, 2508, 2426, 2351, 1340, 2306, 1795, 2271, 1913]
CONCERTS_UHD = [1784]
ATMOS = [1163]
MCH = [1759, 1927, 1170, 1852]          # многоканальная музыка, SACD, DVD-Audio (по найденным раздачам)
NOT_MUSIC = {185, 809}                  # звуковые дорожки к фильмам
# саундтреки без потерь и Hi-Res: зарубежные фильмы, сериалы, отечественные, аниме, игры, мультфильмы, оцифровки
OST_LOSSLESS = [786, 1631, 691, 1388, 784, 715, 1625]
OST_FORUMS = set(OST_LOSSLESS) | {1397}
OST_GENRE_RX = re.compile(r"soundtrack|саундтрек|\bscore\b|\bost\b|movies?\b|\bfilm|кино|игров|game music|video game", re.I)
OST_TITLE_RX = re.compile(r"soundtrack|саундтрек|\bOST\b|original (?:motion picture|score|series|television)|music from the (?:motion picture|film|movie)|"
                          r"музыка (?:из|к) (?:кино)?фильм|музыка из сериала", re.I)


def is_ost(r):
    """Саундтрек: раздел трекера, жанр или название раздачи."""
    return r["cat"] in OST_FORUMS or bool(OST_GENRE_RX.search(r["genre"] or "")) or \
        bool(OST_TITLE_RX.search((r["title"] or "") + " " + (r["album"] or "")))


HIRES = [1164, 1884, 1885, 2513, 1755, 1757, 1890, 1396, 2302, 2346, 2303, 2345, 1893, 1397, 2512]
JAZZ_SOUL = {2302, 2346, 2303}
MUSIC_ANY = "3000,3010,3020,3040"
# разделы трекера с пометкой «Отечественная / Советская / России и СССР / Шансон» и «Зарубежная / Иностранная»
RU_FORUMS = {9, 81, 106, 208, 239, 281, 402, 424, 425, 441, 469, 475, 539, 667, 691, 722, 752, 812, 920, 941, 988, 1121, 1122, 1173, 1215, 1217, 1220, 1221, 1282, 1334, 1335, 1361, 1468, 1486, 1586, 1613, 1634, 1635, 1666, 1758, 1772, 1791, 1792, 1900, 2008, 2043, 2045, 2269, 2271, 2295, 2296, 2297, 2298, 2343, 2401, 2426, 2435, 2436, 2453, 2461, 2495, 2511}
FOREIGN_FORUMS = {7, 101, 119, 166, 189, 209, 313, 399, 428, 429, 431, 446, 484, 489, 499, 521, 525, 731, 785, 786, 877, 909, 930, 986, 1038, 1039, 1172, 1247, 1248, 1264, 1274, 1330, 1331, 1340, 1362, 1444, 1457, 1665, 1698, 1714, 1715, 1716, 1732, 1756, 1783, 1788, 1789, 1790, 1795, 1799, 2041, 2042, 2080, 2183, 2258, 2267, 2268, 2286, 2287, 2288, 2289, 2351, 2362, 2365, 2366, 2378, 2379, 2388, 2413, 2465, 2497, 2508, 2540}      # вся музыка и музыкальное видео (без аудиокниг)


def _map_cats(idx, cats):
    """Перевод категорий/форумов RuTracker в категории выбранного индексатора Jackett."""
    if idx == "rutracker":
        return cats if isinstance(cats, str) else ",".join(str(100000 + c) for c in cats)
    if isinstance(cats, str):
        return cats
    if idx == "rutracker-ru":
        if any(c in CONCERTS_HD + CONCERTS_UHD for c in cats):
            return "101183"
        return "3040"
    if any(c in CONCERTS_HD + CONCERTS_UHD for c in cats):
        return "3020"
    return "3000,3010,3040"


def jackett(q, cats):
    """Поиск по одному или нескольким индексаторам Jackett (OPT['jackett_indexers']).
    Ошибку одного индексатора логируем, не прерывая остальные; исключение — только если упали все."""
    if not OPT["jackett_api_key"]:
        raise RuntimeError("не задан ключ Jackett")
    indexers = [str(x).strip() for x in (OPT.get("jackett_indexers") or ["rutracker-ru"]) if str(x).strip()]
    if not indexers:
        indexers = ["all"]
    out = []
    last_err = None
    ok_any = False
    for idx in indexers:
        cat = _map_cats(idx, cats)
        u = "%s/api/v2.0/indexers/%s/results/torznab/api?" % (OPT["jackett_url"], urllib.parse.quote(idx)) + urllib.parse.urlencode(
            {"apikey": OPT["jackett_api_key"], "t": "search", "q": q, "cat": cat})
        try:
            root = ET.fromstring(http_get(u, timeout=180))
            ok_any = True
        except Exception as e:
            last_err = e
            log("Jackett[%s] «%s»: %s" % (idx, q, e))
            continue
        for it in root.iter("item"):
            a = {x.get("name"): x.get("value") for x in it.findall(TZ + "attr")}
            cats_ = [int(x.text) for x in it.findall("category") if (x.text or "").isdigit()]
            try:
                pub = parsedate_to_datetime(it.findtext("pubDate")).timestamp()
            except Exception:
                pub = NOW()
            out.append({"title": it.findtext("title") or "", "url": it.findtext("comments") or it.findtext("guid") or "",
                        "link": it.findtext("link") or "", "size": int(it.findtext("size") or 0),
                        "seeders": int(a.get("seeders") or 0), "grabs": int(it.findtext("grabs") or a.get("grabs") or 0),
                        "pub": pub, "cats": cats_, "indexer": idx})
    if not ok_any and last_err is not None:
        raise last_err
    return out


# ---------------------------------------------------------------- разбор названия
SND_RANK = {"atmos_hd": 6, "hdma": 5, "atmos_dd": 4, "mch": 3, "hires": 3, "lossless": 2, "lossy": 1}
SND_PTS = {"atmos_hd": 50, "hdma": 40, "atmos_dd": 30, "mch": 14, "hires": 16, "lossless": 8, "lossy": 0}
FILTERS = {   # фильтры звука на странице
    "atmos": ("atmos_hd", "atmos_dd"),
    "atmos_hd": ("atmos_hd",),
    "hd": ("atmos_hd", "hdma"),
    "mch": ("atmos_hd", "hdma", "atmos_dd", "mch"),
    "hires": ("hires",),
    "good": ("atmos_hd", "hdma", "atmos_dd", "mch", "hires", "lossless"),
    "ost": ("atmos_hd", "hdma", "atmos_dd", "mch", "hires", "lossless"),   # саундтреки в хорошем звуке
}
SRC_RE = [("UHD Blu-ray", r"uhd\s*blu-?ray|uhd\s*bd"), ("BDRemux", r"bd-?remux|remux"), ("Blu-ray", r"blu-?ray|\bbd(?:-?50|-?25|-?66|-?100)?\b|\bbdmv\b"),
          ("BDRip", r"bd-?rip"), ("WEB-DL", r"web-?dl|webrip|\bweb\b"), ("HDTV", r"hdtv|\bdvb|iptv|satrip|hdtvrip"),
          ("DVD", r"\bdvd(?:-?9|-?5|rip)?\b"), ("Master", r"\bmaster\b"), ("VHS", r"vhs|tvrip")]
RES_RE = r"\b(2160p|4k|1080[pi]|720p|576[pi]?|480[pi]?)\b"


def norm(s):
    s = (s or "").lower().replace("ё", "е").replace("&", " and ")
    s = re.sub(r"[^\w]+", " ", s)
    s = re.sub(r"^the ", "", s.strip())
    return re.sub(r"\s+", " ", s).strip()


def first_year(s):
    m = re.search(r"\b(19[3-9]\d|20[0-4]\d)\b", s or "")
    return int(m.group(1)) if m else None


CONCERT_SEP = re.compile(r"\s[-–—]\s|\s★\s|:\s")


def concert_head(head):
    """«Queen: Hungarian Rhapsody - Live…», «Hugh Laurie ★ Live…», «Jeff Beck - Live…» -> (артист, название)."""
    head = head.replace("\u200e", "").replace("\u200f", "").strip()
    for m in CONCERT_SEP.finditer(head):
        a = head[:m.start()].strip(" .")
        if m.group(0).startswith(":") and (len(a.split()) > 6 or "(" in a or "/" in a or "." in a):
            continue
        if a:
            return a, head[m.end():].strip()
    return "", head


_FAVS = {"t": 0, "v": {}}


def FAVS_CACHE():
    if NOW() - _FAVS["t"] > 300:
        try:
            _FAVS.update(t=NOW(), v=fav_keys())
        except Exception:
            pass
    return _FAVS["v"]


def parse(it):
    """Название раздачи -> артист, альбом, год, жанр, источник, разрешение, класс звука и подпись к нему."""
    t = re.sub(r"\s+-\s+RUSSIAN\s*$", "", it["title"], flags=re.I).strip()
    cats = it["cats"]
    low = t.lower()
    forum = next((c - 100000 for c in cats if c > 100000), 0)
    concert = 3020 in cats or 101183 in cats or forum in CONCERTS_HD + CONCERTS_UHD
    r = {"title": t, "cat": forum, "kind": "concert" if concert else "music", "artist": "", "album": "",
         "year": None, "genre": "", "src": "", "res": "", "hdr": ""}
    if concert:
        m = None
        for m_ in re.finditer(r"\[([^\[\]]*)\]", t):
            if first_year(m_.group(1)):
                m = m_
        head = t[:m.start()] if m else t
        br = m.group(1) if m else ""
        parts = [p.strip() for p in br.split(",")]
        r["year"] = first_year(br) or first_year(t)
        gen = [p for p in parts if p and not first_year(p) and not re.search(RES_RE, p, re.I)
               and not any(re.search(rx, p, re.I) for _, rx in SRC_RE) and not re.search(r"hdr|dolby vision|\bdv\b|sdr|\d{2,}\s*fps", p, re.I)]
        r["genre"] = ", ".join(gen[:3])
        r["artist"], r["album"] = concert_head(head)
        for name, rx in SRC_RE:
            if re.search(rx, low):
                r["src"] = name
                break
        mr = re.search(RES_RE, low)
        if mr:
            r["res"] = "2160p" if mr.group(1) == "4k" else mr.group(1)
        if re.search(r"dolby vision|\bdv\b", low):
            r["hdr"] = "DV"
        elif "hdr" in low:
            r["hdr"] = "HDR"
    else:
        s = t.strip()
        tags, gen = [], []
        while True:
            m = re.match(r"\s*(\(([^()]*)\)|\[([^\[\]]*)\])", s)
            if not m:
                break
            (gen if m.group(2) is not None else tags).append(m.group(2) if m.group(2) is not None else m.group(3))
            s = s[m.end():]
        r["tags"] = tags
        s = s.strip(" -")
        main, fmt = s, ""
        mf = re.search(r",\s*((?:flac|wavpack|alac|ape|wav|dsd|dsf|dff|sacd|iso|mp3|aac|m4a|mka|mkv|mp4|ogg|opus|tta|mlp|thd|dts|ac3|eac3)\b.*)$", s, re.I)
        if mf:
            main, fmt = s[:mf.start()], mf.group(1)
        my = re.search(r"\s[-–]\s*((?:19|20)\d\d)(?:\s*[-–]\s*(?:19|20)?\d\d)?\b(.*)$", main)
        if my:
            r["year"] = int(my.group(1))
            rest = my.group(2)
            main = main[:my.start()]
            g2 = re.findall(r"\(([^()]*)\)", rest)
            gen += [g for g in g2 if not re.search(r"re-?release|remaster|\d{4}", g, re.I)]
        else:
            r["year"] = first_year(main)
        if " - " in main:
            a, _, b = main.partition(" - ")
            r["artist"], r["album"] = a.strip(), b.strip(" -")
        else:
            r["album"] = main.strip()
        r["genre"] = ", ".join(g for g in gen if g and len(g) < 60)[:80]
        r["fmt"] = fmt
        if re.search(r"\[br\]|blu-?ray", low):
            r["src"] = "Blu-ray"
        elif re.search(r"\[tr\d+\]|\[web\]|digital release", low):
            r["src"] = "стриминг"
        elif re.search(r"sacd", low):
            r["src"] = "SACD"
        elif re.search(r"dvd-?a(udio)?\b|\[advd\]|\bdvda\b", low):
            r["src"] = "DVD-Audio"
        elif re.search(r"\[lp\]|vinyl|винил", low):
            r["src"] = "винил"
        elif re.search(r"\[cd\]|\bcd\b", low):
            r["src"] = "CD"
    r["artist"] = re.sub(r"\s+", " ", r["artist"]).strip()
    r["akey"] = norm(re.split(r"\s+(?:feat\.?|ft\.|featuring|with|и|&|,|/)\s+|,\s*|\s+/\s+", r["artist"])[0]) if r["artist"] else ""
    # «The World of Hans Zimmer», «Queen + Adam Lambert», «Hugh Laurie ★ …» — к «моему» артисту, если его имя внутри
    if r["kind"] == "concert":
        whole = " %s " % norm(r["artist"] or r["album"])
        for k in FAVS_CACHE():
            if k and k != r["akey"] and " %s " % k in whole:
                r["akey"] = k
                r["artist"] = r["artist"] or FAVS_CACHE()[k]
                break
    r.update(sound(r, low, forum))
    return r


def sound(r, low, forum):
    """Класс звука. sure=1 — кодек прямо назван в названии, 0 — угадан по источнику."""
    expl = []
    for name, rx in [("DTS:X", r"dts[:\- ]?x\b"), ("TrueHD", r"true-?hd"), ("Atmos", r"atmos"), ("DTS-HD MA", r"dts-?hd(?:\s*ma|\s*master)?"),
                     ("LPCM", r"\bl?pcm\b"), ("MLP", r"\bmlp\b"), ("DD+", r"\bdd\+|e-?ac-?3|\bddp\b|dolby digital plus"), ("SACD", r"\bsacd\b"),
                     ("DVD-Audio", r"dvd-?a(?:udio)?\b|\[advd\]|\bdvda\b"), ("DSD", r"\bds[df]\b|\bdsd\d*\b"), ("Auro-3D", r"auro-?3d"), ("5.1", r"\b[4-9][\. ][0-4]\b|multi-?ch|\bmch\b|многоканал|quadr|квадро|\[trm\d*\]")]:
        if re.search(rx, low):
            expl.append(name)
    mch = "5.1" in expl
    hi = re.search(r"\[(?:trm?)?(?:24|32)\]|\[(?:24|32)/\d+|24[/ ]?(?:bit|бит)|\[24/\d+|24/(?:44|48|88|96|176|192|352)|\bhi-?res|\[\d+\]\[of\]|\b(?:96|192|176|352)\s*khz", low) \
        or (forum in HIRES and r["kind"] == "music")
    lossless = re.search(r"\[trm?\d+\]|flac|wavpack|\balac\b|\bape\b|\bwav\b|lossless|\btta\b|\[tr16\]|\[16/", low)
    lossy = re.search(r"\bmp3\b|\baac\b|\bogg\b|\bopus\b|kbps|кбит", low)
    sure, txt = 1, ""
    if "DTS:X" in expl:
        snd, txt = "atmos_hd", "DTS:X"
    elif "Auro-3D" in expl:
        snd, txt = "atmos_hd", "Auro-3D (объёмный, без потерь)"
    elif "Atmos" in expl and ("TrueHD" in expl or "MLP" in expl):
        snd, txt = "atmos_hd", "Dolby Atmos · TrueHD"
    elif "Atmos" in expl and "DD+" in expl:
        snd, txt = "atmos_dd", "Dolby Atmos · DD+ (сжатый)"
    elif forum in ATMOS or "Atmos" in expl:
        if r["src"] == "Blu-ray" or r["kind"] == "concert" and r["src"] in ("Blu-ray", "UHD Blu-ray", "BDRemux"):
            snd, txt, sure = "atmos_hd", "Dolby Atmos · с Blu-ray (TrueHD)", 0
        elif r["kind"] == "music" and r["src"] == "стриминг":
            snd, txt, sure = "atmos_dd", "Dolby Atmos · из стриминга (DD+, сжатый)", 0
        else:
            snd, txt, sure = "atmos_dd", "Dolby Atmos (вид дорожки — в описании)", 0
    elif any(x in expl for x in ("TrueHD", "DTS-HD MA", "LPCM", "MLP")):
        snd = "hdma"
        txt = " / ".join(x for x in ("TrueHD", "DTS-HD MA", "LPCM", "MLP") if x in expl) + (" 5.1+" if mch else "")
    elif any(x in expl for x in ("SACD", "DVD-Audio", "DSD")) and mch:
        snd, txt = "hdma", " · ".join(x for x in ("SACD", "DVD-Audio", "DSD") if x in expl) + " · многоканальный"
    elif r["kind"] == "concert":
        sure = 0
        if r["src"] in ("Blu-ray", "UHD Blu-ray", "BDRemux"):
            snd = "hdma"
            txt = "Без потерь 5.1 (с Blu-ray: обычно DTS-HD MA / LPCM" + ("; на 4K-дисках часто Atmos)" if r["res"] == "2160p" else ")")
        elif r["src"] in ("BDRip", "DVD") or mch:
            snd, txt = "mch", "Многоканальный сжатый (обычно DD / DTS 5.1)"
        else:
            snd, txt = "lossy", "Обычный звук (ТВ / веб: AAC или AC3)"
    elif mch and (lossless or "SACD" in expl or "DSD" in expl or r["src"] == "Blu-ray"):
        snd, txt = "hdma", "Многоканальный без потерь"
    elif mch:
        snd, txt, sure = "mch", "Многоканальный", 1
    elif lossy and not lossless:
        snd, txt = "lossy", "Сжатый (MP3 / AAC)"
    elif hi:
        m = re.search(r"(24|32)\s*/\s*(\d{2,3})|\[tr(24)\]\[(\d{2,3})\]", low)
        bits, khz = ((m.group(1) or m.group(3)), (m.group(2) or m.group(4))) if m else ("24", "")
        snd, txt = "hires", "Hi-Res стерео %s бит" % bits + ("/%s кГц" % khz if khz else "")
    elif "SACD" in expl or "DSD" in expl:
        snd, txt = "hires", "Hi-Res стерео (SACD / DSD)"
    elif lossless:
        snd, txt = "lossless", "Без потерь, стерео (CD-качество)"
    else:
        snd, txt, sure = "lossy", "Звук не указан", 0
    return {"snd": snd, "rank": SND_RANK[snd], "sure": sure, "snd_text": txt}


def store(items):
    """Записать найденные раздачи (новые — добавить, старые — обновить сиды/скачивания)."""
    now = NOW()
    n = 0
    with LOCK, db() as c:
        for it in items:
            cats_ = it.get("cats") or []
            ok_cat = any(3000 <= x < 3100 and x != 3030 for x in cats_) or (101183 in cats_)
            if not ok_cat and not cats_:
                ok_cat = bool(re.search(r"\b(?:flac|sacd|dsd|dvd-?a|hi-?res|truehd|dts-?hd|atmos|lpcm|concert|live)\b", it["title"], re.I))
            if not it["url"] or not ok_cat:
                continue
            if 101183 in cats_ and (it.get("size") or 0) and it["size"] < 500 * 1024 * 1024 \
                    and not re.search(r"concert|концерт|\blive\b|tour", it["title"], re.I):
                continue
            if any(x - 100000 in NOT_MUSIC for x in cats_) or re.search(r"RUS\(|\bMVO\b|\bAVO\b|дубляж|кар[ао]оке|karaoke|минусовк", it["title"], re.I):
                continue
            m = re.search(r"(?:t=|id=)(\d+)", it["url"])
            raw_id = m.group(1) if m else it["url"]
            idx = it.get("indexer") or "rutracker"
            tid = raw_id if idx == "rutracker" else "%s:%s" % (idx, raw_id)
            p = parse(it)
            old = c.execute("SELECT tid FROM rel WHERE tid=?", (tid,)).fetchone()
            if old:
                c.execute("UPDATE rel SET title=?, seeders=?, grabs=?, size=?, link=?, seen=?, pub=?, artist=?, akey=?, album=?, "
                          "year=?, genre=?, src=?, res=?, hdr=?, snd=?, rank=?, sure=?, snd_text=? WHERE tid=?",
                          (it["title"], it["seeders"], it["grabs"], it["size"], it["link"], now, it["pub"], p["artist"], p["akey"],
                           p["album"], p["year"], p["genre"], p["src"], p["res"], p["hdr"], p["snd"], p["rank"], p["sure"],
                           p["snd_text"], tid))
                continue
            c.execute("""INSERT INTO rel(tid,title,cat,kind,artist,akey,album,year,genre,src,res,hdr,snd,rank,sure,snd_text,
                         size,seeders,grabs,pub,link,url,first_seen,seen) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                      (tid, it["title"], p["cat"], p["kind"], p["artist"], p["akey"], p["album"], p["year"], p["genre"],
                       p["src"], p["res"], p["hdr"], p["snd"], p["rank"], p["sure"], p["snd_text"], it["size"],
                       it["seeders"], it["grabs"], it["pub"], it["link"], it["url"], now, now))
            n += 1
            if p["akey"]:
                c.execute("INSERT OR IGNORE INTO artists(akey,name) VALUES(?,?)", (p["akey"], p["artist"].split(",")[0][:80]))
    return n


def reparse_all():
    """После улучшения разбора — пересчитать сохранённые раздачи."""
    with db() as c:
        rows = c.execute("SELECT tid,title,cat,kind FROM rel").fetchall()
    with LOCK, db() as c:
        for r in rows:
            if re.search(r"кар[ао]оке|karaoke", r["title"], re.I):
                c.execute("DELETE FROM rel WHERE tid=?", (r["tid"],))
                continue
            cats = [3020 if r["kind"] == "concert" else 3000, 100000 + (r["cat"] or 0)]
            p = parse({"title": r["title"], "cats": cats})
            c.execute("UPDATE rel SET artist=?,akey=?,album=?,year=?,genre=?,src=?,res=?,hdr=?,snd=?,rank=?,sure=?,snd_text=? WHERE tid=?",
                      (p["artist"], p["akey"], p["album"], p["year"], p["genre"], p["src"], p["res"], p["hdr"],
                       p["snd"], p["rank"], p["sure"], p["snd_text"], r["tid"]))
            if p["akey"]:
                c.execute("INSERT OR IGNORE INTO artists(akey,name) VALUES(?,?)", (p["akey"], p["artist"].split(",")[0][:80]))


# ---------------------------------------------------------------- сбор
PARSER_VER = "6"
FEEDS = [("", CONCERTS_UHD), ("", CONCERTS_HD), ("Blu-ray", CONCERTS_HD), ("", ATMOS)] + [("", [c]) for c in MCH + HIRES] + \
        [("", OST_LOSSLESS)] + [(q, MUSIC_ANY) for q in ("Atmos", "TrueHD", "DTS-HD", "DTS:X", "SACD", "DVD-Audio", "Multichannel", "5.1", "Blu-ray Audio", "LPCM")]


KINOZAL_FEEDS = [
    ("Atmos", "3000,3020,3040"), ("SACD", "3000,3040"), ("Hi-Res", "3000,3010,3040"),
    ("DVD-Audio", "3000,3010,3040"), ("FLAC", "3000,3010,3040"),
    ("24-bit", "3000,3010,3040"), ("DTS-HD", "3000,3020,3040"),
    ("Concert", "3000,3020"), ("Live", "3000,3020"),
]
RUTRACKER_RU_FEEDS = [
    ("", "3040"), ("", "101183"), ("FLAC", "3040"), ("24-bit", "3040"),
    ("Hi-Res", "3040"), ("SACD", "3040"), ("DVD-Audio", "3040"),
    ("DTS-HD", "3000,3040"), ("Atmos", MUSIC_ANY), ("TrueHD", MUSIC_ANY),
]
GENERIC_FEEDS = [
    ("", "3040"), ("FLAC", "3040"), ("24-bit", "3040"), ("Hi-Res", "3040"),
    ("SACD", "3040"), ("DVD-Audio", "3040"), ("DTS-HD", "3000,3040"),
    ("Atmos", MUSIC_ANY), ("TrueHD", MUSIC_ANY), ("DTS:X", MUSIC_ANY),
    ("Blu-ray Audio", MUSIC_ANY), ("LPCM", MUSIC_ANY),
]


def active_feeds():
    indexers = [str(x).strip() for x in (OPT.get("jackett_indexers") or ["kinozal-magnet"]) if str(x).strip()]
    if "rutracker" in indexers:
        return FEEDS, True
    if indexers in (["kinozal-magnet"], ["kinozal"]):
        return KINOZAL_FEEDS, False
    if indexers == ["rutracker-ru"]:
        return RUTRACKER_RU_FEEDS, False
    extra = [("", "101183")] if "rutracker-ru" in indexers else [("", "3020"), ("Blu-ray", "3020"), ("2160p", "3020")]
    return GENERIC_FEEDS + extra, False


def backfill_queries():
    out = []
    for y in range(2026, 2009, -1):
        out += [(str(y), ATMOS), ("%d Blu-ray" % y, CONCERTS_HD + CONCERTS_UHD), ("%d 2160p" % y, CONCERTS_UHD)]
    return out


def run_queries(qs, label):
    added = ok_n = 0
    last_err = None
    for i, (q, cats) in enumerate(qs):
        STATUS["syncing"] = "%s %d/%d" % (label, i + 1, len(qs))
        try:
            added += store(jackett(q, cats))
            ok_n += 1
        except Exception as e:
            last_err = e
            log("запрос «%s» не прошёл: %s" % (q, e))
            time.sleep(5)
        time.sleep(2)
    if ok_n == 0 and last_err is not None:
        STATUS["last_error"] = "Jackett: %s" % last_err
    elif ok_n > 0:
        STATUS["last_error"] = None
    return added


def favorites():
    with db() as c:
        return [dict(r) for r in c.execute("SELECT * FROM artists WHERE fav=1 ORDER BY name")]


def search_artist(a):
    qs = [(a["name"], MUSIC_ANY)]
    if re.search(r"[a-z]", a["name"], re.I):
        qs += [(a["name"] + " Atmos", MUSIC_ANY), (a["name"] + " Blu-ray", MUSIC_ANY), (a["name"] + " 2160p", MUSIC_ANY)]
    n = run_queries(qs, a["name"])
    with LOCK, db() as c:
        c.execute("UPDATE artists SET searched=? WHERE akey=?", (NOW(), a["akey"]))
    return n


def seed_favorites():
    """Любимые из настроек дополнения — в список (снять звезду можно на странице, из настроек не вернётся сама)."""
    seeded = set(json.loads(state_get("seeded", "[]")))
    with LOCK, db() as c:
        for name in OPT["artists"]:
            k = norm(name)
            if not k or k in seeded:
                continue
            c.execute("INSERT OR IGNORE INTO artists(akey,name) VALUES(?,?)", (k, name))
            c.execute("UPDATE artists SET fav=1, name=? WHERE akey=?", (name, k))
            seeded.add(k)
    state_set("seeded", json.dumps(sorted(seeded), ensure_ascii=False))


def worker():
    while True:
        t0 = NOW()
        try:
            if state_get("parser") != PARSER_VER:
                reparse_all()
                state_set("parser", PARSER_VER)
            feeds, use_rt_backfill = active_feeds()
            n = run_queries(feeds, "свежие")
            if use_rt_backfill and not state_get("backfilled"):
                n += run_queries(backfill_queries(), "история")
                state_set("backfilled", "1")
            for a in favorites():
                if NOW() - (a["searched"] or 0) > OPT["artists_hours"] * 3600:
                    n += search_artist(a)
            STATUS["last_sync"] = NOW()
            STATUS["last_error"] = None
            photos()
            log("сбор: новых раздач %d за %.0f с" % (n, NOW() - t0))
        except Exception as e:
            STATUS["last_error"] = str(e)
            log("сбор упал:", traceback.format_exc())
        STATUS["syncing"] = ""
        time.sleep(max(60, OPT["poll_minutes"] * 60 - (NOW() - t0)))


# ---------------------------------------------------------------- Deezer: фото артистов и обложки
DZ_LOCK = threading.Lock()


def deezer(path, q):
    with DZ_LOCK:
        time.sleep(0.15)
        try:
            return http_json("https://api.deezer.com/%s?%s" % (path, urllib.parse.urlencode({"q": q, "limit": 3})), timeout=15).get("data") or []
        except Exception as e:
            log("Deezer:", e)
            return None             # сбой сети — не запоминаем «фото нет»


def artist_photo(akey, name):
    with db() as c:
        a = c.execute("SELECT photo, checked FROM artists WHERE akey=?", (akey,)).fetchone()
    if a and a["checked"]:
        return a["photo"] or ""
    photo, fans = "", None
    found = deezer("search/artist", name)
    if found is None:
        return ""
    for d in found:
        if norm(d.get("name")) == akey or len(name) > 6 and akey in norm(d.get("name")):
            if "/artist//" not in (d.get("picture_medium") or "/artist//"):
                photo, fans = d.get("picture_medium") or "", d.get("nb_fan")
            break
    with LOCK, db() as c:
        c.execute("INSERT OR IGNORE INTO artists(akey,name) VALUES(?,?)", (akey, name))
        c.execute("UPDATE artists SET photo=?, fans=?, checked=? WHERE akey=?", (photo, fans, NOW(), akey))
    return photo


def photos():
    """Фото для «моих» и самых частых артистов — чтобы вкладка «Артисты» открывалась с лицами."""
    v = artists_view()
    for a in v["fav"] + v["top"]:
        if not a["photo"]:
            STATUS["syncing"] = "фото артистов"
            artist_photo(a["akey"], a["name"])


def clean_album(s):
    s = re.sub(r"\([^()]*\)|\[[^\[\]]*\]", " ", s or "")
    s = s.split(" / ")[0]
    return re.sub(r"\s+", " ", s).strip(" -")


def cover_for(tid):
    with db() as c:
        r = c.execute("SELECT * FROM rel WHERE tid=?", (tid,)).fetchone()
    if not r:
        return ""
    if r["cover"] is not None:
        return r["cover"]
    url = ""
    if r["kind"] == "music" and r["artist"]:
        alb = norm(clean_album(r["album"]))
        found = deezer("search/album", "%s %s" % (r["artist"], clean_album(r["album"])))
        if found is None:
            return ""
        for d in found:
            if norm((d.get("artist") or {}).get("name")) == r["akey"] and (alb[:12] in norm(d.get("title")) or norm(d.get("title"))[:12] in alb):
                url = d.get("cover_medium") or ""
                break
    if not url and r["akey"]:
        url = artist_photo(r["akey"], r["artist"].split(",")[0])
    with LOCK, db() as c:
        c.execute("UPDATE rel SET cover=? WHERE tid=?", (url, tid))
    return url


# ---------------------------------------------------------------- Transmission
SID = {"v": ""}


def transmission(method, args):
    auth = (OPT["transmission_user"], OPT["transmission_password"]) if OPT["transmission_password"] else None
    for _ in range(2):
        try:
            return http_json(OPT["transmission_url"], {"method": method, "arguments": args},
                             headers={"X-Transmission-Session-Id": SID["v"]}, timeout=30, auth=auth)
        except urllib.error.HTTPError as e:
            if e.code == 409:
                SID["v"] = e.headers.get("X-Transmission-Session-Id", "")
                continue
            if e.code == 401:
                raise RuntimeError("Transmission не принял логин или пароль")
            raise
    raise RuntimeError("Transmission не выдал ключ сессии")


# ---------------------------------------------------------------- «Подробнее»: состав раздачи из торрент-файла
def bdecode(b, i=0):
    c = b[i:i + 1]
    if c == b"i":
        j = b.index(b"e", i)
        return int(b[i + 1:j]), j + 1
    if c in (b"l", b"d"):
        i += 1
        out = [] if c == b"l" else {}
        while b[i:i + 1] != b"e":
            k, i = bdecode(b, i)
            if c == b"l":
                out.append(k)
            else:
                v, i = bdecode(b, i)
                out[k] = v
        return out, i + 1
    j = b.index(b":", i)
    n = int(b[i:j])
    return b[j + 1:j + 1 + n], j + 1 + n


AUD_EXT = {"flac", "wav", "dsf", "dff", "m4a", "alac", "ape", "wv", "mka", "mp3", "aac", "ogg", "opus", "thd", "mlp", "dts", "ac3", "eac3", "aiff", "aif", "tta"}
VID_EXT = {"mkv", "m2ts", "mp4", "ts", "vob", "avi", "mov"}
IMG_EXT = {"jpg", "jpeg", "png", "tif", "tiff", "bmp", "webp", "pdf"}


def files_summary(files):
    """Что внутри раздачи — простыми словами."""
    total = sum(f[1] for f in files)
    names = [f[0] for f in files]
    ext = lambda n: n.rsplit(".", 1)[-1].lower() if "." in n.rsplit("/", 1)[-1] else ""
    out = []
    disc = any("BDMV/" in n or n.startswith("BDMV") for n in names)
    if disc:
        m2 = sorted((f for f in files if ext(f[0]) == "m2ts"), key=lambda f: -f[1])
        out.append("Диск Blu-ray целиком — Zidoo играет его как диск, с меню")
        if m2:
            out.append("Основная запись: %s" % human_size(m2[0][1]))
            extra = [f for f in m2[1:] if f[1] > 50 * 2**20]
            if extra:
                out.append("Дополнительные материалы: %d (%s)" % (len(extra), human_size(sum(f[1] for f in extra))))
    isos = [f for f in files if ext(f[0]) == "iso"]
    if isos:
        out.append("Образ диска .iso (%s)" % ", ".join(human_size(f[1]) for f in isos[:4]) + " — Zidoo открывает напрямую")
    vids = [f for f in files if ext(f[0]) in VID_EXT and "BDMV/" not in f[0]]
    if vids:
        e = sorted({ext(f[0]).upper() for f in vids})
        out.append("%d видеофайл%s %s" % (len(vids), "" if len(vids) == 1 else "а" if len(vids) < 5 else "ов", "/".join(e)))
    auds = [f for f in files if ext(f[0]) in AUD_EXT]
    if auds:
        e = sorted({ext(f[0]).upper() for f in auds})
        out.append("%d трек%s %s" % (len(auds), "" if len(auds) % 10 == 1 and len(auds) != 11 else "а" if 2 <= len(auds) % 10 <= 4 and not 12 <= len(auds) <= 14 else "ов", "/".join(e)))
    imgs = [f for f in files if ext(f[0]) in IMG_EXT]
    if imgs:
        out.append("обложки и сканы: %d" % len(imgs))
    if any(ext(n) in ("txt", "log", "nfo") and re.search(r"mediainfo|log", n, re.I) for n in names):
        out.append("внутри есть отчёт о качестве (MediaInfo / лог)")
    # список для «показать файлы»: треки и видео по порядку, без служебных файлов диска
    show = [f for f in files if ext(f[0]) in AUD_EXT | VID_EXT | {"iso"} and "BDMV/" not in f[0]]
    show.sort(key=lambda f: f[0].lower())
    nice = lambda n: re.sub(r"\.[A-Za-z0-9]{2,4}$", "", n.rsplit("/", 1)[-1])
    # одна строка «что это» простыми словами
    w = []
    if disc:
        w.append("Диск Blu-ray с меню")
    elif isos:
        w.append("Образ диска")
    elif vids:
        w.append("Видео одним файлом" if len(vids) == 1 else "Видео: %d файл%s" % (len(vids), "а" if len(vids) < 5 else "ов"))
    if auds and not disc:
        n = len(auds)
        w.append("%d трек%s" % (n, "" if n % 10 == 1 and n % 100 != 11 else "а" if 2 <= n % 10 <= 4 and not 12 <= n % 100 <= 14 else "ов"))
    w.append(human_size(total))
    return {"v": 3, "what": ", ".join(w), "lines": out, "total": human_size(total), "count": len(files),
            "files": [[nice(n), human_size(s)] for n, s in show[:60]], "more": max(0, len(show) - 60)}


def torrent_info(r):
    data = http_get(r["link"], timeout=120)
    if not data.startswith(b"d"):
        raise RuntimeError("трекер не отдал торрент-файл")
    d, _ = bdecode(data)
    inf = d[b"info"]
    root = inf.get(b"name", b"").decode("utf-8", "replace")
    if b"files" in inf:
        files = [("/".join(x.decode("utf-8", "replace") for x in f.get(b"path.utf-8", f[b"path"])), f[b"length"]) for f in inf[b"files"]]
    else:
        files = [(root, inf[b"length"])]
    info = files_summary(files)
    info["root"] = root
    # звук по именам файлов: часто там прямо «TrueHD 7.1 Atmos», «DTS-HD MA 5.1», «24-96»
    names = " ".join(n.rsplit("/", 1)[-1] for n, _ in files[:400]).lower()
    base = {"kind": r["kind"], "src": r["src"], "res": r["res"]}
    by_title = sound(base, r["title"].lower(), r["cat"])
    both = sound(base, r["title"].lower() + " " + names, r["cat"])
    if both["sure"] and (both["rank"] > by_title["rank"] or not r["sure"]) and both["snd"] != "lossy":
        info["snd_files"] = both
    return info


def details(tid):
    with db() as c:
        r = c.execute("SELECT * FROM rel WHERE tid=?", (tid,)).fetchone()
    if not r:
        raise RuntimeError("раздача не найдена")
    info = json.loads(r["info"]) if r["info"] else None
    if info is not None and info.get("v") != 3 and "error" not in info:
        info = None             # старая сводка (со служебными файлами) — пересобрать
    if info is None:
        try:
            info = torrent_info(r)
        except Exception as e:
            info = {"error": "состав раздачи не получить: %s" % e}
        if "error" not in info:
            s = info.get("snd_files")
            with LOCK, db() as c:
                c.execute("UPDATE rel SET info=? WHERE tid=?", (json.dumps(info, ensure_ascii=False), tid))
                if s:
                    c.execute("UPDATE rel SET snd=?, rank=?, sure=?, snd_text=? WHERE tid=?",
                              (s["snd"], s["rank"], s["sure"], s["snd_text"], tid))
            if s:
                with db() as c:
                    r = c.execute("SELECT * FROM rel WHERE tid=?", (tid,)).fetchone()
    out = view(r, fav_keys())
    out["info"] = info
    out["cover"] = cover_for(tid)
    out["tracks"] = album_tracks(r) if r["kind"] == "music" else []
    return out


def album_tracks(r):
    """Список треков альбома с Deezer (для понимания, что за издание)."""
    if not r["artist"]:
        return []
    alb = norm(clean_album(r["album"]))
    found = deezer("search/album", "%s %s" % (r["artist"], clean_album(r["album"]))) or []
    for d in found:
        if norm((d.get("artist") or {}).get("name")) == r["akey"] and (alb[:12] in norm(d.get("title")) or norm(d.get("title"))[:12] in alb):
            try:
                tr = http_json("https://api.deezer.com/album/%s/tracks?limit=100" % d["id"], timeout=15).get("data") or []
            except Exception:
                return []
            return [[t.get("title"), "%d:%02d" % divmod(int(t.get("duration") or 0), 60)] for t in tr]
    return []


def download(tid):
    with db() as c:
        r = c.execute("SELECT * FROM rel WHERE tid=?", (tid,)).fetchone()
    if not r:
        raise RuntimeError("раздача не найдена")
    data = http_get(r["link"], timeout=120)
    if not data.startswith(b"d"):
        raise RuntimeError("трекер не отдал торрент-файл")
    base = (transmission("session-get", {}).get("arguments") or {}).get("download-dir", "").rstrip("/")
    ddir = base + ("/Концерты" if r["kind"] == "concert" else "/Музыка")
    res = transmission("torrent-add", {"metainfo": base64.b64encode(data).decode(), "download-dir": ddir})
    if res.get("result") != "success":
        raise RuntimeError(res.get("result"))
    a = res.get("arguments") or {}
    t = a.get("torrent-added") or a.get("torrent-duplicate") or {}
    with LOCK, db() as c:
        c.execute("UPDATE rel SET downloaded=?, dl_hash=? WHERE tid=?", (NOW(), (t.get("hashString") or "").lower(), tid))
    return {"ok": True, "duplicate": "torrent-duplicate" in a}


def downloads_view():
    with db() as c:
        rows = [dict(r) for r in c.execute("SELECT * FROM rel WHERE downloaded IS NOT NULL ORDER BY downloaded DESC LIMIT 100")]
    try:
        ts = (transmission("torrent-get", {"fields": ["hashString", "percentDone", "status", "eta", "error", "errorString",
                                                     "rateDownload", "peersSendingToUs", "doneDate"]}).get("arguments") or {}).get("torrents") or []
    except Exception as e:
        ts, err = [], str(e)
    else:
        err = ""
    by = {t["hashString"].lower(): t for t in ts}
    out = []
    for r in rows:
        t = by.get(r["dl_hash"] or "")
        v = view(r)
        if not t:
            if NOW() - r["downloaded"] > 3 * 86400:
                continue
            v["dl"] = {"state": "нет в Transmission" if not err else "Transmission не отвечает", "problem": True}
        else:
            p = t["percentDone"]
            if p >= 1:
                if NOW() - (t.get("doneDate") or NOW()) > 3 * 86400:
                    continue
                v["dl"] = {"state": "Готово — лежит на роутере в папке «%s»" % ("Концерты" if r["kind"] == "concert" else "Музыка"), "done": True}
            elif t["status"] == 0:
                v["dl"] = {"state": "Остановлено · %d%%" % (p * 100), "problem": True}
            elif t.get("error") in (3,):
                v["dl"] = {"state": "Ошибка: %s" % t.get("errorString"), "problem": True}
            else:
                eta = t.get("eta") or -1
                v["dl"] = {"state": "Качается · %d%%" % (p * 100) + (" · ещё %s" % fmt_eta(eta) if eta > 0 else "") +
                           ("" if t.get("peersSendingToUs") else " · ждём раздающих")}
        out.append(v)
    return out


def fmt_eta(s):
    return "%d мин" % max(1, s // 60) if s < 3600 else "%d ч %d мин" % (s // 3600, s % 3600 // 60) if s < 86400 else "%d дн" % (s // 86400)


# ---------------------------------------------------------------- выдача
def fav_keys():
    with db() as c:
        return {r["akey"]: r["name"] for r in c.execute("SELECT akey,name FROM artists WHERE fav=1")}


def blocked_keys():
    with db() as c:
        return {r["akey"] for r in c.execute("SELECT akey FROM artists WHERE blocked=1")}


ORIGIN = {"t": 0, "votes": {}, "over": {}}


def origins():
    """Откуда артист: ручная отметка; иначе — в каких разделах трекера он встречается (отечественных или зарубежных)."""
    if NOW() - ORIGIN["t"] < 300:
        return ORIGIN
    votes = {}
    with db() as c:
        for r in c.execute("SELECT akey, cat FROM rel WHERE akey!=''"):
            v = 1 if r["cat"] in RU_FORUMS else -1 if r["cat"] in FOREIGN_FORUMS else 0
            if v:
                votes[r["akey"]] = votes.get(r["akey"], 0) + v
        over = {r["akey"]: ("ru" if r["ru"] else "fo") for r in c.execute("SELECT akey, ru FROM artists WHERE ru IS NOT NULL")}
    ORIGIN.update(t=NOW(), votes=votes, over=over)
    return ORIGIN


def name_origin(s):
    s = s or ""
    return "ru" if re.search(r"[а-яё]", s, re.I) and not re.search(r"[a-z]{2}", s, re.I) else "fo"


def origin_of_artist(akey, name, o=None):
    o = o or origins()
    if akey in o["over"]:
        return o["over"][akey]
    v = o["votes"].get(akey, 0)
    return "ru" if v > 0 else "fo" if v < 0 else name_origin(name)


def origin(r, o=None):
    o = o or origins()
    if r["akey"] in o["over"]:
        return o["over"][r["akey"]]
    if r["cat"] in RU_FORUMS:
        return "ru"
    if r["cat"] in FOREIGN_FORUMS:
        return "fo"
    if r["akey"]:
        v = o["votes"].get(r["akey"], 0)
        if v:
            return "ru" if v > 0 else "fo"
    n = name_origin(r["artist"] or r["album"] or r["title"])
    # «Алиса в стране чудес / Talbot & Wheeldon - Alice's…» — русский перевод зарубежного названия
    if n == "ru" and re.search(r"[а-яё][^/\[\]]*\s/\s*[A-Za-z]{3}", r["title"], re.I):
        return "fo"
    return n


METAL_FORUMS = {1890, 1766}
# академическая классика, опера, балет (разделы трекера); кроссовер (2384, 969, 1793) не трогаем
CLASSIC_FORUMS = {2352, 1777, 1990, 2309, 556, 2311, 558, 1660, 984, 1812, 445, 2263, 2308, 794, 983, 655, 702,
                  557, 2310, 2307, 944}
CLASSIC_MIXED = {1164, 1884}    # классика вместе с кроссовером — решаем по жанру
CLASSIC_RX = re.compile(r"classical|\bopera\b|operetta|ballet|baroque|chamber music|oratorio|requiem|"
                        r"классик|классическ|академическ|опер[аые]|оперетт|балет|барокко|камерн|оратори|реквием|хоров", re.I)
CROSSOVER_RX = re.compile(r"crossover|film|movie|\bpop\b|rock|jazz|blues|folk|easy listening|big band|bluegrass|\bпоп|\bрок\b|джаз|score|soundtrack|game|кино|саундтрек|modern classical|neo-?classical|кроссовер|современн\w* обработк|soap opera|rock opera|рок-опер|мюзикл|\bmusicals?\b", re.I)
# что из классики оставить: популярные арии, сборные концерты, Паваротти, Бочелли и подобные
CLASSIC_KEEP_RX = re.compile(r"pavarotti|паваротти|bocelli|бочелли|three tenors|три тенора|il divo|il volo|sarah brightman|"
                             r"josh groban|andr[eé] rieu|андре рьё|katherine jenkins|(?:famous|popular|great|greatest|best|favou?rite) arias|(?:популярн|знаменит|лучш|любим)\w* (?:арии|арий)|gala|гала|"
                             r"best of|greatest|the very best|лучшее|хиты|hits|new year'?s concert|новогодний концерт|"
                             r"proms|summer night concert|waldb[uü]hne", re.I)


def classic_hidden(r, mg):
    """Академическая классика, опера и балет — скрыть; популярные арии и сборные концерты оставить."""
    g = (r["genre"] or "") + " " + (mg or "")
    if CROSSOVER_RX.search(g + " " + (r["album"] or "")):
        return False            # кроссовер, музыка из кино и игр — оставляем
    by_forum = r["cat"] in CLASSIC_FORUMS
    by_genre = bool(CLASSIC_RX.search(g))
    if not (by_forum or by_genre):
        return False
    if r["cat"] in CLASSIC_MIXED and not by_genre:
        return False
    return not CLASSIC_KEEP_RX.search(" ".join(x or "" for x in (r["artist"], r["album"], r["title"])))
TASTE = {"t": 0}


def taste():
    """Правила вкуса из настроек + жанры артистов из MusicBrainz (обновляется раз в 5 минут)."""
    if NOW() - TASTE["t"] < 300:
        return TASTE
    rx = lambda words: re.compile(r"(?<![\w-])(?:%s)(?![\w])" % "|".join(re.escape(w.lower()) for w in words if w.strip()) or r"$^", re.I)
    mbg = {}
    with db() as c:
        for r in c.execute("SELECT akey, about FROM artists WHERE about IS NOT NULL"):
            try:
                mbg[r["akey"]] = (json.loads(r["about"]).get("genres") or [])[:2]
            except ValueError:
                pass
    TASTE.update(t=NOW(), g=rx(OPT["hide_genres"]), fg=rx(OPT["hide_foreign_genres"]), mbg=mbg,
                 artists={norm(x) for x in OPT["hide_artists"]}, keep={norm(x) for x in OPT["keep_artists"]})
    return TASTE


def taste_hidden(r, favs, t=None, o=None):
    """Не в моём вкусе: металл и хард-рок, зарубежный рэп, евродиско, академическая классика/опера/балет (по жанру раздачи, разделу трекера, жанрам MusicBrainz)."""
    t = t or taste()
    a = r["akey"] or ""
    if a in t["keep"] or is_fav(r, favs):
        return False
    if a and a in t["artists"]:
        return True
    g = (r["genre"] or "").lower()
    mg = " / ".join(t["mbg"].get(a) or [])
    if r["cat"] in METAL_FORUMS or t["g"].search(g) or (mg and t["g"].search(mg)):
        return True
    if classic_hidden(r, mg):
        return True
    if t["fg"].search(g) or (mg and t["fg"].search(mg.split(" / ")[0])):
        return origin(r, o) == "fo"
    return False


def is_fav(r, favs):
    if not favs:
        return False
    a = " " + norm(r["artist"] or r["album"]) + " "
    return any(" %s " % k in a for k in favs)


def genre_hit(r):
    g = norm(r["genre"] + " " + (r["title"] or ""))
    return r["cat"] in JAZZ_SOUL or any(norm(x) and norm(x) in g for x in OPT["genres"])


def score(r, favs):
    s = SND_PTS[r["snd"]] + 6 * math.log2(1 + (r["seeders"] or 0)) + 3 * math.log2(1 + (r["grabs"] or 0))
    if is_fav(r, favs):
        s += 25
    if genre_hit(r):
        s += 8
    return round(s, 1)


def human_size(b):
    return "%.1f ГБ" % (b / 2**30) if b >= 2**30 * 0.95 else "%d МБ" % max(1, b / 2**20)


SND_LABEL = {6: (5, "Atmos, без сжатия"), 5: (4, "Объёмный, без сжатия"), 4: (3, "Atmos, сжатый"),
             3: (2, "Объёмный, сжатый"), 2: (2, "Стерео, как на CD"), 1: (1, "Обычный звук")}


def snd_plain(r):
    if r["snd"] == "hires":
        return 3, "Стерео высокого качества"
    return SND_LABEL.get(min(r["rank"] or 1, 6), (1, "Обычный звук"))


def video_plain(r):
    res = (r["res"] or "").lower()
    q = "4K" if "2160" in res else "Full HD" if "1080" in res else "HD" if "720" in res else \
        "обычное качество" if res else ""
    h = r["hdr"] or ""
    hd = "Dolby Vision" if re.search(r"DV|Dolby", h, re.I) else "HDR" if h else ""
    return " ".join(x for x in (q, hd) if x)


def view(r, favs=None):
    vid = ""
    if r["kind"] == "concert":
        vid = " ".join(x for x in (r["res"], r["hdr"]) if x)
        vid = " · ".join(x for x in (vid, r["src"]) if x)
    return {"tid": r["tid"], "kind": r["kind"], "artist": r["artist"], "akey": r["akey"], "album": r["album"] or r["title"],
            "year": r["year"], "genre": r["genre"], "snd": r["snd"], "rank": r["rank"], "sure": r["sure"],
            "snd_text": r["snd_text"], "video": vid, "src": r["src"] if r["kind"] == "music" else "",
            "size": human_size(r["size"] or 0), "seeders": r["seeders"], "grabs": r["grabs"], "pub": r["pub"],
            "url": r["url"], "title": r["title"], "downloaded": bool(r["downloaded"]),
            "fav": is_fav(r, favs) if favs is not None else False,
            "stars": snd_plain(r)[0], "snd_label": snd_plain(r)[1],
            "pic": video_plain(r) if r["kind"] == "concert" else "", "apple": apple_info(r)}


def list_view(tab, kind, flt, period="all", cn="", limit=200, sort="new"):
    favs = fav_keys()
    o = origins()
    blocked = blocked_keys()
    snds = FILTERS.get(flt, FILTERS["good"])
    q = "SELECT * FROM rel WHERE hidden=0 AND snd IN (%s)" % ",".join("?" * len(snds))
    args = list(snds)
    if kind in ("concert", "music"):
        q += " AND kind=?"
        args.append(kind)
    if tab == "top" and period in ("week", "month"):
        q += " AND pub>=?"
        args.append(NOW() - (7 if period == "week" else 31) * 86400)
    with db() as c:
        rows = [r for r in c.execute(q, args).fetchall() if r["akey"] not in blocked]
    t = taste()
    rows = [r for r in rows if not taste_hidden(r, favs, t, o)]
    if flt == "ost":
        rows = [r for r in rows if is_ost(r)]
    if cn in ("ru", "fo"):
        rows = [r for r in rows if origin(r, o) == cn]
    if tab == "top" or (sort == "best" and tab in ("concert", "music")):
        rows.sort(key=lambda r: -score(r, favs))
    elif tab == "fav":
        rows = [r for r in rows if is_fav(r, favs)]
        rows.sort(key=lambda r: -r["pub"])
    else:
        rows.sort(key=lambda r: -r["pub"])
    rel_am_want([r["tid"] for r in rows[:limit]])
    out = []
    for r in rows[:limit]:
        v = view(r, favs)
        if tab == "top" or sort == "best":
            v["score"] = score(r, favs)
        out.append(v)
    return out


# ---------------------------------------------------------------- справка об артисте: Википедия (+ TheAudioDB)
WK = {"next": 0.0, "pause_until": 0.0}
WK_LOCK = threading.Lock()
WK_UA = {"User-Agent": "VitrinaMusic/0.1 (home media app)", "Accept-Encoding": "gzip"}
MUSIC_WORDS = re.compile(r"групп|музыкант|певе[цч]|певиц|композитор|исполнител|рок|рэп|хип-хоп|джаз|дуэт|коллектив|оркестр|гитарист|пианист|"
                         r"вокалист|продюсер|тенор|ансамбл|диджей|\bband\b|singer|musician|composer|rapper|guitarist|orchestra|\bduo\b|\bdj\b|"
                         r"producer|songwriter|ensemble|pianist|tenor|vocalist", re.I)
SECTIONS = [("История", r"истори|биограф|карьер|творчеств|history|biograph|career"),
            ("Стиль", r"стиль|жанр|style|genre|musicianship"),
            ("Состав", r"состав|участник|members|personnel|line-?up"),
            ("Дискография", r"дискограф|альбом|discograph|albums"),
            ("Награды", r"наград|преми|признани|award|accolade|honou?r|legacy|наследие")]


def wiki_api(lang, **q):
    """Бережно: не чаще раза в 1,5 с; после отказа «слишком часто» — пауза 10 минут."""
    with WK_LOCK:
        if NOW() < WK["pause_until"]:
            raise RuntimeError("Википедия просит подождать, попробуйте через несколько минут")
        q.update(format="json", formatversion=2)
        url = "https://%s.wikipedia.org/w/api.php?%s" % (lang, urllib.parse.urlencode(q))
        for attempt in range(2):
            time.sleep(max(0, WK["next"] - NOW()))
            WK["next"] = NOW() + 2
            try:
                return json.loads(http_get(url, timeout=20, headers=WK_UA))
            except urllib.error.HTTPError as e:
                if e.code != 429:
                    raise
                wait = int(e.headers.get("Retry-After") or 20) if (e.headers.get("Retry-After") or "20").isdigit() else 20
                if attempt == 0 and wait <= 25:
                    time.sleep(wait)
                    continue
                WK["pause_until"] = NOW() + max(wait, 120)
                raise RuntimeError("Википедия просит подождать, попробуйте через пару минут")


def wiki_find(name, lang):
    # один запрос: поиск сразу с краткими описаниями найденных статей
    pages = (wiki_api(lang, action="query", generator="search", gsrsearch=name, gsrlimit=8, prop="description|pageprops",
                      ppprop="disambiguation").get("query") or {}).get("pages") or []
    pages.sort(key=lambda p: p.get("index", 99))
    titles = [p["title"] for p in pages]
    desc = {p["title"]: p.get("description", "") for p in pages if "disambiguation" not in (p.get("pageprops") or {})}
    n = norm(name)
    first = n.split()[0] if n else ""
    # сперва точное совпадение названия, потом — любое музыкальное с тем же первым словом
    for t in sorted(titles, key=lambda t: norm(re.sub(r"\s*\(.*\)", "", t)) != n):
        if t in desc and MUSIC_WORDS.search(desc[t] + " " + t) and first and first in norm(t):
            return t, desc[t]
    return None


def wiki_sections(text):
    parts = re.split(r"\n(={2,})\s*(.+?)\s*\1\n", "\n" + text)
    intro = parts[0].strip()
    out = {}
    cur = None
    for i in range(1, len(parts) - 2, 3):
        level, head, body = len(parts[i]), parts[i + 1], parts[i + 2].strip()
        if level == 2:
            cur = next((name for name, rx in SECTIONS if re.search(rx, head, re.I)), None)
            if cur in out:
                cur = None          # второй раздел того же типа не берём
            elif cur:
                out[cur] = []
        if cur:
            out[cur].append(("\n▸ " + head + "\n" if level > 2 else "") + body)
    res = []
    for name, _ in SECTIONS:
        if out.get(name):
            t = re.sub(r"\n{3,}", "\n\n", "\n".join(out[name])).strip()
            if len(t) > 5000:
                t = t[:5000].rsplit("\n", 1)[0] + "\n…"
            if len(t) > 40:
                res.append([name, t])
    if len(intro) > 3000:
        intro = intro[:3000].rsplit(". ", 1)[0] + "."
    return intro, res


def audiodb(name):
    try:
        a = (http_json("https://www.theaudiodb.com/api/v1/json/123/search.php?" + urllib.parse.urlencode({"s": name}), timeout=15)
             .get("artists") or [None])[0]
    except Exception:
        return None
    if not a or norm(a.get("strArtist")) != norm(name):
        return None
    facts = [x for x in (a.get("strGenre"), a.get("strStyle") if a.get("strStyle") != a.get("strGenre") else "",
                         ("с %s года" % a["intFormedYear"]) if (a.get("intFormedYear") or "0") not in ("0", "") else "", a.get("strCountry")) if x]
    return {"facts": " · ".join(facts), "genre": " · ".join(x for x in (a.get("strGenre"), a.get("strStyle")) if x and (x != a.get("strGenre") or x is a.get("strGenre"))), "bio": (a.get("strBiographyRU") or a.get("strBiographyEN") or "").strip()[:4000],
            "photo": a.get("strArtistThumb") or ""}


def artist_wiki(akey, name):
    with db() as c:
        a = c.execute("SELECT wiki, wiki_ts FROM artists WHERE akey=?", (akey,)).fetchone()
    if a and a["wiki"] and NOW() - (a["wiki_ts"] or 0) < 60 * 86400:
        return json.loads(a["wiki"])
    out = {"name": name}
    for lang in ("ru", "en"):
        hit = wiki_find(name, lang)
        if not hit:
            continue
        title, desc = hit
        pg = wiki_api(lang, action="query", prop="extracts|pageimages", explaintext=1, exsectionformat="wiki",
                      piprop="thumbnail", pithumbsize=600, titles=title, redirects=1)["query"]["pages"][0]
        intro, secs = wiki_sections(pg.get("extract") or "")
        out.update(lang=lang, title=pg.get("title") or title, desc=desc, intro=intro, sections=secs,
                   photo=(pg.get("thumbnail") or {}).get("source", ""),
                   url="https://%s.wikipedia.org/wiki/%s" % (lang, urllib.parse.quote((pg.get("title") or title).replace(" ", "_"))))
        break
    adb = audiodb(name)
    if adb:
        out["facts"] = adb["genre"] if out.get("intro") else adb["facts"]
        if not out.get("intro") and adb["bio"]:
            out["intro"] = adb["bio"]
            out["src"] = "TheAudioDB"
        out["photo"] = out.get("photo") or adb["photo"]
    if not out.get("url"):
        out["url"] = "https://ru.wikipedia.org/w/index.php?" + urllib.parse.urlencode({"search": name})
    with LOCK, db() as c:
        c.execute("INSERT OR IGNORE INTO artists(akey,name) VALUES(?,?)", (akey, name))
        c.execute("UPDATE artists SET wiki=?, wiki_ts=? WHERE akey=?", (json.dumps(out, ensure_ascii=False), NOW(), akey))
    return out


# ---------------------------------------------------------------- об артисте: Deezer (альбомы, песни, похожие) + MusicBrainz (факты, состав)
MB = {"next": 0.0}
MB_LOCK = threading.Lock()
ALB_JUNK = re.compile(r"greatest hits|best of|\bcollection|anthology|\bhits\b|essential|\bgold\b|very best|platinum|definitive|"
                      r"лучшее|лучшие|сборник|избранное|karaoke|instrumentals?\b|remixes", re.I)
INSTR = {"guitar": "гитара", "lead guitar": "соло-гитара", "rhythm guitar": "ритм-гитара", "bass guitar": "бас", "bass": "бас",
         "drums (drum set)": "ударные", "drums": "ударные", "membranophone": "ударные", "drum set": "ударные", "keyboard instrument": "клавишные", "bass guitar (electric)": "бас", "keyboard": "клавишные", "keyboards": "клавишные", "piano": "фортепиано",
         "lead vocals": "вокал", "vocals": "вокал", "background vocals": "бэк-вокал", "saxophone": "саксофон", "violin": "скрипка",
         "synthesizer": "синтезатор", "percussion": "перкуссия", "trumpet": "труба", "organ": "орган", "electric guitar": "гитара",
         "acoustic guitar": "акустическая гитара", "harmonica": "губная гармошка", "cello": "виолончель", "flute": "флейта"}
COUNTRY = {"GB": "Великобритания", "US": "США", "RU": "Россия", "SU": "СССР", "DE": "Германия", "FR": "Франция", "IT": "Италия",
           "JP": "Япония", "CA": "Канада", "AU": "Австралия", "SE": "Швеция", "NO": "Норвегия", "IE": "Ирландия", "NL": "Нидерланды",
           "UA": "Украина", "BY": "Беларусь", "KZ": "Казахстан", "ES": "Испания", "BR": "Бразилия", "FI": "Финляндия", "DK": "Дания",
           "BE": "Бельгия", "CH": "Швейцария", "AT": "Австрия", "PL": "Польша", "IS": "Исландия", "KR": "Корея", "NZ": "Новая Зеландия", "XW": ""}
TYPE = {"Group": "Группа", "Person": "Исполнитель", "Orchestra": "Оркестр", "Choir": "Хор", "Character": "Персонаж"}


def mb(path, **q):
    """MusicBrainz: не чаще раза в 1,3 с (их правило — раз в секунду)."""
    q["fmt"] = "json"
    url = "https://musicbrainz.org/ws/2/%s?%s" % (path, urllib.parse.urlencode(q))
    with MB_LOCK:
        for attempt in range(6):          # MusicBrainz часто отвечает 503 «подождите» — повторяем с паузой
            time.sleep(max(0, MB["next"] - NOW()))
            MB["next"] = NOW() + 1.5 + attempt * 1.5
            try:
                return json.loads(http_get(url, timeout=25, headers=WK_UA))
            except urllib.error.HTTPError as e:
                if e.code not in (503, 429) or attempt == 5:
                    raise


def dz(path):
    with DZ_LOCK:
        time.sleep(0.2)
        try:
            return http_json("https://api.deezer.com/" + path, timeout=15).get("data") or []
        except Exception as e:
            log("Deezer:", e)
            return []


def base_title(t):
    t = re.sub(r"\s*[\(\[].*?(remaster|deluxe|edition|anniversary|expanded|version|mix|live|bonus|издание|ремастер).*?[\)\]]", "", t or "", flags=re.I)
    return norm(clean_album(t))


def years(ls):
    b, e = ((ls or {}).get("begin") or "")[:4], ((ls or {}).get("end") or "")[:4]
    if not b:
        return ""
    return "%s–%s" % (b, e) if e else ("с %s" % b)


def mb_about(name, akey):
    arts = (mb("artist", query='artist:"%s"' % name.replace('"', ""), limit=5).get("artists")) or []
    a = next((x for x in arts if norm(x.get("name")) == akey or any(norm(al.get("name")) == akey for al in x.get("aliases") or [])), None)
    if not a:
        a = next((x for x in arts if x.get("score", 0) >= 98), None)
    if not a:
        return {}
    full = mb("artist/" + a["id"], inc="artist-rels+genres")
    out = {"type": TYPE.get(full.get("type") or "", ""), "country": COUNTRY.get(full.get("country") or "", (full.get("area") or {}).get("name") or ""),
           "years": years(full.get("life-span")), "genres": [g["name"] for g in sorted(full.get("genres") or [], key=lambda g: -g.get("count", 0))][:4],
           "mbid": a["id"], "disamb": full.get("disambiguation", "")}
    mem, grp = {}, {}
    for r in full.get("relations") or []:
        if r.get("type") != "member of band":
            continue
        who = r["artist"]["name"]
        ins = [INSTR.get(x, x) for x in r.get("attributes") or [] if x not in ("original", "founder", "additional")]
        span = "%s–%s" % ((r.get("begin") or "")[:4], (r.get("end") or "")[:4]) if r.get("begin") or r.get("end") else ""
        target = mem if r.get("direction") == "backward" else grp
        x = target.setdefault(who, {"name": who, "roles": [], "spans": [], "now": False})
        x["roles"] += [i for i in ins if i not in x["roles"]]
        if span and span[:4] == span[-4:] and len(span) == 9:
            span = span[:4]
        if span:
            x["spans"].append(span.rstrip("–") + ("–" if not r.get("end") and not r.get("ended") else ""))
        if not r.get("ended"):
            x["now"] = True
    fmt = lambda x: {"name": x["name"], "roles": ", ".join(x["roles"][:4]), "years": ", ".join(sorted(set(x["spans"]))), "now": x["now"]}
    out["members"] = sorted((fmt(x) for x in mem.values()), key=lambda x: (not x["now"], x["years"]))
    out["groups"] = [fmt(x) for x in grp.values()]
    rgs = mb("release-group", artist=a["id"], type="album", limit=100).get("release-groups") or []
    studio = sorted([(g.get("first-release-date", "")[:4], g["title"]) for g in rgs if not g.get("secondary-types")])
    out["studio"] = [[y, t] for y, t in studio]
    return out


def artist_about(akey, name):
    with db() as c:
        a = c.execute("SELECT about, about_ts FROM artists WHERE akey=?", (akey,)).fetchone()
    if a and a["about"] and NOW() - (a["about_ts"] or 0) < 30 * 86400:
        return json.loads(a["about"])
    out = {}
    try:
        out.update(mb_about(name, akey))
    except Exception as e:
        log("MusicBrainz %s: %s" % (name, e))
    first_year = {base_title(t): y for y, t in out.get("studio", [])}
    dzh = next((d for d in (deezer("search/artist", name) or []) if norm(d.get("name")) == akey), None)
    if dzh:
        albums, best = dz("artist/%s/albums?limit=200" % dzh["id"]), {}
        for al in albums:
            if al.get("record_type") != "album" or ALB_JUNK.search(al.get("title") or ""):
                continue
            k = base_title(al["title"])
            if k and (k not in best or (al.get("fans") or 0) > best[k]["fans"]):
                best[k] = {"title": clean_album(al["title"]) or al["title"], "fans": al.get("fans") or 0, "cover": al.get("cover_medium") or "",
                           "year": first_year.get(k) or (al.get("release_date") or "")[:4], "studio": k in first_year}
        out["albums"] = sorted(best.values(), key=lambda x: -x["fans"] * (2 if x["studio"] else 1))[:10]   # студийные — вперёд
        out["top"] = [[t.get("title"), (t.get("album") or {}).get("title", "")] for t in dz("artist/%s/top?limit=10" % dzh["id"])]
        out["related"] = [{"name": r["name"], "akey": norm(r["name"]), "photo": r.get("picture_medium") or "", "fans": r.get("nb_fan")}
                          for r in dz("artist/%s/related?limit=12" % dzh["id"])]
    if out:
        with LOCK, db() as c:
            c.execute("INSERT OR IGNORE INTO artists(akey,name) VALUES(?,?)", (akey, name))
            c.execute("UPDATE artists SET about=?, about_ts=? WHERE akey=?", (json.dumps(out, ensure_ascii=False), NOW(), akey))
    return out


def about_view(akey, name):
    """Справка + у каких знаковых альбомов есть раздача с хорошим звуком."""
    out = dict(artist_about(akey, name))
    with db() as c:
        rows = [r for r in c.execute("SELECT * FROM rel WHERE hidden=0 AND rank>=2 AND akey=?", (akey,)).fetchall()]
    for al in out.get("albums", []):
        k = base_title(al["title"])
        same = lambda a, b: a == b or a.startswith(b + " ") or b.startswith(a + " ")
        hits = [r for r in rows if k and len(k) >= 3 and base_title(r["album"]) and same(k, base_title(r["album"]))]
        if hits:
            b = max(hits, key=lambda r: (r["rank"], r["seeders"] or 0))
            al["rel"] = {"tid": b["tid"], "snd": "★" * snd_plain(b)[0] + " " + snd_plain(b)[1], "rank": b["rank"], "n": len(hits)}
    return out


DISCO_RX = re.compile(r"дискограф|discograph|\bcollection\b|\bколлекция\b|антолог|anthology|box set|полное собрание|\d+\s*(?:альбом|релиз)", re.I)
ALB_SEEN = {}


def album_view(akey, name, title):
    """Экран альбома: все раздачи этого альбома (любого качества, лучшие сверху) и дискографии, где он может быть."""
    words = [w for w in base_title(title).split() if len(w) >= 2] or norm(title).split()
    an = [w for w in norm(name).split() if len(w) >= 3] or norm(name).split()
    qn = lambda x: re.sub(r"\s*[\(\[].*?[\)\]]", "", x).replace("ё", "е").replace("Ё", "Е").strip()
    for q in (qn(name) + " " + qn(title), qn(name)):
        if NOW() - ALB_SEEN.get(q, 0) > 6 * 3600:
            try:
                store(jackett(q, MUSIC_ANY))
                ALB_SEEN[q] = NOW()
            except Exception as e:
                log("альбом на трекере:", e)
    favs = fav_keys()
    with db() as c:
        rows = c.execute("SELECT * FROM rel WHERE kind='music' OR kind='concert'").fetchall()
    mine = lambda r: (akey and r["akey"] == akey) or all(w in norm(r["title"]) for w in an)
    rows = [r for r in rows if mine(r) and not re.search(r"минусовк|кар[ао]оке|karaoke", r["title"] or "", re.I)]
    hit = lambda r: all(w in norm(r["album"]) or w in norm(r["title"]) for w in words)
    hits = [r for r in rows if hit(r)]
    disco = [r for r in rows if r["kind"] == "music" and not hit(r) and DISCO_RX.search(r["title"] or "")]
    order = lambda r: (-(r["rank"] or 0), -(r["seeders"] or 0))
    hits.sort(key=order)
    disco.sort(key=order)
    return {"title": title, "artist": name, "hits": [view(r, favs) for r in hits[:30]],
            "disco": [view(r, favs) for r in disco[:20]]}


# ---------------------------------------------------------------- Apple Music: у каких альбомов есть Atmos / Hi-Res
# Открытый поиск iTunes даёт альбомы артиста, а открытая страница альбома на music.apple.com — пометки качества
# (audioBadges: dolbyAtmos, hiResLossless, lossless). Подписка и ключи не нужны. Бережно: один запрос в 3 с.
AM = {"next": 0.0, "queue": [], "albq": [], "busy": "", "done": 0}
AMS = {}          # поиск в Apple: запрос -> (время, найденные альбомы)
AM_LOCK = threading.Lock()
AM_COUNTRY = (OPT.get("apple_country") or "us").strip().lower()[:2]


def am_get(url):
    with AM_LOCK:
        w = AM["next"] - NOW()
        if w > 0:
            time.sleep(w)
        AM["next"] = NOW() + 2
    req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0 (Macintosh) VitrinaMusic/0.1", "Accept-Language": "ru"})
    for i in range(3):
        try:
            with urllib.request.urlopen(req, timeout=30) as f:
                return f.read().decode("utf-8", "replace")
        except urllib.error.HTTPError as e:
            if e.code in (403, 429, 503) and i < 2:
                time.sleep(60 * (i + 1))
                continue
            raise
        except (urllib.error.URLError, TimeoutError, OSError):
            if i < 2:
                time.sleep(10)
                continue
            raise


def am_artist_id(name):
    d = json.loads(am_get("https://itunes.apple.com/search?" + urllib.parse.urlencode(
        {"term": name, "entity": "musicArtist", "country": AM_COUNTRY, "limit": 10})))
    res = d.get("results") or []
    n = norm(name)
    for x in res:
        if norm(x.get("artistName")) == n:
            return x["artistId"]
    # в турецком каталоге отечественные записаны латиницей («Alla Pugacheva»): берём артиста, у которого больше всего альбомов по запросу
    d = json.loads(am_get("https://itunes.apple.com/search?" + urllib.parse.urlencode(
        {"term": name, "entity": "album", "country": AM_COUNTRY, "limit": 100})))
    cnt = {}
    for x in d.get("results") or []:
        if x.get("artistId"):
            cnt[x["artistId"]] = cnt.get(x["artistId"], 0) + 1
    if cnt:
        best = max(cnt, key=cnt.get)
        if cnt[best] >= 3 and cnt[best] * 10 >= sum(cnt.values()) * 4:
            return best
    for x in res:
        if n and (n in norm(x.get("artistName")) or norm(x.get("artistName")) in n):
            return x["artistId"]
    return 0


def am_badges(url):
    m = re.search(r'"audioBadges":(\{[^}]*\})', am_get(url))
    return json.loads(m.group(1)) if m else {}


def am_put(x, akey, name, b, k=None):
    rd = x.get("releaseDate") or ""
    with LOCK, db() as c:
        c.execute("""INSERT OR REPLACE INTO am(id,akey,artist,title,year,released,url,cover,genre,tracks,atmos,hires,lossless,checked,first_seen)
                     VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                  (x["collectionId"], akey, x.get("artistName") or name, x.get("collectionName") or "",
                   int(rd[:4]) if rd[:4].isdigit() else None, rd[:10], (x.get("collectionViewUrl") or "").split("?")[0],
                   (x.get("artworkUrl100") or "").replace("100x100bb", "400x400bb"), x.get("primaryGenreName") or "",
                   x.get("trackCount") or 0, int(bool(b.get("dolbyAtmos"))), int(bool(b.get("hiResLossless"))),
                   int(bool(b.get("lossless"))), NOW(), k["first_seen"] if k else NOW()))


def am_akey(x):
    return norm(re.split(r"\s+(?:feat\.?|ft\.|&|x)\s+|,\s*", x.get("artistName") or "")[0])


# ---------------------------------------------------------------- раздача ↔ тот же альбом в Apple Music
REL_AM = {}          # tid -> {"id","url","atmos","hires","lossless"} или None (нет в Apple)
RELQ = []            # раздачи, которые ещё не сверяли с Apple


def core_title(s):
    s = s or ""
    s = re.sub(r"\((?:[^()]*?(?:remaster|deluxe|edition|expanded|anniversary|bonus|mono|stereo|version|reissue|re-release|издани|ремастер|переиздан)[^()]*)\)", " ", s, flags=re.I)
    s = re.sub(r"\[[^\]]*\]", " ", s)
    s = re.sub(r"\s[-–]\s(?:single|ep)\s*$", "", s.strip(), flags=re.I)
    return norm(s)


def rel_am_load():
    with db() as c:
        rows = c.execute("SELECT x.tid, x.am_id, a.url, a.atmos, a.hires, a.lossless FROM rel_am x LEFT JOIN am a ON a.id=x.am_id").fetchall()
    for r in rows:
        REL_AM[r["tid"]] = {"id": r["am_id"], "url": r["url"], "atmos": bool(r["atmos"]), "hires": bool(r["hires"]),
                            "lossless": bool(r["lossless"])} if r["am_id"] and r["url"] else None


def rel_am_want(tids, front=False):
    new = [t for t in tids if t not in REL_AM and t not in RELQ]
    if front:
        RELQ[:0] = new
    else:
        RELQ.extend(new[:400 - len(RELQ)] if len(RELQ) < 400 else [])


def am_rank(m):
    return 4 if m["atmos"] else 3 if m["hires"] else 2 if m["lossless"] else 1


def apple_info(r):
    """Что знаем о том же альбоме в Apple Music и стоит ли вообще смотреть на трекер."""
    m = REL_AM.get(r["tid"], False)
    if m is False:
        return {"state": "checking"}
    if m is None:
        return {"state": "none"}
    tr = SND_RANK.get(r["snd"], 1)
    ap = am_rank(m)
    if r["kind"] == "concert":
        better = True            # в Apple только звук, на трекере — концерт с картинкой
    else:
        better = tr > ap or (r["snd"] == "mch" and ap == 3 and not m["atmos"])   # многоканальный лучше стерео Hi-Res
    q = "Dolby Atmos" if m["atmos"] else "Hi-Res" if m["hires"] else "без потерь (как CD)" if m["lossless"] else "сжатый"
    return {"state": "found", "url": m["url"], "q": q, "better": better}


def rel_am_check(tid):
    with db() as c:
        r = c.execute("SELECT * FROM rel WHERE tid=?", (tid,)).fetchone()
    if not r:
        return
    album = (r["album"] or "").split(" / ")
    cores = [core_title(a) for a in album if core_title(a)]
    best = None
    if cores and r["artist"]:
        with db() as c:      # сначала — что уже проверено в каталоге
            for x in c.execute("SELECT * FROM am WHERE akey=?", (r["akey"],)):
                if core_title(x["title"]) in cores:
                    if not best or am_rank(dict(x)) > am_rank(dict(best)):
                        best = x
        if not best:
            art = re.split(r"\s*(?:,|&|/| feat\.?| ft\.)\s*", r["artist"])[0]
            term = "%s %s" % (art, album[-1] if re.search(r"[a-z]", album[-1], re.I) and len(album) > 1 else album[0])
            term = re.sub(r"\[[^\]]*\]|\([^)]*\)", " ", term)
            d = json.loads(am_get("https://itunes.apple.com/search?" + urllib.parse.urlencode(
                {"term": term[:100], "entity": "album", "country": AM_COUNTRY, "limit": 15})))
            an = set(norm(art).split())
            cyr = bool(re.search(r"[а-яё]", art, re.I))
            cands = []
            for x in d.get("results") or []:
                if x.get("wrapperType") != "collection" or core_title(x.get("collectionName")) not in cores:
                    continue
                if not cyr and an and not (an & set(norm(x.get("artistName")).split())):
                    continue
                cands.append(x)
            cands.sort(key=lambda x: -(x.get("trackCount") or 0))
            for x in cands[:2]:
                with db() as c:
                    k = c.execute("SELECT * FROM am WHERE id=?", (x["collectionId"],)).fetchone()
                if not k:
                    try:
                        am_put(x, am_akey(x), x.get("artistName") or "", am_badges((x.get("collectionViewUrl") or "").split("?")[0]))
                    except Exception as e:
                        log("Apple Music сверка: %s" % e)
                        continue
                    with db() as c:
                        k = c.execute("SELECT * FROM am WHERE id=?", (x["collectionId"],)).fetchone()
                if k and (not best or am_rank(dict(k)) > am_rank(dict(best))):
                    best = k
    with LOCK, db() as c:
        c.execute("INSERT OR REPLACE INTO rel_am(tid, am_id, checked) VALUES(?,?,?)", (tid, best["id"] if best else 0, NOW()))
    REL_AM[tid] = {"id": best["id"], "url": best["url"], "atmos": bool(best["atmos"]), "hires": bool(best["hires"]),
                   "lossless": bool(best["lossless"])} if best else None


def am_drain():
    """Альбомы из поиска — без очереди, пока человек ждёт."""
    while AM["albq"]:
        x = AM["albq"].pop(0)
        with db() as c:
            k = c.execute("SELECT * FROM am WHERE id=?", (x["collectionId"],)).fetchone()
        if k and NOW() - (k["checked"] or 0) < 30 * 86400:
            continue
        AM["busy"] = "%s — %s" % (x.get("artistName", ""), x.get("collectionName", ""))
        try:
            b = am_badges((x.get("collectionViewUrl") or "").split("?")[0])
        except Exception as e:
            log("Apple Music поиск: %s" % e)
            continue
        am_put(x, k["akey"] if k else am_akey(x), x.get("artistName") or "", b, k)
    AM["busy"] = ""


def am_search(q):
    """Поиск альбомов в каталоге Apple по исполнителю/названию; качество каждого — с его страницы (проверяется в фоне)."""
    qn = norm(q)
    if len(qn) < 2:
        return {"items": [], "pending": 0}
    hit = AMS.get(qn)
    if not hit or NOW() - hit[0] > 6 * 3600:
        d = json.loads(am_get("https://itunes.apple.com/search?" + urllib.parse.urlencode(
            {"term": q, "entity": "album", "country": AM_COUNTRY, "limit": 80})))
        res = [x for x in d.get("results") or [] if x.get("wrapperType") == "collection" and x.get("collectionViewUrl")]
        hit = AMS[qn] = (NOW(), res)
        with db() as c:
            known = {r["id"]: r["checked"] or 0 for r in c.execute(
                "SELECT id, checked FROM am WHERE id IN (%s)" % ",".join("?" * len(res)), [x["collectionId"] for x in res])} if res else {}
        queued = {x["collectionId"] for x in AM["albq"]}
        new = [x for x in res if NOW() - known.get(x["collectionId"], 0) > 30 * 86400 and x["collectionId"] not in queued]
        AM["albq"][:0] = new
    res = hit[1]
    ids = [x["collectionId"] for x in res]
    with db() as c:
        rows = {r["id"]: r for r in c.execute("SELECT * FROM am WHERE id IN (%s)" % ",".join("?" * len(ids)), ids)} if ids else {}
    out, pend = [], 0
    for x in res:
        r = rows.get(x["collectionId"])
        if r:
            v = am_row(r)
        else:
            pend += 1
            rd = x.get("releaseDate") or ""
            v = {"id": x["collectionId"], "akey": am_akey(x), "artist": x.get("artistName") or "", "title": x.get("collectionName") or "",
                 "year": int(rd[:4]) if rd[:4].isdigit() else None, "url": (x.get("collectionViewUrl") or "").split("?")[0],
                 "cover": (x.get("artworkUrl100") or "").replace("100x100bb", "400x400bb"), "genre": x.get("primaryGenreName") or "",
                 "single": (x.get("trackCount") or 0) < 4, "pending": True, "atmos": False, "hires": False, "lossless": False}
        out.append(v)
    out.sort(key=lambda v: (v.get("pending", False), -int(v["atmos"]), -int(v["hires"]), -int(v["lossless"]), -(v["year"] or 0)))
    return {"items": out, "pending": pend, "busy": AM["busy"]}


def am_scan(akey, name, force=False, singles=False):
    """Все альбомы артиста в Apple Music + пометки Atmos/Hi-Res (новые альбомы — сразу, старые без Atmos — раз в 60 дней).
    singles — смотреть и синглы/EP (у отечественных Atmos почти всегда в синглах)."""
    with db() as c:
        a = c.execute("SELECT * FROM am_artist WHERE akey=?", (akey,)).fetchone()
    amid = a["amid"] if a and a["amid"] is not None else None
    if amid is None or (not amid and NOW() - (a["checked"] or 0) > 30 * 86400):
        amid = am_artist_id(name)
    with LOCK, db() as c:
        c.execute("INSERT OR REPLACE INTO am_artist(akey,name,amid,checked) VALUES(?,?,?,?)", (akey, name, amid, NOW()))
    if not amid:
        return 0
    d = json.loads(am_get("https://itunes.apple.com/lookup?" + urllib.parse.urlencode(
        {"id": amid, "entity": "album", "country": AM_COUNTRY, "limit": 200})))
    albums = [x for x in d.get("results") or [] if x.get("wrapperType") == "collection"
              and x.get("artistId") == amid and (x.get("trackCount") or 0) >= (1 if singles else 4)]
    with db() as c:
        known = {r["id"]: r for r in c.execute("SELECT * FROM am WHERE akey=?", (akey,))}
    n = 0
    for x in albums:
        am_drain()
        k = known.get(x["collectionId"])
        if k and (k["atmos"] or NOW() - (k["checked"] or 0) < 60 * 86400):
            continue
        url = (x.get("collectionViewUrl") or "").split("?")[0]
        AM["busy"] = "%s — %s" % (name, x.get("collectionName", ""))
        try:
            b = am_badges(url)
        except Exception as e:
            log("Apple Music %s: %s" % (url, e))
            continue
        am_put(x, akey, name, b, k)
        n += 1
    AM["busy"] = ""
    AM["done"] += 1
    return n


def am_want():
    """Кого проверять: открытые сейчас, мои артисты (раз в 7 дней), потом самые частые на трекере (раз в 30 дней)."""
    with db() as c:
        seen = {r["akey"]: r["checked"] or 0 for r in c.execute("SELECT akey, checked FROM am_artist")}
        arts = {r["akey"]: r["name"] for r in c.execute("SELECT akey, name FROM artists WHERE blocked=0 OR blocked IS NULL")}
        common = c.execute("SELECT akey, artist, COUNT(*) n FROM rel WHERE akey!='' AND hidden=0 AND rank>=2 "
                           "GROUP BY akey ORDER BY n DESC LIMIT 400").fetchall()
    out = []
    for k, n in fav_keys().items():
        if NOW() - seen.get(k, 0) > 7 * 86400:
            out.append((k, n))
    v = artists_view()
    for a in v["top"]:
        if NOW() - seen.get(a["akey"], 0) > 30 * 86400:
            out.append((a["akey"], a["name"]))
    for r in common:
        if NOW() - seen.get(r["akey"], 0) > 30 * 86400:
            out.append((r["akey"], arts.get(r["akey"]) or r["artist"].split(",")[0].strip()))
    return out


def am_worker():
    if state_get("am_country", "") != AM_COUNTRY:          # сменили страну — пометки из другого каталога не годятся
        with LOCK, db() as c:
            c.execute("DELETE FROM am")
            c.execute("DELETE FROM am_artist")
        state_set("am_country", AM_COUNTRY)
    if state_get("am_v2", "") != "1":                     # мои артисты — заново: с синглами и точным выбором артиста
        favs = list(fav_keys())
        with LOCK, db() as c:
            c.executemany("DELETE FROM am_artist WHERE akey=?", [(k,) for k in favs])
        state_set("am_v2", "1")
    time.sleep(90)
    while True:
        try:
            if AM["albq"]:
                am_drain()
                continue
            if RELQ:
                t = RELQ.pop(0)
                AM["busy"] = "сверяю раздачи с Apple Music (осталось %d)" % len(RELQ)
                try:
                    rel_am_check(t)
                except Exception as e:
                    log("Apple Music сверка %s: %s" % (t, e))
                AM["busy"] = ""
                continue
            if AM["queue"]:
                k, n = AM["queue"].pop(0)
                am_scan(k, n, singles=True)
                continue
            todo = am_want()
            if not todo:
                for _ in range(1800):          # ждём час, но поиск обслуживаем сразу
                    if AM["albq"] or AM["queue"] or RELQ:
                        break
                    time.sleep(2)
                continue
            favs = fav_keys()
            for k, n in todo[:20]:
                if AM["queue"] or AM["albq"] or RELQ:
                    break
                am_scan(k, n, singles=k in favs)
        except Exception:
            log("Apple Music:", traceback.format_exc())
            time.sleep(600)


def am_row(r):
    return {"id": r["id"], "akey": r["akey"], "artist": r["artist"], "title": r["title"], "year": r["year"],
            "released": r["released"], "url": r["url"], "cover": r["cover"], "atmos": bool(r["atmos"]),
            "hires": bool(r["hires"]), "lossless": bool(r["lossless"]), "genre": r["genre"] or "", "single": (r["tracks"] or 0) < 4,
            "new": (r["released"] or "") >= time.strftime("%Y-%m-%d", time.gmtime(NOW() - 60 * 86400))}


AM_GENRES = [("pop", "Поп", r"pop|поп"), ("rock", "Рок", r"rock|рок|alternative|альтернатив|metal"),
             ("ost", "Кино и сериалы", r"soundtrack|score|саундтрек|к фильм|musicals?"),
             ("jazz", "Джаз и блюз", r"jazz|blues|джаз|блюз"), ("el", "Электроника", r"electronic|dance|house|techno|электрон|танц"),
             ("rnb", "Соул, R&B", r"r&b|soul|funk|соул"), ("cl", "Классика", r"classical|opera|классик|опер"),
             ("rap", "Рэп", r"hip-hop|rap|рэп|хип"), ("chanson", "Шансон и эстрада", r"chanson|шансон|эстрад|singer|songwriter|авторск")]


def am_origin(r, o):
    """Отечественный ли альбом Apple: ручная отметка/трекер по артисту, иначе — русское название альбома."""
    if r["akey"] in o["over"]:
        return o["over"][r["akey"]]
    v = o["votes"].get(r["akey"], 0)
    if v:
        return "ru" if v > 0 else "fo"
    if re.search(r"[а-яё]", (r["title"] or "") + " " + (r["artist"] or ""), re.I) and not re.search(r"[іїєґ]", r["title"] or "", re.I):
        return "ru"
    return name_origin(r["artist"])


def am_view(f="atmos", cn="", sort="new", g="", q=""):
    favs = fav_keys()
    o = origins()
    col = "hires" if f == "hires" else "atmos"
    with db() as c:
        rows = c.execute("SELECT * FROM am WHERE %s=1" % col).fetchall()
        n_art = c.execute("SELECT COUNT(*) FROM am_artist WHERE amid>0").fetchone()[0]
        n_alb = c.execute("SELECT COUNT(*) FROM am").fetchone()[0]
    # тот же вкус, что и в остальных вкладках: скрытые артисты и жанры (жанр — из Apple)
    blocked, t = blocked_keys(), taste()
    rows = [r for r in rows if r["akey"] not in blocked and not taste_hidden(
        {"akey": r["akey"], "artist": r["artist"], "album": r["title"], "title": r["title"],
         "genre": r["genre"] or "", "cat": None}, favs, t, o)]
    if cn in ("ru", "fo"):
        rows = [r for r in rows if am_origin(r, o) == cn]
    genres = [(k, t, sum(1 for r in rows if re.search(rx, r["genre"] or "", re.I))) for k, t, rx in AM_GENRES]
    gx = next((rx for k, t, rx in AM_GENRES if k == g), None)
    if gx:
        rows = [r for r in rows if re.search(gx, r["genre"] or "", re.I)]
    qn = norm(q)
    if qn:
        rows = [r for r in rows if all(w in norm((r["artist"] or "") + " " + (r["title"] or "")) for w in qn.split())]
    if sort == "fav":
        rows = [r for r in rows if r["akey"] in favs]
    rows.sort(key=lambda r: (r["released"] or ""), reverse=True)
    return {"items": [am_row(r) for r in rows[:300]], "total": len(rows), "artists": n_art, "albums": n_alb,
            "genres": [{"k": k, "t": t, "n": n} for k, t, n in genres if n],
            "busy": AM["busy"], "queue": len(AM["queue"])}


def am_artist_view(akey, name):
    with db() as c:
        a = c.execute("SELECT * FROM am_artist WHERE akey=?", (akey,)).fetchone()
        rows = c.execute("SELECT * FROM am WHERE akey=? AND (atmos=1 OR hires=1)", (akey,)).fetchall()
    if not a and (akey, name) not in AM["queue"]:
        AM["queue"].insert(0, (akey, name))
    rows = sorted(rows, key=lambda r: (-r["atmos"], -(r["year"] or 0)))
    return {"checked": bool(a), "found": bool(a and a["amid"]), "items": [am_row(r) for r in rows]}


def wiki_worker():
    """Готовим справки заранее, по одной в 40 с: мои артисты, «Артисты», свежие концерты и альбомы."""
    time.sleep(120)
    while True:
        try:
            v = artists_view()
            want = [(a["akey"], a["name"]) for a in v["fav"] + v["top"]]
            for kind, f in (("concert", "hd"), ("music", "atmos"), ("music", "mch"), ("concert", "good")):
                want += [(r["akey"], r["artist"].split(",")[0].strip()) for r in list_view(kind, kind, f, limit=150) if r["akey"]]
            with db() as c:
                done = {r["akey"] for r in c.execute("SELECT akey FROM artists WHERE wiki IS NOT NULL")}
            seen = set()
            with db() as c:
                done &= {r["akey"] for r in c.execute("SELECT akey FROM artists WHERE about IS NOT NULL")}
            todo = [(k, n) for k, n in want if k not in done and not (k in seen or seen.add(k))]
            for k, n in todo[:60]:
                try:
                    artist_about(k, n)
                    artist_wiki(k, n)
                except RuntimeError:
                    time.sleep(300)
                except Exception as e:
                    log("справка %s: %s" % (n, e))
                time.sleep(40)
        except Exception:
            log("справки:", traceback.format_exc())
        time.sleep(600)


def artist_view(akey):
    favs = fav_keys()
    with db() as c:
        a = c.execute("SELECT * FROM artists WHERE akey=?", (akey,)).fetchone()
        rows = c.execute("SELECT * FROM rel WHERE hidden=0 AND rank>=2").fetchall()
    name = a["name"] if a else akey
    mine = [r for r in rows if r["akey"] == akey or " %s " % akey in " " + norm(r["artist"]) + " "]
    mine.sort(key=lambda r: (-r["rank"], -(r["seeders"] or 0)))
    photo = artist_photo(akey, name)
    o = origins()
    return {"akey": akey, "name": name, "origin": origin_of_artist(akey, name, o), "origin_manual": akey in o["over"], "fav": bool(a and a["fav"]), "blocked": bool(a and a["blocked"]), "photo": photo,
            "fans": a["fans"] if a else None, "searched": a["searched"] if a else None,
            "concerts": [view(r, favs) for r in mine if r["kind"] == "concert"],
            "music": [view(r, favs) for r in mine if r["kind"] == "music"]}


def artists_view(cn=""):
    favs = fav_keys()
    o = origins()
    ok = lambda k, n: cn not in ("ru", "fo") or origin_of_artist(k, n, o) == cn
    with db() as c:
        rows = c.execute("SELECT * FROM rel WHERE hidden=0 AND rank>=4 AND akey!=''").fetchall()
        arts = {r["akey"]: dict(r) for r in c.execute("SELECT * FROM artists")}
        allr = c.execute("SELECT akey, artist, rank FROM rel WHERE hidden=0 AND rank>=2").fetchall()
    cnt, bad = {}, {}
    t = taste()
    for r in rows:
        cnt[r["akey"]] = cnt.get(r["akey"], 0) + 1
        if taste_hidden(r, favs, t, o):
            bad[r["akey"]] = bad.get(r["akey"], 0) + 1
    cnt = {k: n for k, n in cnt.items() if bad.get(k, 0) * 2 < n}      # у артиста больше половины раздач «не по вкусу» — не показываем
    fav_out = []
    for k, n in sorted(favs.items(), key=lambda x: x[1].lower()):
        m = sum(1 for r in allr if r["akey"] == k or " %s " % k in " " + norm(r["artist"]) + " ")
        a = arts.get(k) or {}
        if ok(k, n):
            fav_out.append({"akey": k, "name": n, "photo": a.get("photo") or "", "n": m})
    top = [{"akey": k, "name": (arts.get(k) or {}).get("name") or k, "photo": (arts.get(k) or {}).get("photo") or "", "n": n}
           for k, n in sorted(cnt.items(), key=lambda x: -x[1]) if k not in favs and not (arts.get(k) or {}).get("blocked")
           and ok(k, (arts.get(k) or {}).get("name") or k)][:40]
    return {"fav": fav_out, "top": top}


def search_view(q, live):
    qn = norm(q)
    if len(qn) < 2:
        return []
    if live:
        try:
            store(jackett(q, MUSIC_ANY))
        except Exception as e:
            log("поиск на трекере:", e)
    favs = fav_keys()
    words = qn.split()
    with db() as c:
        rows = c.execute("SELECT * FROM rel WHERE rank>=2").fetchall()
    hit = [r for r in rows if all(w in norm(r["title"]) for w in words)]
    hit.sort(key=lambda r: (-r["rank"], -(r["seeders"] or 0)))
    return [dict(view(r, favs), hidden=bool(r["hidden"])) for r in hit[:150]]


# ---------------------------------------------------------------- страница
def make_icon(n=180):
    """Иконка: тёмный фон, бирюзовая плашка с нотой."""
    bg, acc = (18, 20, 26), (64, 196, 190)
    rows = []
    for y in range(n):
        row = bytearray([0])
        for x in range(n):
            col = bg
            cx, cy = x - n / 2, y - n / 2
            if abs(cx) < n * 0.34 and abs(cy) < n * 0.34:
                col = acc
                # нота: головка-эллипс и штиль
                hx, hy = cx + n * 0.07, cy - n * 0.13
                if (hx / (n * 0.11)) ** 2 + (hy / (n * 0.08)) ** 2 < 1 or (n * 0.02 < cx < n * 0.06 and -n * 0.22 < cy < n * 0.12) \
                        or (n * 0.02 < cx < n * 0.17 and -n * 0.22 < cy < -n * 0.15):
                    col = bg
            row += bytes(col) + b"\xff"
        rows.append(bytes(row))
    raw = zlib.compress(b"".join(rows), 9)

    def chunk(t, d):
        return struct.pack(">I", len(d)) + t + d + struct.pack(">I", zlib.crc32(t + d) & 0xffffffff)
    return b"\x89PNG\r\n\x1a\n" + chunk(b"IHDR", struct.pack(">IIBBBBB", n, n, 8, 6, 0, 0, 0)) + \
        chunk(b"IDAT", raw) + chunk(b"IEND", b"")


ICON = make_icon()
MANIFEST = json.dumps({"name": "Витрина Музыка", "short_name": "Музыка", "start_url": "/", "display": "standalone",
                       "background_color": "#121419", "theme_color": "#121419",
                       "icons": [{"src": "/icon.png", "sizes": "180x180", "type": "image/png"}]}, ensure_ascii=False).encode()
NOCOVER = b'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 10 10"><rect width="10" height="10" fill="#262a33"/></svg>'


class H(BaseHTTPRequestHandler):
    def log_message(self, *a):
        pass

    def send(self, code, body, ctype="application/json; charset=utf-8", cache=None, extra=None):
        if isinstance(body, (dict, list)):
            body = json.dumps(body, ensure_ascii=False).encode()
        elif isinstance(body, str):
            body = body.encode()
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", cache or "no-store")
        for k, v in (extra or {}).items():
            self.send_header(k, v)
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        u = urllib.parse.urlparse(self.path)
        qs = dict(urllib.parse.parse_qsl(u.query))
        try:
            if u.path in ("/", "/index.html"):
                return self.send(200, PAGE, "text/html; charset=utf-8")
            if u.path == "/manifest.webmanifest":
                return self.send(200, MANIFEST, "application/manifest+json", "max-age=86400")
            if u.path in ("/icon.png", "/apple-touch-icon.png"):
                return self.send(200, ICON, "image/png", "max-age=86400")
            if u.path == "/api/list":
                tab = qs.get("tab", "concert")
                if tab == "dl":
                    return self.send(200, downloads_view())
                return self.send(200, list_view(tab, qs.get("kind", ""), qs.get("f", "good"), qs.get("period", "all"), qs.get("cn", ""), sort=qs.get("sort", "new")))
            if u.path == "/api/artists":
                return self.send(200, artists_view(qs.get("cn", "")))
            if u.path == "/api/details":
                rel_am_want([qs.get("tid") or ""], front=True)
                return self.send(200, details(qs.get("tid") or ""))
            if u.path == "/api/album":
                return self.send(200, album_view(qs.get("key") or "", qs.get("name") or "", qs.get("title") or ""))
            if u.path == "/api/am":
                return self.send(200, am_view(qs.get("f", "atmos"), qs.get("cn", ""), qs.get("sort", "new"), qs.get("g", ""), qs.get("q", "")))
            if u.path == "/api/am_search":
                return self.send(200, am_search(qs.get("q") or ""))
            if u.path == "/api/am_artist":
                return self.send(200, am_artist_view(qs.get("key") or "", qs.get("name") or ""))
            if u.path == "/api/about":
                return self.send(200, about_view(qs.get("key") or "", qs.get("name") or qs.get("key") or ""))
            if u.path == "/api/wiki":
                return self.send(200, artist_wiki(qs.get("key") or "", qs.get("name") or qs.get("key") or ""))
            if u.path == "/api/artist":
                return self.send(200, artist_view(qs.get("key") or ""))
            if u.path == "/api/search":
                return self.send(200, search_view(qs.get("q") or "", qs.get("live") == "1"))
            if u.path.startswith("/cover/"):
                url = cover_for(u.path[7:])
                if url:
                    return self.send(302, b"", "text/plain", "max-age=86400", {"Location": url})
                return self.send(200, NOCOVER, "image/svg+xml", "max-age=86400")
            if u.path == "/api/status":
                with db() as c:
                    n = c.execute("SELECT COUNT(*) n FROM rel").fetchone()["n"]
                    g = c.execute("SELECT COUNT(*) n FROM rel WHERE rank>=4").fetchone()["n"]
                return self.send(200, dict(STATUS, releases=n, good=g))
            if u.path == "/api/debug":
                with db() as c:
                    rows = c.execute("SELECT snd, kind, COUNT(*) n FROM rel GROUP BY snd, kind").fetchall()
                return self.send(200, [dict(r) for r in rows])
            return self.send(404, {"error": "not found"})
        except Exception as e:
            log("GET", u.path, traceback.format_exc())
            return self.send(500, {"error": str(e)})

    def do_POST(self):
        u = urllib.parse.urlparse(self.path)
        try:
            n = int(self.headers.get("Content-Length") or 0)
            body = json.loads(self.rfile.read(n) or b"{}")
            if u.path == "/api/download":
                return self.send(200, download(body.get("tid") or ""))
            if u.path == "/api/hide":
                with LOCK, db() as c:
                    if body.get("akey"):
                        c.execute("UPDATE artists SET blocked=1, fav=0 WHERE akey=?", (body["akey"],))
                    if body.get("tid"):
                        c.execute("UPDATE rel SET hidden=1 WHERE tid=?", (body["tid"],))
                return self.send(200, {"ok": True})
            if u.path == "/api/fav":
                k = body.get("akey") or norm(body.get("name"))
                name = (body.get("name") or "").strip()
                if not k:
                    return self.send(400, {"error": "пустое имя"})
                with LOCK, db() as c:
                    c.execute("INSERT OR IGNORE INTO artists(akey,name) VALUES(?,?)", (k, name or k))
                    c.execute("UPDATE artists SET fav=?, blocked=0 WHERE akey=?", (1 if body.get("on", True) else 0, k))
                if body.get("on", True):
                    with db() as c:
                        a = dict(c.execute("SELECT * FROM artists WHERE akey=?", (k,)).fetchone())
                    if NOW() - (a["searched"] or 0) > 3600:
                        threading.Thread(target=search_artist, args=(a,), daemon=True).start()
                return self.send(200, {"ok": True, "akey": k})
            if u.path == "/api/origin":
                with LOCK, db() as c:
                    c.execute("INSERT OR IGNORE INTO artists(akey,name) VALUES(?,?)", (body["akey"], body.get("name") or body["akey"]))
                    c.execute("UPDATE artists SET ru=? WHERE akey=?", (1 if body.get("ru") else 0, body["akey"]))
                ORIGIN["t"] = 0
                return self.send(200, {"ok": True})
            if u.path == "/api/unblock":
                with LOCK, db() as c:
                    c.execute("UPDATE artists SET blocked=0 WHERE akey=?", (body.get("akey"),))
                return self.send(200, {"ok": True})
            return self.send(404, {"error": "not found"})
        except Exception as e:
            log("POST", u.path, traceback.format_exc())
            return self.send(500, {"error": str(e)})


PAGE = r"""<!doctype html>
<html lang="ru"><head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1, viewport-fit=cover">
<meta name="apple-mobile-web-app-capable" content="yes">
<meta name="apple-mobile-web-app-status-bar-style" content="black-translucent">
<meta name="apple-mobile-web-app-title" content="Музыка">
<meta name="theme-color" content="#121419">
<link rel="apple-touch-icon" href="/apple-touch-icon.png">
<link rel="manifest" href="/manifest.webmanifest">
<title>Витрина Музыка</title>
<style>
:root{--bg:#121419;--card:#1b1e25;--line:#2a2e37;--text:#eef0f3;--muted:#9aa1ad;--acc:#40c4be;--acc2:#132a29;--gold:#e8a33d;--gold2:#2b2214;--ok:#4caf7a}
*{box-sizing:border-box;-webkit-tap-highlight-color:transparent}
html,body{margin:0;background:var(--bg);color:var(--text);font:15px/1.4 -apple-system,BlinkMacSystemFont,"SF Pro Text",system-ui,sans-serif}
header{position:sticky;top:0;z-index:5;background:rgba(18,20,25,.92);-webkit-backdrop-filter:blur(14px);backdrop-filter:blur(14px);
  padding:calc(env(safe-area-inset-top) + 10px) 12px 10px;border-bottom:1px solid var(--line)}
.top{display:flex;align-items:center;justify-content:space-between;margin-bottom:10px;padding:0 4px}
h1{font-size:22px;margin:0;letter-spacing:-.02em}
#st{font-size:12px;color:var(--muted);text-align:right}
.tr{display:flex;align-items:center;gap:10px}
.ib{border:0;background:#22252d;color:var(--muted);width:34px;height:34px;border-radius:50%;display:flex;align-items:center;justify-content:center;padding:0;flex:none}
.ib svg,.sq svg{width:17px;height:17px;stroke:currentColor;fill:none;stroke-width:2.2;stroke-linecap:round}
.seg{display:flex;background:#22252d;border-radius:10px;padding:2px;gap:2px}
.seg button{flex:1;border:0;background:none;color:var(--muted);font:600 13px/1 inherit;padding:9px 0;border-radius:8px;white-space:nowrap}
#tabs button{font-size:12px;letter-spacing:-.2px}
.seg button.on{background:#3a3f4a;color:var(--text)}
.row{display:flex;gap:8px;margin-top:8px}.row .seg{flex:1}
.chips{display:flex;gap:6px;overflow-x:auto;margin-top:8px;scrollbar-width:none;-webkit-overflow-scrolling:touch}
.chips::-webkit-scrollbar{display:none}
.chips button{flex:none;border:1px solid var(--line);background:none;color:var(--muted);font:600 13px/1 inherit;padding:8px 11px;border-radius:16px}
.chips button.on{background:var(--acc2);border-color:var(--acc);color:var(--acc)}
main{padding:12px 12px calc(env(safe-area-inset-bottom) + 40px)}
.empty{color:var(--muted);text-align:center;padding:48px 16px}
.cnt{font-size:12.5px;color:var(--muted);padding:0 4px 8px}
.it{background:var(--card);border:1px solid var(--line);border-radius:14px;margin-bottom:10px;padding:10px;display:flex;gap:10px}
.cv{width:76px;height:76px;border-radius:9px;object-fit:cover;background:#262a33;flex:none}
.it.concert .cv{width:76px;height:76px}
.mt{min-width:0;flex:1}
.ar{font-weight:700;font-size:15.5px;line-height:1.25;color:var(--text);border:0;background:none;padding:0;text-align:left;font-family:inherit}
.ar .st{color:var(--gold);font-size:13px;margin-left:4px}
.al{font-size:14px;line-height:1.3;margin-top:1px;word-break:break-word}
.sub{color:var(--muted);font-size:12.5px;margin-top:3px}
.snd{margin-top:6px;font-size:13px;font-weight:700;color:var(--acc)}
.snd.r5{color:#7fd6a6}.snd.r4{color:#c9b6ff}.snd.r3,.snd.r2{color:#c3c8d0}.snd.r1{color:var(--muted)}
.snd .stars{color:#f5c451;letter-spacing:1px}.snd .stars .off{color:#3a3f48}.snd.s5{color:#f5c451}.snd.s4{color:#7fd6a6}.snd.s3{color:#c9b6ff}.snd.s2{color:#c3c8d0}.snd.s1{color:var(--muted)}
.warn{color:#e8a25c!important}
.snd .gs{font-weight:500;color:var(--muted);font-size:11.5px;margin-left:4px}
.vd{font-size:12.5px;color:#c3c8d0;margin-top:2px}
.aml{display:inline-flex;align-items:center;gap:5px;flex:none!important;padding:6px 10px;border-radius:14px;background:#2a2e37;color:var(--text);font:600 12.5px/1.1 inherit;text-decoration:none;white-space:nowrap}
.aml b{color:#fa586a;font-weight:700}
.aml .q{color:var(--muted);font-weight:500}
.same{font-size:12px;color:var(--muted);margin-top:6px}
.acts{display:flex;flex-wrap:wrap;gap:8px;margin-top:9px;align-items:center}
.btn{border:0;border-radius:10px;padding:10px 14px;font:600 14px/1 inherit;color:#fff;background:#3a3f4a}
.btn.dl{background:var(--acc);color:#06201f}
.btn.done{background:#1f3a2b;color:var(--ok)}
.lnk{font:600 13px/1 inherit;color:var(--acc);margin-left:auto;white-space:nowrap;border:0;background:none;padding:10px 2px}
.det{padding:12px 16px calc(env(safe-area-inset-bottom) + 40px)}
.det .big{width:100%;max-width:340px;aspect-ratio:1;object-fit:cover;border-radius:14px;background:#262a33;display:block;margin:4px auto 14px}
.det h3{font-size:13px;text-transform:uppercase;letter-spacing:.04em;color:var(--muted);margin:18px 0 6px}
.det .ln{font-size:14.5px;padding:3px 0}
.det .fl{display:flex;justify-content:space-between;gap:10px;font-size:12.5px;color:#c3c8d0;padding:4px 0;border-bottom:1px solid var(--line)}
.det .fl span:first-child{word-break:break-all}.det .fl span:last-child{flex:none;color:var(--muted)}
.det .tk{display:flex;gap:10px;font-size:14px;padding:5px 0;border-bottom:1px solid var(--line)}
.det .tk .n{width:22px;color:var(--muted);flex:none}.det .tk .d{margin-left:auto;color:var(--muted);flex:none}
.det .ext{display:block;text-align:center;color:var(--muted);font-size:13px;margin-top:22px}
.det .acts .btn{flex:1;padding:13px}
[data-det]{cursor:pointer}
.dlst{font-size:13.5px;font-weight:700;margin-top:6px}.dlst.ok{color:var(--ok)}.dlst.bad{color:#e06c6c}
.sheet{position:fixed;inset:0;background:rgba(0,0,0,.5);display:none;align-items:flex-end;z-index:40}
.sheet.on{display:flex}
.sheet .box{width:100%;background:#1f232b;border-radius:16px 16px 0 0;padding:12px 12px calc(env(safe-area-inset-bottom) + 12px)}
.sheet button{display:block;width:100%;margin:6px 0;padding:15px;border:0;border-radius:12px;background:#2d323c;color:var(--text);font:600 16px/1 inherit}
.sheet .cancel{background:none;color:var(--muted)}
#wk .box{max-height:86vh;overflow-y:auto;-webkit-overflow-scrolling:touch;padding:0 16px calc(env(safe-area-inset-bottom) + 16px)}
#wk .grab{position:sticky;top:0;background:#1f232b;padding:10px 0 8px;display:flex;justify-content:space-between;align-items:center;z-index:1}
#wk .grab b{font-size:18px}#wk .grab button{display:inline;width:auto;margin:0;padding:6px 10px;background:none;color:var(--muted);font-size:20px}
#wk img.wp{width:100%;max-height:300px;object-fit:cover;border-radius:12px;margin:4px 0 10px;background:#262a33}
#wk .ds{color:var(--acc);font-size:14px;font-weight:600}
#wk .fc{color:var(--muted);font-size:13px;margin-top:3px}
#wk .tx{white-space:pre-line;font-size:15px;line-height:1.5;margin-top:10px;color:#dfe2e7}
#wk details{border-top:1px solid var(--line);padding:10px 0}#wk summary{font-weight:700;font-size:15px;color:var(--text)}
#wk details .tx{font-size:14px;color:#c9cdd4}
#wk a.ext{display:block;text-align:center;color:var(--acc);font-size:14px;margin:16px 0 6px;text-decoration:none}
.about .facts{font-size:14px;color:#c3c8d0;padding:2px 4px 4px}
.alb{display:flex;gap:10px;overflow-x:auto;padding:0 2px 6px;scrollbar-width:none;-webkit-overflow-scrolling:touch}.alb::-webkit-scrollbar{display:none}
a.ab{text-decoration:none;display:block}
.ab{flex:none;width:92px;border:0;background:none;color:var(--text);padding:0;text-align:left;font:inherit}
.ab img{width:92px;height:92px;border-radius:10px;object-fit:cover;background:#262a33;display:block}
.ab .at{font-size:12.5px;font-weight:600;line-height:1.25;margin-top:5px;display:-webkit-box;-webkit-line-clamp:2;-webkit-box-orient:vertical;overflow:hidden;pointer-events:none}
.ab .ay{font-size:11.5px;color:var(--muted);pointer-events:none}
.ab .ah{font-size:11.5px;font-weight:700;color:#7fd6a6;pointer-events:none}.ab .ah.r6,.ab .ah.r4{color:var(--acc)}
.mlb{display:block;width:100%;text-align:left;background:none;border:0;color:inherit;font:inherit;padding:0;cursor:pointer}
.mem{border-top:1px solid var(--line);padding:11px 4px;margin-top:6px}.mem summary{font-weight:700;font-size:15px}
.ml{padding:6px 0;font-size:14px;border-bottom:1px solid #22252d}.ml .now{font-size:11px;color:var(--ok);font-weight:700}
.rel{display:flex;gap:10px;overflow-x:auto;padding-bottom:6px;scrollbar-width:none}.rel::-webkit-scrollbar{display:none}.rel .ac{flex:none;width:84px}
.wkb{display:inline-block;margin:8px 0 0 8px;border:1px solid var(--acc);background:none;color:var(--acc);border-radius:16px;padding:7px 12px;font:600 13px/1 inherit}
#toast{position:fixed;left:50%;bottom:calc(env(safe-area-inset-bottom) + 20px);transform:translateX(-50%);
  background:#2d323c;color:var(--text);padding:10px 16px;border-radius:12px;font-size:14px;opacity:0;transition:opacity .2s;z-index:50;max-width:90%}
#toast.on{opacity:1}
.pv{position:fixed;inset:0;background:var(--bg);overflow-y:auto;-webkit-overflow-scrolling:touch;z-index:15}
.pvh{position:sticky;top:0;z-index:2;background:rgba(18,20,25,.95);-webkit-backdrop-filter:blur(14px);backdrop-filter:blur(14px);
  padding:calc(env(safe-area-inset-top) + 8px) 12px 10px;border-bottom:1px solid var(--line)}
.nav{display:flex;justify-content:space-between;align-items:center}
.nav button{border:0;background:none;color:var(--acc);font:600 16px/1 inherit;padding:8px 4px;max-width:70%;overflow:hidden;text-overflow:ellipsis;white-space:nowrap;text-align:left}
.nav .x{font-size:22px;color:var(--muted);padding:4px 8px}
.who{display:flex;gap:14px;align-items:center;margin:6px 0 6px}
.who img,.who .ini{width:84px;height:84px;border-radius:50%;object-fit:cover;background:#2a2e37;flex:none;display:flex;align-items:center;justify-content:center;font-weight:700;color:var(--muted);font-size:24px}
.who .nm{font-size:21px;font-weight:700}.who .dp{color:var(--muted);font-size:13px;margin-top:2px}
.favb{margin-top:8px;border:1px solid var(--gold);background:none;color:var(--gold);border-radius:16px;padding:7px 12px;font:600 13px/1 inherit}
.favb.on{background:var(--gold2)}
.plist{padding:10px 12px calc(env(safe-area-inset-bottom) + 40px)}
h2{font-size:17px;margin:14px 4px 8px}
.grid{display:grid;grid-template-columns:repeat(auto-fill,minmax(92px,1fr));gap:12px 8px}
.ac{border:0;background:none;color:var(--text);padding:0;text-align:center;font:inherit}
.ac img,.ac .ini{width:76px;height:76px;border-radius:50%;object-fit:cover;background:#2a2e37;display:flex;align-items:center;justify-content:center;margin:0 auto 5px;font-weight:700;color:var(--muted);pointer-events:none}
.ac .an{font-size:12.5px;line-height:1.2;pointer-events:none}
.ac .ann{font-size:11px;color:var(--muted);pointer-events:none}
.add{display:flex;gap:8px;margin:6px 0 4px}
.add input,.sq input{flex:1;min-width:0;border:0;background:#22252d;color:var(--text);font:16px/1.2 inherit;padding:11px 12px;border-radius:12px;outline:none}
.sq{display:flex;align-items:center;gap:8px;background:#22252d;border-radius:12px;padding:0 12px;margin-top:6px;color:var(--muted)}
.sq input{padding:11px 0;background:none}
.hint{font-size:12px;color:var(--muted);padding:0 4px;margin-top:6px}
</style></head>
<body>
<header>
  <div class="top"><h1>Музыка</h1><div class="tr"><div id="st"></div>
    <button class="ib" id="sbtn" aria-label="Поиск"><svg viewBox="0 0 24 24"><circle cx="10.5" cy="10.5" r="6.5"/><path d="M15.5 15.5 20 20"/></svg></button></div></div>
  <div class="seg" id="tabs"><button data-v="concert" class="on">Концерты</button><button data-v="music">Альбомы</button><button data-v="top">Топ</button><button data-v="art">Артисты</button><button data-v="am">Apple</button><button data-v="dl">Загрузки</button></div>
  <div class="row" id="toprow" style="display:none"><div class="seg" id="period"><button data-v="week" class="on">Неделя</button><button data-v="month">Месяц</button><button data-v="all">Всё время</button></div></div>
  <div class="row" id="sortrow" style="display:none"><div class="seg" id="sort"><button data-v="best" class="on">Лучшие</button><button data-v="new">Новые</button></div></div>
  <div class="row" id="kindrow" style="display:none"><div class="seg" id="kind"><button data-v="" class="on">Всё</button><button data-v="concert">Концерты</button><button data-v="music">Альбомы</button><button data-v="fav">★ Мои</button></div></div>
  <div class="row" id="cnrow"><div class="seg" id="cn"><button data-v="">Все</button><button data-v="fo">Зарубежные</button><button data-v="ru">Отечественные</button></div></div>
  <div class="chips" id="flt"></div>
</header>
<main id="list"><div class="empty">Загрузка…</div></main>
<div class="sheet" id="sheet"><div class="box">
  <button id="hideRel">Скрыть эту раздачу</button>
  <button id="hideArt">Не показывать этого артиста</button>
  <button class="cancel" id="cancel">Отмена</button>
</div></div>
<div class="sheet" id="wk"><div class="box"></div></div>
<div id="toast"></div>
<script>
const FL=[['atmos','Atmos'],['atmos_hd','Atmos без потерь'],['hd','Без потерь 5.1+'],['mch','Многоканальный'],['hires','Hi-Res стерео'],['good','Всё хорошее'],['ost','Саундтреки']];
const DEF={concert:'hd',music:'atmos',top:'mch'};
const S={tab:'concert',period:'week',kind:'',sort:'best',g:'',amq:'',f:{concert:'hd',music:'atmos',top:'mch',am:'atmos'}};let pend=null;
const esc=s=>String(s??'').replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
function toast(t){const e=document.getElementById('toast');e.textContent=t;e.classList.add('on');clearTimeout(e._t);e._t=setTimeout(()=>e.classList.remove('on'),2600)}
function ago(ts){const d=Math.floor((Date.now()/1000-ts)/86400);return d<=0?'сегодня':d==1?'вчера':d<60?d+' дн. назад':d<730?Math.round(d/30.4)+' мес. назад':Math.floor(d/365)+' г. назад'}
function seg(id,key){document.querySelectorAll('#'+id+' button').forEach(b=>b.onclick=()=>{
  document.querySelectorAll('#'+id+' button').forEach(x=>x.classList.toggle('on',x===b));S[key]=b.dataset.v;load()})}
S.cn=localStorage.getItem('cn')||'';
document.querySelectorAll('#cn button').forEach(b=>b.classList.toggle('on',b.dataset.v===S.cn));
seg('tabs','tab');seg('period','period');seg('kind','kind');seg('cn','cn');seg('sort','sort');
document.getElementById('cn').addEventListener('click',()=>localStorage.setItem('cn',S.cn));
const AMF=[['atmos','Dolby Atmos'],['hires','Hi-Res без потерь'],['fav','★ Мои в Atmos']];
function chips(){const el=document.getElementById('flt');const show=['concert','music','top','am'].includes(S.tab);el.style.display=show?'':'none';if(!show)return;
  el.innerHTML=(S.tab==='am'?AMF:FL).map(([v,t])=>`<button data-f="${v}" class="${S.f[S.tab]===v?'on':''}">${t}</button>`).join('')}
document.getElementById('flt').onclick=e=>{const b=e.target.closest('[data-f]');if(!b)return;S.f[S.tab]=b.dataset.f;load()};
const ini=n=>esc((n||'?').split(/\s+/).map(w=>w[0]).slice(0,2).join('').toUpperCase());
function sndp(r,big){return `<div class="snd s${r.stars}"${big?' style="font-size:16px"':''}><span class="stars">${'★'.repeat(r.stars)}<span class="off">${'★'.repeat(5-r.stars)}</span></span> ${esc(r.snd_label)}${r.sure?'':'<span class="gs">скорее всего</span>'}</div>`}
function aml(a,big){return a&&a.state==='found'?`<a class="aml"${big?' style="font-size:14px;padding:8px 12px"':''} ${amHref(a.url)}><b>▶</b> Apple Music <span class="q">${esc(a.q)}</span></a>`:''}
function trOk(r){return !(r.apple&&r.apple.state==='found'&&!r.apple.better)}
function item(r){
  const sub=[r.year,r.size].filter(Boolean).join(' · ');
  return `<div class="it ${r.kind}"><img class="cv" loading="lazy" src="/cover/${esc(r.tid)}" alt="" data-det="${esc(r.tid)}">
   <div class="mt">${r.artist?`<button class="ar" data-art="${esc(r.akey)}" data-aname="${esc(r.artist)}">${esc(r.artist)}${r.fav?'<span class="st">★</span>':''}</button>`:''}
   <div class="al" data-det="${esc(r.tid)}">${esc(r.album)}</div><div class="sub">${esc(sub)}</div>
   ${sndp(r)}
   ${r.pic?`<div class="vd">Картинка: ${esc(r.pic)}</div>`:''}
   ${r.seeders<3&&!r.dl&&!r.downloaded?'<div class="vd warn">Мало раздающих — может качаться долго</div>':''}
   ${r.dl?`<div class="dlst ${r.dl.done?'ok':r.dl.problem?'bad':''}">${esc(r.dl.state)}</div>`:''}
   ${aml(r.apple)?`<div style="margin-top:7px">${aml(r.apple)}</div>`:''}
   ${trOk(r)||r.dl||r.downloaded?'':'<div class="same">В Apple Music не хуже — скачивать незачем</div>'}
   <div class="acts">${r.dl?'':`${trOk(r)||r.downloaded?`<button class="btn dl ${r.downloaded?'done':''}" data-dl="${esc(r.tid)}">${r.downloaded?'В загрузках ✓':'Скачать'}</button>`:''}
     <button class="btn" data-hide="${esc(r.tid)}" data-akey="${esc(r.akey)}">Неинтересно</button>`}
     ${trOk(r)?`<button class="lnk" data-det="${esc(r.tid)}">Подробнее ›</button>`:''}</div></div></div>`}
function list(d,el,empty){el.innerHTML=d.length?`<div class="cnt">${d.length>=200?'Первые 200':d.length} · ${S.tab==='top'||S.sort==='best'&&S.tab!=='dl'?'лучшие сверху: звук, сиды, скачивания, мои артисты':S.tab==='dl'?'загрузки':'новые сверху'}</div>`+d.map(item).join(''):`<div class="empty">${empty}</div>`}
async function load(keep){
  const L=document.getElementById('list'),y=window.scrollY;chips();
  document.getElementById('toprow').style.display=S.tab==='top'?'':'none';
  document.getElementById('kindrow').style.display=S.tab==='top'?'':'none';
  document.getElementById('sortrow').style.display=(S.tab==='concert'||S.tab==='music')?'':'none';
  document.getElementById('cnrow').style.display=S.tab==='dl'?'none':'';
  if(!keep)L.innerHTML='<div class="empty">Загрузка…</div>';
  try{
    if(S.tab==='am'){if(S.amq){await amSearch(L);return status()}
      const v=S.f.am||'atmos';const d=await (await fetch(`/api/am?f=${v==='hires'?'hires':'atmos'}&sort=${v==='fav'?'fav':'new'}&cn=${S.cn}&g=${S.g}`)).json();renderAM(L,d,v);if(keep)window.scrollTo(0,y);return status()}
    if(S.tab==='art'){const d=await (await fetch('/api/artists?cn='+S.cn)).json();renderArtists(L,d);if(keep)window.scrollTo(0,y);return status()}
    const k=S.tab==='top'?(S.kind==='fav'?'':S.kind):S.tab;
    const tab=S.tab==='top'&&S.kind==='fav'?'fav':S.tab;
    const d=await (await fetch(`/api/list?tab=${tab}&kind=${k}&f=${S.f[S.tab]||'good'}&period=${S.period}&cn=${S.cn}&sort=${S.sort}`)).json();
    const fnm=(FL.find(x=>x[0]===(S.f[S.tab]||'good'))||['',''])[1];
    list(d,L,S.tab==='dl'?'Сейчас ничего не качается.':S.cn?`Среди ${S.cn==='ru'?'отечественных':'зарубежных'} здесь ничего нет — нажмите «Все» вверху.`:`Под фильтр «${fnm}» пока ничего нет — попробуйте «Без потерь 5.1+» или «Всё хорошее».`)
    if(keep)window.scrollTo(0,y)
  }catch(e){if(!keep)L.innerHTML='<div class="empty">Нет связи с витриной</div>'}
  status()}
const IOS=/iPhone|iPad|iPod/.test(navigator.userAgent)||(navigator.platform==='MacIntel'&&navigator.maxTouchPoints>1);
function amHref(u){return IOS&&/^https:\/\/music\.apple\.com\//.test(u||'')?`href="${esc(u.replace(/^https:/,'music:'))}"`:`href="${esc(u)}" target="_blank" rel="noopener"`}
function amq(x){if(x.pending)return 'проверяю качество…';const q=[x.atmos?'Dolby Atmos':'',x.hires?'Hi-Res без потерь':x.lossless?'без потерь (как CD)':''].filter(Boolean).join(' · ');
  return q?(x.atmos||x.hires?q:q+' · Atmos и Hi-Res нет'):'обычное качество'}
function amBox(){return `<form class="add" id="amf"><input id="amqi" type="search" enterkeyhint="search" placeholder="Найти в Apple Music: исполнитель или альбом" value="${esc(S.amq)}" autocomplete="off" autocorrect="off" spellcheck="false"><button class="btn dl">Найти</button></form>`}
function amBind(L){const f=document.getElementById('amf');if(!f)return;f.onsubmit=e=>{e.preventDefault();S.amq=document.getElementById('amqi').value.trim();load()};
  L.querySelectorAll('[data-g]').forEach(b=>b.onclick=()=>{S.g=S.g===b.dataset.g?'':b.dataset.g;load()});
  const c=L.querySelector('[data-amclear]');if(c)c.onclick=()=>{S.amq='';load()}}
let amTimer=null;
async function amSearch(L){clearTimeout(amTimer);const q=S.amq;
  if(!L.querySelector('#amf'))L.innerHTML=amBox()+'<div class="empty">Ищу в каталоге Apple Music…</div>';
  const d=await (await fetch('/api/am_search?q='+encodeURIComponent(q))).json();if(S.tab!=='am'||S.amq!==q)return;
  const good=d.items.filter(x=>x.atmos||x.hires).length;
  L.innerHTML=amBox()+`<div class="cnt">«${esc(q)}» в Apple Music: найдено ${d.items.length}, в Atmos или Hi-Res — ${good}${d.pending?` · проверяю качество ещё у ${d.pending}…`:''} · <button class="lnk" data-amclear style="padding:0">✕ сбросить поиск</button></div>`+
    (d.items.length?d.items.map(amItem).join(''):'<div class="empty">В каталоге Apple Music ничего не нашлось. Попробуйте написать иначе, например латиницей.</div>');
  amBind(L);if(d.pending)amTimer=setTimeout(()=>{if(S.tab==='am'&&S.amq===q)amSearch(L)},4000)}
function amItem(x){return `<div class="it"><a ${amHref(x.url)}><img class="cv" loading="lazy" src="${esc(x.cover)}" alt=""></a>
   <div class="mt"><button class="ar" data-art="${esc(x.akey)}" data-aname="${esc(x.artist)}">${esc(x.artist)}</button>
   <div class="al">${esc(x.title)}</div><div class="sub">${esc([x.year,x.single?'сингл':'',x.genre,x.new?'новинка':''].filter(Boolean).join(' · '))}</div>
   <div class="snd ${x.atmos?'s5':x.hires?'s3':''}">${esc(amq(x))}</div>
   <div class="acts"><a class="aml" ${amHref(x.url)}><b>▶</b> Apple Music</a></div></div></div>`}
function renderAM(L,d,v){const what=v==='hires'?'в Hi-Res':'в Atmos';
  const gch=(d.genres||[]).length?`<div class="chips" style="margin:0 0 10px">${d.genres.map(g=>`<button data-g="${g.k}" class="${S.g===g.k?'on':''}">${esc(g.t)} ${g.n}</button>`).join('')}</div>`:'';
  const head=amBox()+gch+`<div class="cnt">${d.total} альбомов ${what}${v==='fav'?' у моих артистов':''} · проверено артистов: ${d.artists}, альбомов: ${d.albums}${d.busy?'<br>сейчас проверяю: '+esc(d.busy):''}</div>
    <div class="hint" style="margin:-2px 4px 10px">Здесь всё, что витрина уже проверила (сначала ваши артисты). Нужного нет — найдите через поиск выше: проверю любой альбом из каталога. Atmos здесь сжатый, как в любом стриминге; без сжатия — диски Blu-ray в «Концертах» и «Альбомах».</div>`;
  L.innerHTML=head+(d.items.length?d.items.map(amItem).join(''):`<div class="empty">${S.cn||S.g?'Среди выбранных ничего — нажмите «Все» вверху или снимите жанр.':'Пока ничего — проверка идёт в фоне, загляните через несколько минут.'}</div>`);amBind(L)}
function aface(a){return a.photo?`<img loading="lazy" src="${esc(a.photo)}" alt="">`:`<div class="ini">${ini(a.name)}</div>`}
function renderArtists(L,d){
  L.innerHTML=`<h2>★ Мои артисты</h2><div class="add"><input id="addn" placeholder="Добавить артиста — имя как на трекере" autocomplete="off" autocorrect="off" spellcheck="false"><button class="btn dl" id="addb">+</button></div>
    <div class="grid">${d.fav.map(a=>`<button class="ac" data-art="${esc(a.akey)}" data-aname="${esc(a.name)}">${aface(a)}<div class="an">${esc(a.name)}</div><div class="ann">${a.n?a.n+' разд.':'ищу…'}</div></button>`).join('')}</div>
    <h2>Больше всего с отличным звуком</h2><div class="hint">Atmos и многоканальный без потерь — по всем раздачам, что видела витрина</div><br>
    <div class="grid">${d.top.map(a=>`<button class="ac" data-art="${esc(a.akey)}" data-aname="${esc(a.name)}">${aface(a)}<div class="an">${esc(a.name)}</div><div class="ann">${a.n} разд.</div></button>`).join('')}</div>`;
  const go=async()=>{const n=document.getElementById('addn').value.trim();if(!n)return;
    await fetch('/api/fav',{method:'POST',body:JSON.stringify({name:n,on:true})});toast('Добавлено. Ищу раздачи — пара минут');load()};
  document.getElementById('addb').onclick=go;document.getElementById('addn').onkeydown=e=>{if(e.key==='Enter')go()}}
async function status(){try{const s=await (await fetch('/api/status')).json();
  document.getElementById('st').innerHTML=(s.syncing?'собираю: '+esc(s.syncing):s.last_sync?('обновлено '+new Date(s.last_sync*1000).toLocaleTimeString('ru',{hour:'2-digit',minute:'2-digit'})):'')+
  (s.last_error?'<br><span style="color:#e06c6c">'+esc(s.last_error)+'</span>':'')}catch(e){}}
// ---- экраны поверх ленты: артист, поиск
const PV=[];let feedY=0;history.replaceState({pv:0},'');
function pvOpen(back){if(!PV.length){feedY=window.scrollY;document.body.style.overflow='hidden'}
  const el=document.createElement('div');el.className='pv';el.style.zIndex=15+PV.length;document.body.appendChild(el);
  const L={el,back};PV.push(L);history.pushState({pv:PV.length},'');return L}
function closeTop(){const L=PV.pop();if(L)L.el.remove();if(!PV.length){document.body.style.overflow='';window.scrollTo(0,feedY)}}
window.addEventListener('popstate',e=>{const n=(e.state&&e.state.pv)||0;while(PV.length>n)closeTop()});
const navh=b=>`<div class="nav"><button data-back>‹ ${esc(b)}</button><button class="x" data-close aria-label="Закрыть">✕</button></div>`;
async function openArtist(key,name,reuse){
  const back=reuse?reuse.back:PV.length?PV[PV.length-1].name||'Назад':'Музыка';const L=reuse||pvOpen(back);L.name=name;
  L.el.innerHTML=`<div class="pvh">${navh(back)}</div><div style="padding:4px 12px 0"><div class="who"><div class="ini">${ini(name)}</div><div><div class="nm">${esc(name)}</div><div class="dp">загружаю…</div></div></div></div><div class="plist"></div>`;
  try{const d=await (await fetch('/api/artist?key='+encodeURIComponent(key))).json();L.name=d.name;
    const n=d.concerts.length+d.music.length;
    L.el.querySelector('.who').innerHTML=`<div data-wiki="${esc(d.akey)}" data-aname="${esc(d.name)}">${aface(d)}</div><div><div class="nm">${esc(d.name)}</div><div class="dp">${d.fans?Math.round(d.fans/1000).toLocaleString('ru')+' тыс. слушателей Deezer · ':''}${n} раздач с хорошим звуком</div>
      <button class="favb ${d.fav?'on':''}" data-fav="${esc(d.akey)}" data-aname="${esc(d.name)}">${d.fav?'★ В моих':'☆ Добавить в мои'}</button><button class="wkb" data-wiki="${esc(d.akey)}" data-aname="${esc(d.name)}">О группе</button>
      <div class="sub" style="margin-top:8px">${d.origin==='ru'?'Отечественный':'Зарубежный'} артист${d.origin_manual?' (отмечено вами)':''} · <button class="lnk" style="padding:0;margin:0;font-size:12.5px" data-org="${esc(d.akey)}" data-aname="${esc(d.name)}" data-ru="${d.origin==='ru'?0:1}">${d.origin==='ru'?'это зарубежный':'это отечественный'}</button></div></div>`;
    const pl=L.el.querySelector('.plist');
    pl.innerHTML='<div class="about"><div class="sub">Загружаю справку…</div></div>'+(d.concerts.length?'<h2>Концерты</h2>'+d.concerts.map(item).join(''):'')+(d.music.length?'<h2>Альбомы</h2>'+d.music.map(item).join(''):'')+
      (n?'':`<div class="empty">${d.fav&&!d.searched?'Ищу раздачи на трекере — загляните через пару минут':'Раздач с хорошим звуком не нашлось'}</div>`)}
  catch(e){L.el.querySelector('.plist').innerHTML='<div class="empty">Не получилось загрузить</div>';return}
  loadAM(L,key,name);loadAbout(L,key,name)}
async function loadAM(L,key,name,n){const pl=L.el.querySelector('.plist');if(!pl)return;let box=L.el.querySelector('.amb');
  if(!box){box=document.createElement('div');box.className='amb';pl.insertBefore(box,pl.querySelector('.about').nextSibling)}
  try{const d=await (await fetch('/api/am_artist?key='+encodeURIComponent(key)+'&name='+encodeURIComponent(name))).json();
    if(!d.checked){box.innerHTML='<h2>В Apple Music</h2><div class="hint">Проверяю, какие альбомы есть в Atmos и Hi-Res…</div>';if((n||0)<6)setTimeout(()=>{if(box.isConnected)loadAM(L,key,name,(n||0)+1)},20000);return}
    if(!d.found){box.innerHTML='';return}
    box.innerHTML=d.items.length?`<h2>В Apple Music</h2><div class="hint" style="margin:-4px 4px 8px">альбомы в Atmos и Hi-Res — нажмите, чтобы открыть</div><div class="alb">`+d.items.map(x=>`<a class="ab" ${amHref(x.url)}><img src="${esc(x.cover)}" loading="lazy" alt=""><div class="at">${esc(x.title)}</div><div class="ay">${esc(x.year||'')}</div><div class="ah ${x.atmos?'r6':''}">${x.atmos?'Dolby Atmos':'Hi-Res'}</div></a>`).join('')+'</div>'
      :'<h2>В Apple Music</h2><div class="hint">Альбомов в Atmos или Hi-Res нет.</div>'}
  catch(e){box.innerHTML=''}}
async function loadAbout(L,key,name){const box=L.el.querySelector('.about');if(!box)return;
  try{const a=await (await fetch('/api/about?key='+encodeURIComponent(key)+'&name='+encodeURIComponent(name))).json();
    const facts=[a.type,a.country,a.years,(a.genres||[]).join(', ')].filter(Boolean).join(' · ');
    let h=facts?`<div class="facts">${esc(facts)}</div>`:'';
    if(a.albums&&a.albums.length)h+=`<h2>Знаковые альбомы</h2><div class="hint" style="margin:-4px 4px 8px">по числу слушателей Deezer; нажмите на альбом — покажу, какие раздачи есть</div><div class="alb">`+a.albums.map(x=>
      `<button class="ab" data-alb="${esc(x.title)}" data-akey="${esc(key)}" data-aname="${esc(name)}"><img src="${esc(x.cover)}" loading="lazy" alt="">
       <div class="at">${esc(x.title)}</div><div class="ay">${esc(x.year||'')}</div>${x.rel?`<div class="ah r${x.rel.rank}">${esc(x.rel.snd)}</div>`:'<div class="ay">посмотреть раздачи ›</div>'}</button>`).join('')+'</div>';
    if(a.members&&a.members.length)h+=`<details class="mem"><summary>Состав (${a.members.length})</summary>`+a.members.map(m=>`<div class="ml"><b>${esc(m.name)}</b>${m.now?' <span class="now">сейчас</span>':''}<div class="sub">${esc([m.roles,m.years].filter(Boolean).join(' · '))}</div></div>`).join('')+'</details>';
    if(a.groups&&a.groups.length)h+=`<details class="mem"><summary>Группы (${a.groups.length})</summary>`+a.groups.map(m=>`<div class="ml"><b>${esc(m.name)}</b><div class="sub">${esc([m.roles,m.years].filter(Boolean).join(' · '))}</div></div>`).join('')+'</details>';
    if(a.studio&&a.studio.length)h+=`<details class="mem"><summary>Студийные альбомы (${a.studio.length})</summary>`+a.studio.map(s=>`<button class="ml mlb" data-alb="${esc(s[1])}" data-akey="${esc(key)}" data-aname="${esc(name)}"><span class="sub" style="display:inline-block;width:42px">${esc(s[0])}</span>${esc(s[1])} <span class="sub">›</span></button>`).join('')+'</details>';
    if(a.top&&a.top.length)h+=`<details class="mem"><summary>Популярные песни</summary>`+a.top.map((t,i)=>`<div class="ml"><span class="sub" style="display:inline-block;width:22px">${i+1}</span>${esc(t[0])} <span class="sub">— ${esc(t[1])}</span></div>`).join('')+'</details>';
    if(a.related&&a.related.length)h+=`<h2>Похожие артисты</h2><div class="rel">`+a.related.map(r=>`<button class="ac" data-art="${esc(r.akey)}" data-aname="${esc(r.name)}">${aface(r)}<div class="an">${esc(r.name)}</div></button>`).join('')+'</div>';
    box.innerHTML=h||'';}
  catch(e){box.innerHTML=''}}
async function openDet(tid){const L=pvOpen(PV.length?PV[PV.length-1].name||'Назад':'Музыка');L.name='Раздача';
  L.el.innerHTML=`<div class="pvh">${navh(PV.length>1?PV[PV.length-2].name||'Назад':'Музыка')}</div><div class="det"><div class="empty">Смотрю, что внутри раздачи…</div></div>`;
  const box=L.el.querySelector('.det');
  try{const r=await (await fetch('/api/details?tid='+encodeURIComponent(tid))).json();if(r.error)throw new Error(r.error);
    const i=r.info||{};
    box.innerHTML=`<img class="big" src="${r.cover?esc(r.cover):'/cover/'+esc(r.tid)}" alt="">
      ${r.artist?`<button class="ar" data-art="${esc(r.akey)}" data-aname="${esc(r.artist)}" style="font-size:19px">${esc(r.artist)}${r.fav?'<span class="st">★</span>':''}</button>`:''}
      <div class="al" style="font-size:16px">${esc(r.album)}</div>
      <div class="sub">${esc(r.year||'')}</div>
      <h3>Звук</h3>${sndp(r,1)}
      ${r.pic?`<h3>Картинка</h3><div class="ln">${esc(r.pic)}</div>`:''}
      <h3>Что это</h3><div class="ln">${i.error?esc(r.size):esc(i.what||r.size)}</div>
      ${r.seeders<3?'<div class="sub warn">Мало раздающих — может качаться долго</div>':''}
      ${aml(r.apple)?`<div style="margin-top:14px">${aml(r.apple,1)}</div>`:''}
      ${trOk(r)?'':'<div class="same">В Apple Music не хуже, чем на трекере — скачивать незачем</div>'}
      <div class="acts" style="margin-top:18px">${r.dl||!(trOk(r)||r.downloaded)?'':`<button class="btn dl ${r.downloaded?'done':''}" data-dl="${esc(r.tid)}">${r.downloaded?'В загрузках ✓':'Скачать'}</button>`}</div>
      ${(()=>{const fl=(i.files||[]).map(f=>f[0]),tr=fl.length?fl:(r.tracks||[]).map(t=>t[0]);return tr.length?`<details class="mem" style="margin-top:16px"><summary>${fl.length&&!(i.what||'').includes('трек')?'Файлы':'Треки'} (${tr.length+(fl.length?i.more||0:0)})</summary>`+tr.map((t,k)=>`<div class="tk"><span class="n">${k+1}</span><span>${esc(t)}</span></div>`).join('')+'</details>':''})()}
      ${trOk(r)?`<a class="ext" target="_blank" rel="noopener" href="${esc(r.url)}" style="font-size:12.5px">Подробно на трекере ↗</a>`:''}`}
  catch(e){box.innerHTML='<div class="empty">Не получилось: '+esc(e.message)+'</div>'}}
async function openAlbum(key,name,title){const L=pvOpen(PV.length?PV[PV.length-1].name||'Назад':'Музыка');L.name=title;
  L.el.innerHTML=`<div class="pvh">${navh(PV.length>1?PV[PV.length-2].name||'Назад':'Музыка')}</div><div class="det"><div class="al" style="font-size:19px;font-weight:700">${esc(title)}</div><div class="sub">${esc(name)}</div><div class="alist"><div class="empty">Ищу раздачи этого альбома на трекере…</div></div></div>`;
  const box=L.el.querySelector('.alist');
  try{const d=await (await fetch('/api/album?key='+encodeURIComponent(key)+'&name='+encodeURIComponent(name)+'&title='+encodeURIComponent(title))).json();
    let h=d.hits.length?`<h3>Раздачи альбома — лучшие сверху</h3>`+d.hits.map(item).join(''):'<div class="empty" style="padding:22px 4px">Отдельных раздач этого альбома на трекере нет.</div>';
    if(d.disco.length)h+=`<h3>${d.hits.length?'Ещё может быть в дискографиях':'Но он может быть в дискографиях'}</h3>`+d.disco.map(item).join('');
    box.innerHTML=h}
  catch(e){box.innerHTML='<div class="empty">Не получилось: '+esc(e.message)+'</div>'}}
async function openWiki(key,name){const sh=document.getElementById('wk'),box=sh.querySelector('.box');
  const head=`<div class="grab"><b>${esc(name)}</b><button data-wkclose aria-label="Закрыть">✕</button></div>`;
  box.innerHTML=head+'<div class="empty">Читаю Википедию… (если справки ещё нет — до полуминуты)</div>';box.scrollTop=0;sh.classList.add('on');
  try{const d=await (await fetch('/api/wiki?key='+encodeURIComponent(key)+'&name='+encodeURIComponent(name))).json();if(d.error)throw new Error(d.error);
    box.innerHTML=head+(d.photo?`<img class="wp" src="${esc(d.photo)}" alt="">`:'')+
      (d.desc?`<div class="ds">${esc(d.desc)}</div>`:'')+(d.facts?`<div class="fc">${esc(d.facts)}</div>`:'')+
      (d.intro?`<div class="tx">${esc(d.intro)}</div>`:'<div class="empty">Статьи о нём не нашёл</div>')+
      (d.lang==='en'?'<div class="fc">Статья есть только на английском</div>':'')+
      (d.sections||[]).map(s=>`<details><summary>${esc(s[0])}</summary><div class="tx">${esc(s[1])}</div></details>`).join('')+
      `<a class="ext" target="_blank" rel="noopener" href="${esc(d.url)}">${d.title?'Вся статья в Википедии ↗':'Поискать в Википедии ↗'}</a>`+
      (d.src?`<div class="fc" style="text-align:center">Описание: ${esc(d.src)}</div>`:'')}
  catch(e){box.innerHTML=head+'<div class="empty">'+esc(e.message)+'</div>'}}
document.getElementById('wk').addEventListener('click',e=>{if(e.target.id==='wk'||e.target.dataset.wkclose!==undefined)document.getElementById('wk').classList.remove('on')});
function openSearch(q0){const L=pvOpen(PV.length>1?PV[PV.length-2].name||'Назад':PV.length?PV[PV.length-1].name||'Музыка':'Музыка');L.name='Поиск';
  L.el.innerHTML=`<div class="pvh">${navh('Музыка')}<label class="sq"><svg viewBox="0 0 24 24"><circle cx="10.5" cy="10.5" r="6.5"/><path d="M15.5 15.5 20 20"/></svg><input type="search" enterkeyhint="search" autocomplete="off" autocorrect="off" spellcheck="false" placeholder="Артист, альбом, концерт"></label>
    <div class="hint">Сразу ищу в сохранённом, по «Найти» — ещё и на трекере</div></div><div class="plist"><div class="empty">Например: Queen Budapest, Dire Straits Atmos, Пугачёва</div></div>`;
  const inp=L.el.querySelector('input'),out=L.el.querySelector('.plist');let tm,seq=0;
  const run=async live=>{const q=inp.value.trim(),my=++seq;if(q.length<2)return;
    if(live)out.innerHTML='<div class="empty">Ищу на трекере…</div>';
    try{const d=await (await fetch('/api/search?q='+encodeURIComponent(q)+(live?'&live=1':''))).json();if(my!==seq)return;
      out.innerHTML=d.length?d.map(item).join(''):`<div class="empty">${live?'На трекере ничего с хорошим звуком':'В сохранённом нет — нажмите «Найти» на клавиатуре'}</div>`}
    catch(e){if(my===seq)out.innerHTML='<div class="empty">Нет связи</div>'}};
  inp.addEventListener('input',()=>{clearTimeout(tm);tm=setTimeout(()=>run(false),300)});
  inp.addEventListener('keydown',e=>{if(e.key==='Enter'){clearTimeout(tm);run(true);inp.blur()}});
  if(q0){inp.value=q0;run(true)}else setTimeout(()=>inp.focus(),50)}
document.getElementById('sbtn').onclick=()=>openSearch();
document.addEventListener('click',async e=>{const t=e.target;
  if(t.dataset.back!==undefined){history.back();return}
  if(t.dataset.close!==undefined){history.go(-PV.length);return}
  const a=t.closest&&t.closest('[data-art]');if(a){openArtist(a.dataset.art,a.dataset.aname);return}
  const al=t.closest&&t.closest('[data-alb]');if(al){openAlbum(al.dataset.akey,al.dataset.aname,al.dataset.alb);return}
  const dt=t.closest&&t.closest('[data-det]');if(dt&&!t.closest('[data-dl],[data-hide]')){openDet(dt.dataset.det);return}
  const sq=t.closest&&t.closest('[data-sq]');if(sq){openSearch(sq.dataset.sq);return}
  const w=t.closest&&t.closest('[data-wiki]');if(w){openWiki(w.dataset.wiki,w.dataset.aname);return}
  if(t.dataset.org){await fetch('/api/origin',{method:'POST',body:JSON.stringify({akey:t.dataset.org,name:t.dataset.aname,ru:t.dataset.ru==='1'})});
    toast('Запомнил');openArtist(t.dataset.org,t.dataset.aname,PV[PV.length-1]);return}
  if(t.dataset.fav){const on=!t.classList.contains('on');
    await fetch('/api/fav',{method:'POST',body:JSON.stringify({akey:t.dataset.fav,name:t.dataset.aname,on})});
    t.classList.toggle('on',on);t.textContent=on?'★ В моих':'☆ Добавить в мои';toast(on?'Добавлен в мои — буду искать его раздачи':'Убран из моих');return}
  if(t.dataset.dl){if(t.classList.contains('done'))return;t.disabled=true;t.textContent='Отправляю…';
    try{const r=await fetch('/api/download',{method:'POST',body:JSON.stringify({tid:t.dataset.dl})});const d=await r.json();
      if(!r.ok)throw new Error(d.error||r.status);t.classList.add('done');t.textContent='В загрузках ✓';
      toast(d.duplicate?'Эта раздача уже была в Transmission':'Добавлено. Ход — во вкладке «Загрузки»')}
    catch(err){t.disabled=false;t.textContent='Скачать';toast('Не получилось: '+err.message)}return}
  if(t.dataset.hide){pend={tid:t.dataset.hide,akey:t.dataset.akey,el:t.closest('.it')};
    document.getElementById('hideArt').style.display=pend.akey?'':'none';document.getElementById('sheet').classList.add('on')}});
async function hide(body){document.getElementById('sheet').classList.remove('on');
  await fetch('/api/hide',{method:'POST',body:JSON.stringify(body)});
  if(body.akey)document.querySelectorAll('.it').forEach(x=>{const b=x.querySelector('[data-akey]');if(b&&b.dataset.akey===body.akey)x.remove()});
  else pend.el.remove();toast('Скрыто')}
document.getElementById('hideRel').onclick=()=>hide({tid:pend.tid});
document.getElementById('hideArt').onclick=()=>hide({tid:pend.tid,akey:pend.akey});
document.getElementById('cancel').onclick=()=>document.getElementById('sheet').classList.remove('on');
document.getElementById('sheet').onclick=e=>{if(e.target.id==='sheet')e.target.classList.remove('on')};
// вернулись в приложение: место в списке не теряем; обновляем, только если не были здесь больше 15 минут
let hidAt=0;document.addEventListener('visibilitychange',()=>{if(document.hidden){hidAt=Date.now();return}
  if(!PV.length&&(S.tab==='dl'||Date.now()-hidAt>15*60000))load(true)});
load();setInterval(status,20000);setInterval(()=>{if(S.tab==='dl'&&!document.hidden&&!PV.length)load(true)},20000);
</script></body></html>"""


def main():
    init_db()
    seed_favorites()
    log("Витрина Музыка: Jackett %s (%s), Transmission %s" % (
        OPT["jackett_url"], "ключ есть" if OPT["jackett_api_key"] else "БЕЗ КЛЮЧА", OPT["transmission_url"]))
    threading.Thread(target=worker, daemon=True).start()
    threading.Thread(target=wiki_worker, daemon=True).start()
    rel_am_load()
    threading.Thread(target=am_worker, daemon=True).start()
    ThreadingHTTPServer(("0.0.0.0", PORT), H).serve_forever()


if __name__ == "__main__":
    main()
