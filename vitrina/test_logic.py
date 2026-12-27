#!/usr/bin/env python3
"""Автотест системных инвариантов Витрины (запускать перед каждым деплоем).

Проверяет логику разбора звука, ранжирования, фильтрации DVO/AVO, очистки студий,
определения концертов, бейджей, hidden-поиска и миграции v4 на изолированной временной БД.
"""
import json
import os
import re
import sys
import tempfile
import urllib.parse
import urllib.request


def ff_track(codec, ch, lang="rus", title="", bps=None, profile=""):
    d = {"codec_type": "audio", "codec_name": codec, "channels": ch, "tags": {}}
    if lang is not None:
        d["tags"]["language"] = lang
    if title:
        d["tags"]["title"] = title
    if bps is not None:
        d["bit_rate"] = str(bps)
    if profile:
        d["profile"] = profile
    return d


def run_all():
    tmp = tempfile.mkdtemp(prefix="vitrina_test_")
    os.environ["VITRINA_DATA"] = tmp
    os.environ["BLACKROOM"] = "0"
    sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
    global app
    import app as _app
    app = _app
    app.init_db()
    failed = []

    def check(name, cond, detail=""):
        if not cond:
            failed.append((name, detail))
            print(f"FAIL: {name}" + (f" ({detail})" if detail else ""))
        else:
            print(f"OK:   {name}")

    # 1. Обычный TrueHD 7.1 без Atmos -> audio_rank == 3, не называется Atmos, проигрывает настоящему TrueHD Atmos
    aud_plain = app.audio_tracks([ff_track("truehd", 8, "rus", "DUB TrueHD 7.1", bps=4200000)])
    t_plain = aud_plain[0]
    fl_plain = app.classify({"title": "Film 2024 UHD BluRay Remux", "voices": ["Дубляж"], "quality": 2160, "size": 60e9},
                            [ff_track("truehd", 8, "rus", "DUB TrueHD 7.1", bps=4200000)])
    check("1a. plain TrueHD 7.1 rank == 3", app.audio_rank(t_plain) == 3, f"got {app.audio_rank(t_plain)}")
    check("1b. plain TrueHD 7.1 track_name", app.track_name(t_plain) == "TrueHD 7.1", f"got {app.track_name(t_plain)!r}")
    check("1c. plain TrueHD 7.1 ru_atmos == False", fl_plain["ru_atmos"] is False, f"got {fl_plain['ru_atmos']}")
    check("1d. plain TrueHD 7.1 track_nice not Atmos", "Atmos" not in app.track_nice(t_plain, "dub"),
          f"got {app.track_nice(t_plain, 'dub')!r}")

    # 2. Настоящий TrueHD Atmos / RusAtmos / DTS:X -> audio_rank == 4
    ff_at = [ff_track("truehd", 8, "rus", "DUB TrueHD Atmos 7.1", bps=4800000)]
    t_at = app.audio_tracks(ff_at)[0]
    fl_at = app.classify({"title": "Film 2024 UHD BluRay Remux", "voices": ["Дубляж"], "quality": 2160, "size": 60e9}, ff_at)
    check("2a. TrueHD Atmos rank == 4", app.audio_rank(t_at) == 4)
    check("2b. TrueHD Atmos name", app.track_name(t_at) == "TrueHD Atmos")
    check("2c. TrueHD Atmos beats plain TrueHD 7.1", app.audio_rank(t_at) > app.audio_rank(t_plain))
    check("2d. TrueHD Atmos ru_atmos == True", fl_at["ru_atmos"] is True)

    t_ra = app.audio_tracks([ff_track("truehd", 8, "rus", "Dub RusAtmos", bps=4500000)])[0]
    check("2e. TrueHD RusAtmos rank == 4", app.audio_rank(t_ra) == 4 and t_ra["atmos"] is True)

    t_dx = app.audio_tracks([ff_track("dts", 12, "rus", "DTS:X RusAtmos", profile="DTS-HD MA + DTS:X")])[0]
    check("2f. DTS:X ch=12 rank == 4", app.audio_rank(t_dx) == 4 and app.track_name(t_dx) == "DTS:X")
    check("2g. channels_label(12) == '7.1.4'", app.channels_label(12) == "7.1.4", f"got {app.channels_label(12)!r}")

    # 3. DTS-HD MA с RusAtmos в названии (не DTS:X) -> atmos == False, rank == 3
    t_dts_ra = app.audio_tracks([ff_track("dts", 8, "rus", "DUB DTS-HD MA RusAtmos", profile="DTS-HD MA")])[0]
    check("3. DTS-HD MA + RusAtmos not Atmos", t_dts_ra["atmos"] is False and app.audio_rank(t_dts_ra) == 3,
          f"atmos={t_dts_ra['atmos']} rank={app.audio_rank(t_dts_ra)}")

    # 4. 2.0 дубляж не перебивает 5.1/lossless MVO; стерео lossless не перебивает 5.1
    ff_mix = [
        ff_track("ac3", 2, "rus", "Дубляж Ivi DD 2.0", bps=192000),
        ff_track("dts", 6, "rus", "MVO Союз Видео DTS-HD MA 5.1", bps=3200000, profile="DTS-HD MA"),
    ]
    tr_best, kind_best = app.main_ru_track(app.audio_tracks(ff_mix), "Film 2024")
    check("4a. 2.0 dub loses to 5.1 lossless MVO", tr_best is not None and kind_best == "многоголосый" and app.audio_rank(tr_best) == 3,
          f"got {kind_best} rank={app.audio_rank(tr_best) if tr_best else None}")

    t_st_ll = app.audio_tracks([ff_track("flac", 2, "rus", "DUB FLAC 2.0", bps=900000)])[0]
    t_51 = app.audio_tracks([ff_track("ac3", 6, "rus", "MVO DD 5.1", bps=448000)])[0]
    check("4b. stereo lossless loses to 5.1", app.audio_rank(t_st_ll) == 1 and app.audio_rank(t_51) == 2,
          f"st={app.audio_rank(t_st_ll)} 51={app.audio_rank(t_51)}")

    # 5. is_ru() ловит lang="" + латинские RUS/RusAtmos, отклоняет английские и украинские
    check("5a. empty lang + DTS-X RusAtmos is_ru", app.is_ru({"lang": "", "title": "DTS-X RusAtmos"}) is True)
    check("5b. und lang + RUS TrueHD 7.1 is_ru", app.is_ru({"lang": "und", "title": "RUS TrueHD 7.1"}) is True)
    check("5c. empty lang + English Original not ru", app.is_ru({"lang": "", "title": "English Original RUS?"}) is False)
    check("5d. empty lang + Ukrainian not ru", app.is_ru({"lang": "", "title": "Украинский дубляж"}) is False)
    check("5e. eng lang + Russian title not ru", app.is_ru({"lang": "eng", "title": "Дубляж"}) is False)

    # 6. voice_ok() отсекает KvK, Кубик в Кубе, Tycoon, SUPERBIT, Гланц и Королёва, Zavgorodniy, Гоблин
    bad_voices = [
        "KvK DTS 5.1",
        "Кубик в Кубе DD 5.1",
        "Tycoon Studio AC3",
        "SUPERBIT 5.1",
        "Гланц и Королёва",
        "Гланц и Королева",
        "Zavgorodniy AVO",
        "Завгородний",
        "Гоблин 5.1",
    ]
    for bv in bad_voices:
        check(f"6. voice_ok rejects {bv!r}", app.voice_ok({"title": bv}) is False,
              f"track_voice={app.track_voice(bv)!r}")
    check("6b. voice_ok keeps Невафильм DUB", app.voice_ok({"title": "DUB Невафильм"}) is True)

    # 7. track_studio() не пропускает мусор
    junk_cases = [
        ("DUB _{ test_note }_ -1db thd core master digital lossless bit official dublyazh movie ch khz krat11 асаз № _", "dub"),
        ("Дублированный AC3 5.1", "dub"),
        ("Невафильм - Обычную голубую сойку сравнение звука", "dub"),
    ]
    for raw, v in junk_cases:
        st = app.track_studio(raw, v)
        bad_tokens = [tok for tok in ("{", "}", "krat", "thd", "core", "master", "dublyazh", "Дублированный", "db", "_", "№", "голубую", "асаз")
                      if tok.lower() in st.lower()]
        check(f"7. track_studio clean for {raw[:35]!r}", not bad_tokens, f"got {st!r}, bad={bad_tokens}")
    check("7b. track_studio keeps Невафильм", app.track_studio("DUB, Невафильм (TrueHD 7.1 Atmos)", "dub") == "Невафильм",
          f"got {app.track_studio('DUB, Невафильм (TrueHD 7.1 Atmos)', 'dub')!r}")

    # 8. is_concert() отклоняет "We Live in Time" (movie), принимает "Hans Zimmer: Live in Prague" и tvshow "Концерт"
    check("8a. We Live in Time not concert", app.is_concert({"types": ["movie"], "title": "We Live in Time (2024)"}) is False)
    check("8b. Hans Zimmer Live in Prague is concert", app.is_concert({"types": ["movie"], "title": "Hans Zimmer: Live in Prague (2017)"}) is True)
    check("8c. tvshow Концерт is concert", app.is_concert({"types": ["tvshow"], "title": "Юбилейный концерт 2024"}) is True)
    check("8d. movie Концерт (2009) not concert", app.is_concert({"types": ["movie"], "title": "Концерт (2009)"}) is False)

    # 9. rel_key() ставит раздачу с ffprobe выше пустой при равном (complete, a, v)
    r_empty = {"episodes": "null", "rv": 32, "ra": 2, "ffprobe": "[]", "score": 40, "sid": 20, "size": 50 * 2**30}
    r_ff = {"episodes": "null", "rv": 32, "ra": 2, "ffprobe": json.dumps([ff_track("ac3", 6, "rus", "DUB DD 5.1")]),
            "score": 40, "sid": 5, "size": 40 * 2**30}
    check("9. rel_key prefers parsed ffprobe over empty", app.rel_key(r_ff) > app.rel_key(r_empty),
          f"ff={app.rel_key(r_ff)} empty={app.rel_key(r_empty)}")

    # 10. release_view(): бейдж RU Lossless для неразмеченной русской lossless-дорожки
    with app.db() as c:
        c.execute(
            "INSERT OR REPLACE INTO films(key,kind,name,orig,year,genres,hidden) VALUES(?,?,?,?,?,?,?)",
            ("времяжить:weliveintime", "concert", "Время жить", "We Live in Time", 2024, "мелодрама, драма", 0),
        )
        c.execute(
            "INSERT OR REPLACE INTO films(key,kind,name,orig,year,genres,hidden) VALUES(?,?,?,?,?,?,?)",
            ("довод:tenet", "movie", "Довод", "Tenet", 2020, "фантастика, боевик", 1),
        )
        c.execute(
            "INSERT OR REPLACE INTO releases(hash,film_key,title,quality,size,ffprobe,voices,rv,ra,score,hidden,created,sid) "
            "VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)",
            ("h_ll", "довод:tenet", "Довод / Tenet 2020 2160p UHD BluRay Remux", 2160, 60 * 2**30,
             json.dumps([ff_track("dts", 6, "rus", "DTS-HD MA 5.1", profile="DTS-HD MA")]), "[]", 31, 3, 50, 1, 1700000000, 10),
        )
        c.execute(
            "INSERT OR REPLACE INTO releases(hash,film_key,title,quality,size,ffprobe,voices,rv,ra,score,hidden,created,sid) "
            "VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)",
            ("h_thd71", "времяжить:weliveintime", "We Live in Time 2024 2160p", 2160, 40 * 2**30,
             json.dumps([ff_track("truehd", 8, "rus", "DUB TrueHD 7.1")]), '["Дубляж"]', 30, 4, 90, 0, 1700000000, 5),
        )
        r_ll = c.execute("SELECT * FROM releases WHERE hash='h_ll'").fetchone()

    rv_ll = app.release_view(r_ll)
    check("10. release_view fallback RU Lossless badge", any(b[1] == "RU Lossless" for b in rv_ll["badges"]),
          f"badges={rv_ll['badges']}")

    # 11. film_card(full=True) открывает hidden-фильм с hidden-раздачей
    card_hidden = app.film_card("довод:tenet", full=True)
    check("11. film_card(full=True) returns hidden film", card_hidden is not None and len(card_hidden["releases"]) == 1,
          f"card={card_hidden}")

    # 12. Миграция audio_recalc_v4 переводит ложный концерт в movie и понижает TrueHD 7.1 без Atmos с 4 на 3
    app.load_concert_keys()
    app.recalc_rusatmos_ranks()
    with app.db() as c:
        kind_after = c.execute("SELECT kind FROM films WHERE key='времяжить:weliveintime'").fetchone()["kind"]
        ra_after = c.execute("SELECT ra FROM releases WHERE hash='h_thd71'").fetchone()["ra"]
        st_v4 = c.execute("SELECT v FROM state WHERE k='audio_recalc_v4'").fetchone()
    check("12a. v4 resets false concert to movie", kind_after == "movie", f"got {kind_after!r}")
    check("12b. v4 recalcs plain TrueHD 7.1 ra -> 3", ra_after == 3, f"got {ra_after}")
    check("12c. v4 state flag saved", st_v4 is not None and st_v4["v"] == "1")

    # 13. detect_kind(): аниме-фильм vs аниме-сериал
    check("13a. anime movie Remux without seasons -> movie",
          app.detect_kind({"types": ["anime", "movie"], "title": "Princess Mononoke UHD BDRemux 2160p"}) == "movie")
    check("13b. anime with [Movie] without movie type -> movie",
          app.detect_kind({"types": ["anime"], "title": "Violet Evergarden [Movie] 2160p"}) == "movie")
    check("13c. anime with season 1 -> serial",
          app.detect_kind({"types": ["anime"], "title": "Attack on Titan 1 сезон 2160p"}) == "serial")

    # 14. parse_seasons(): односезонник с сериями без слова «сезон» -> [1]
    check("14. parse_seasons spider-noir (1-8 серии из 8) -> [1]",
          app.parse_seasons({"title": "Паук-Нуар (Цветная версия) (1-8 серии из 8) / Spider-Noir / 2026"}) == [1])

    # 15. store(): фильм 2019 и сериал 2024 с одинаковым ключом не склеиваются
    t_ser = {
        "title": "Джентльмены (1 сезон: 1-8 серии из 8) / The Gentlemen / 2024",
        "name": "Джентльмены", "originalname": "The Gentlemen", "relased": 2024,
        "magnet": "magnet:?xt=urn:btih:1111111111111111111111111111111111111111",
        "size": 30 * 2**30, "quality": 2160, "videotype": "hdr", "voices": ["Дубляж"],
        "seasons": [1], "trackerName": "test",
    }
    t_mov = {
        "title": "Джентльмены / The Gentlemen / 2019 / 4K Blu-Ray Remux (2160p)",
        "name": "Джентльмены", "originalname": "The Gentlemen", "relased": 2019,
        "magnet": "magnet:?xt=urn:btih:2222222222222222222222222222222222222222",
        "size": 60 * 2**30, "quality": 2160, "videotype": "hdr", "voices": ["Дубляж"],
        "trackerName": "test",
    }
    app.store([
        ("тестджентльмены:thegentlemen", "serial", t_ser, [], "1111111111111111111111111111111111111111", 1710000000, 60, []),
        ("тестджентльмены:thegentlemen", "movie", t_mov, [], "2222222222222222222222222222222222222222", 1580000000, 60, []),
    ])
    with app.db() as c:
        fk_ser = c.execute("SELECT film_key FROM releases WHERE hash='1111111111111111111111111111111111111111'").fetchone()["film_key"]
        fk_mov = c.execute("SELECT film_key FROM releases WHERE hash='2222222222222222222222222222222222222222'").fetchone()["film_key"]
    check("15. store() separates serial and movie with same base key",
          fk_ser == "тестджентльмены:thegentlemen" and fk_mov == "тестджентльмены:thegentlemen:movie",
          f"ser={fk_ser!r} mov={fk_mov!r}")

    # 16. films_view('top', 'serial'): фильтрует несезонные раздачи и показывает год сезона
    with app.db() as c:
        c.execute(
            "INSERT OR REPLACE INTO films(key,kind,name,orig,year,tmdb_id,tmdb_kind,tmdb_done,rating,votes,hidden,why) "
            "VALUES(?,?,?,?,?,?,?,?,?,?,?,?)",
            ("fv_ser:test", "serial", "Тест Сериал", "Test Series", 2026, 999001, "tv", 1, 8.5, 5000, 0, "[]"),
        )
        c.execute(
            "INSERT OR REPLACE INTO releases(hash,film_key,title,quality,size,ffprobe,voices,rv,ra,score,hidden,created,sid,year,seasons,episodes,why) "
            "VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            ("h_s1", "fv_ser:test", "Test Series (1 сезон: 1-8 серии из 8) 2024", 2160, 30 * 2**30,
             "[]", '["Дубляж"]', 31, 2, 60, 0, 1710000000, 10, 2024, "[1]", "[1,8,8]", "[]"),
        )
        c.execute(
            "INSERT OR REPLACE INTO releases(hash,film_key,title,quality,size,ffprobe,voices,rv,ra,score,hidden,created,sid,year,seasons,episodes,why) "
            "VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            ("h_nos", "fv_ser:test", "Test Series Film 2019 BDRemux", 2160, 60 * 2**30,
             "[]", '["Дубляж"]', 31, 4, 80, 0, 1580000000, 10, 2019, "[]", "null", "[]"),
        )
    fv_s = app.films_view("top", "serial")
    fv_hits = [x for x in fv_s if x["key"].startswith("fv_ser:test")]
    check("16a. films_view hides seasonless release in serials",
          len(fv_hits) == 1 and fv_hits[0]["key"] == "fv_ser:test#1",
          f"hits={[(x['key'], x['year']) for x in fv_hits]}")
    check("16b. films_view shows season year 2024 instead of films.year 2026",
          len(fv_hits) == 1 and fv_hits[0]["year"] == 2024,
          f"got {fv_hits[0]['year'] if fv_hits else None}")

    # 17. Миграция serial_clean_v1
    with app.db() as c:
        c.execute(
            "INSERT OR REPLACE INTO films(key,kind,name,orig,year,tmdb_id,tmdb_kind,tmdb_done,hidden) "
            "VALUES(?,?,?,?,?,?,?,?,?)",
            ("anime_mov:test", "serial", "Дикий робот", "The Wild Robot", 2024, 999002, "movie", 1, 0),
        )
        c.execute(
            "INSERT OR REPLACE INTO releases(hash,film_key,title,quality,size,ffprobe,voices,rv,ra,score,hidden,created,sid,year,seasons,episodes) "
            "VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            ("h_am", "anime_mov:test", "The Wild Robot 2024 UHD BDRemux", 2160, 50 * 2**30,
             "[]", '["Дубляж"]', 33, 3, 60, 0, 1720000000, 10, 2024, "[]", "null"),
        )
        c.execute(
            "INSERT OR REPLACE INTO films(key,kind,name,orig,year,tmdb_id,tmdb_kind,tmdb_done,hidden) "
            "VALUES(?,?,?,?,?,?,?,?,?)",
            ("mixed_g:test", "serial", "Джентльмены", "The Gentlemen", 2026, 999003, "tv", 1, 0),
        )
        c.execute(
            "INSERT OR REPLACE INTO releases(hash,film_key,title,quality,size,ffprobe,voices,rv,ra,score,hidden,created,sid,year,seasons,episodes) "
            "VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            ("h_mg_s1", "mixed_g:test", "The Gentlemen S01 2024", 2160, 30 * 2**30,
             "[]", '["Дубляж"]', 31, 2, 60, 0, 1710000000, 10, 2024, "[1]", "[1,8,8]"),
        )
        c.execute(
            "INSERT OR REPLACE INTO releases(hash,film_key,title,quality,size,ffprobe,voices,rv,ra,score,hidden,created,sid,year,seasons,episodes) "
            "VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            ("h_mg_m", "mixed_g:test", "The Gentlemen 2019 BDRemux", 2160, 60 * 2**30,
             "[]", '["Дубляж"]', 32, 4, 80, 0, 1580000000, 10, 2019, "[]", "null"),
        )
        c.execute(
            "INSERT OR REPLACE INTO films(key,kind,name,orig,year,tmdb_id,tmdb_kind,tmdb_done,hidden) "
            "VALUES(?,?,?,?,?,?,?,?,?)",
            ("spider_n:test", "serial", "Паук-Нуар", "Spider-Noir", 2026, 999004, "tv", 1, 0),
        )
        c.execute(
            "INSERT OR REPLACE INTO releases(hash,film_key,title,quality,size,ffprobe,voices,rv,ra,score,hidden,created,sid,year,seasons,episodes) "
            "VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            ("h_sn", "spider_n:test", "Паук-Нуар (1-8 серии из 8) 2026", 2160, 35 * 2**30,
             "[]", '["Дубляж"]', 32, 2, 60, 0, 1770000000, 10, 2026, "[]", "[1,8,8]"),
        )
    app.serial_clean_v1()
    with app.db() as c:
        am_kind = c.execute("SELECT kind FROM films WHERE key='anime_mov:test'").fetchone()["kind"]
        mg_mov_fk = c.execute("SELECT film_key FROM releases WHERE hash='h_mg_m'").fetchone()["film_key"]
        mg_mov_row = c.execute("SELECT kind, year, tmdb_done FROM films WHERE key='mixed_g:test:movie'").fetchone()
        sn_ss = c.execute("SELECT seasons FROM releases WHERE hash='h_sn'").fetchone()["seasons"]
        st_sc = c.execute("SELECT v FROM state WHERE k='serial_clean_v1'").fetchone()
    check("17a. serial_clean_v1 moves tmdb_kind=movie without seasons to movie", am_kind == "movie", f"got {am_kind!r}")
    check("17b. serial_clean_v1 splits mixed movie into :movie film",
          mg_mov_fk == "mixed_g:test:movie" and mg_mov_row is not None and mg_mov_row["kind"] == "movie"
          and mg_mov_row["year"] == 2019 and mg_mov_row["tmdb_done"] == 0,
          f"fk={mg_mov_fk!r} row={dict(mg_mov_row) if mg_mov_row else None}")
    check("17c. serial_clean_v1 fills seasons='[1]' when episodes present", sn_ss == "[1]", f"got {sn_ss!r}")
    check("17d. serial_clean_v1 state flag saved", st_sc is not None and st_sc["v"] == "1")

    # 18. Концерты не отсеиваются кино-фильтрами (min_score, tmdb_id, min_year)
    import time as _t
    with app.db() as c:
        c.execute(
            "INSERT OR REPLACE INTO films(key,kind,name,orig,year,tmdb_done,film_score,hidden,why,genres) "
            "VALUES(?,?,?,?,?,?,?,?,?,?)",
            ("pf_pompeii:test", "concert", "Pink Floyd: Live at Pompeii", "Pink Floyd: Live at Pompeii",
             1972, 0, 0, 0, "[]", "музыка"),
        )
        c.execute(
            "INSERT OR REPLACE INTO releases(hash,film_key,title,quality,size,ffprobe,voices,rv,ra,score,hidden,created,sid,year,seasons,episodes,why) "
            "VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            ("h_pf72", "pf_pompeii:test", "Pink Floyd: Live at Pompeii (1972) BDRemux 1080p", 1080, 28 * 2**30,
             "[]", "[]", 21, 0, 10, 0, _t.time() - 3600, 10, 1972, "[]", "[]", "[]"),
        )
    app.load_concert_keys()
    fc_top = app.films_view("top", "concert")
    fc_week = app.films_view("week", "concert")
    check("18a. concert with score<25 and tmdb_done=0 shown in top & week",
          any(x["key"] == "pf_pompeii:test" for x in fc_top) and any(x["key"] == "pf_pompeii:test" for x in fc_week),
          f"top={[x['key'] for x in fc_top]} week={[x['key'] for x in fc_week]}")
    check("18b. film_rejected ignores min_year for concerts",
          app.film_rejected({"tmdb_done": 1, "genres": "ужасы", "rating": 5.0, "votes": 10, "year": 1972}, "concert") is False)
    sv_c3 = app.sound_view("3", "rating", "concert")
    check("18c. sound_view level=3 includes Blu-ray/Remux concert without ffprobe",
          any(x["key"] == "pf_pompeii:test" for x in sv_c3), f"got {[x['key'] for x in sv_c3]}")

    # 19. Автосверка дисков: разбор NFO, разбор имени файла и защита от пустого диска
    nfo = app._parse_nfo(
        "<movie><title>13 часов: Тайные солдаты Бенгази</title>"
        "<originaltitle>13 Hours: The Secret Soldiers of Benghazi</originaltitle>"
        "<year>2016</year><tmdbid>300671</tmdbid></movie>"
    )
    check("19a. _parse_nfo extracts title/orig/year/tmdb",
          nfo == {"title": "13 часов: Тайные солдаты Бенгази", "orig": "13 Hours: The Secret Soldiers of Benghazi",
                  "year": 2016, "tmdb": 300671}, f"got {nfo}")
    gm = app._guess_meta_from_name("Люди Икс - Дни минувшего будущего (2014) 4K HDR Remux.mkv")
    check("19b. _guess_meta_from_name parses 4K HDR Remux + year",
          gm["year"] == 2014 and gm["v"] == 32 and "4K HDR Remux" in gm["label"], f"got {gm}")
    gm_at = app._guess_meta_from_name("13 часов - Тайные солдаты Бенгази (2016) 4K DV Remux Atmos.mkv")
    check("19c. _guess_meta_from_name parses DV + Atmos",
          gm_at["year"] == 2016 and gm_at["v"] == 33 and gm_at["a"] == 4, f"got {gm_at}")
    # Защита от перезаписи при STATUS['moving']
    prev_mv = app.STATUS.get("moving", "")
    app.STATUS["moving"] = "test movie"
    try:
        res_mv = app.library_sync(force=True)
    finally:
        app.STATUS["moving"] = prev_mv
    check("19d. library_sync skips when STATUS['moving'] is set", res_mv.get("skipped") == "moving", f"got {res_mv}")

    # 20. Сборники (трилогии/квадрологии): точное сопоставление каждой части и однозначное имя файла для Zidoo
    im_parts = [
        {"id": 1726, "title": "Железный человек", "original_title": "Iron Man", "release_date": "2008-04-30"},
        {"id": 10138, "title": "Железный человек 2", "original_title": "Iron Man 2", "release_date": "2010-04-28"},
        {"id": 68721, "title": "Железный человек 3", "original_title": "Iron Man 3", "release_date": "2013-04-18"},
    ]
    mx_parts = [
        {"id": 603, "title": "Матрица", "original_title": "The Matrix", "release_date": "1999-03-31"},
        {"id": 604, "title": "Матрица: Перезагрузка", "original_title": "The Matrix Reloaded", "release_date": "2003-05-15"},
        {"id": 605, "title": "Матрица: Революция", "original_title": "The Matrix Revolutions", "release_date": "2003-11-05"},
        {"id": 624860, "title": "Матрица: Воскрешение", "original_title": "The Matrix Resurrections", "release_date": "2021-12-16"},
    ]
    check("20a. Iron Man 1 matches 1726",
          app._match_pack_tmdb("Железный Человек 1.UHD.DV.BluRay.Remux.by 542.mkv", im_parts)["id"] == 1726)
    check("20b. Iron Man 2 matches 10138 (NOT Part 1!)",
          app._match_pack_tmdb("Железный Человек 2.UHD.DV.BluRay.Remux.by 542.mkv", im_parts)["id"] == 10138)
    check("20c. Iron Man 3 matches 68721",
          app._match_pack_tmdb("Железный Человек 3.UHD.DV.BluRay.Remux.by 542.mkv", im_parts)["id"] == 68721)
    check("20d. Matrix 1-4 & Reloaded match exact parts",
          app._match_pack_tmdb("Матрица 1.UHD.DV.BluRay.Remux.by 542.mkv", mx_parts)["id"] == 603
          and app._match_pack_tmdb("Матрица 2.UHD.DV.BluRay.Remux.by 542.mkv", mx_parts)["id"] == 604
          and app._match_pack_tmdb("Матрица 4.UHD.DV.BluRay.Remux.by 542.mkv", mx_parts)["id"] == 624860
          and app._match_pack_tmdb("The Matrix- Reloaded.mkv", mx_parts)["id"] == 604)
    check("20e. _pack_movie_name formats unambiguous Zidoo filename",
          app._pack_movie_name({"title": "Железный человек 2", "release_date": "2010-04-28"}, "4K DV Remux", ".mkv")
          == "Железный человек 2 (2010) 4K DV Remux.mkv")

    # 21. Demo-папки пропускаются при сканировании дисков
    check("21a. LIB_SKIP_DIR_RE skips Demo NEW", bool(app.LIB_SKIP_DIR_RE.search("Demo NEW")))
    check("21b. LIB_SKIP_DIR_RE keeps normal movie folder", not app.LIB_SKIP_DIR_RE.search("Железный человек (2008) 4K DV Remux"))

    # 22. Кэш статики Transmission: кэшируется только GET /transmission/web/*, никогда /transmission/rpc
    check("22a. tr_proxy caches GET /transmission/web/ assets",
          app.H._tr_is_static("GET", "/transmission/web/") is True
          and app.H._tr_is_static("GET", "/transmission/web/javascript/transmission.js") is True)
    check("22b. tr_proxy never caches /transmission/rpc or POST",
          app.H._tr_is_static("GET", "/transmission/rpc") is False
          and app.H._tr_is_static("POST", "/transmission/rpc") is False
          and app.H._tr_is_static("POST", "/transmission/web/") is False)

    # 23. Защита от ложных совпадений по размеру в library_sync + чистка + пары + сборники без tmdb_id
    bad_sz_pairs = [
        ("Матрица 1-4 UHD DV by 542/Матрица 1.UHD.DV.BluRay.Remux.by 542.mkv",
         {"title": "Заклятие 3: По воле дьявола / The Conjuring: The Devil Made Me Do It / 2021", "name": "Заклятие 3: По воле дьявола", "orig": "The Conjuring: The Devil Made Me Do It", "year": 2021, "tmdb_id": 423108, "tmdb_kind": "movie"}),
        ("Матрица 1-4 UHD DV by 542/Матрица 2.UHD.DV.BluRay.Remux.by 542.mkv",
         {"title": "Гемини / Gemini Man / 2019", "name": "Гемини", "orig": "Gemini Man", "year": 2019, "tmdb_id": 453405, "tmdb_kind": "movie"}),
        ("Матрица 1-4 UHD DV by 542/Матрица 3.UHD.DV.BluRay.Remux.by 542.mkv",
         {"title": "Дикий робот / The Wild Robot / 2024", "name": "Дикий робот", "orig": "The Wild Robot", "year": 2024, "tmdb_id": 1184918, "tmdb_kind": "movie"}),
        ("Матрица 1-4 UHD DV by 542/Матрица 4.UHD.DV.BluRay.Remux.by 542.mkv",
         {"title": "Человек-паук (Паутина вселенных) / Spider-Man: Across the Spider-Verse / 2023", "name": "Человек-паук: Паутина вселенных", "orig": "Spider-Man: Across the Spider-Verse", "year": 2023, "tmdb_id": 569094, "tmdb_kind": "movie"}),
        ("Гравитация 3D (Dolby Atmos).iso",
         {"title": "Книга джунглей / The Jungle Book (2016) UHD WEB-DL 2160p", "name": "Книга джунглей", "orig": "The Jungle Book", "year": 2016, "tmdb_id": 278927, "tmdb_kind": "movie"}),
        ("Люди Икс - Дни минувшего будущего (2014) 4K HDR Remux.mkv",
         {"title": "Стартрек: Бесконечность / Star Trek Beyond / 2016", "name": "Стартрек: Бесконечность", "orig": "Star Trek Beyond", "year": 2016, "tmdb_id": 188927, "tmdb_kind": "movie"}),
        ("Три тысячи лет желаний (2022) 4K DV Remux.mkv",
         {"title": "Джентльмены / The Gentlemen / 2019", "name": "Джентльмены", "orig": "The Gentlemen", "year": 2019, "tmdb_id": 522627, "tmdb_kind": "movie"}),
        ("Я, робот (2004) 1080p Remux.mkv",
         {"title": "Главный герой / Free Guy / 2021", "name": "Главный герой", "orig": "Free Guy", "year": 2021, "tmdb_id": 550988, "tmdb_kind": "movie"}),
    ]
    for pth, rel_r in bad_sz_pairs:
        meta = app._guess_meta_from_name(pth)
        check(f"23a. _title_matches_release rejects {pth.split('/')[-1][:24]!r}",
              app._title_matches_release(pth, meta, rel_r) is False)

    good_sz_pairs = [
        ("Матрица 1-4 UHD DV by 542/Матрица 1.UHD.DV.BluRay.Remux.by 542.mkv",
         {"title": "Матрица / The Matrix / 1999", "name": "Матрица", "orig": "The Matrix", "year": 1999, "tmdb_id": 603, "tmdb_kind": "movie"}),
        ("Изгой-один - Звёздные войны. Истории (2016) 4K HDR Remux.mkv",
         {"title": "Изгой-один: Звездные войны. Истории / Rogue One: A Star Wars Story / 2016", "name": "Изгой-один: Звёздные войны. Истории", "orig": "Rogue One: A Star Wars Story", "year": 2016, "tmdb_id": 330459, "tmdb_kind": "movie"}),
        ("Пираты Карибского моря - Сундук мертвеца (2006) 4K HDR Remux.mkv",
         {"title": "Пираты Карибского моря: Сундук мертвеца / Pirates of the Caribbean: Dead Man's Chest / 2006", "name": "Пираты Карибского моря: Сундук мертвеца", "orig": "Pirates of the Caribbean: Dead Man's Chest", "year": 2006, "tmdb_id": 58, "tmdb_kind": "movie"}),
        ("Железный человек (2008) 4K DV Remux/Железный Человек 2.UHD.DV.BluRay.Remux.by 542.mkv",
         {"title": "Железный человек (Трилогия) / Iron Man: Trilogy / 2008-2013", "name": "Железный человек", "orig": "Iron Man", "year": 2008, "tmdb_id": 1726, "tmdb_kind": "movie"}),
        ("James Bond/007 - Спектр (2015) 4K DV Remux.mkv",
         {"title": "Джеймс Бонд 007: СПЕКТР / James Bond 007: Spectre / 2015", "name": "007: Спектр", "orig": "Spectre", "year": 2015, "tmdb_id": 206647, "tmdb_kind": "movie"}),
        ("Дюна - Часть вторая (2024) 4K DV Remux.mkv",
         {"title": "Дюна: Часть вторая / Dune: Part Two / 2024", "name": "Дюна: Часть вторая", "orig": "Dune: Part Two", "year": 2024, "tmdb_id": 693134, "tmdb_kind": "movie"}),
        ("StarWars.Saga/Звёздные войны - Эпизод 3 - Месть ситхов (2005).mkv",
         {"title": "Звездные войны: Эпизод 3 - Месть Ситхов / Star Wars Episode III - Revenge of the Sith / 2005", "name": "Звёздные войны: Эпизод 3 - Месть ситхов", "orig": "Star Wars: Episode III - Revenge of the Sith", "year": 2005, "tmdb_id": 1895, "tmdb_kind": "movie"}),
    ]
    for pth, rel_r in good_sz_pairs:
        meta = app._guess_meta_from_name(pth)
        check(f"23b. _title_matches_release accepts {pth.split('/')[-1][:24]!r}",
              app._title_matches_release(pth, meta, rel_r) is True)

    # 23c. lib_clean_mismatch_v1 сбрасывает битые записи и не трогает валидные
    test_lib = [
        {"loc": "router:download", "path": "Матрица 1-4 UHD DV by 542/Матрица 1.UHD.DV.BluRay.Remux.by 542.mkv",
         "title": "Матрица 1", "year": 2021, "tmdb": 423108, "tsrc": "раздача",
         "trel": "Заклятие 3: По воле дьявола / The Conjuring: The Devil Made Me Do It / 2021",
         "v": 33, "a": 4, "label": "4K DV Remux, RUS дубляж AI TrueHD Atmos", "ff": [{"codec_type": "audio"}]},
        {"loc": "pc:Films1", "path": "Изгой-один - Звёздные войны. Истории (2016) 4K HDR Remux.mkv",
         "title": "Изгой-один: Звёздные войны. Истории", "year": 2016, "tmdb": 330459, "tsrc": "раздача",
         "trel": "Изгой-один: Звездные войны. Истории / Rogue One: A Star Wars Story / 2016",
         "v": 32, "a": 4, "label": "4K HDR Remux, RUS дубляж TrueHD Atmos (RusAtmos)"},
    ]
    app.state_set("library", json.dumps(test_lib, ensure_ascii=False))
    app.state_set("lib_clean_mismatch_v1", "")
    app.lib_clean_mismatch_v1()
    cleaned_lib = json.loads(app.state_get("library", "[]"))
    c_mx = cleaned_lib[0]
    c_r1 = cleaned_lib[1]
    check("23c. lib_clean_mismatch_v1 clears Conjuring 3 from Matrix 1",
          c_mx.get("tmdb") is None and not c_mx.get("trel") and "ff" not in c_mx and c_mx.get("year") is None,
          f"got {c_mx}")
    check("23d. lib_clean_mismatch_v1 keeps valid Rogue One",
          c_r1.get("tmdb") == 330459 and c_r1.get("tsrc") == "раздача", f"got {c_r1}")

    # 23e. Прямое сравнение в pair (Изгой-один / Сундук мертвеца)
    vs_new, cls_new = app._pair_badge("new", 4, 32, 2, 33)
    vs_old, cls_old = app._pair_badge("old", 4, 32, 2, 33)
    check("23e. pair badge clear on new Atmos vs old DV DD 5.1",
          cls_new == "ok" and "лучше по звуку" in vs_new.lower() and "hdr vs dv" in vs_new.lower()
          and cls_old == "vid" and "хуже по звуку" in vs_old.lower() and "лучше по звуку" not in vs_old.lower(),
          f"new=({vs_new!r}, {cls_new}) old=({vs_old!r}, {cls_old})")
    vs_new_w, cls_new_w = app._pair_badge("new", 2, 33, 4, 32)
    vs_old_w, cls_old_w = app._pair_badge("old", 2, 33, 4, 32)
    check("23f. pair badge warns if new copy has worse audio than old",
          cls_new_w == "mix" and "хуже по звуку" in vs_new_w.lower() and cls_old_w == "ok",
          f"new=({vs_new_w!r}, {cls_new_w}) old=({vs_old_w!r}, {cls_old_w})")

    # 23g. _pack_base_query чистит имя сборника для поиска коллекции в TMDB
    check("23g. _pack_base_query('Матрица. Квадрология') == 'Матрица'",
          app._pack_base_query("Матрица. Квадрология") == "Матрица",
          f"got {app._pack_base_query('Матрица. Квадрология')!r}")
    check("23h. _pack_base_query('Матрица 1-4 UHD DV by 542') == 'Матрица'",
          app._pack_base_query("Матрица 1-4 UHD DV by 542") == "Матрица",
          f"got {app._pack_base_query('Матрица 1-4 UHD DV by 542')!r}")

    # 24. Прямая привязка описания/ffprobe скачанной раздачи (в т.ч. сборников) к файлам в коллекции
    mx_rel = {
        "hash": "f99edb3d16451a80283463eda2a9e8ea1fccacc9", "film_key": "матрицаквадрология:матрицаквадрология",
        "title": "Матрица. Квадрология / The Matrix. Quadrology / 1999-2021 / UHD BDRemux 2160p | 4K | HDR | Dolby Vision Profile 8 | D",
        "rv": 33, "ra": 4, "quality": 2160, "videotype": "hdr", "voices": '["Дубляж"]', "size": int(265.9 * 2**30),
        "ffprobe": json.dumps([
            ff_track("truehd", 8, "rus", "Dub TrueHD RusATMOS", bps=4972000),
            ff_track("eac3", 8, "rus", "Dub RusATMOS E-AC-3 Custom by 542", bps=1664000),
            ff_track("truehd", 8, "eng", "Original TrueHD", bps=4419000),
        ]),
    }
    e_mx = {"loc": "router:download", "path": "Матрица 1-4 UHD DV by 542/Матрица (1999) 4K DV Remux.mkv",
            "title": "Матрица", "year": 1999, "v": 33, "a": 0, "label": "4K DV Remux, RUS ?", "tsrc": "диск"}
    app._apply_release_meta(e_mx, mx_rel)
    check("24a. _apply_release_meta binds thash, ra=4, ffprobe and RusAtmos label from pack",
          e_mx.get("thash") == mx_rel["hash"] and e_mx.get("a") == 4 and e_mx.get("tsrc") == "раздача"
          and "RusAtmos" in (e_mx.get("label") or "") and len(e_mx.get("ff") or []) == 3,
          f"got {e_mx}")
    found_rel = app._find_torrent_rel_for_path(
        "Матрица 1-4 UHD DV by 542/Матрица - Перезагрузка (2003) 4K DV Remux.mkv",
        {"Матрица 1-4 UHD DV by 542": mx_rel["hash"]},
        {mx_rel["hash"]: mx_rel},
    )
    check("24b. _find_torrent_rel_for_path matches file inside pack folder to parent torrent release",
          found_rel is not None and found_rel["hash"] == mx_rel["hash"])
    # col_best не должен перетирать label/ha записи с thash случайной раздачей похожего размера
    with app.db() as c:
        c.execute(
            "INSERT OR REPLACE INTO films(key,kind,name,orig,year,tmdb_id,tmdb_kind,tmdb_done,hidden) "
            "VALUES('mx_reload:test','movie','Матрица: Перезагрузка','The Matrix Reloaded',2003,604,'movie',1,0)"
        )
        c.execute(
            "INSERT OR REPLACE INTO releases(hash,film_key,title,quality,size,ffprobe,voices,rv,ra,score,hidden,created,sid) "
            "VALUES('h_mx_dd','mx_reload:test','Матрица: Перезагрузка 2003 4K HDR Remux',2160,?,?,?,32,2,50,0,1700000000,10)",
            (int(76.3 * 2**30), json.dumps([ff_track("ac3", 6, "rus", "Дубляж", bps=640000)]), '["Дубляж"]'),
        )
    app.SEARCH_IDX.update(rows=app._search_index(), ts=9999999999)
    app.COL_BEST.update(ts=0, sig="", data={})
    mx2_entry = dict(e_mx, path="Матрица 1-4 UHD DV by 542/Матрица - Перезагрузка (2003) 4K DV Remux.mkv",
                     title="Матрица: Перезагрузка", orig="The Matrix Reloaded", year=2003, tmdb=604, gb=76.3)
    app.state_set("library", json.dumps([mx2_entry], ensure_ascii=False))
    cb = app.col_best([mx2_entry], wait=True).get(app.col_key(mx2_entry)) or {}
    check("24c. col_best trusts bound thash/ff over equal-size DD 5.1 release",
          cb.get("ha") == 4 and cb.get("vcls") == "ok" and not cb.get("real_label"),
          f"got {cb}")

    # 25. Явная формулировка «На трекере лучше звук» и сравнение всех дублей (не только pair)
    with app.db() as c:
        c.execute(
            "INSERT OR REPLACE INTO releases(hash,film_key,title,quality,size,ffprobe,voices,rv,ra,score,hidden,created,sid) "
            "VALUES('h_mx_1080','mx_reload:test','Матрица: Перезагрузка 2003 1080p Remux',1080,?,?,?,21,3,50,0,1700000000,10)",
            (int(35 * 2**30), json.dumps([ff_track("truehd", 8, "rus", "Дубляж", bps=4200000)]), '["Дубляж"]'),
        )
    mx2_old = {"loc": "pc:1 5Gb", "path": "Matrix - Trilogy/The Matrix- Reloaded.mkv",
               "title": "Матрица: Перезагрузка", "orig": "The Matrix Reloaded", "year": 2003,
               "tmdb": 604, "gb": 70.1, "v": 33, "a": 2, "label": "4K DV Remux, RUS 5.1"}
    app.state_set("library", json.dumps([mx2_old], ensure_ascii=False))
    app.COL_BEST.update(ts=0, sig="", data={})
    cb_old = app.col_best([mx2_old], wait=True).get(app.col_key(mx2_old)) or {}
    check("25a. col_best mix label explicitly says 'На трекере лучше звук'",
          cb_old.get("vcls") == "mix" and (cb_old.get("vs") or "").startswith("На трекере лучше звук"),
          f"got {cb_old}")

    dup_items = [
        {"id": "pc:1 5Gb|old.mkv", "title": "Матрица", "orig": "The Matrix", "year": 1999, "gb": 52.5,
         "bkey": "матрица:thematrix", "ha": 2, "hv": 33, "label": "4K DV Remux, RUS 5.1",
         "vs": "На трекере лучше звук (хуже видео): 1080p Remux", "vcls": "mix", "after": 1, "fresh": 10},
        {"id": "router:download|new.mkv", "title": "Матрица", "orig": "The Matrix", "year": 1999, "gb": 58.8,
         "bkey": "матрица:thematrix", "ha": 4, "hv": 33,
         "label": "4K DV Remux, RUS дубляж TrueHD Atmos (RusAtmos)", "vs": "У вас лучшая", "vcls": "ok"},
    ]
    app._apply_dup_badges(dup_items, {})
    check("25b. _apply_dup_badges marks weaker non-pair duplicate as 'Есть дубль лучше' (vid)",
          dup_items[0]["vcls"] == "vid" and "есть дубль лучше" in dup_items[0]["vs"].lower()
          and "58.8" in dup_items[0]["vs"] and dup_items[0].get("after") is None
          and dup_items[1]["vcls"] == "ok" and dup_items[1]["vs"] == "У вас лучшая",
          f"got {dup_items}")

    pair_items = [
        {"id": "a", "title": "Изгой-один", "year": 2016, "gb": 66.9, "pair": "p1", "pair_role": "old",
         "bkey": "rogue1", "ha": 2, "hv": 33, "vs": "Старая копия: хуже по звуку, чем новая", "vcls": "vid"},
        {"id": "b", "title": "Изгой-один", "year": 2016, "gb": 48.9, "pair": "p1", "pair_role": "new",
         "bkey": "rogue1", "ha": 4, "hv": 32, "vs": "Новая копия: лучше по звуку · видео проще (HDR vs DV)", "vcls": "ok"},
    ]
    app._apply_dup_badges(pair_items, {})
    check("25c. _apply_dup_badges leaves active pair badges untouched",
          pair_items[0]["vs"] == "Старая копия: хуже по звуку, чем новая"
          and pair_items[1]["vs"] == "Новая копия: лучше по звуку · видео проще (HDR vs DV)")

    if failed:
        print(f"\nFAILED {len(failed)} check(s).")
        sys.exit(1)
    print("\nALL CHECKS PASSED.")


def run_live(base_url="http://192.168.1.117:8099"):
    """Живой read-only аудит всех вкладок Витрины (запускать после деплоя и перед сдачей)."""
    base_url = base_url.rstrip("/")
    failed = []
    junk_re = re.compile(r"(?:\b(?:krat\d*|thd|core|dublyazh)\b|(?<![а-яё])дублированный\b|-?\d+(?:\.\d+)?\s*db\b|_\{|№)", re.I)

    def get(path, timeout=30):
        with urllib.request.urlopen(base_url + path, timeout=timeout) as r:
            return json.loads(r.read().decode("utf-8"))

    def check(name, problems):
        if problems:
            failed.append((name, problems))
            print(f"FAIL: {name} ({len(problems)})")
            for p in problems[:5]:
                print(f"      - {p}")
        else:
            print(f"OK:   {name}")

    # 1. /api/status
    st = get("/api/status")
    st_bad = []
    if st.get("last_error") is not None:
        st_bad.append(f"last_error={st.get('last_error')!r}")
    if st.get("tmdb") is not True:
        st_bad.append(f"tmdb={st.get('tmdb')!r}")
    check("L1. /api/status healthy", st_bad)

    # 2. Сериалы: без пустого season, без явных фильмов без серий, год сезона совпадает с заголовком r0
    no_season, movie_in_serial, bad_year = [], [], []
    seen_s = set()
    for tab in ("week", "month", "top"):
        items = get(f"/api/films?tab={tab}&kind=serial")
        for x in items:
            key = x.get("key")
            if key in seen_s:
                continue
            seen_s.add(key)
            name, yr, season = x.get("name") or "", x.get("year") or 0, x.get("season") or ""
            r0 = (x.get("releases") or [{}])[0]
            rt = r0.get("title") or ""
            if not season:
                no_season.append(f"{tab}: {key} {name!r} ({yr})")
            if not (r0.get("episodes") or "") and re.search(r"\b(?:bdremux|blu-?ray\s*remux|uhd\s*bdremux)\b|\[movie\]|\(фильм\)", rt, re.I) \
                    and not re.search(r"сезон|season|\bS\d{1,2}\b|сери[ия]", rt, re.I):
                movie_in_serial.append(f"{tab}: {key} {name!r} | {rt[:70]}")
            if yr and not re.search(r"\b(?:19|20)\d{2}\s*[-–]\s*(?:19|20)\d{2}\b", rt):
                yrs = [int(y) for y in re.findall(r"(?:\(|/\s*)((?:19|20)\d{2})(?:\)|\s*/)", rt)]
                uniq_yrs = sorted(set(yrs))
                if len(uniq_yrs) == 1 and abs(uniq_yrs[0] - yr) > 1:
                    bad_year.append(f"{tab}: {key} card={yr} title={uniq_yrs[0]} | {rt[:65]}")
    check("L2a. serials all have season", no_season)
    check("L2b. serials contain no movie remuxes without episodes", movie_in_serial)
    check("L2c. serials season year matches single title year", bad_year)

    # 3. Концерты: нет драм/мелодрам/комедий/триллеров/боевиков без «музык»
    bad_conc = []
    for tab in ("week", "month", "top"):
        for x in get(f"/api/films?tab={tab}&kind=concert"):
            gl = (x.get("genres") or "").lower()
            if gl and "музык" not in gl and any(g in gl for g in ("мелодрам", "драм", "комед", "триллер", "боевик")):
                bad_conc.append(f"{tab}: {x.get('key')} {x.get('name')!r} [{gl}]")
    check("L3. concerts have no non-music dramas/movies", bad_conc)
    top_conc = get("/api/films?tab=top&kind=concert")
    check("L3b. concerts top tab is non-empty", [] if len(top_conc) > 0 else ["top/concert returned 0 items"])

    # 4. Звук level=4 & level=3
    s4_bad, s_junk = [], []
    for lv in ("4", "3"):
        for x in get(f"/api/sound?level={lv}&kind=movie"):
            rel = x.get("rel") or ""
            if junk_re.search(rel):
                s_junk.append(f"lv{lv}: {x.get('title')!r} -> {rel}")
            if lv == "4":
                has_at = bool(re.search(r"atmos|dts[:\- ]?x\b", rel, re.I))
                if not has_at and re.search(r"truehd\s*7\.1|dts-?hd", rel, re.I):
                    s4_bad.append(f"{x.get('title')!r} -> {rel}")
    check("L4a. sound level=4 has no plain TrueHD 7.1 / DTS-HD MA", s4_bad)
    check("L4b. sound labels have no junk tokens", s_junk)

    # 5. Все ленты: бейджи RU Atmos vs дорожки audio, мусор в nice, 2.0 vs 5.1/lossless MVO
    badge_bad, nice_junk, mvo_deg = [], [], []
    for tab, kind in (("top", "movie"), ("top", "serial"), ("month", "movie")):
        for x in get(f"/api/films?tab={tab}&kind={kind}"):
            for r in (x.get("releases") or [])[:2]:
                badges = [b[1] for b in (r.get("badges") or [])]
                aud = r.get("audio") or []
                ru_aud = [a for a in aud if a.get("ru")]
                for a in ru_aud:
                    nc = a.get("nice") or ""
                    if junk_re.search(nc):
                        nice_junk.append(f"{tab}/{kind}: {x.get('name')!r} -> {nc!r}")
                if any(re.search(r"\bRU\??\s+Atmos\b", b) for b in badges):
                    ok_at = any(
                        (a.get("codec") or "") in ("TrueHD", "DD+")
                        and re.search(r"atmos|rus\s?atmos", a.get("title") or "", re.I)
                        for a in ru_aud
                    )
                    if not ok_at:
                        badge_bad.append(f"{tab}/{kind}: {x.get('name')!r} badges={badges}")
                has_mvo_51 = any(
                    a.get("ch") in ("5.1", "6.1", "7.1", "7.1.4")
                    and re.search(r"mvo|многогол|hdrezka|lostfilm|tvshows|red head|jaskier|союз видео", a.get("title") or "", re.I)
                    for a in ru_aud
                )
                if has_mvo_51 and any(re.search(r"\b2\.0\b", b) for b in badges):
                    mvo_deg.append(f"{tab}/{kind}: {x.get('name')!r} badges={badges}")
    check("L5a. RU Atmos badge matches actual TrueHD/DD+ Atmos track", badge_bad)
    check("L5b. audio nice labels have no junk tokens", nice_junk)
    check("L5c. 5.1/lossless MVO not degraded to 2.0 badge", mvo_deg)

    # 6. Коллекция: нет ложных up (Atmos -> не-Atmos или одинаковая подпись)
    col_bad = []
    col_data = get("/api/collection")
    for x in col_data.get("items") or []:
        if x.get("vcls") == "up":
            cur = (x.get("label") or "").lower()
            vs = (x.get("vs") or "").lower()
            cur_at = "atmos" in cur or "dts:x" in cur or "dts-x" in cur
            new_at = "atmos" in vs or "dts:x" in vs or "dts-x" in vs
            if cur_at and not new_at:
                col_bad.append(f"{x.get('title')!r}: have={x.get('label')!r} vs={x.get('vs')!r}")
    check("L6. collection vcls=up never downgrades Atmos/DTS:X", col_bad)

    # L6b. В парах старая копия с меньшим рангом звука никогда не помечается «Лучше по звуку»
    pair_bad = []
    by_pair = {}
    for x in col_data.get("items") or []:
        if x.get("pair"):
            by_pair.setdefault(x["pair"], {})[x.get("pair_role")] = x
    for pid, pr in by_pair.items():
        nw, od = pr.get("new"), pr.get("old")
        if nw and od and (nw.get("ha") or 0) > (od.get("ha") or 0):
            if od.get("vcls") in ("up", "mix") or "лучше по звуку" in (od.get("vs") or "").lower():
                pair_bad.append(f"{od.get('title')!r} old: vs={od.get('vs')!r} vcls={od.get('vcls')!r}")
            if "у вас звук лучше" in (nw.get("vs") or "").lower():
                pair_bad.append(f"{nw.get('title')!r} new: vs={nw.get('vs')!r}")
    check("L6b. collection pair badges clearly label new vs old audio", pair_bad)

    # L6c. Матрица 1-4 не должны ссылаться на чужие фильмы (Заклятие 3, Гемини, Дикий робот, Человек-паук)
    mx_bad = []
    for x in col_data.get("items") or []:
        cid = x.get("id") or ""
        if "Матрица 1-4" in cid or re.match(r"Матрица [1-4]\b", x.get("title") or ""):
            bk = (x.get("bkey") or "").lower()
            if any(w in bk for w in ("заклятие", "гемини", "дикийробот", "человекпаук", "conjuring", "gemini", "wildrobot", "spiderman")):
                mx_bad.append(f"{x.get('title')!r} ({x.get('year')}) -> {bk}")
    check("L6c. Matrix 1-4 have no bogus size-matched TMDB/bkey", mx_bad)

    # L6d. Матрица 1-4 на SSD роутера должны иметь реальный RusAtmos из описания раздачи, а не RUS ? / DD 5.1
    mx_aud_bad = []
    for x in col_data.get("items") or []:
        cid = x.get("id") or ""
        if "Матрица 1-4" in cid:
            lbl = x.get("label") or ""
            if "rusatmos" not in lbl.lower() or x.get("ha") != 4 or x.get("vcls") != "ok":
                mx_aud_bad.append(f"{x.get('title')!r} ({x.get('gb')}G): ha={x.get('ha')} vcls={x.get('vcls')} lbl={lbl!r}")
    check("L6d. Matrix 1-4 inherit RusAtmos audio directly from quadrology release", mx_aud_bad)

    # L6e. Нет двусмысленной формулировки «Лучше по звуку» без «На трекере»
    ambig_vs = [
        f"{x.get('title')!r}: {x.get('vs')!r}"
        for x in col_data.get("items") or []
        if (x.get("vs") or "").startswith("Лучше по звуку")
    ]
    check("L6e. collection has no ambiguous 'Лучше по звуку' prefix", ambig_vs)

    # L6f. У слабых дублей (без pair) при наличии лучшей локальной копии не предлагается трекер
    dup_bad = []
    by_bk = {}
    for x in col_data.get("items") or []:
        if not x.get("pair") and x.get("bkey"):
            by_bk.setdefault(x["bkey"], []).append(x)
    for bk, grp in by_bk.items():
        if len(grp) < 2:
            continue
        max_ha = max((it.get("ha") or 0) for it in grp)
        for it in grp:
            if (it.get("ha") or 0) < max_ha and it.get("vcls") in ("up", "mix"):
                dup_bad.append(f"{it.get('title')!r} ({it.get('gb')}G): vcls={it.get('vcls')} vs={it.get('vs')!r}")
    check("L6f. weaker non-pair duplicates point to better local copy instead of tracker", dup_bad)

    # 7. Загрузки: нет done=True при got_gb==0 и size_gb>0
    dl_bad = []
    for x in get("/api/films?tab=dl"):
        dl = x.get("dl") or {}
        if dl.get("done") is True and (dl.get("size_gb") or 0) > 0 and (dl.get("got_gb") or 0) == 0:
            dl_bad.append(f"{x.get('name')!r}: size={dl.get('size_gb')} got={dl.get('got_gb')}")
    check("L7. downloads done items have got_gb > 0", dl_bad)

    # 8. Поиск + скрытые: Довод открывается через /api/card?full=1
    srch_bad = []
    hits = get("/api/search?q=" + urllib.parse.quote("Довод"))
    if not hits:
        srch_bad.append("search returned no results for 'Довод'")
    else:
        for h in hits[:3]:
            card = get("/api/card?key=" + urllib.parse.quote(h["key"]) + "&full=1")
            if card.get("error") or not (card.get("releases") or []):
                srch_bad.append(f"{h['key']} (hidden={h.get('hidden')}): {card.get('error') or 'no releases'}")
    check("L8. search hidden film opens in /api/card?full=1", srch_bad)

    if failed:
        print(f"\nLIVE AUDIT FAILED: {len(failed)} check(s).")
        sys.exit(1)
    print("\nALL LIVE CHECKS PASSED.")


if __name__ == "__main__":
    if len(sys.argv) > 1 and sys.argv[1] == "--live":
        run_live(sys.argv[2] if len(sys.argv) > 2 else "http://192.168.1.117:8099")
    else:
        run_all()
