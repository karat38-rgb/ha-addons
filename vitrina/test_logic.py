#!/usr/bin/env python3
"""Автотест системных инвариантов Витрины (запускать перед каждым деплоем).

Проверяет логику разбора звука, ранжирования, фильтрации DVO/AVO, очистки студий,
определения концертов, бейджей, hidden-поиска и миграции v4 на изолированной временной БД.
"""
import json
import os
import sys
import tempfile

_TMP = tempfile.mkdtemp(prefix="vitrina_test_")
os.environ["VITRINA_DATA"] = _TMP
os.environ["BLACKROOM"] = "0"

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import app  # noqa: E402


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

    if failed:
        print(f"\nFAILED {len(failed)} check(s).")
        sys.exit(1)
    print("\nALL CHECKS PASSED.")


if __name__ == "__main__":
    run_all()
