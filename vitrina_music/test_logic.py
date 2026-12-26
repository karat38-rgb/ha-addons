#!/usr/bin/env python3
"""Автотест логики Витрины Музыка (мульти-индексатор Jackett, парсер, защита ID)."""
import os
import sys
import tempfile

_TMP = tempfile.mkdtemp(prefix="vitrina_music_test_")
os.environ["VM_DATA"] = _TMP

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import app  # noqa: E402


def run_all():
    app.init_db()
    failed = []

    def check(name, cond, detail=""):
        if not cond:
            failed.append((name, detail))
            print(f"FAIL: {name}" + (f" ({detail})" if detail else ""))
        else:
            print(f"OK:   {name}")

    # 1. _map_cats
    check("1a. rutracker maps forum ids to 100000+id", app._map_cats("rutracker", app.CONCERTS_UHD) == "101784")
    check("1b. rutracker-ru maps concerts to 101183", app._map_cats("rutracker-ru", app.CONCERTS_HD) == "101183")
    check("1c. rutracker-ru maps hires to 3040", app._map_cats("rutracker-ru", app.HIRES) == "3040")
    check("1d. generic maps concerts to 3020", app._map_cats("nnmclub", app.CONCERTS_HD) == "3020")
    check("1e. generic maps lossless to 3000,3010,3040", app._map_cats("nnmclub", app.ATMOS) == "3000,3010,3040")

    # 2. active_feeds
    app.OPT["jackett_indexers"] = ["rutracker-ru"]
    feeds, rt_bf = app.active_feeds()
    check("2a. rutracker-ru uses generic feeds without rt backfill", rt_bf is False and any(c == "101183" for _, c in feeds))
    check("2b. rutracker-ru never uses empty cat", all(bool(c) for _, c in feeds))
    check("2c. rutracker-ru drops failing 400 queries",
          not any(q in ("Live", "Concert", "Blu-ray", "Blu-ray Audio", "LPCM") for q, _ in feeds),
          f"feeds={feeds}")
    check("2d. rutracker-ru browses 101183 with empty q", ("", "101183") in feeds)
    app.OPT["jackett_indexers"] = ["kinozal-magnet"]
    kfeeds, kbf = app.active_feeds()
    check("2e. kinozal-magnet uses dedicated Atmos/SACD/Hi-Res feeds",
          kbf is False and ("Atmos", "3000,3020,3040") in kfeeds and ("SACD", "3000,3040") in kfeeds)

    # 3. parse()
    p_flac = app.parse({"title": "Fresh Fox - Seven (2026) FLAC", "cats": [3040]})
    check("3a. parse FLAC -> lossless", p_flac["snd"] == "lossless", f"got {p_flac['snd']!r}")
    p_hi = app.parse({"title": "(Trance) [24 bit / 96 kHz] Royksopp - Only This Moment - 2005, FLAC", "cats": [3040]})
    check("3b. parse 24/96 -> hires", p_hi["snd"] == "hires", f"got {p_hi['snd']!r}")
    p_sacd = app.parse({"title": "(Classic Rock) Grand Funk - 2 Albums Collection (Hybrid SACD) - 1974", "cats": [3040]})
    check("3c. parse SACD -> hires", p_sacd["snd"] == "hires", f"got {p_sacd['snd']!r}")
    p_conc = app.parse({"title": "U.D.O. - Live In Sofia (2012) Blu-ray 1080p", "cats": [101183]})
    check("3d. parse 101183 Blu-ray -> concert hdma", p_conc["kind"] == "concert" and p_conc["snd"] == "hdma",
          f"kind={p_conc['kind']} snd={p_conc['snd']}")
    p_at = app.parse({"title": "Hans Zimmer - Live (2024) Blu-ray 2160p Dolby Atmos TrueHD", "cats": [3020]})
    check("3e. parse Atmos TrueHD -> atmos_hd", p_at["snd"] == "atmos_hd", f"got {p_at['snd']!r}")

    # 4. store(): префикс ID защищает существующие записи RuTracker
    n1 = app.store([{
        "title": "Queen - Live (2020) Blu-ray 1080p", "url": "https://rutracker.org/forum/viewtopic.php?t=12345",
        "link": "magnet:?xt=urn:btih:aaaa", "size": 25 * 2**30, "seeders": 10, "grabs": 100,
        "pub": 1700000000, "cats": [3020], "indexer": "rutracker",
    }])
    n2 = app.store([{
        "title": "Fresh Fox - Seven (2026) FLAC", "url": "https://rutracker.ru/viewtopic.php?t=12345",
        "link": "magnet:?xt=urn:btih:bbbb", "size": 400 * 2**20, "seeders": 5, "grabs": 10,
        "pub": 1700000100, "cats": [3040], "indexer": "rutracker-ru",
    }])
    n3 = app.store([{
        "title": "Cher Lloyd • MIA [2019, Pop, Master, 1080p]", "url": "https://rutracker.ru/viewtopic.php?t=99999",
        "link": "magnet:?xt=urn:btih:cccc", "size": 120 * 2**20, "seeders": 2, "grabs": 3,
        "pub": 1700000200, "cats": [101183], "indexer": "rutracker-ru",
    }])
    n4 = app.store([{
        "title": "U.D.O. - Live In Sofia (2012) BDRip 1080p", "url": "https://rutracker.ru/viewtopic.php?t=88888",
        "link": "magnet:?xt=urn:btih:dddd", "size": 8 * 2**30, "seeders": 5, "grabs": 20,
        "pub": 1700000300, "cats": [101183], "indexer": "rutracker-ru",
    }])
    with app.db() as c:
        tids = sorted(r["tid"] for r in c.execute("SELECT tid FROM rel"))
    check("4a. store keeps both rutracker and rutracker-ru rows",
          n1 == 1 and n2 == 1 and "12345" in tids and "rutracker-ru:12345" in tids,
          f"n=({n1},{n2}) tids={tids}")
    check("4b. store skips tiny non-concert clip from 101183", n3 == 0 and "rutracker-ru:99999" not in tids,
          f"n3={n3} tids={tids}")
    check("4c. store keeps real concert from 101183", n4 == 1 and "rutracker-ru:88888" in tids,
          f"n4={n4} tids={tids}")

    if failed:
        print(f"\nFAILED {len(failed)} check(s).")
        sys.exit(1)
    print("\nALL MUSIC CHECKS PASSED.")


if __name__ == "__main__":
    run_all()
