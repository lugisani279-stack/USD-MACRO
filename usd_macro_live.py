#!/usr/bin/env python3
"""USD Macro Live. Run: python usd_macro_live.py  then open http://127.0.0.1:8000
Forecasts/schedule: Forex Factory weekly export. Actuals: FRED (free API key)."""
import json, os, sqlite3, sys, threading, time, urllib.request
from datetime import datetime, timezone
from html import escape
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

HERE = Path(__file__).resolve().parent
DB = HERE / "usd_macro.db"
FF_URL = "https://nfs.faireconomy.media/ff_calendar_thisweek.json"
FRED = "https://api.stlouisfed.org/fred/"

# name, FRED series, transform, USD sign, weight, typical surprise, Forex Factory titles
IND = [
 ("Core PCE m/m","PCEPILFE","mom",1,3,.1,["Core PCE Price Index m/m"]),
 ("CPI m/m","CPIAUCSL","mom",1,2,.1,["CPI m/m"]),
 ("Core CPI m/m","CPILFESL","mom",1,3,.1,["Core CPI m/m"]),
 ("CPI y/y","CPIAUCNSA","yoy",1,2,.1,["CPI y/y"]),
 ("PPI m/m","PPIFIS","mom",1,1,.2,["PPI m/m"]),
 ("Nonfarm payrolls (K)","PAYEMS","diff",1,3,60,["Non-Farm Employment Change"]),
 ("Unemployment rate","UNRATE","level",-1,3,.1,["Unemployment Rate"]),
 ("Hourly earnings m/m","CES0500000003","mom",1,2,.1,["Average Hourly Earnings m/m"]),
 ("Jobless claims (K)","ICSA","thou",-1,1,10,["Unemployment Claims"]),
 ("JOLTS openings (M)","JTSJOL","thou",1,1,.25,["JOLTS Job Openings"]),
 ("ADP jobs (K)","ADPMNUSNERSA","diffk",1,1,50,["ADP Non-Farm Employment Change"]),
 ("Retail sales m/m","RSAFS","mom",1,2,.3,["Retail Sales m/m"]),
 ("Core retail sales m/m","RSFSXMV","mom",1,2,.3,["Core Retail Sales m/m"]),
 ("GDP q/q","A191RL1Q225SBEA","level",1,3,.4,["Advance GDP q/q","Prelim GDP q/q","Final GDP q/q"]),
 ("Durable goods m/m","DGORDER","mom",1,1,1.0,["Durable Goods Orders m/m"]),
 ("Industrial production m/m","INDPRO","mom",1,1,.3,["Industrial Production m/m"]),
]
IND += [(n,i,k,g,w,sc,t) for n,i,k,g,w,sc,t in [
 ("PCE y/y","PCEPI","yoy",1,1,.1,[]), ("Core PCE y/y","PCEPILFE","yoy",1,2,.1,[]),
 ("Core CPI y/y","CPILFENS","yoy",1,2,.1,[]),
 ("Personal income m/m","PI","mom",1,1,.2,["Personal Income m/m"]),
 ("Personal spending m/m","PCE","mom",1,2,.2,["Personal Spending m/m"]),
 ("Housing starts (M)","HOUST","thou",1,1,.08,["Housing Starts"]),
 ("Building permits (M)","PERMIT","thou",1,1,.06,["Building Permits"]),
 ("New home sales (K)","HSN1F","level",1,1,30,["New Home Sales"]),
 ("Existing home sales (M)","EXHOSLUSM495S","mil",1,1,.1,["Existing Home Sales"]),
 ("Trade balance (B)","BOPGSTB","thou",1,1,4,["Trade Balance"]),
 ("Empire State index","GACDISA066MSFRBNY","level",1,1,6,["Empire State Manufacturing Index"]),
 ("Philly Fed index","GACDFSA066MSFRBPHI","level",1,1,6,["Philly Fed Manufacturing Index"]),
 ("Michigan sentiment","UMCSENT","level",1,1,3,[]),
 ("Fed funds upper limit","DFEDTARU","rate",1,3,.25,["Federal Funds Rate"])]]
SECTORS = {"Inflation": (3, "PCEPILFE PCEPI CPIAUCSL CPILFESL CPIAUCNSA CPILFENS PPIFIS"),
 "Jobs": (3, "PAYEMS UNRATE CES0500000003 ICSA JTSJOL ADPMNUSNERSA"),
 "Growth and spending": (3, "RSAFS RSFSXMV A191RL1Q225SBEA PI PCE UMCSENT"),
 "Business": (1, "DGORDER INDPRO GACDISA066MSFRBNY GACDFSA066MSFRBPHI"),
 "Housing": (1, "HOUST PERMIT HSN1F EXHOSLUSM495S"),
 "Trade": (.5, "BOPGSTB"), "Fed policy": (2, "DFEDTARU")}
STATUS = {"ff": "not fetched yet", "fred": "not fetched yet"}

def db():
    c = sqlite3.connect(DB, timeout=30)
    c.executescript("""
    CREATE TABLE IF NOT EXISTS events(title TEXT, ts REAL, impact TEXT, forecast TEXT, previous TEXT, PRIMARY KEY(title,ts));
    CREATE TABLE IF NOT EXISTS latest2(series TEXT, kind TEXT, obs TEXT, value REAL, prior REAL, updated REAL, PRIMARY KEY(series,kind));
    CREATE TABLE IF NOT EXISTS releases(title TEXT, ts REAL, series TEXT, obs TEXT, actual REAL, forecast REAL, PRIMARY KEY(title,ts));
    CREATE TABLE IF NOT EXISTS history(ts REAL, score REAL);
    CREATE TABLE IF NOT EXISTS meta(k TEXT PRIMARY KEY, v REAL);""")
    return c

def get(url):
    req = urllib.request.Request(url, headers={"User-Agent": "usd-macro-live/1.0"})
    with urllib.request.urlopen(req, timeout=20) as r:
        return json.load(r)

def num(s):
    """'0.3%' -> (0.3, 1 decimal); '175K' -> (175.0, 0)."""
    s = (s or "").strip().replace(",", "").rstrip("%KMBT")
    try:
        return float(s), len(s.split(".")[1]) if "." in s else 0
    except ValueError:
        return None, 0

def transform(v, kind, d):
    """v is newest-first. Returns the newest reading in Forex Factory's units."""
    if kind == "mom": return (v[0] / v[1] - 1) * 100
    if kind == "yoy":   # match by date: a month can be missing
        base = dict(zip(d, v)).get(str(int(d[0][:4]) - 1) + d[0][4:])
        return None if base is None else (v[0] / base - 1) * 100
    if kind == "mil": return v[0] / 1e6
    if kind == "rate": return v[0]
    if kind == "diff": return v[0] - v[1]
    if kind == "diffk": return (v[0] - v[1]) / 1000
    if kind == "thou": return v[0] / 1000
    return v[0]

def fetch_ff(c):
    row = c.execute("SELECT v FROM meta WHERE k='ff'").fetchone()
    if row and time.time() - row[0] < 3700:   # the export only changes hourly
        if STATUS["ff"] == "not fetched yet": STATUS["ff"] = "using saved calendar"
        return
    c.execute("REPLACE INTO meta VALUES('ff',?)", (time.time(),)); c.commit()
    data = get(FF_URL)
    # Drop future rows first so rescheduled events don't linger.
    c.execute("DELETE FROM events WHERE ts>?", (time.time(),))
    for e in data:
        if e.get("country") == "USD":
            ts = datetime.fromisoformat(e["date"]).timestamp()
            c.execute("REPLACE INTO events VALUES(?,?,?,?,?)",
                      (e["title"], ts, e.get("impact"), e.get("forecast"), e.get("previous")))
    c.commit()
    STATUS["ff"] = "ok " + datetime.now().strftime("%H:%M")

def fetch_fred(c, key):
    errors = []
    for name, sid, kind, _, _, _, titles in IND:
        try:
            q = f"series_id={sid}&api_key={key}&file_type=json"
            upd = get(f"{FRED}series?{q}")["seriess"][0]["last_updated"]
            updated = datetime.fromisoformat(upd + ":00").timestamp()
            obs = get(f"{FRED}series/observations?{q}&sort_order=desc&limit={200 if kind == 'rate' else 16}")["observations"]
            obs = [o for o in obs if o["value"] != "."]
            v = [float(o["value"]) for o in obs]
            d = [o["date"] for o in obs]
            value = transform(v, kind, d)
            prior = next((x for x in v if x != v[0]), v[0]) if kind == "rate" else transform(v[1:], kind, d[1:])
            if value is None: continue
            c.execute("REPLACE INTO latest2 VALUES(?,?,?,?,?,?)", (sid, kind, obs[0]["date"], value, prior, updated))
            # Link a fresh FRED update to the Forex Factory release it belongs to.
            marks = ",".join("?" * len(titles))
            ev = c.execute(f"SELECT title,ts,forecast FROM events WHERE title IN ({marks}) AND ts<=? AND ts>? ORDER BY ts DESC",
                           (*titles, updated + 300, updated - 3 * 86400)).fetchone()
            # The new Fed rate takes effect the day after the decision.
            if ev and kind == "rate" and d[0] <= datetime.fromtimestamp(ev[1]).strftime("%Y-%m-%d"): ev = None
            if ev:
                fc, dp = num(ev[2])
                c.execute("INSERT OR IGNORE INTO releases VALUES(?,?,?,?,?,?)",
                          (ev[0], ev[1], sid, obs[0]["date"], round(value, dp) if fc is not None else value, fc))
            c.commit()
        except Exception as ex:
            errors.append(f"{name}: {type(ex).__name__}")
        time.sleep(.6)
    STATUS["fred"] = ("problems: " + "; ".join(errors[:4])) if errors else "ok " + datetime.now().strftime("%H:%M")

def score(c):
    rows, sums = [], {}
    for name, sid, kind, sign, w, scale, _ in IND:
        d = c.execute("SELECT obs,value,prior,updated FROM latest2 WHERE series=? AND kind=?", (sid, kind)).fetchone()
        if not d: continue
        obs, value, prior, updated = d
        rel = c.execute("SELECT actual,forecast FROM releases WHERE series=? AND obs=? AND title IN (%s) AND forecast IS NOT NULL ORDER BY ts DESC" % ",".join("?" * len(_)), (sid, obs, *_)).fetchone()
        actual, ref, basis = (rel[0], rel[1], "forecast") if rel else (value, prior, "previous")
        if ref is None: continue
        z = max(-2, min(2, sign * (actual - ref) / scale))
        wt = w * .5 ** (max(0, time.time() - updated) / 86400 / 45)   # old data counts less
        sec = next(k for k, x in SECTORS.items() if sid in x[1].split())
        t = sums.setdefault(sec, [0, 0]); t[0] += z * wt; t[1] += wt
        rows.append((name, obs, actual, ref, basis, z))
    sec = {k: 50 * a / b for k, (a, b) in sums.items() if b}
    w = sum(SECTORS[k][0] for k in sec)
    return (round(sum(SECTORS[k][0] * x for k, x in sec.items()) / w) if w else None), rows, sec

def label(s):
    if s is None: return "Waiting for data"
    if s >= 35: return "Strongly bullish USD"
    if s >= 10: return "Bullish USD"
    if s > -10: return "Neutral USD"
    return "Bearish USD" if s > -35 else "Strongly bearish USD"

def record(c):
    s = score(c)[0]
    last = c.execute("SELECT score FROM history ORDER BY ts DESC LIMIT 1").fetchone()
    if s is not None and (not last or last[0] != s):
        c.execute("INSERT INTO history VALUES(?,?)", (time.time(), s))
    c.commit()

def export(key):
    """Fetch once and write the website to docs/index.html."""
    c = db()
    try: fetch_ff(c)
    except Exception as ex: STATUS["ff"] = f"problem: {ex}"
    fetch_fred(c, key); record(c); c.close()
    html = page().replace("content=30>", "content=300>").replace(
        "Page reloads every 30 seconds.", "Last built " + time.strftime("%d %b %H:%M %Z") + ".")
    (HERE / "docs").mkdir(exist_ok=True)
    (HERE / "docs" / "index.html").write_text(html, encoding="utf-8")

def worker(key):
    while True:
        wait = 900
        try:
            c = db()
            try: fetch_ff(c)
            except Exception as ex: STATUS["ff"] = f"problem: {ex}"
            fetch_fred(c, key)
            record(c)
            # Poll every minute around a tracked release.
            titles = [t for i in IND for t in i[6]]
            marks, now = ",".join("?" * len(titles)), time.time()
            if c.execute(f"SELECT 1 FROM events e WHERE title IN ({marks}) AND ts BETWEEN ? AND ? AND NOT EXISTS(SELECT 1 FROM releases r WHERE r.title=e.title AND r.ts=e.ts)",
                         (*titles, now - 7200, now + 900)).fetchone():
                wait = 60
            c.commit(); c.close()
        except Exception as ex:
            STATUS["fred"] = f"problem: {ex}"
        time.sleep(wait)

CSS = """:root{color-scheme:light dark;--bg:#eef1ea;--ink:#16302b;--mute:#5d716b;--line:#c5cec0;--up:#1f7a4d;--dn:#a8322d}
@media(prefers-color-scheme:dark){:root{--bg:#10201d;--ink:#e3ebe2;--mute:#93a8a0;--line:#2c433d;--up:#5ccf93;--dn:#f0837b}}
body{margin:0 auto;max-width:760px;padding:20px 16px;background:var(--bg);color:var(--ink);font:15px/1.5 system-ui,sans-serif}
h1{font-size:2rem;margin:0;line-height:1.2}h2{font-size:1.05rem;margin:32px 0 6px}
.g{position:relative;height:14px;margin:16px 0 4px;background:linear-gradient(90deg,var(--dn),var(--line),var(--up))}
.n{position:absolute;top:-6px;width:4px;height:26px;background:var(--ink);transform:translateX(-2px)}
.e{display:flex;justify-content:space-between;color:var(--mute)}
.w{overflow-x:auto}table{width:100%;border-collapse:collapse;font-variant-numeric:tabular-nums}
td,th{padding:7px 8px 7px 0;border-bottom:1px solid var(--line);text-align:left}
.up{color:var(--up)}.dn{color:var(--dn)}small{color:var(--mute)}"""

def table(head, rows):
    h = "".join(f"<th>{x}</th>" for x in head)
    return f"<div class=w><table><tr>{h}</tr>{''.join(rows)}</table></div>"

def page():
    c = db()
    s, rows, sectors = score(c)
    ind = []
    for name, obs, actual, ref, basis, z in rows:
        cls, word = ("up", "Bullish") if z > .2 else ("dn", "Bearish") if z < -.2 else ("", "Neutral")
        ind.append(f"<tr><td>{name}<br><small>{obs}</small></td><td>{actual:.2f}</td><td>{ref:.2f}<br><small>{basis}</small></td><td class='{cls}'>{word}</td></tr>")
    tracked = {t for i in IND for t in i[6]}
    ev = []
    for title, ts, impact, fc, prev, actual in c.execute(
        "SELECT e.title,e.ts,e.impact,e.forecast,e.previous,r.actual FROM events e LEFT JOIN releases r USING(title,ts) WHERE e.ts>? ORDER BY e.ts",
        (time.time() - 3 * 86400,)):
        shown = f"{actual:.2f}" if actual is not None else ("pending" if title in tracked else "not scored")
        when = datetime.fromtimestamp(ts).strftime("%a %d %b %H:%M")
        ev.append(f"<tr><td>{escape(title)}<br><small>{when}, {escape(impact or '')}</small></td><td>{escape(fc or '–')}</td><td>{escape(prev or '–')}</td><td>{shown}</td></tr>")
    pts = [r[0] for r in c.execute("SELECT score FROM history ORDER BY ts DESC LIMIT 100")][::-1]
    c.close()
    spark = ""
    if len(pts) > 1:
        xy = " ".join(f"{i*600/(len(pts)-1):.0f},{50-p/2:.0f}" for i, p in enumerate(pts))
        spark = f"<h2>Score history</h2><svg viewBox='0 0 600 100' width=100%><path d='M0 50H600' stroke='var(--line)'/><polyline points='{xy}' fill=none stroke='currentColor' stroke-width=2 /></svg>"
    needle = "" if s is None else f"<div class=n style='left:{(s+100)/2}%'></div>"
    return f"""<!doctype html><meta charset=utf-8><meta name=viewport content="width=device-width,initial-scale=1">
<meta http-equiv=refresh content=30><title>USD Macro Live</title><style>{CSS}</style>
<h1>{label(s)}</h1><small>Score {'–' if s is None else f'{s:+d}'} on a scale of -100 to +100</small>
<div class=g>{needle}</div><div class=e><span>Bearish</span><span>Bullish</span></div>
<h2>By part of the economy</h2>{table(["Area", "Score"], [f"<tr><td>{k}</td><td>{v:+.0f}</td></tr>" for k, v in sectors.items()])}
<h2>What is driving it</h2>{table(["Data", "Actual", "Compared with", "For USD"], ind)}
<h2>Forex Factory calendar, USD</h2>{table(["Event", "Forecast", "Previous", "Actual"], ev)}
{spark}<p><small>Calendar: {escape(STATUS['ff'])}. Actuals: {escape(STATUS['fred'])}. Page reloads every 30 seconds.</small></p>"""

class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        body = page().encode()
        self.send_response(200)
        self.send_header("Content-Type", "text/html; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)
    def log_message(self, *a): pass

# Published figures as of 28 Dec 2026: series, transform, observation date, value
CHECK = [("CPIAUCSL","mom","2026-11-01",-.1), ("CPILFESL","mom","2026-11-01",.2),
 ("CPIAUCNSA","yoy","2026-11-01",3.7), ("CPILFENS","yoy","2026-11-01",2.9),
 ("PAYEMS","diff","2026-11-01",-6), ("UNRATE","level","2026-11-01",4.0),
 ("CES0500000003","mom","2026-11-01",.2), ("PCEPILFE","mom","2026-11-01",.2),
 ("PCEPILFE","yoy","2026-11-01",3.4), ("PCEPI","yoy","2026-11-01",3.8),
 ("PI","mom","2026-11-01",.3), ("PCE","mom","2026-11-01",.4),
 ("A191RL1Q225SBEA","level","2026-07-01",4.3), ("RSAFS","mom","2026-11-01",0.0),
 ("INDPRO","mom","2026-11-01",-.1), ("DGORDER","mom","2026-11-01",-1.6)]

def check():
    c = db()
    for sid, kind, date, want in CHECK:
        row = c.execute("SELECT obs,value FROM latest2 WHERE series=? AND kind=?", (sid, kind)).fetchone()
        name = next(i[0] for i in IND if i[1] == sid and i[2] == kind)
        if not row or row[0] != date: res = "skipped (no data, or a newer month is out)"
        else: res = f"got {row[1]:.2f}, published {want}: " + ("PASS" if abs(row[1] - want) <= .051 else "DIFFERS")
        print(f"{name}: {res}")

def main():
    kf = HERE / "fred_key.txt"
    key = os.getenv("FRED_API_KEY") or (kf.read_text().strip() if kf.exists() else "")
    if not key:
        key = input("Paste your free FRED API key (asked only once): ").strip()
        kf.write_text(key)
    db().close()
    if "--export" in sys.argv:
        return export(key)
    if "--check" in sys.argv:
        fetch_fred(db(), key); print(STATUS["fred"]); return check()
    threading.Thread(target=worker, args=(key,), daemon=True).start()
    host, port = os.getenv("HOST", "127.0.0.1"), int(os.getenv("PORT", "8000"))
    print(f"USD Macro Live is running at http://{host}:{port}")
    ThreadingHTTPServer((host, port), Handler).serve_forever()

if __name__ == "__main__":
    main()
