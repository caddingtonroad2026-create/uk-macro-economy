"""Weekly data pipeline for the UK economy tracker.

Downloads each series from its official source, applies simple transforms,
and writes data/dashboard.json for the page. Also writes data/discovery.json,
which records the structure of sources that are not yet connected.
Runs on GitHub Actions.
"""
import csv
import io
import json
import time
import traceback
from datetime import date, datetime, timezone
from pathlib import Path

import requests

ROOT = Path(__file__).resolve().parent.parent
DATA = ROOT / "data"
START = "2006-01-01"
UA = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/124.0 Safari/537.36",
    "Accept": "*/*",
}
MONTHS = {m: i for i, m in enumerate(
    ["JAN", "FEB", "MAR", "APR", "MAY", "JUN", "JUL", "AUG", "SEP", "OCT", "NOV", "DEC"], 1)}


def get(url, **kw):
    err = None
    for _ in range(3):
        try:
            r = requests.get(url, headers=UA, timeout=90, **kw)
            if r.status_code == 429:
                err = RuntimeError("HTTP 429")
                time.sleep(15)
                continue
            if r.status_code < 500:
                return r
            err = RuntimeError(f"HTTP {r.status_code}")
        except requests.RequestException as e:
            err = e
        time.sleep(4)
    raise err


# ---------------------------------------------------------------- sources

ONS_URI = {
    "IHYQ": "/economy/grossdomesticproductgdp/timeseries/ihyq/qna",
    "IHYR": "/economy/grossdomesticproductgdp/timeseries/ihyr/qna",
    "ECY2": "/economy/grossdomesticproductgdp/timeseries/ecy2/mgdp",
    "S2KU": "/economy/economicoutputandproductivity/output/timeseries/s2ku/ios1",
    "K222": "/economy/economicoutputandproductivity/output/timeseries/k222/diop",
    "D7G7": "/economy/inflationandpriceindices/timeseries/d7g7/mm23",
    "L55O": "/economy/inflationandpriceindices/timeseries/l55o/mm23",
    "DKO8": "/economy/inflationandpriceindices/timeseries/dko8/mm23",
    "D7NN": "/economy/inflationandpriceindices/timeseries/d7nn/mm23",
    "CZBH": "/economy/inflationandpriceindices/timeseries/czbh/mm23",
    "KAI9": "/employmentandlabourmarket/peopleinwork/earningsandworkinghours/timeseries/kai9/lms",
    "KAC3": "/employmentandlabourmarket/peopleinwork/earningsandworkinghours/timeseries/kac3/lms",
    "A2FA": "/employmentandlabourmarket/peopleinwork/earningsandworkinghours/timeseries/a2fa/lms",
    "MGSX": "/employmentandlabourmarket/peoplenotinwork/unemployment/timeseries/mgsx/lms",
    "LF24": "/employmentandlabourmarket/peopleinwork/employmentandemployeetypes/timeseries/lf24/lms",
    "LF2S": "/employmentandlabourmarket/peoplenotinwork/economicinactivity/timeseries/lf2s/lms",
    "AP2Y": "/employmentandlabourmarket/peopleinwork/employmentandemployeetypes/timeseries/ap2y/lms",
    "J5II": "/economy/governmentpublicsectorandtaxes/publicsectorfinance/timeseries/j5ii/pusf",
    "HF6X": "/economy/governmentpublicsectorandtaxes/publicsectorfinance/timeseries/hf6x/pusf",
    "J5EK": "/businessindustryandtrade/retailindustry/timeseries/j5ek/drsi",
    "NRJS": "/economy/grossdomesticproductgdp/timeseries/nrjs/ukea",
    "IKBJ": "/economy/nationalaccounts/balanceofpayments/timeseries/ikbj/mret",
    "N3Y6": "/economy/grossdomesticproductgdp/timeseries/n3y6/qna",
    "AGLX": "/employmentandlabourmarket/peoplenotinwork/outofworkbenefits/timeseries/aglx/unem",
}


def ons_date(s):
    s = s.strip().upper()
    parts = s.split()
    y = int(parts[0])
    if len(parts) == 1:
        return f"{y}-01-01"
    p = parts[1]
    if p.startswith("Q"):
        return f"{y}-{(int(p[1]) - 1) * 3 + 1:02d}-01"
    return f"{y}-{MONTHS[p[:3]]:02d}-01"


def ons_series(cdid):
    uri = ONS_URI[cdid]
    j = get(f"https://www.ons.gov.uk{uri}/data").json()
    for freq in ("months", "quarters", "years"):
        obs = j.get(freq) or []
        pts = []
        for o in obs:
            v = str(o.get("value", "")).strip()
            if v in ("", "x", ".."):
                continue
            try:
                pts.append([ons_date(o["date"]), float(v)])
            except (ValueError, KeyError):
                continue
        if pts:
            meta = j.get("description", {})
            return {
                "points": pts,
                "freq": {"months": "M", "quarters": "Q", "years": "A"}[freq],
                "title": meta.get("title"),
                "released": (meta.get("releaseDate") or "")[:10],
                "url": f"https://www.ons.gov.uk{uri}",
            }
    raise RuntimeError(f"No observations for {cdid}")


def boe_series(code):
    url = (
        "https://www.bankofengland.co.uk/boeapps/database/_iadb-fromshowcolumns.asp"
        f"?csv.x=yes&Datefrom=01/Jan/2005&Dateto=now&SeriesCodes={code}"
        "&CSVF=TN&UsingCodes=Y&VPD=Y&VFD=N"
    )
    text = get(url).text
    if "<html" in text[:500].lower():
        raise RuntimeError("Bank of England returned HTML")
    rows = list(csv.reader(io.StringIO(text.strip())))
    start = next(i for i, r in enumerate(rows) if r and r[0].upper().startswith("DATE"))
    pts = []
    for r in rows[start + 1:]:
        if len(r) < 2 or not r[1].strip():
            continue
        d = datetime.strptime(r[0].strip(), "%d %b %Y").date().isoformat()
        pts.append([d, float(r[1])])
    freq = "D" if len(pts) > 1000 else "M"
    return {
        "points": pts,
        "freq": freq,
        "url": f"https://www.bankofengland.co.uk/boeapps/database/fromshowcolumns.asp?SeriesCodes={code}&UsingCodes=Y",
    }


def landreg_uk_hpi():
    """UK average price and annual change from HM Land Registry's monthly CSV."""
    today = date.today()
    tried = []
    for back in range(0, 6):
        y, m = today.year, today.month - back
        while m <= 0:
            m += 12
            y -= 1
        url = (
            "https://publicdata.landregistry.gov.uk/market-trend-data/house-price-index-data/"
            f"Average-prices-{y}-{m:02d}.csv"
        )
        r = get(url)
        tried.append(f"{url} -> {r.status_code}")
        if r.ok and "," in r.text[:200]:
            break
    else:
        raise RuntimeError("; ".join(tried))
    rd = csv.DictReader(io.StringIO(r.text))
    norm = {k: k.lower().replace("_", "").replace(" ", "") for k in rd.fieldnames}
    price, yoy = [], []
    for row in rd:
        rr = {norm[k]: v for k, v in row.items()}
        if (rr.get("regionname") or "").strip() != "United Kingdom":
            continue
        ds = rr.get("date", "")
        try:
            d = datetime.strptime(ds, "%Y-%m-%d").date()
        except ValueError:
            d = datetime.strptime(ds, "%d/%m/%Y").date()
        d = d.replace(day=1).isoformat()
        if rr.get("averageprice"):
            price.append([d, float(rr["averageprice"])])
        if rr.get("annualchange"):
            yoy.append([d, float(rr["annualchange"])])
    price.sort()
    yoy.sort()
    if not price:
        raise RuntimeError("United Kingdom rows not found")
    return {"price": price, "yoy": yoy, "url": url}


def govuk_attachment(path, must):
    j = get(f"https://www.gov.uk/api/content{path}").json()
    for a in j.get("details", {}).get("attachments", []):
        if must.lower() in (a.get("title") or "").lower() and a.get("url", "").startswith("http"):
            return a["url"]
    raise RuntimeError(f"No attachment matching {must!r} on {path}")


def read_sheet(url, sheet):
    import pandas as pd
    r = get(url)
    r.raise_for_status()
    engine = "odf" if url.lower().endswith(".ods") else None
    return pd.read_excel(io.BytesIO(r.content), sheet_name=sheet, header=None, engine=engine)


def num(x):
    try:
        v = float(str(x).replace(",", "").strip())
        return v if v == v else None
    except ValueError:
        return None


def hmrc_transactions():
    url = govuk_attachment(
        "/government/statistics/monthly-property-transactions-completed-in-the-uk-with-value-40000-or-above",
        "transactions tables")
    out = {"url": url}
    for key, sheet in (("res", "Residential_monthly"), ("nonres", "Non-residential_monthly")):
        df = read_sheet(url, sheet)
        rows = df.fillna("").values.tolist()
        h = next(i for i, r in enumerate(rows) if str(r[0]).strip().lower().startswith("month"))
        cols = [str(c).strip().lower() for c in rows[h]]
        ci = next(i for i, c in enumerate(cols) if "seasonally adjusted" in c and c.startswith("uk"))
        pts = []
        for r in rows[h + 1:]:
            lab = str(r[0]).strip()
            v = num(r[ci])
            if not lab or v is None:
                continue
            try:
                d = datetime.strptime(lab.split("[")[0].strip(), "%B %Y").date().isoformat()
            except ValueError:
                continue
            pts.append([d, round(v / 1000, 2)])
        out[key] = pts
    return out


def mhclg_213():
    url = govuk_attachment("/government/statistical-data-sets/live-tables-on-house-building", "Table 213")
    df = read_sheet(url, "LT_213_quarterly")
    rows = df.fillna("").values.tolist()
    h = next(i for i, r in enumerate(rows) if str(r[0]).strip().lower() == "period")
    cols = [str(c).strip().lower() for c in rows[h]]
    si, ci = cols.index("all starts"), cols.index("all completions")
    st, co = [], []
    for r in rows[h + 1:]:
        lab = str(r[0]).split("[")[0].strip()
        parts = lab.split()
        if len(parts) != 2 or not parts[1].startswith("Q"):
            continue
        d = f"{int(parts[0])}-{(int(parts[1][1]) - 1) * 3 + 1:02d}-01"
        if num(r[si]) is not None:
            st.append([d, num(r[si])])
        if num(r[ci]) is not None:
            co.append([d, num(r[ci])])
    return {"starts": st, "completions": co, "url": url}


def mhclg_120():
    url = govuk_attachment("/government/statistical-data-sets/live-tables-on-net-supply-of-housing", "Table 120")
    df = read_sheet(url, "LT120_rounded")
    rows = df.fillna("").values.tolist()
    h = next(i for i, r in enumerate(rows) if str(r[0]).strip().lower().startswith("components of net"))
    hdr = rows[h]
    row = next(r for r in rows[h + 1:] if str(r[0]).strip().lower().startswith("net additional dwellings"))
    pts = []
    for c, v in zip(hdr[1:], row[1:]):
        y = str(c).split("[")[0].strip()
        if len(y) >= 7 and y[4] == "-" and num(v) is not None:
            pts.append([f"{int(y[:4])}-04-01", round(num(v) / 1000, 1)])
    return {"points": pts, "url": url}


COUNTRIES = {"GBR": "UK", "USA": "US", "EA20": "Euro area", "DEU": "Germany", "FRA": "France",
             "JPN": "Japan", "CAN": "Canada"}
OECD_Q = {
    "cpi": "https://sdmx.oecd.org/public/rest/data/OECD.SDD.TPS,DSD_PRICES@DF_PRICES_ALL,/{c}.M.N.CPI.PA._T.N.GY",
    "unemp": "https://sdmx.oecd.org/public/rest/data/OECD.SDD.TPS,DSD_LFS@DF_IALFS_UNE_M,/{c}.UNE_LF_M...Y._T.Y_GE15..M",
    "lt": "https://sdmx.oecd.org/public/rest/data/OECD.SDD.STES,DSD_STES@DF_FINMARK,/{c}.M.IRLT.PA.....",
}


def oecd(kind):
    url = OECD_Q[kind].format(c="+".join(COUNTRIES)) + "?startPeriod=2006-01&format=csvfilewithlabels"
    r = get(url)
    r.raise_for_status()
    series = {}
    for row in csv.DictReader(io.StringIO(r.text)):
        v = num(row.get("OBS_VALUE"))
        tp = row.get("TIME_PERIOD", "")
        if v is None or len(tp) != 7:
            continue
        series.setdefault(row["REF_AREA"], []).append([tp + "-01", v])
    out = []
    for code, name in COUNTRIES.items():
        if code in series:
            out.append({"name": name, "points": sorted(series[code]), "style": "line"})
    if not out:
        raise RuntimeError("OECD returned no rows")
    return out, {"url": url.split("?")[0], "freq": "M"}


BIS_AREAS = {"GB": "UK", "US": "US", "XM": "Euro area", "JP": "Japan", "CA": "Canada"}


def bis_policy():
    url = "https://stats.bis.org/api/v1/data/WS_CBPOL/M." + "+".join(BIS_AREAS) + "?startPeriod=2006-01&format=csv"
    r = get(url)
    r.raise_for_status()
    series = {}
    for row in csv.DictReader(io.StringIO(r.text)):
        v = num(row.get("OBS_VALUE"))
        tp = row.get("TIME_PERIOD", "")
        if v is None or len(tp) != 7:
            continue
        series.setdefault(row["REF_AREA"], []).append([tp + "-01", v])
    out = [{"name": n, "points": sorted(series[c]), "style": "line"} for c, n in BIS_AREAS.items() if c in series]
    if not out:
        raise RuntimeError("BIS returned no rows")
    return out, {"url": "https://data.bis.org/topics/CBPOL", "freq": "M"}


def rolling_sum(pts, n=4):
    return [[pts[i][0], round(sum(p[1] for p in pts[i - n + 1:i + 1]) / 1000, 1)] for i in range(n - 1, len(pts))]


# ---------------------------------------------------------------- transforms

def since(pts, start=START):
    return [p for p in pts if p[0] >= start]


def growth(pts, lag):
    out = []
    for i in range(lag, len(pts)):
        prev = pts[i - lag][1]
        if prev:
            out.append([pts[i][0], round((pts[i][1] / prev - 1) * 100, 2)])
    return out


def g3m3m(pts):
    out = []
    for i in range(5, len(pts)):
        a = sum(p[1] for p in pts[i - 2:i + 1]) / 3
        b = sum(p[1] for p in pts[i - 5:i - 2]) / 3
        out.append([pts[i][0], round((a / b - 1) * 100, 2)])
    return out


def scale(pts, k):
    return [[d, round(v * k, 3)] for d, v in pts]


def fytd(pts):
    """Financial-year-to-date cumulative sum (April to March)."""
    out, total, fy = [], 0.0, None
    for d, v in pts:
        y, m = int(d[:4]), int(d[5:7])
        this_fy = y if m >= 4 else y - 1
        if this_fy != fy:
            fy, total = this_fy, 0.0
        total += v
        out.append([d, round(total, 3)])
    return out


# ---------------------------------------------------------------- chart definitions
# Each chart: id, section, title, unit, measure, window (years), kind, source, code, notes,
# build() -> list of series dicts {name, points, style}

CACHE = {}


def ons(c):
    if c not in CACHE:
        CACHE[c] = ons_series(c)
    return CACHE[c]


def boe(c):
    if c not in CACHE:
        CACHE[c] = boe_series(c)
    return CACHE[c]


def lr():
    if "LR" not in CACHE:
        CACHE["LR"] = landreg_uk_hpi()
    return CACHE["LR"]


def one(name, pts, style="line"):
    return {"name": name, "points": since(pts), "style": style}


def ons_one(cdid, name=None, f=None):
    s = ons(cdid)
    pts = f(s["points"]) if f else s["points"]
    return [one(name or "Value", pts)], s


def boe_one(code, name="Value"):
    s = boe(code)
    return [one(name, s["points"])], s


SECTIONS = [
    ("growth", "Growth"),
    ("inflation", "Inflation and wages"),
    ("labour", "Labour market"),
    ("rates", "Rates and markets"),
    ("publicfinances", "Public finances"),
    ("consumer", "Consumer and trade"),
    ("housing", "Housing"),
    ("international", "International"),
]


def C(id, section, title, unit, measure, window, source, code, build=None, notes="", decimals=1,
      pending=None, kind="line", headline=0):
    return dict(id=id, section=section, title=title, unit=unit, measure=measure, window=window,
                source=source, code=code, build=build, notes=notes, decimals=decimals,
                pending=pending, kind=kind, headline=headline)


def b_gdp():
    q, y = ons("IHYQ"), ons("IHYR")
    return [one("Quarter on quarter", q["points"], "bar"), one("Year on year", y["points"])], q


def b_g(cdid, unit_name):
    def f():
        s = ons(cdid)
        return [one("3 months on previous 3 months", g3m3m(s["points"]), "bar"),
                one("Year on year", growth(s["points"], 12))], s
    return f


def b_psnb():
    s = ons("J5II")
    bn = scale(s["points"], -0.001)  # ONS stores borrowing as a negative number; show borrowing as positive
    return [one("Month", bn, "bar"), one("Financial year to date", fytd(bn))], s


def b_cached(key, fn):
    if key not in CACHE:
        CACHE[key] = fn()
    return CACHE[key]


def b_tx(key, name):
    def f():
        s = b_cached("HMRC", hmrc_transactions)
        return [one(name, s[key])], {"url": s["url"]}
    return f


def b_starts():
    s = b_cached("LT213", mhclg_213)
    return [one("Starts", rolling_sum(s["starts"])), one("Completions", rolling_sum(s["completions"]))], \
        {"url": s["url"], "freq": "Q"}


def b_netadd():
    s = mhclg_120()
    return [one("Net additional dwellings", s["points"], "bar")], {"url": s["url"], "freq": "FY"}


def b_hpi_yoy():
    s = lr()
    return [one("Annual change", s["yoy"])], {"url": s["url"]}


def b_hpi_price():
    s = lr()
    return [one("Average price", s["price"])], {"url": s["url"]}


CHARTS = [
    C("gdp", "growth", "Real GDP growth", "%", "Quarter on quarter and year on year, chained volume, SA", 5,
      "ONS", "IHYQ, IHYR", b_gdp, kind="barline"),
    C("mgdp", "growth", "Monthly GDP", "%", "3 months on previous 3 months, chained volume, SA", 3,
      "ONS", "ECY2", lambda: ons_one("ECY2", "3 months on previous 3 months", g3m3m), kind="bar"),
    C("services", "growth", "Services output", "%", "Growth, chained volume, SA", 3, "ONS", "S2KU",
      b_g("S2KU", "Services"), kind="barline"),
    C("production", "growth", "Industrial production", "%", "Growth, chained volume, SA", 3, "ONS", "K222",
      b_g("K222", "Production"), kind="barline"),
    C("construction", "growth", "Construction output", "%", "Growth, volume, SA", 3, "ONS", "To find",
      pending="Series code being confirmed"),
    C("gdphead", "growth", "Real GDP per head", "%", "Year on year, chained volume, SA", 5, "ONS", "N3Y6",
      lambda: ons_one("N3Y6", "GDP per head")),

    C("cpi", "inflation", "CPI inflation", "%", "Annual rate", 3, "ONS", "D7G7", lambda: ons_one("D7G7", "CPI")),
    C("cpih", "inflation", "CPIH inflation", "%", "Annual rate", 3, "ONS", "L55O", lambda: ons_one("L55O", "CPIH")),
    C("corecpi", "inflation", "Core CPI inflation", "%", "Annual rate, excluding energy, food, alcohol and tobacco",
      3, "ONS", "DKO8", lambda: ons_one("DKO8", "Core CPI")),
    C("servicescpi", "inflation", "Services CPI inflation", "%", "Annual rate", 3, "ONS", "D7NN",
      lambda: ons_one("D7NN", "Services CPI")),
    C("rpi", "inflation", "RPI inflation", "%", "Annual rate", 3, "ONS", "CZBH", lambda: ons_one("CZBH", "RPI")),
    C("regpay", "inflation", "Regular pay growth", "%", "Year on year, 3-month average, whole economy, SA", 3,
      "ONS", "KAI9", lambda: ons_one("KAI9", "Regular pay")),
    C("totpay", "inflation", "Total pay growth", "%", "Year on year, 3-month average, whole economy, SA", 3,
      "ONS", "KAC3", lambda: ons_one("KAC3", "Total pay")),
    C("realpay", "inflation", "Real regular pay growth", "%", "Year on year, 3-month average, CPI-adjusted, SA", 3,
      "ONS", "A2FA", lambda: ons_one("A2FA", "Real regular pay")),

    C("unemp", "labour", "Unemployment rate", "%", "Aged 16 and over, SA, 3-month average", 3, "ONS", "MGSX",
      lambda: ons_one("MGSX", "Unemployment rate"), notes="Labour Force Survey estimates carry higher uncertainty than usual."),
    C("emp", "labour", "Employment rate", "%", "Aged 16 to 64, SA, 3-month average", 3, "ONS", "LF24",
      lambda: ons_one("LF24", "Employment rate"), notes="Labour Force Survey estimates carry higher uncertainty than usual."),
    C("inact", "labour", "Economic inactivity rate", "%", "Aged 16 to 64, SA, 3-month average", 3, "ONS", "LF2S",
      lambda: ons_one("LF2S", "Inactivity rate"), notes="Labour Force Survey estimates carry higher uncertainty than usual."),
    C("vac", "labour", "Vacancies", "k", "Thousands, 3-month average", 3, "ONS", "AP2Y",
      lambda: ons_one("AP2Y", "Vacancies"), decimals=0),
    C("payroll", "labour", "Payrolled employees", "m", "Millions, SA", 3, "HMRC / ONS", "RTI dataset",
      pending="Data source being connected"),
    C("claimant", "labour", "Claimant count", "k", "Thousands, SA", 3, "ONS", "AGLX",
      lambda: ons_one("AGLX", "Claimant count"), decimals=0,
      notes="Includes Universal Credit claimants required to seek work."),

    C("bankrate", "rates", "Bank Rate", "%", "Daily", 3, "Bank of England", "IUDBEDR",
      lambda: boe_one("IUDBEDR", "Bank Rate"), decimals=2),
    C("sonia", "rates", "SONIA", "%", "Daily", 3, "Bank of England", "IUDSOIA",
      lambda: boe_one("IUDSOIA", "SONIA"), decimals=2),
    C("gilt2", "rates", "2-year gilt yield", "%", "Daily", 3, "Bank of England", "To find",
      pending="The Bank of England's par yield series start at 5 years; alternative being checked"),
    C("gilt5", "rates", "5-year gilt yield", "%", "Nominal par yield, daily", 3, "Bank of England", "IUDSNPY",
      lambda: boe_one("IUDSNPY", "5-year"), decimals=2),
    C("gilt10", "rates", "10-year gilt yield", "%", "Nominal par yield, daily", 3, "Bank of England", "IUDMNPY",
      lambda: boe_one("IUDMNPY", "10-year"), decimals=2),
    C("eri", "rates", "Sterling effective exchange rate", "", "Index, January 2005 = 100, daily", 3,
      "Bank of England", "XUDLBK67", lambda: boe_one("XUDLBK67", "Sterling ERI")),
    C("gbpusd", "rates", "GBP/USD", "$", "US dollars per pound, daily", 3, "Bank of England", "XUDLUSS",
      lambda: boe_one("XUDLUSS", "GBP/USD"), decimals=3),
    C("gbpeur", "rates", "GBP/EUR", "€", "Euros per pound, daily", 3, "Bank of England", "XUDLERS",
      lambda: boe_one("XUDLERS", "GBP/EUR"), decimals=3),

    C("psnb", "publicfinances", "Public sector net borrowing", "£bn",
      "£bn, excluding public sector banks, not seasonally adjusted", 3, "ONS", "J5II", b_psnb, kind="barline", headline=1),
    C("psnd", "publicfinances", "Public sector net debt", "%", "% of GDP, excluding public sector banks", 3,
      "ONS", "HF6X", lambda: ons_one("HF6X", "Net debt")),
    C("debtint", "publicfinances", "Debt interest", "£bn", "£bn", 3, "ONS", "To find",
      pending="Series code being confirmed"),
    C("obr", "publicfinances", "OBR borrowing forecast vs outturn", "£bn", "£bn, financial year", 5, "OBR",
      "Economic and fiscal outlook", pending="Updated by hand after each fiscal event"),

    C("retail", "consumer", "Retail sales volumes", "%", "Year on year, all retailers including fuel, SA", 3,
      "ONS", "J5EK", lambda: ons_one("J5EK", "Retail sales volumes", lambda p: growth(p, 12))),
    C("saving", "consumer", "Household saving ratio", "%", "Households and NPISH, SA", 5, "ONS", "NRJS",
      lambda: ons_one("NRJS", "Saving ratio")),
    C("trade", "consumer", "Trade balance", "£bn", "Total trade, £bn, current prices, SA", 3, "ONS", "IKBJ",
      lambda: ons_one("IKBJ", "Trade balance", lambda p: scale(p, 0.001)), kind="bar"),

    C("rents", "housing", "Private rents", "%", "Annual change, UK", 3, "ONS Price Index of Private Rents",
      "Dataset download", pending="Data source being connected", notes="UK series starts in January 2016."),
    C("hpi", "housing", "House prices", "%", "Annual change, UK", 3, "HM Land Registry UK HPI", "UK HPI",
      b_hpi_yoy),
    C("hpiprice", "housing", "Average house price", "£", "UK, not seasonally adjusted", 3,
      "HM Land Registry UK HPI", "UK HPI", b_hpi_price, decimals=0),
    C("rentsvprices", "housing", "Rents vs house price growth", "%", "Annual change, UK", 3, "ONS, HM Land Registry",
      "Calculated", pending="Waiting for the rents series"),
    C("txres", "housing", "Residential property transactions", "k", "Thousands, UK, SA", 3, "HMRC",
      "UK monthly property transactions", b_tx("res", "Residential"),
      notes="Recorded at completion, usually two to four months after a sale is agreed."),
    C("txnonres", "housing", "Non-residential property transactions", "k", "Thousands, UK, SA", 3, "HMRC",
      "UK monthly property transactions", b_tx("nonres", "Non-residential"), decimals=2),
    C("approvals", "housing", "Mortgage approvals for house purchase", "k", "Thousands, SA", 3,
      "Bank of England", "LPMVTVX",
      lambda: ([one("Approvals", scale(boe("LPMVTVX")["points"], 0.001))], boe("LPMVTVX"))),
    C("effrate", "housing", "Effective rate on new mortgages", "%", "Monthly", 3, "Bank of England", "To find",
      pending="Series code being confirmed"),
    C("fix2", "housing", "Quoted 2-year fixed mortgage rate", "%", "75% LTV, monthly", 3, "Bank of England",
      "IUMBV34", lambda: boe_one("IUMBV34", "2-year fixed"), decimals=2),
    C("fix5", "housing", "Quoted 5-year fixed mortgage rate", "%", "75% LTV, monthly", 3, "Bank of England",
      "IUMBV42", lambda: boe_one("IUMBV42", "5-year fixed"), decimals=2),
    C("startsEng", "housing", "New-build starts and completions, England", "k",
      "Thousands, rolling four-quarter total", 5, "MHCLG", "Live table 213", b_starts,
      notes="Series break from 2025 Q4, when Building Safety Regulator data were added."),
    C("startsUK", "housing", "New-build starts and completions, UK", "k", "Thousands, quarterly", 5, "ONS",
      "UK house building dataset", pending="Data source being connected"),
    C("netadd", "housing", "Net additional dwellings, England", "k", "Thousands, financial year", 10, "MHCLG",
      "Live table 120", b_netadd),
    C("afford", "housing", "House price to earnings ratio", "x", "England and Wales, annual", 5, "ONS",
      "Housing affordability dataset", pending="Data source being connected"),
    C("homesengland", "housing", "Homes England starts and completions", "k", "Thousands, twice a year", 5,
      "Homes England", "Housing statistics", pending="Updated by hand after each release"),

    C("intgdp", "international", "Real GDP growth", "%", "Year on year: UK, US, euro area, Germany, France, Japan, Canada",
      5, "OECD", "OECD Data Explorer", pending="Data source being connected"),
    C("intcpi", "international", "CPI inflation", "%", "Annual rate", 3, "OECD", "DF_PRICES_ALL",
      lambda: oecd("cpi")),
    C("intunemp", "international", "Unemployment rate", "%", "Seasonally adjusted", 3, "OECD", "DF_IALFS_UNE_M",
      lambda: oecd("unemp")),
    C("intpolicy", "international", "Policy rates", "%", "End of month", 3, "BIS", "WS_CBPOL", bis_policy,
      decimals=2),
    C("int10y", "international", "10-year government bond yields", "%", "Monthly average", 3, "OECD",
      "DF_FINMARK", lambda: oecd("lt"), decimals=2),
]


# ---------------------------------------------------------------- summaries

def label(d, freq):
    y, m = int(d[:4]), int(d[5:7])
    if freq == "Q":
        return f"Q{(m - 1) // 3 + 1} {y}"
    if freq == "A":
        return str(y)
    if freq == "FY":
        return f"{y}-{(y + 1) % 100:02d}"
    if freq == "D":
        return datetime.strptime(d, "%Y-%m-%d").strftime("%-d %b %Y")
    return datetime(y, m, 1).strftime("%B %Y")


def fmt(v, unit, dec):
    s = f"{abs(v):,.{dec}f}"
    sign = "-" if v < 0 else ""
    if unit == "%":
        return f"{sign}{s}%"
    if unit in ("£bn",):
        return f"{sign}£{s}bn"
    if unit == "£":
        return f"{sign}£{s}"
    if unit in ("$", "€"):
        return f"{sign}{s}"
    if unit == "k":
        return f"{sign}{s}k"
    return f"{sign}{s}"


def summarise(ch, series, freq):
    main = series[ch["headline"]]
    pts = main["points"]
    if len(pts) < 2:
        return None, None
    d, v = pts[-1]
    pd_, pv = pts[-2]
    if freq == "D":
        dd = datetime.strptime(d, "%Y-%m-%d").date()
        older = [p for p in pts if (dd - datetime.strptime(p[0], "%Y-%m-%d").date()).days >= 28]
        if older:
            pd_, pv = older[-1]
    dec = ch["decimals"]
    sname = main["name"] if ch["section"] == "international" else main["name"].lower()
    latest = {"date": d, "label": label(d, freq), "value": v, "prev_date": pd_, "prev_label": label(pd_, freq),
              "prev": pv, "series": main["name"], "series_label": sname}
    diff = round(v - pv, dec)
    what = ch["title"] if len(series) == 1 else f"{ch['title']} ({sname})"
    on = "on" if freq == "D" else "in"
    if diff == 0:
        move = f"unchanged from {label(pd_, freq)}"
    else:
        move = f"{'up' if diff > 0 else 'down'} from {fmt(pv, ch['unit'], dec)} {on} {label(pd_, freq)}"
    text = f"{what}: {fmt(v, ch['unit'], dec)} {on} {label(d, freq)}, {move}."
    return latest, text


# ---------------------------------------------------------------- discovery for unconnected sources

def discover():
    """Second pass: look for the sources that are still pending."""
    out = {}
    for q in ["construction all work", "output in the construction industry all work",
              "public sector net debt interest", "central government debt interest payable"]:
        try:
            r = get("https://api.beta.ons.gov.uk/v1/search", params={"q": q, "content_type": "timeseries", "limit": 15})
            out[f"ons_search:{q}"] = [{k: i.get(k) for k in ("cdid", "dataset_id", "title")}
                                      for i in r.json().get("items", [])]
        except Exception as e:  # noqa: BLE001
            out[f"ons_search:{q}"] = str(e)
        time.sleep(1)
    for name, uri in {
        "pipr": "/economy/inflationandpriceindices/datasets/priceindexofprivaterentsukmonthlypricestatistics",
        "afford": "/peoplepopulationandcommunity/housing/datasets/ratioofhousepricetoresidencebasedearningslowerquartileandmedian",
        "payroll": "/employmentandlabourmarket/peopleinwork/earningsandworkinghours/datasets/realtimeinformationstatisticsreferencetableseasonallyadjusted",
        "construction": "/businessindustryandtrade/constructionindustry/datasets/outputintheconstructionindustry",
        "ukhousebuilding": "/peoplepopulationandcommunity/housing/datasets/ukhousebuildingpermanentdwellingsstartedandcompleted",
    }.items():
        entry = {}
        try:
            j = get(f"https://www.ons.gov.uk{uri}/data").json()
            eds = j.get("datasets") or []
            entry["editions"] = [e.get("uri") for e in eds][:5]
            target = eds[0]["uri"] if eds else uri + "/current"
            jj = get(f"https://www.ons.gov.uk{target}/data").json()
            entry["downloads"] = jj.get("downloads")
            f = (jj.get("downloads") or [{}])[0].get("file")
            if f:
                furl = f"https://www.ons.gov.uk/file?uri={target}/{f}"
                entry["file_url"] = furl
                entry["peek"] = peek(furl)
        except Exception:  # noqa: BLE001
            entry["error"] = traceback.format_exc()[-500:]
        out[f"ons_dataset:{name}"] = entry
        time.sleep(1)
    for code in ["CFMBJ95", "CFMHSDE", "IUDLNPY"]:
        try:
            s = boe_series(code)
            out[f"boe:{code}"] = {"n": len(s["points"]), "last": s["points"][-3:]}
        except Exception as e:  # noqa: BLE001
            out[f"boe:{code}"] = str(e)
    base = "https://sdmx.oecd.org/public/rest/data/OECD.SDD.NAD,DSD_NAMAIN1@DF_QNA_EXPENDITURE_GROWTH_OECD,/"
    for key in ["Q.Y.GBR+USA.S1..B1GQ._Z...PC.GY.", "Q..GBR+USA.S1..B1GQ._Z._Z._Z.PC..T0102",
                "Q.Y.GBR+USA.S1..B1GQ._Z._Z._Z.PC.GY.T0102", "all"]:
        try:
            r = get(base + key + "?startPeriod=2025-Q1&format=csvfilewithlabels&dimensionAtObservation=AllDimensions")
            out[f"oecd_gdp:{key}"] = {"status": r.status_code, "lines": r.text.count("\n"), "head": r.text[:1200]}
        except Exception as e:  # noqa: BLE001
            out[f"oecd_gdp:{key}"] = str(e)
    return out


def peek(url):
    """Download a spreadsheet and return sheet names and the first rows of each."""
    try:
        r = get(url)
        info = {"status": r.status_code, "bytes": len(r.content), "type": r.headers.get("content-type")}
        if not r.ok:
            return info
        import pandas as pd
        lower = url.lower()
        if lower.endswith(".csv"):
            info["head"] = r.text[:1500]
            return info
        engine = "odf" if lower.endswith(".ods") else None
        xl = pd.ExcelFile(io.BytesIO(r.content), engine=engine)
        info["sheets"] = xl.sheet_names[:30]
        sheets = {}
        for name in xl.sheet_names[:8]:
            df = xl.parse(name, header=None, nrows=14)
            sheets[name] = [[str(x)[:40] for x in row] for row in df.fillna("").values.tolist()]
        info["rows"] = sheets
        return info
    except Exception:  # noqa: BLE001
        return {"error": traceback.format_exc()[-500:]}


# ---------------------------------------------------------------- main

def main():
    DATA.mkdir(exist_ok=True)
    out = {"updated": datetime.now(timezone.utc).isoformat(timespec="minutes"), "sections": []}
    errors = {}
    by_section = {k: {"id": k, "title": t, "charts": []} for k, t in SECTIONS}
    for ch in CHARTS:
        rec = {k: ch[k] for k in ("id", "title", "unit", "measure", "window", "source", "code", "notes",
                                  "decimals", "kind")}
        if ch["pending"] or not ch["build"]:
            rec["status"] = "pending"
            rec["message"] = ch["pending"]
        else:
            try:
                series, meta = ch["build"]()
                freq = (meta or {}).get("freq") or "M"
                rec["freq"] = freq
                rec["series"] = series
                rec["source_url"] = (meta or {}).get("url")
                rec["released"] = (meta or {}).get("released")
                rec["latest"], rec["summary"] = summarise(ch, series, freq)
                rec["status"] = "ok"
            except Exception:  # noqa: BLE001
                rec["status"] = "error"
                rec["message"] = "Latest data could not be retrieved this week"
                errors[ch["id"]] = traceback.format_exc()[-800:]
        by_section[ch["section"]]["charts"].append(rec)
    out["sections"] = [by_section[k] for k, _ in SECTIONS]
    (DATA / "dashboard.json").write_text(json.dumps(out, separators=(",", ":")))
    (DATA / "errors.json").write_text(json.dumps(errors, indent=1))
    try:
        (DATA / "discovery.json").write_text(json.dumps(discover(), indent=1, default=str))
    except Exception:  # noqa: BLE001
        (DATA / "discovery.json").write_text(json.dumps({"error": traceback.format_exc()}))
    ok = sum(1 for s in out["sections"] for c in s["charts"] if c["status"] == "ok")
    print(f"charts ok: {ok}, errors: {len(errors)}")


if __name__ == "__main__":
    main()
