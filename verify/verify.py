"""Check that each candidate series code can be downloaded and means what we think.

Writes verify/results.json and verify/results.md. Runs on GitHub Actions,
which has open internet access (ONS and Bank of England are reachable there).
"""
import csv
import io
import json
import time
from datetime import datetime, timezone
from pathlib import Path

import requests

UA = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
        "(KHTML, like Gecko) Chrome/124.0 Safari/537.36"
    ),
    "Accept": "*/*",
}
OUT = Path(__file__).parent

# (indicator, cdid, expected dataset)
ONS_SERIES = [
    ("Real GDP growth q/q", "IHYQ", "QNA"),
    ("Real GDP growth y/y", "IHYR", "QNA"),
    ("Monthly GDP index", "ECY2", "MGDP"),
    ("Services output index", "S2KU", "MGDP"),
    ("Industrial production index", "K222", "DIOP"),
    ("CPI annual rate", "D7G7", "MM23"),
    ("CPIH annual rate", "L55O", "MM23"),
    ("Core CPI annual rate", "DKO8", "MM23"),
    ("Services CPI annual rate", "D7NN", "MM23"),
    ("RPI annual rate", "CZBH", "MM23"),
    ("Regular pay growth 3m y/y", "KAI9", "LMS"),
    ("Total pay growth 3m y/y", "KAC3", "LMS"),
    ("Unemployment rate 16+", "MGSX", "LMS"),
    ("Employment rate 16-64", "LF24", "LMS"),
    ("Inactivity rate 16-64", "LF2S", "LMS"),
    ("Vacancies", "AP2Y", "LMS"),
    ("Claimant count", "BCJD", "LMS"),
    ("PSNB ex banks", "J5II", "PUSF"),
    ("PSND ex banks % GDP", "HF6X", "PUSF"),
    ("Retail sales volume", "J5EK", "DRSI"),
    ("Household saving ratio", "NRJS", "UKEA"),
    ("Trade balance", "IKBJ", "MRET"),
]

BOE_SERIES = [
    ("Bank Rate", "IUDBEDR"),
    ("SONIA", "IUDSOIA"),
    ("5-year gilt par yield", "IUDSNPY"),
    ("10-year gilt par yield", "IUDMNPY"),
    ("Sterling ERI", "XUDLBK67"),
    ("GBP/USD", "XUDLUSS"),
    ("GBP/EUR", "XUDLERS"),
    ("Mortgage approvals for house purchase", "LPMVTVX"),
    ("Quoted 2y fixed 75% LTV", "IUMBV34"),
    ("Quoted 5y fixed 75% LTV (candidate)", "IUMBV42"),
]

# Keyword searches to locate the "To find" ONS series
ONS_SEARCHES = [
    "construction output all work volume",
    "GDP per head chained volume",
    "real average weekly earnings regular pay",
    "public sector debt interest central government",
]


def get(url, **kw):
    for attempt in range(3):
        try:
            r = requests.get(url, headers=UA, timeout=60, **kw)
            return r
        except requests.RequestException as e:
            err = e
            time.sleep(3)
    raise err


def ons_find_uri(cdid, dataset):
    """Return (uri, how) for a CDID, trying several discovery routes."""
    tried = []
    for url in [
        f"https://api.beta.ons.gov.uk/v1/search?content_type=timeseries&cdids={cdid.lower()}",
        f"https://api.beta.ons.gov.uk/v1/search?q={cdid.lower()}&content_type=timeseries",
    ]:
        try:
            r = get(url)
            tried.append(f"{url} -> {r.status_code}")
            if r.ok:
                items = r.json().get("items", [])
                uris = [i.get("uri") for i in items if i.get("uri")]
                match = [u for u in uris if u.lower().endswith(f"/{cdid.lower()}/{dataset.lower()}")]
                if match:
                    return match[0], tried
                cd = [u for u in uris if f"/timeseries/{cdid.lower()}/" in u.lower()]
                if cd:
                    return cd[0], tried
        except Exception as e:  # noqa: BLE001
            tried.append(f"{url} -> {e}")
    return None, tried


def ons_fetch(uri):
    r = get(f"https://www.ons.gov.uk{uri}/data")
    if not r.ok:
        return None, f"data endpoint {r.status_code}"
    j = r.json()
    title = j.get("description", {}).get("title")
    unit = j.get("description", {}).get("unit")
    for freq in ("months", "quarters", "years"):
        obs = [o for o in j.get(freq, []) if str(o.get("value", "")).strip() not in ("", "x")]
        if obs:
            return {
                "title": title,
                "unit": unit,
                "frequency": freq,
                "count": len(obs),
                "first": obs[0]["date"],
                "latest": obs[-1]["date"],
                "latest_value": obs[-1]["value"],
                "release_date": j.get("description", {}).get("releaseDate"),
            }, None
    return None, "no observations"


def boe_fetch(code):
    url = (
        "https://www.bankofengland.co.uk/boeapps/database/_iadb-fromshowcolumns.asp"
        f"?csv.x=yes&Datefrom=01/Jan/2005&Dateto=now&SeriesCodes={code}"
        "&CSVF=TT&UsingCodes=Y&VPD=Y&VFD=N"
    )
    r = get(url)
    if not r.ok:
        return None, f"HTTP {r.status_code}"
    text = r.text
    if "<html" in text[:500].lower():
        return None, "got HTML instead of CSV"
    lines = text.strip().splitlines()
    # With titles (TT) the header block precedes the data; find the DATE row
    start = next((i for i, l in enumerate(lines) if l.upper().startswith("DATE")), None)
    header = "\n".join(lines[: start if start is not None else 3])
    if start is None:
        return None, "could not find data rows: " + text[:300]
    rows = list(csv.reader(io.StringIO("\n".join(lines[start:]))))
    data = [r for r in rows[1:] if len(r) > 1 and r[1].strip()]
    if not data:
        return None, "no observations"
    return {
        "title_block": header[:400],
        "count": len(data),
        "first": data[0][0],
        "latest": data[-1][0],
        "latest_value": data[-1][1],
    }, None


def ons_search(q):
    r = get("https://api.beta.ons.gov.uk/v1/search", params={"q": q, "content_type": "timeseries", "limit": 8})
    if not r.ok:
        return f"HTTP {r.status_code}"
    out = []
    for i in r.json().get("items", []):
        out.append({"cdid": i.get("cdid"), "dataset": i.get("dataset_id"), "title": i.get("title"), "uri": i.get("uri")})
    return out


def main():
    results = {"run_at": datetime.now(timezone.utc).isoformat(), "ons": [], "boe": [], "ons_searches": {}}
    for name, cdid, ds in ONS_SERIES:
        uri, tried = ons_find_uri(cdid, ds)
        rec = {"indicator": name, "code": cdid, "expected_dataset": ds, "uri": uri, "discovery": tried}
        if uri:
            info, err = ons_fetch(uri)
            rec.update(info or {"error": err})
        else:
            rec["error"] = "URI not found"
        results["ons"].append(rec)
    for name, code in BOE_SERIES:
        info, err = boe_fetch(code)
        rec = {"indicator": name, "code": code}
        rec.update(info or {"error": err})
        results["boe"].append(rec)
    for q in ONS_SEARCHES:
        try:
            results["ons_searches"][q] = ons_search(q)
        except Exception as e:  # noqa: BLE001
            results["ons_searches"][q] = str(e)

    (OUT / "results.json").write_text(json.dumps(results, indent=2))

    md = [f"# Series check, run {results['run_at']}", "", "## ONS", "",
          "| Indicator | Code | OK | Title | Latest | Value | Since |", "|---|---|---|---|---|---|---|"]
    for r in results["ons"]:
        ok = "yes" if "error" not in r else "NO: " + r["error"]
        md.append(f"| {r['indicator']} | {r['code']} | {ok} | {r.get('title','')} | {r.get('latest','')} | {r.get('latest_value','')} | {r.get('first','')} |")
    md += ["", "## Bank of England", "", "| Indicator | Code | OK | Latest | Value | Since |", "|---|---|---|---|---|---|"]
    for r in results["boe"]:
        ok = "yes" if "error" not in r else "NO: " + r["error"]
        md.append(f"| {r['indicator']} | {r['code']} | {ok} | {r.get('latest','')} | {r.get('latest_value','')} | {r.get('first','')} |")
    (OUT / "results.md").write_text("\n".join(md) + "\n")


if __name__ == "__main__":
    main()
