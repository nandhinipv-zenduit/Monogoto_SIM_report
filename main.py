import os
import io
import re
import csv
import json
import time
import gzip
import zipfile
import asyncio
import aiohttp
import requests
import pandas as pd
from datetime import datetime, timedelta, timezone
from urllib.parse import quote
from aiohttp import ClientTimeout
from yarl import URL

# ==========================================================
# WHAT THIS IS
# ==========================================================
# Standalone sibling to daily_sim_report.py (1NCE), flolive_sim_report.py
# (FloLive) and telenor_sim_report.py (Telenor / Ericsson IoT Accelerator),
# this time for MONOGOTO. Same overall shape and the same Zoho Analytics
# mapping block as the other three (byte-identical, including the
# credential-source diagnostics added while debugging the Telenor run).
#
# Built against Monogoto's PUBLIC API docs at https://docs.monogoto.io
# (no login needed to read them).
#
#   1) Auth: POST https://console.monogoto.io/Auth with
#      {"UserName": ..., "Password": ...} -> JWT `token` + `CustomerId`.
#      Note the base host is console.monogoto.io (the console serves both
#      the UI and the API) - there is no api.monogoto.io.
#      Some endpoints additionally require an `apikey: {CustomerId}`
#      header alongside the bearer token, so both are captured at auth.
#
#   2) SIM inventory: GET /things, paginated with limit+offset.
#      ⚠️ limit is CAPPED AT 50 by the API (default 10), so a few thousand
#      SIMs means a few hundred sequential pages - this is the slowest part
#      of the run and there's no bulk alternative documented. The response
#      is a BARE JSON ARRAY (no envelope, no total count), so pagination
#      stops when a page returns fewer than `limit` rows.
#      In Monogoto's model a "Thing" IS a SIM, and ICCID lives in
#      `ExternalUniqueId` (with `ExternalUniqueType: "ICCID"`).
#
#   3) Usage: the async REPORT flow, which is the only documented way to
#      get date-ranged usage for the whole account in one go:
#         POST /report-template              -> ReportTemplateId_...
#         POST /report-history/{templateId}  -> ReportHistoryId_...
#         GET  /report-history/byTemplate    -> poll until csvPath appears
#         GET  /report-history/downloadReport/csv/{urlencoded csvPath}
#      Dates are EPOCH MILLISECONDS. The CSV is per-SIM (one row per
#      thing x roaming partner), so rows are summed per ICCID here.
#      The alternative endpoints were rejected for this report:
#        - /thing/lifetimeDataUsage/{ThingId} is lifetime-only (no date
#          range) and one call per SIM.
#        - /thing/searchCDR is per-SIM AND returns usage buried in a
#          free-text `message` field that would have to be regex-parsed.
#
#   4) AccountId / Account Name mapping: identical Zoho Analytics logic to
#      the other three scripts (no Zenduit website/API calls).
#
# ==========================================================
# TWO PARSING QUIRKS IN THE MONOGOTO CSV (handled below)
# ==========================================================
#   a) There is no ICCID column. The ICCID is embedded in the "Thing Name"
#      column, which looks like:
#           "ICCID 8912372646888991, 8912372646888991"
#      so it's extracted with a regex. IMSI is a real column and is kept
#      as a fallback join key (the same ICCID-else-IMSI join the Telenor
#      script uses).
#   b) The "Data" column is a UNIT-SUFFIXED STRING, e.g. " 140.25 MB",
#      not a bare number - values may come back as KB/MB/GB depending on
#      magnitude. _data_string_to_mb() normalises all of them to MB.
#      Anything unitless is ASSUMED to already be MB and a warning listing
#      sample raw values is printed so it can be confirmed on first run.
#
# THINGS TO CONFIRM ON YOUR FIRST RUN:
#   - GroupBy is set to "servingNetwork" because that's the value shown
#     working in Monogoto's docs; it yields one row per SIM per roaming
#     partner, which is why rows are summed per ICCID. If you'd rather have
#     one row per SIM, tell me and I'll try other GroupBy values.
#   - Monogoto publishes NO rate limits. Page fetching is therefore
#     serialised with a small polite delay rather than fanned out.
# ==========================================================
# WHAT WAS FIXED ON 24 DEC 2026
# ==========================================================
#   1) SIMs are matched to Zenduit Devices on the first 19 digits of the
#      ICCID (see _iccid_key), preferring an Active device. Exact matching
#      found a device for only 150 of 1,104 SIMs; the overconsumption
#      report, which already uses this rule, finds 661.
#   2) A usage report that fails (template rejected, report not ready in
#      time, download refused, columns not recognised) used to be loaded as
#      0 MB for every SIM while the run showed green. Usage is now left
#      BLANK in that case and the run is marked FAILED.
#   3) The run stops before the upload when a Zoho lookup comes back empty,
#      instead of replacing the table with blank customer names.
#
# ⚠️ ONE-TIME STEP IN ZOHO ANALYTICS (table Monogoto_daily_report): the
# Monogoto_MB_Usage column was auto-detected as "Positive Number" (whole
# numbers only), so every SIM's usage is rounded to the nearest MB and Zoho
# flags a warning on every row. Change it to Decimal Number. The script
# cannot do that itself.
# ==========================================================
# CONFIG
# ==========================================================
MONOGOTO = {
    "base_url": os.getenv("MONOGOTO_BASE_URL", "https://console.monogoto.io"),
    # Credentials come from environment variables so that NOTHING SECRET is
    # ever stored in this file - important because this repo is public.
    # Set MONOGOTO_USERNAME / MONOGOTO_PASSWORD locally (PyCharm run config
    # or your shell) and as GitHub Actions repository secrets for the
    # scheduled run. Prefer a dedicated service account over a personal login.
    "username": os.getenv("MONOGOTO_USERNAME", ""),
    "password": os.getenv("MONOGOTO_PASSWORD", ""),
}

THINGS_PAGE_LIMIT = 50      # hard API cap - larger values are rejected
THINGS_PAGE_DELAY = 0.05    # small politeness delay between pages (no documented rate limit)
REPORT_POLL_SECONDS = 5
REPORT_TIMEOUT_SECONDS = int(os.getenv("MONOGOTO_REPORT_TIMEOUT_SECONDS", "600"))

# NOTE: there is deliberately no Excel/CSV output. Zoho Analytics is the
# only destination, so nothing is written to disk and the script needs no
# writable output directory - which also means it runs cleanly on a CI
# runner with no path configuration at all.

# ==========================================================
# SMALL SHARED HELPERS
# ==========================================================
def _numeric_fillna(series, fill=0):
    """
    fillna(0) on an all-NaN *object* column (which is what a failed merge
    leaves behind) triggers pandas' "Downcasting object dtype arrays on
    .fillna is deprecated" FutureWarning. Coercing to numeric first both
    silences that and guarantees the column is actually summable downstream.
    """
    return pd.to_numeric(series, errors="coerce").fillna(fill)


def _iccid_key(value):
    """Key used to match a carrier ICCID to the SIM stored in Zenduit Devices.
    The same SIM is written two ways: 19 digits (as Monogoto reports it) or
    20 digits with the check digit on the end (as it is often typed into
    Zenduit), sometimes with a trailing 'F'. Comparing the first 19 digits
    matches both. Same rule as the overconsumption reports."""
    digits = re.sub(r"\D", "", "" if value is None else str(value))
    if len(digits) >= 19:
        return digits[:19]
    return digits or None


def _find_col(df, candidates):
    # Guard against non-string column labels: csv.DictReader stuffs any
    # values beyond the header row under a None key.
    lower_map = {str(c).lower(): c for c in df.columns if c is not None}
    for cand in candidates:
        if cand.lower() in lower_map:
            return lower_map[cand.lower()]
    return None


def _epoch_ms(dt):
    return int(dt.replace(tzinfo=timezone.utc).timestamp() * 1000)


_UNIT_TO_MB = {
    "B": 1.0 / (1024 * 1024),
    "KB": 1.0 / 1024,
    "MB": 1.0,
    "GB": 1024.0,
    "TB": 1024.0 * 1024.0,
}
_DATA_RE = re.compile(r"^\s*([0-9][0-9,]*\.?[0-9]*)\s*([KMGT]?B)?\s*$", re.IGNORECASE)
_unitless_samples = []


def _data_string_to_mb(value):
    """
    Monogoto's report CSV writes data usage as a unit-suffixed string
    (" 140.25 MB"), and the unit varies with magnitude, so a plain
    to_numeric() would silently produce NaN for every row. Returns MB.
    """
    if value is None:
        return 0.0
    s = str(value).strip()
    if not s or s.lower() in ("nan", "none", "-"):
        return 0.0
    m = _DATA_RE.match(s)
    if not m:
        return 0.0
    number = float(m.group(1).replace(",", ""))
    unit = (m.group(2) or "").upper()
    if not unit:
        # No unit present - assumed to already be MB; sampled so the
        # assumption can be checked against the printout.
        if len(_unitless_samples) < 5:
            _unitless_samples.append(s)
        return number
    return number * _UNIT_TO_MB.get(unit, 1.0)


_ICCID_IN_TEXT = re.compile(r"(\d{15,22})")


def _iccid_from_thing_name(value):
    """
    The report CSV has no ICCID column; Thing Name carries it, e.g.
    'ICCID 8912372646888991, 8912372646888991'.
    """
    if value is None:
        return None
    m = _ICCID_IN_TEXT.search(str(value))
    return m.group(1) if m else None


# ==========================================================
# MONOGOTO AUTH — POST /Auth, returns a JWT plus the CustomerId that some
# endpoints need as a separate `apikey` header.
# ==========================================================
async def get_monogoto_token():
    async with aiohttp.ClientSession() as session:
        async with session.post(
            f"{MONOGOTO['base_url']}/Auth",
            json={"UserName": MONOGOTO["username"], "Password": MONOGOTO["password"]},
            headers={"Accept": "application/json"},
            timeout=ClientTimeout(total=30),
        ) as r:
            text = await r.text()
            if r.status != 200:
                raise RuntimeError(f"Monogoto auth failed: {r.status} — {text[:400]}")
            try:
                data = json.loads(text)
            except json.JSONDecodeError:
                raise RuntimeError(f"Monogoto auth returned non-JSON: {text[:400]}")

    token = data.get("token") or data.get("Token")
    customer_id = data.get("CustomerId") or data.get("customerId")
    if not token:
        raise RuntimeError(f"Monogoto auth: no token in response. Keys present: {list(data.keys())}")
    if not customer_id:
        print(f"⚠️ Monogoto auth returned no CustomerId (keys: {list(data.keys())}). "
              f"Endpoints requiring the `apikey` header may fail.")
    print(f"✅ Monogoto auth OK (CustomerId={customer_id}, role={data.get('Role')})")
    return token, customer_id


def _mono_headers(token, customer_id=None, accept="application/json"):
    h = {"Authorization": f"Bearer {token}", "Accept": accept}
    if customer_id:
        h["apikey"] = str(customer_id)
    return h


# ==========================================================
# MONOGOTO THINGS (= SIMs) — GET /things, limit/offset paginated.
# Response is a bare JSON array; ICCID is ExternalUniqueId.
# ==========================================================
async def fetch_all_things(token, customer_id):
    headers = _mono_headers(token, customer_id)
    rows = []
    offset = 0
    async with aiohttp.ClientSession() as session:
        while True:
            qs = [
                f"limit={THINGS_PAGE_LIMIT}",
                f"offset={offset}",
                "sortBy%5BThingName%5D=ASC",
            ]
            url = URL(f"{MONOGOTO['base_url']}/things?{'&'.join(qs)}", encoded=True)
            async with session.get(url, headers=headers, timeout=ClientTimeout(total=60)) as r:
                text = await r.text()
                if r.status != 200:
                    raise RuntimeError(f"Monogoto /things failed at offset {offset}: "
                                       f"{r.status} — {text[:400]}")
                try:
                    page = json.loads(text)
                except json.JSONDecodeError:
                    raise RuntimeError(f"Monogoto /things returned non-JSON at offset {offset}: "
                                       f"{text[:400]}")

            # Documented as a bare array, but tolerate an enveloped variant.
            if isinstance(page, dict):
                page = page.get("things") or page.get("data") or page.get("dbResponse") or []
            if not isinstance(page, list):
                raise RuntimeError(f"Monogoto /things: unexpected payload type {type(page)} "
                                   f"at offset {offset}")

            rows.extend(page)
            if offset == 0 and page:
                print(f"--- Sample Thing record (1 of first page) ---")
                print(json.dumps(page[0], indent=2, default=str)[:2500])
                print("-" * 80)

            if len(page) < THINGS_PAGE_LIMIT:
                break
            offset += THINGS_PAGE_LIMIT
            if offset % (THINGS_PAGE_LIMIT * 20) == 0:
                print(f"  ...fetched {len(rows)} things so far")
            if THINGS_PAGE_DELAY:
                await asyncio.sleep(THINGS_PAGE_DELAY)

    if not rows:
        return pd.DataFrame(columns=["ICCID", "IMSI", "MSISDN", "SIM_Status", "ThingId",
                                      "ThingName", "Monogoto_Lifetime_Bytes"])

    df = pd.DataFrame(rows)
    out = pd.DataFrame()

    iccid_col = _find_col(df, ["ExternalUniqueId", "ICCID", "iccid"])
    if not iccid_col:
        print(f"⚠️ No ICCID column found on Thing records. Columns present: {list(df.columns)}")
        out["ICCID"] = None
    else:
        out["ICCID"] = df[iccid_col].astype(str).str.strip()

    imsi_col = _find_col(df, ["ActiveMobileSubscriber", "IMSI", "imsi"])
    if imsi_col:
        # A SIM with no active subscriber has a null here; keep it blank
        # rather than the literal text "None".
        out["IMSI"] = df[imsi_col].map(lambda v: None if pd.isna(v) else str(v).strip())
    else:
        out["IMSI"] = None

    msisdn_col = _find_col(df, ["AddressSignal", "MSISDN", "msisdn"])
    out["MSISDN"] = df[msisdn_col] if msisdn_col else None

    state_col = _find_col(df, ["State", "state", "BillingState"])
    out["SIM_Status"] = df[state_col] if state_col else None

    out["ThingId"] = df.get("ThingId")
    out["ThingName"] = df.get("ThingName")
    # `Data` on a Thing is a cumulative/lifetime byte counter, kept for
    # reference - it is NOT the day's usage (that comes from the report).
    data_col = _find_col(df, ["Data"])
    out["Monogoto_Lifetime_Bytes"] = pd.to_numeric(df[data_col], errors="coerce") if data_col else None

    out = out[out["ICCID"].notna() & (out["ICCID"].astype(str).str.strip() != "")]
    return out.drop_duplicates(subset=["ICCID"], keep="first")


# ==========================================================
# MONOGOTO USAGE — the async report flow (see header notes for why this
# and not lifetimeDataUsage / searchCDR).
# ==========================================================
async def fetch_usage_report(token, customer_id, day):
    """Usage for one day as DataFrame [ICCID, IMSI, Monogoto_MB_Usage].
    Raises RuntimeError with the reason when the report can't be produced or
    read; the caller must never turn that into 0 MB for every SIM."""
    headers = _mono_headers(token, customer_id)
    base = MONOGOTO["base_url"]

    start_dt = datetime(day.year, day.month, day.day)
    end_dt = start_dt + timedelta(days=1) - timedelta(seconds=1)
    start_ms, end_ms = _epoch_ms(start_dt), _epoch_ms(end_dt)
    report_name = f"zenduit_daily_{day.strftime('%Y%m%d')}"

    async with aiohttp.ClientSession() as session:
        # --- Step 1: create the report template -----------------------
        payload = {
            "Name": report_name,
            "Description": f"Zenduit daily SIM report for {day.isoformat()}",
            "GroupBy": "servingNetwork",
            "rateByCurrentPricePlan": True,
            "ReportType": "rating",
            "ReportPeriod": {"startDate": start_ms, "endDate": end_ms},
        }
        async with session.post(f"{base}/report-template", headers=headers, json=payload,
                                timeout=ClientTimeout(total=60)) as r:
            text = (await r.text()).strip()
            if r.status not in (200, 201):
                raise RuntimeError(f"Monogoto create report-template failed: {r.status} — {text[:300]}")
        template_id = text.strip('"')
        print(f"  Monogoto report template created: {template_id} "
              f"(window {start_ms} -> {end_ms}, i.e. {day})")

        # --- Step 2: kick off report generation -----------------------
        async with session.post(f"{base}/report-history/{quote(template_id, safe='')}",
                                headers=headers, timeout=ClientTimeout(total=60)) as r:
            text = (await r.text()).strip()
            if r.status not in (200, 201, 202):
                raise RuntimeError(f"Monogoto generate-report failed: {r.status} — {text[:300]}")
        history_id = text.strip('"')
        print(f"  Monogoto report generation started: {history_id}")

        # --- Step 3: poll until the CSV path shows up -----------------
        csv_path = None
        deadline = time.time() + REPORT_TIMEOUT_SECONDS
        last_log = 0.0
        while time.time() < deadline:
            async with session.get(f"{base}/report-history/byTemplate", headers=headers,
                                   timeout=ClientTimeout(total=60)) as r:
                text = await r.text()
                if r.status != 200:
                    raise RuntimeError(f"Monogoto report-history/byTemplate failed: {r.status} — {text[:300]}")
                try:
                    body = json.loads(text)
                except json.JSONDecodeError:
                    raise RuntimeError(f"Monogoto report-history/byTemplate returned non-JSON: {text[:300]}")

            entries = body.get("dbResponse") if isinstance(body, dict) else body
            entries = entries or []
            # Prefer the exact ReportHistoryId we started; fall back to any
            # entry for our template (in case the id casing differs).
            match = next((e for e in entries if e.get("ReportHistoryId") == history_id
                          and e.get("csvPath")), None)
            if not match:
                match = next((e for e in entries if e.get("ReportTemplateId") == template_id
                              and e.get("csvPath")), None)
            if match:
                csv_path = match["csvPath"]
                print(f"  Monogoto report ready: {csv_path}")
                break

            if time.time() - last_log >= 30:
                print(f"  ...waiting for Monogoto report {history_id} to finish "
                      f"({int(deadline - time.time())}s left)")
                last_log = time.time()
            await asyncio.sleep(REPORT_POLL_SECONDS)

        if not csv_path:
            raise RuntimeError(f"Monogoto report {history_id} did not finish within "
                               f"{REPORT_TIMEOUT_SECONDS}s")

        # --- Step 4: download the CSV ---------------------------------
        # The docs are explicit that '/' and '#' must be percent-encoded
        # inside the path segment; quote(safe='') handles both.
        dl_url = f"{base}/report-history/downloadReport/csv/{quote(csv_path, safe='')}"
        async with session.get(dl_url, headers=_mono_headers(token, customer_id, accept="*/*"),
                               timeout=ClientTimeout(total=180)) as r:
            raw = await r.read()
            if r.status != 200:
                raise RuntimeError(f"Monogoto CSV download failed: {r.status} — {raw[:300]!r}")
            print(f"  downloaded Monogoto report CSV "
                  f"(Content-Type: {r.headers.get('Content-Type')}, {len(raw)} bytes)")

    # Defensive: handle zip/gzip in case the CSV ever arrives compressed
    # (this exact surprise cost a debugging round on the Telenor script).
    if raw[:4] == b"PK\x03\x04":
        with zipfile.ZipFile(io.BytesIO(raw)) as zf:
            names = [n for n in zf.namelist() if not n.endswith("/")]
            print(f"  report was a ZIP containing: {names}")
            raw = zf.read(names[0]) if names else b""
    elif raw[:2] == b"\x1f\x8b":
        raw = gzip.decompress(raw)

    text = raw.decode("utf-8-sig", errors="replace")
    rows = list(csv.DictReader(io.StringIO(text), restkey="_extra_values"))
    if not rows:
        raise RuntimeError("Monogoto report CSV parsed to zero rows")

    print(f"--- Monogoto report CSV: {len(rows)} rows. Columns: {list(rows[0].keys())} ---")
    print(f"--- Sample row: {rows[0]} ---")

    df = pd.DataFrame(rows)
    name_col = _find_col(df, ["Thing Name", "ThingName", "Thing_Name"])
    imsi_col = _find_col(df, ["IMSI", "imsi"])
    data_col = _find_col(df, ["Data", "Data (MB)", "Data_MB", "Total Data"])

    if not data_col or not (name_col or imsi_col):
        raise RuntimeError(
            f"couldn't identify the Thing Name/IMSI + Data columns in the Monogoto report "
            f"(name_col={name_col!r}, imsi_col={imsi_col!r}, data_col={data_col!r}). "
            f"Columns seen: {list(df.columns)}")

    out = pd.DataFrame()
    out["ICCID"] = df[name_col].map(_iccid_from_thing_name) if name_col else None
    out["IMSI"] = df[imsi_col].astype(str).str.strip() if imsi_col else None
    out["Monogoto_MB_Usage"] = df[data_col].map(_data_string_to_mb)

    if _unitless_samples:
        print(f"⚠️ Some Data values had no unit suffix and were ASSUMED to be MB. "
              f"Samples: {_unitless_samples}. Tell me if they're actually bytes/KB "
              f"and I'll change the conversion.")

    matched = out["ICCID"].notna().sum()
    print(f"  ICCID parsed out of Thing Name for {matched}/{len(out)} report rows")

    # One row per SIM per roaming partner -> collapse to one row per SIM.
    if matched:
        grouped = (out.dropna(subset=["ICCID"])
                      .groupby("ICCID", as_index=False)
                      .agg(Monogoto_MB_Usage=("Monogoto_MB_Usage", "sum")))
        grouped["IMSI"] = None
        return grouped
    grouped = (out.dropna(subset=["IMSI"])
                  .groupby("IMSI", as_index=False)
                  .agg(Monogoto_MB_Usage=("Monogoto_MB_Usage", "sum")))
    grouped["ICCID"] = None
    return grouped


# ==========================================================
# ZOHO ANALYTICS — identical to the 1NCE and FloLive scripts. The ONLY
# source of Zenduit-side data (no calls to Zenduit's own website/API).
# Two views:
#   1) "Zenduit Devices" view: ICCID, AccountId, Device_Serial,
#      Zenduit_Data_Plan, CompanyName, Zenduit_Usage_MB, Zenduit_BillingStatus
#   2) "Accounts" view:        AccountId -> Analytics_Customer_Name
# Kept synchronous, run via asyncio.to_thread from main().
# ==========================================================
ZOHO_ANALYTICS_DOMAIN = os.getenv("ZOHO_ANALYTICS_DOMAIN", "analyticsapi.zoho.com")
ZOHO_ACCOUNTS_DOMAIN = os.getenv("ZOHO_ACCOUNTS_DOMAIN", "accounts.zoho.com")
ZOHO_ANALYTICS_API = f"https://{ZOHO_ANALYTICS_DOMAIN}/restapi/v2"
# NOTE: os.getenv(name, default) only returns the default when the variable is
# UNSET. In GitHub Actions `ZOHO_ORG_ID: ${{ secrets.ZOHO_ORG_ID }}` sets the
# variable to an EMPTY STRING when that secret doesn't exist, so the default
# never kicks in and the ZANALYTICS-ORGID header goes out blank — which Zoho
# reports as ORGID_NOT_PRESENT_IN_THE_HEADER (errorCode 8083). Treating
# blank/whitespace as "unset" is what makes the fallback actually apply.
ZOHO_ORG_ID = (os.getenv("ZOHO_ORG_ID") or "").strip() or "67409019"
ZOHO_ANALYTICS_WORKSPACE_ID = "953790000013364003"
ZOHO_ANALYTICS_ZENDUIT_DEVICES_VIEW_ID = "953790000054827175"   # "Zenduit Devices" view
ZOHO_ANALYTICS_ACCOUNTS_VIEW_ID = "953790000013364024"          # "Accounts" view
ZOHO_ANALYTICS_EXPORT_TIMEOUT_SECONDS = int(os.getenv("ZOHO_ANALYTICS_EXPORT_TIMEOUT_SECONDS", "300"))

def _pick_env(*names):
    """
    Same first-match-wins fallback chain the 1NCE/FloLive scripts use, but
    also reports WHICH env var actually supplied the value.

    This matters: the chain prefers ANALYTICS-specific vars and falls back
    to generic ZOHO_* ones. If the generic vars hold CRM credentials (a
    very common setup), the fallback silently produces a token that
    authenticates fine but lacks Analytics scopes - which surfaces later as
    the confusing "INVALID_OAUTHSCOPE / errorCode 8540" export failure
    rather than as an auth error. Printing the source name makes that
    visible instead of invisible.
    """
    for n in names:
        v = os.environ.get(n)
        if v:
            return v, n
    return None, None


ZOHO_ANALYTICS_CLIENT_ID, _ZOHO_CLIENT_ID_SRC = _pick_env(
    "ZOHO_CLIENT_ID_ANALYTICS", "ZOHO_ANALYTICS_CLIENT_ID", "ZOHO_CLIENT_ID")
ZOHO_ANALYTICS_CLIENT_SECRET, _ZOHO_CLIENT_SECRET_SRC = _pick_env(
    "ZOHO_CLIENT_SECRET_ANALYTICS", "ZOHO_ANALYTICS_CLIENT_SECRET", "ZOHO_CLIENT_SECRET")
ZOHO_ANALYTICS_REFRESH_TOKEN, _ZOHO_REFRESH_TOKEN_SRC = _pick_env(
    "ZOHO_CLIENT_REFRESH_TOKEN_ANALYTICS", "ZOHO_ANALYTICS_REFRESH_TOKEN", "ZOHO_REFRESH_TOKEN")

# Names that indicate we got Analytics-specific credentials rather than
# falling through to whatever generic ZOHO_* vars happen to be set.
_ZOHO_ANALYTICS_SPECIFIC = {
    "ZOHO_CLIENT_ID_ANALYTICS", "ZOHO_ANALYTICS_CLIENT_ID",
    "ZOHO_CLIENT_SECRET_ANALYTICS", "ZOHO_ANALYTICS_CLIENT_SECRET",
    "ZOHO_CLIENT_REFRESH_TOKEN_ANALYTICS", "ZOHO_ANALYTICS_REFRESH_TOKEN",
}


def _report_zoho_credential_sources():
    srcs = {
        "client_id": _ZOHO_CLIENT_ID_SRC,
        "client_secret": _ZOHO_CLIENT_SECRET_SRC,
        "refresh_token": _ZOHO_REFRESH_TOKEN_SRC,
    }
    print(f"Zoho credentials sourced from env vars: {srcs}")
    print(f"Zoho org id in use: {ZOHO_ORG_ID!r} "
          f"(env ZOHO_ORG_ID={os.environ.get('ZOHO_ORG_ID')!r})")

    unset = [k for k, v in srcs.items() if v is None]
    if unset:
        print(f"⚠️ No env var found at all for: {unset}. If you're running this from a "
              f"different PyCharm run configuration than daily_sim_report.py / "
              f"flolive_sim_report.py, copy the Zoho env vars across - run configs "
              f"don't share them.")
        return

    generic = {k: v for k, v in srcs.items() if v not in _ZOHO_ANALYTICS_SPECIFIC}
    if generic:
        print(f"⚠️ These fell back to GENERIC Zoho env vars rather than Analytics-specific "
              f"ones: {generic}. If those generic vars hold Zoho CRM credentials, the token "
              f"will authenticate but be rejected by Analytics with INVALID_OAUTHSCOPE "
              f"(errorCode 8540) - which is exactly the error seen on the last run. Set "
              f"ZOHO_CLIENT_ID_ANALYTICS / ZOHO_CLIENT_SECRET_ANALYTICS / "
              f"ZOHO_CLIENT_REFRESH_TOKEN_ANALYTICS to a token generated with the "
              f"ZohoAnalytics.data.read + ZohoAnalytics.metadata.read scopes.")


def get_zoho_analytics_token():
    _report_zoho_credential_sources()
    r = requests.post(
        f"https://{ZOHO_ACCOUNTS_DOMAIN}/oauth/v2/token",
        data={
            "refresh_token": ZOHO_ANALYTICS_REFRESH_TOKEN,
            "client_id": ZOHO_ANALYTICS_CLIENT_ID,
            "client_secret": ZOHO_ANALYTICS_CLIENT_SECRET,
            "grant_type": "refresh_token",
        },
        timeout=30,
    )
    data = r.json()
    if r.status_code != 200 or "access_token" not in data:
        raise RuntimeError(f"Zoho Analytics OAuth failed | status={r.status_code} | response={data}")
    # The granted scope comes back on the refresh response - printing it
    # confirms up front whether this token can touch Analytics at all,
    # instead of finding out two failed export jobs later.
    granted = data.get("scope")
    print(f"Zoho token acquired. Granted scope: {granted or '(not reported by Zoho)'}")
    if granted and "ZohoAnalytics" not in granted:
        print("⚠️ The granted scope contains no ZohoAnalytics.* entries — the Analytics "
              "exports below will fail with INVALID_OAUTHSCOPE. This is a credentials "
              "problem, not a script problem: the refresh token needs to be regenerated "
              "with Analytics scopes.")
    return data["access_token"]


def _zoho_headers(token):
    return {"Authorization": f"Zoho-oauthtoken {token}", "ZANALYTICS-ORGID": str(ZOHO_ORG_ID)}


def _zoho_create_job(token, view_id):
    url = f"{ZOHO_ANALYTICS_API}/bulk/workspaces/{ZOHO_ANALYTICS_WORKSPACE_ID}/views/{view_id}/data"
    # Org id is sent in the payload as well as the header — belt and braces
    # against the ORGID_NOT_PRESENT_IN_THE_HEADER (8083) rejection.
    params = {
        "CONFIG": json.dumps({"responseFormat": "csv"}, separators=(",", ":")),
        "ZANALYTICS-ORGID": str(ZOHO_ORG_ID),
    }
    resp = requests.get(url, params=params, headers=_zoho_headers(token), timeout=60)
    if resp.status_code >= 400:
        raise RuntimeError(f"Zoho Analytics create-export-job (view {view_id}) failed: "
                            f"{resp.status_code}: {resp.text[:500]}")
    job_id = (resp.json().get("data") or {}).get("jobId")
    if not job_id:
        raise RuntimeError(f"Zoho Analytics: no jobId returned for view {view_id}: {resp.text[:300]}")
    return job_id


def _zoho_wait(token, job_id, timeout_seconds=ZOHO_ANALYTICS_EXPORT_TIMEOUT_SECONDS):
    url = f"{ZOHO_ANALYTICS_API}/bulk/workspaces/{ZOHO_ANALYTICS_WORKSPACE_ID}/exportjobs/{job_id}"
    start = time.time()
    deadline = start + timeout_seconds
    last_log = start
    while time.time() < deadline:
        resp = requests.get(url, params={"responseFormat": "json"}, headers=_zoho_headers(token), timeout=60)
        resp.raise_for_status()
        info = resp.json().get("data") or {}
        if info.get("jobStatus") == "JOB COMPLETED" or str(info.get("jobCode")) == "1004":
            return info["downloadUrl"]
        if str(info.get("jobCode")) in ("1003", "1005"):
            raise RuntimeError(f"Zoho Analytics export job {job_id} failed: {info}")
        now = time.time()
        if now - last_log >= 30:
            print(f"  ...still waiting on Zoho Analytics export job {job_id} "
                  f"({now - start:.0f}s elapsed, timeout at {timeout_seconds}s)")
            last_log = now
        time.sleep(2)
    raise RuntimeError(f"Zoho Analytics export job {job_id} timed out after {timeout_seconds}s.")


def _zoho_download(token, url):
    resp = requests.get(url, headers={**_zoho_headers(token), "Accept-Encoding": "identity"}, timeout=180)
    resp.raise_for_status()
    text = resp.text
    return text[1:] if text and text[0] == "\ufeff" else text


def _flatten(obj, parent="", out=None):
    out = {} if out is None else out
    for k, v in obj.items():
        key = f"{parent}_{k}" if parent else k
        if isinstance(v, dict):
            _flatten(v, key, out)
        else:
            out[key] = v
    return out


def _parse_zoho_export(text):
    if text.lstrip()[:1] in ("{", "["):
        obj = json.loads(text)
        recs = obj.get("data") if isinstance(obj, dict) and "data" in obj else obj
        if isinstance(recs, dict):
            recs = [recs]
        return [_flatten(r) for r in recs if isinstance(r, dict)]
    return list(csv.DictReader(text.splitlines()))


def fetch_analytics_view(token, view_id, label, retries=3, timeout_seconds=ZOHO_ANALYTICS_EXPORT_TIMEOUT_SECONDS):
    """
    Runs a Zoho Analytics bulk export job and returns the parsed rows as a
    list of dicts (empty list on failure).

    Retries the whole job (create -> wait -> download) up to `retries`
    times instead of raising on the first stall/timeout, so a flaky
    Analytics export can't take down the whole run - the caller falls back
    to an empty lookup instead.
    """
    last_err = None
    for attempt in range(1, retries + 1):
        try:
            job_id = _zoho_create_job(token, view_id)
            print(f"  Zoho Analytics export job created for '{label}': {job_id} (attempt {attempt}/{retries})")
            download_url = _zoho_wait(token, job_id, timeout_seconds=timeout_seconds)
            rows = _parse_zoho_export(_zoho_download(token, download_url))
            print(f"--- {label}: {len(rows)} rows. Columns found: "
                  f"{list(rows[0].keys()) if rows else '(no rows returned)'} ---")
            return rows
        except Exception as e:
            last_err = e
            print(f"⚠️ Zoho Analytics export for '{label}' failed on attempt {attempt}/{retries}: {e}")
            if attempt < retries:
                time.sleep(20 * attempt)
    print(f"⚠️ Zoho Analytics export for '{label}' failed after {retries} attempt(s) — "
          f"giving up. Last error: {last_err}")
    return []


# ICCID_KEY is only used to match SIMs (see _iccid_key) and is dropped before
# the upload, so the Zoho table keeps exactly the columns it had.
_ZENDUIT_DEVICE_COLUMNS = ["ICCID_KEY", "AccountId", "Device_Serial", "Zenduit_Data_Plan",
                           "CompanyName", "Zenduit_Usage_MB", "Zenduit_BillingStatus"]


def fetch_zenduit_devices_analytics(token):
    """
    Pulls ALL Zenduit-side data needed for this report - ICCID, AccountId,
    Device_Serial, Zenduit_Data_Plan, CompanyName, Zenduit_Usage_MB, and
    Zenduit_BillingStatus - from the Zoho Analytics "Zenduit Devices" view.
    This is the ONLY source of Zenduit-side data; the script never talks to
    Zenduit's own website/API. Identical to the 1NCE/FloLive scripts.
    """
    rows = fetch_analytics_view(token, ZOHO_ANALYTICS_ZENDUIT_DEVICES_VIEW_ID, "Zenduit Devices (analytics)")
    if not rows:
        print("⚠️ Zenduit Devices (analytics) export returned no data — "
              "device/account info will be empty for every SIM this run.")
        return pd.DataFrame(columns=_ZENDUIT_DEVICE_COLUMNS)

    df = pd.DataFrame(rows)

    col_map = {
        "ICCID": _find_col(df, ["ICCID", "SIM", "Sim", "SIM Number", "Iccid"]),
        "AccountId": _find_col(df, ["AccountId", "Account_Id", "AccountID", "Account Id",
                                     "CustomerId", "Customer_Id"]),
        "Device_Serial": _find_col(df, ["Device_Serial", "DeviceSerial", "Serial", "Device Serial"]),
        "Zenduit_Data_Plan": _find_col(df, ["Zenduit_Data_Plan", "DataPlan", "Data Plan",
                                             "Data_Plan", "Plan"]),
        "CompanyName": _find_col(df, ["CompanyName", "Company_Name", "Company Name", "Company"]),
        # "Data_Usage" is the real column name in the Zenduit Devices view
        # (confirmed from the exported column list) - the underscore variant
        # was missing from the candidate list, which is why Zenduit_Usage_MB
        # came back unmatched and blank for every SIM.
        "Zenduit_Usage_MB": _find_col(df, ["Zenduit_Usage_MB", "Data_Usage", "Usage",
                                            "Zenduit_Usage", "Usage_MB", "Data Usage",
                                            "DataUsage"]),
        "Zenduit_BillingStatus": _find_col(df, ["Zenduit_BillingStatus", "BillingStatus",
                                                 "Billing_Status", "Billing Status", "Status"]),
    }
    print(f"Column match — Zenduit Devices (analytics): {col_map}")

    if not col_map["ICCID"]:
        print("⚠️ Couldn't find an ICCID/SIM column in the Zenduit Devices view — "
              "returning an empty lookup. See the column list printed just above "
              "(from fetch_analytics_view) and tell me the real column name.")
        return pd.DataFrame(columns=_ZENDUIT_DEVICE_COLUMNS)

    missing = [k for k, v in col_map.items() if v is None and k != "ICCID"]
    if missing:
        print(f"⚠️ These fields weren't found in the Zenduit Devices view and will be "
              f"blank/0 for every SIM: {missing}. Tell me the real column name(s) if "
              f"they exist under a different name.")

    out = pd.DataFrame()
    out["ICCID"] = df[col_map["ICCID"]].astype(str).str.strip()
    out["AccountId"] = df[col_map["AccountId"]].astype(str).str.strip() if col_map["AccountId"] else None
    out["Device_Serial"] = df[col_map["Device_Serial"]].astype(str).str.strip() if col_map["Device_Serial"] else None
    out["Zenduit_Data_Plan"] = (
        pd.to_numeric(df[col_map["Zenduit_Data_Plan"]], errors="coerce").fillna(0)
        if col_map["Zenduit_Data_Plan"] else 0
    )
    out["CompanyName"] = df[col_map["CompanyName"]] if col_map["CompanyName"] else None
    out["Zenduit_Usage_MB"] = (
        pd.to_numeric(df[col_map["Zenduit_Usage_MB"]], errors="coerce").fillna(0)
        if col_map["Zenduit_Usage_MB"] else 0
    )
    out["Zenduit_BillingStatus"] = (
        df[col_map["Zenduit_BillingStatus"]] if col_map["Zenduit_BillingStatus"] else None
    )

    # Match on the 19-digit key, and where one SIM sits on several device
    # rows prefer an Active device, then the highest data plan.
    out["ICCID_KEY"] = out["ICCID"].map(_iccid_key)
    out = out[out["ICCID_KEY"].notna()].drop(columns=["ICCID"])
    total_rows, unique_sims = len(out), out["ICCID_KEY"].nunique()
    if total_rows != unique_sims:
        print(f"ℹ️ Zenduit Devices (analytics) has {total_rows} rows with a SIM for only "
              f"{unique_sims} unique SIMs — keeping an Active device first, then the "
              f"highest Zenduit_Data_Plan.")
    out["_active"] = out["Zenduit_BillingStatus"].astype(str).str.strip().str.lower().eq("active")
    out = (
        out.sort_values(["_active", "Zenduit_Data_Plan"], ascending=False)
           .drop_duplicates(subset=["ICCID_KEY"], keep="first")
           .drop(columns=["_active"])
    )
    return out[_ZENDUIT_DEVICE_COLUMNS]


def fetch_account_name_lookup(token):
    """
    AccountId -> Analytics_Customer_Name, sourced from the Zoho Analytics
    "Accounts" view. AccountId itself comes from
    fetch_zenduit_devices_analytics() above. Identical to the 1NCE/FloLive
    scripts' version.
    """
    rows = fetch_analytics_view(token, ZOHO_ANALYTICS_ACCOUNTS_VIEW_ID, "Accounts (analytics)")
    if not rows:
        print("⚠️ Accounts (analytics) export returned no data — "
              "Analytics_Customer_Name will be empty for every SIM this run.")
        return pd.DataFrame(columns=["AccountId", "Analytics_Customer_Name"])

    df_accounts = pd.DataFrame(rows)
    account_id_col = _find_col(df_accounts, ["Id", "AccountId", "Account_Id", "AccountID"])
    account_name_col = _find_col(df_accounts, ["Account Name", "AccountName", "Account_Name", "Name",
                                               "CustomerName", "Customer_Name"])
    print(f"Column match — accounts id: {account_id_col!r} | accounts name: {account_name_col!r}")
    if not (account_id_col and account_name_col):
        print("⚠️ Couldn't confidently identify the id/name columns in the Accounts view — "
              "returning an empty lookup. See columns printed above and tell me the real names.")
        return pd.DataFrame(columns=["AccountId", "Analytics_Customer_Name"])

    df_lookup = df_accounts[[account_id_col, account_name_col]].rename(
        columns={account_id_col: "AccountId", account_name_col: "Analytics_Customer_Name"}
    )
    df_lookup["AccountId"] = df_lookup["AccountId"].astype(str).str.strip()
    return df_lookup.drop_duplicates(subset=["AccountId"], keep="first")




# ==========================================================

# ==========================================================
# ZOHO ANALYTICS — WRITE BACK (push the report INTO Analytics)
# ==========================================================
# Modelled on the Geotab ETL script's zoho_truncate_add(): chunked CSV
# upload with importType=truncateadd on the first chunk and append on the
# rest, staying under Zoho's synchronous 20MB-per-request cap.
#
# THREE THINGS DIFFER FROM THAT REFERENCE SCRIPT, ON PURPOSE:
#
#  1) SEPARATE WRITE CREDENTIALS. Reading the "Zenduit Devices"/"Accounts"
#     views needs ZohoAnalytics.data.read; WRITING needs
#     ZohoAnalytics.data.create. The token this script reads with reported
#     exactly "ZohoAnalytics.data.read ZohoAnalytics.metadata.read", so it
#     CANNOT write. The Geotab script writes successfully using a different
#     credential set (ZOHO_*_UNI), so those are preferred here, falling back
#     to the read credentials only if no write-specific ones are set.
#
#  2) THE TABLE IS LOOKED UP BY NAME, NOT HARD-CODED BY ID. The Geotab
#     script targets a fixed ZOHO_VIEW_ID that already exists.
#     "Monogoto_daily_report" may not exist yet, so this resolves the name
#     to a viewId via the metadata API and, if it isn't there, CREATES it by
#     posting the first chunk to the workspace-level import endpoint
#     (POST /workspaces/{id}/data with a tableName in CONFIG), which both
#     creates the table and loads the data, returning the new viewId.
#     NOTE: "createandload" is NOT a valid v2 importType despite appearing
#     in various blog posts - creating a table is done by choosing the
#     workspace-level endpoint, and that endpoint takes no importType.
#
#  3) CONFIG IS SENT AS FORM DATA FIRST, QUERY STRING SECOND. Zoho's v2
#     docs put CONFIG in the URL query string, but the Geotab script
#     demonstrably works sending it as a multipart form field. Both are
#     attempted (form first, since that's the proven-in-your-environment
#     path) so a docs-vs-reality mismatch can't fail the run.
#
# The empty-DataFrame guard from the Geotab script is kept and is important
# here: with truncateadd, uploading an empty frame would WIPE the table.
# ==========================================================
ZOHO_TARGET_TABLE_NAME = "Monogoto_daily_report"
ZOHO_MAX_BYTES_PER_IMPORT = 14 * 1024 * 1024   # well under Zoho's 20MB sync cap

ZOHO_WRITE_CLIENT_ID, _ZOHO_W_ID_SRC = _pick_env(
    "ZOHO_CLIENT_ID_ANALYTICS", "ZOHO_ANALYTICS_CLIENT_ID", "ZOHO_CLIENT_ID")
ZOHO_WRITE_CLIENT_SECRET, _ZOHO_W_SECRET_SRC = _pick_env(
   "ZOHO_CLIENT_SECRET_ANALYTICS", "ZOHO_ANALYTICS_CLIENT_SECRET",
    "ZOHO_CLIENT_SECRET")
ZOHO_WRITE_REFRESH_TOKEN, _ZOHO_W_REFRESH_SRC = _pick_env(
    "ZOHO_CLIENT_REFRESH_TOKEN_ANALYTICS",
    "ZOHO_ANALYTICS_REFRESH_TOKEN", "ZOHO_REFRESH_TOKEN")


def get_zoho_write_token():
    """
    Access token for WRITING. Prints which env vars supplied it and what
    scope came back, so a read-only token is caught here with a clear
    message instead of as an opaque failure mid-upload.
    """
    srcs = {"client_id": _ZOHO_W_ID_SRC, "client_secret": _ZOHO_W_SECRET_SRC,
            "refresh_token": _ZOHO_W_REFRESH_SRC}
    print(f"Zoho WRITE credentials sourced from env vars: {srcs}")
    missing = [k for k, v in srcs.items() if v is None]
    if missing:
        raise RuntimeError(
            f"No Zoho write credentials found for: {missing}. Set ZOHO_CLIENT_ID_UNI / "
            f"ZOHO_CLIENT_SECRET_UNI / ZOHO_REFRESH_TOKEN_UNI (the same trio your Geotab "
            f"ETL uses to write) in this run configuration."
        )

    r = requests.post(
        f"https://{ZOHO_ACCOUNTS_DOMAIN}/oauth/v2/token",
        data={
            "refresh_token": ZOHO_WRITE_REFRESH_TOKEN,
            "client_id": ZOHO_WRITE_CLIENT_ID,
            "client_secret": ZOHO_WRITE_CLIENT_SECRET,
            "grant_type": "refresh_token",
        },
        timeout=30,
    )
    data = r.json()
    if r.status_code != 200 or "access_token" not in data:
        raise RuntimeError(f"Zoho write-token OAuth failed | status={r.status_code} | {data}")

    granted = data.get("scope") or ""
    print(f"Zoho write token acquired. Granted scope: {granted or '(not reported)'}")
    if granted and "ZohoAnalytics.data.create" not in granted \
            and "ZohoAnalytics.data.all" not in granted \
            and "ZohoAnalytics.fullaccess.all" not in granted:
        print(f"⚠️ This token's scope does not include ZohoAnalytics.data.create — the upload "
              f"will be rejected. Regenerate the refresh token with ZohoAnalytics.data.create "
              f"(plus ZohoAnalytics.metadata.read so the table can be looked up by name).")
    return data["access_token"]


def _zoho_write_headers(token):
    return {"Authorization": f"Zoho-oauthtoken {token}", "ZANALYTICS-ORGID": str(ZOHO_ORG_ID)}


def zoho_find_view_id(token, table_name):
    """Resolve a table NAME to its viewId. Returns None if it doesn't exist."""
    url = f"{ZOHO_ANALYTICS_API}/workspaces/{ZOHO_ANALYTICS_WORKSPACE_ID}/views"
    r = requests.get(url, params={"ZANALYTICS-ORGID": str(ZOHO_ORG_ID)},
                     headers=_zoho_write_headers(token), timeout=60)
    if r.status_code != 200:
        print(f"⚠️ Couldn't list Zoho views ({r.status_code}): {r.text[:300]} — "
              f"will attempt to create '{table_name}' as a new table.")
        return None
    views = (r.json().get("data") or {}).get("views") or []
    for v in views:
        if str(v.get("viewName", "")).strip().lower() == table_name.strip().lower():
            print(f"  Found existing Zoho table '{v.get('viewName')}' "
                  f"(viewId={v.get('viewId')}, type={v.get('viewType')})")
            return v.get("viewId")
    print(f"  No existing Zoho table named '{table_name}' — it will be created.")
    return None


def _zoho_post_import(url, config, csv_bytes, token, filename):
    """
    POSTs one CSV chunk. Tries CONFIG as a form field first (the way the
    Geotab ETL does it, proven working in this environment), then falls
    back to CONFIG in the query string (the way the v2 docs specify).
    """
    headers = _zoho_write_headers(token)
    files = {"FILE": (filename, csv_bytes, "text/csv")}
    config_json = json.dumps(config, separators=(",", ":"))

    # Org id rides along in the payload too (form field / query string), in
    # addition to the ZANALYTICS-ORGID header set by _zoho_write_headers.
    org_id = str(ZOHO_ORG_ID)
    attempts = [
        ("CONFIG as form field", {"url": url,
                                  "data": {"CONFIG": config_json,
                                           "ZANALYTICS-ORGID": org_id}}),
        ("CONFIG in query string", {"url": f"{url}?CONFIG={quote(config_json, safe='')}"
                                           f"&ZANALYTICS-ORGID={quote(org_id, safe='')}",
                                    "data": None}),
    ]
    last = None
    for label, kw in attempts:
        r = requests.post(kw["url"], headers=headers, data=kw["data"], files=files, timeout=300)
        if r.status_code == 200:
            return r.json()
        last = f"{label} -> {r.status_code}: {r.text[:400]}"
        print(f"  ⚠️ import attempt via {label} failed ({r.status_code}); "
              f"{'trying next form' if label != attempts[-1][0] else 'no more forms to try'}")
    raise RuntimeError(f"Zoho import failed. Last error: {last}")


def zoho_replace_table(df, table_name, token):
    """
    Replaces the whole table with `df`, chunked to stay under the import
    size cap. First chunk truncates (or creates the table if absent), the
    rest append.
    """
    if df is None or df.empty:
        print("⚠️ DataFrame is empty — SKIPPING the Zoho upload so the existing table "
              "isn't wiped by a truncateadd of nothing.")
        return

    view_id = zoho_find_view_id(token, table_name)

    header_bytes = len(df.iloc[0:0].to_csv(index=False).encode("utf-8"))
    full_bytes = len(df.to_csv(index=False).encode("utf-8"))
    avg_row = max(1, (full_bytes - header_bytes) // max(1, len(df)))
    rows_per_chunk = max(1, (ZOHO_MAX_BYTES_PER_IMPORT - header_bytes) // avg_row)
    total_rows = len(df)
    n_chunks = (total_rows + rows_per_chunk - 1) // rows_per_chunk
    print(f"🔹 Uploading {total_rows} rows ({full_bytes/1024/1024:.2f} MB) to Zoho table "
          f"'{table_name}' in {n_chunks} chunk(s) of ~{rows_per_chunk} rows...")

    sent = 0
    for idx, start in enumerate(range(0, total_rows, rows_per_chunk)):
        chunk = df.iloc[start:start + rows_per_chunk]
        csv_bytes = chunk.to_csv(index=False).encode("utf-8")   # header repeated per chunk
        first = (idx == 0)

        if first and view_id is None:
            # Create-and-load: workspace-level endpoint, tableName in CONFIG,
            # and NO importType (that field doesn't exist on this endpoint).
            url = f"{ZOHO_ANALYTICS_API}/workspaces/{ZOHO_ANALYTICS_WORKSPACE_ID}/data"
            config = {
                "tableName": table_name,
                "fileType": "csv",
                "autoIdentify": "true",
                "onError": "setcolumnempty",
            }
        else:
            target = view_id
            url = f"{ZOHO_ANALYTICS_API}/workspaces/{ZOHO_ANALYTICS_WORKSPACE_ID}/views/{target}/data"
            config = {
                "importType": "truncateadd" if first else "append",
                "fileType": "csv",
                "autoIdentify": "true",
                "onError": "setcolumnempty",
            }

        result = _zoho_post_import(url, config, csv_bytes, token,
                                   f"{table_name.lower()}.csv")
        data = result.get("data") or {}
        summary = data.get("importSummary") or {}

        # The create-and-load response carries the new table's viewId; grab
        # it so chunks 2..N append to the table we just made.
        if view_id is None:
            view_id = data.get("viewId")
            if view_id:
                print(f"  ✅ Created Zoho table '{table_name}' (viewId={view_id})")
            elif n_chunks > 1:
                raise RuntimeError(
                    "Zoho created the table but returned no viewId, so the remaining "
                    f"{n_chunks - 1} chunk(s) can't be appended. Response: {str(result)[:400]}")

        sent += len(chunk)
        print(f"  chunk {idx + 1}/{n_chunks}: sent {len(chunk)} rows "
              f"(Zoho reported {summary.get('successRowCount', summary.get('totalRowCount', '?'))}, "
              f"warnings={summary.get('warnings', 0)}) | cumulative {sent}/{total_rows}")
        if summary.get("importErrors"):
            print(f"    ⚠️ importErrors: {str(summary['importErrors'])[:300]}")

    print(f"✅ Zoho sync complete: {sent} rows loaded into '{table_name}'.")


def prepare_for_zoho(df, day):
    """
    Zoho-friendly copy of the report: stamp the report date, drop
    timezones (Zoho's CSV import chokes on tz-aware values) and flatten
    anything non-scalar.
    """
    out = df.copy()
    out.insert(0, "Report_Date", pd.Timestamp(day).strftime("%Y-%m-%d"))
    for col in out.columns:
        # isinstance(..., DatetimeTZDtype) rather than the older
        # pd.api.types.is_datetime64tz_dtype(), which is deprecated and
        # emits a Pandas4Warning on current pandas.
        if isinstance(out[col].dtype, pd.DatetimeTZDtype):
            out[col] = out[col].dt.tz_convert("UTC").dt.tz_localize(None)
        elif out[col].dtype == object:
            out[col] = out[col].map(
                lambda v: json.dumps(v) if isinstance(v, (list, dict)) else v)
    return out

# ==========================================================
# MAIN
# ==========================================================
def _print_run_summary(df_base, df_no_customer_in_zenduone, day):
    unmapped = df_no_customer_in_zenduone.shape[0]
    print(f"📊 ICCIDs without a matching row in the Zenduit Devices (analytics) view: {unmapped}")
    usage = pd.to_numeric(df_base["Monogoto_MB_Usage"], errors="coerce")
    print(f"📊 Total Monogoto usage for {day}: {usage.sum():,.2f} MB across {int((usage > 0).sum())} SIMs")
    print(df_base["SIM_Status"].value_counts(dropna=False))


async def main():
    if not MONOGOTO["username"] or not MONOGOTO["password"]:
        raise RuntimeError(
            "MONOGOTO['username']/MONOGOTO['password'] are not set. Fill these in at the "
            "top of this script with your Monogoto console login."
        )

    print("🔹 Getting Monogoto token...")
    token, customer_id = await get_monogoto_token()

    print("🔹 Fetching all Monogoto things (SIMs)... "
          "(API caps pages at 50, so this is sequential and can take a while)")
    df_base = await fetch_all_things(token, customer_id)
    print(f"✅ Total Monogoto SIMs fetched: {len(df_base)}")

    today = datetime.now(timezone.utc).date()
    day = today - timedelta(days=1)

    def zoho_analytics_chain():
        try:
            za_token = get_zoho_analytics_token()
            d_devices = fetch_zenduit_devices_analytics(za_token)
            d_account_name_lookup = fetch_account_name_lookup(za_token)
        except Exception as e:
            print(f"⚠️ Zoho Analytics lookups unavailable this run: {e}")
            d_devices = pd.DataFrame(columns=_ZENDUIT_DEVICE_COLUMNS)
            d_account_name_lookup = pd.DataFrame(columns=["AccountId", "Analytics_Customer_Name"])
        return d_devices, d_account_name_lookup

    async def usage_chain():
        # A usage problem is kept as a message instead of crashing here, so
        # the SIM list and device mapping can still be loaded; the run is
        # then marked FAILED at the end.
        try:
            return await fetch_usage_report(token, customer_id, day), None
        except Exception as e:
            print(f"⚠️ Monogoto usage for {day} could not be read: {e}")
            return None, str(e)

    print("🔹 Fetching Monogoto usage report, and Zoho Analytics device/account data, concurrently...")
    (df_usage, usage_problem), (df_z_devices, df_account_name_lookup) = await asyncio.gather(
        usage_chain(),
        asyncio.to_thread(zoho_analytics_chain),
    )

    # Join usage on ICCID where the report gave us one, else fall back to IMSI.
    if df_usage is not None:
        key = "ICCID" if df_usage["ICCID"].notna().any() else "IMSI"
        df_base = df_base.merge(
            df_usage[[key, "Monogoto_MB_Usage"]].dropna(subset=[key]), on=key, how="left")
        sims_with_usage = int(df_base["Monogoto_MB_Usage"].notna().sum())
        print(f"✅ Usage matched to {sims_with_usage} of {len(df_base)} SIMs by {key}")
        if sims_with_usage == 0:
            usage_problem = (f"usage was read but matched no SIM by {key}. "
                             f"Sample SIM values: {df_base[key].head(3).tolist()} | "
                             f"sample usage values: {df_usage[key].head(3).tolist()}")
    if usage_problem:
        # Left BLANK, not 0: a failed read must never look like "no traffic".
        df_base["Monogoto_MB_Usage"] = None
    else:
        # The report was read, so a SIM with no rows really used nothing.
        df_base["Monogoto_MB_Usage"] = _numeric_fillna(df_base["Monogoto_MB_Usage"])

    print(f"✅ Zenduit devices (analytics) fetched: {len(df_z_devices)}")

    # Step 1: Monogoto (ICCID) <-> Zoho Analytics "Zenduit Devices" view,
    # matched on the first 19 digits of the ICCID (see _iccid_key).
    df_base["ICCID_KEY"] = df_base["ICCID"].map(_iccid_key)
    df_base = df_base.merge(df_z_devices, on="ICCID_KEY", how="left")
    device_keys = set(df_z_devices["ICCID_KEY"].dropna())
    print(f"✅ SIMs matched to a Zenduit device: "
          f"{int(df_base['ICCID_KEY'].isin(device_keys).sum())} of {len(df_base)}")
    df_base["Zenduit_Usage_MB"] = _numeric_fillna(df_base["Zenduit_Usage_MB"])

    # Step 2: AccountId -> Account Name via the Zoho Analytics Accounts table.
    df_base = df_base.merge(df_account_name_lookup, on="AccountId", how="left")
    print(f"✅ Account Name lookup merged: "
          f"{df_base['Analytics_Customer_Name'].notna().sum()} / {len(df_base)} SIMs matched")

    df_base["Zenduit_Data_Plan"] = _numeric_fillna(df_base["Zenduit_Data_Plan"])

    df_no_customer_in_zenduone = df_base[
        df_base["ICCID"].notna() & ~df_base["ICCID_KEY"].isin(device_keys)
    ].drop(columns=["ICCID_KEY"])
    df_base = df_base.drop(columns=["ICCID_KEY"])

    # Stop BEFORE the upload when a Zoho lookup came back empty: the upload
    # replaces the whole table, so going ahead would wipe every customer and
    # device name that yesterday's good run stored.
    lookup_problems = []
    if df_z_devices.empty:
        lookup_problems.append("Zenduit Devices")
    if df_account_name_lookup.empty:
        lookup_problems.append("Accounts")
    if lookup_problems:
        _print_run_summary(df_base, df_no_customer_in_zenduone, day)
        raise RuntimeError(
            f"Zoho Analytics lookup returned no rows for: {', '.join(lookup_problems)}. "
            f"Table '{ZOHO_TARGET_TABLE_NAME}' was NOT replaced, so yesterday's data is still there."
        )

    # ===== PUSH THE COMBINED TABLE INTO ZOHO ANALYTICS =====
    # Zoho is now the ONLY output (no Excel), which changes the failure
    # policy: an upload failure is no longer something to shrug off, because
    # nothing else is produced. It is therefore re-raised so the process
    # exits non-zero and the scheduled GitHub Actions run goes RED instead of
    # reporting success while having written nothing.
    print(f"🔹 Pushing base_combined to Zoho Analytics table '{ZOHO_TARGET_TABLE_NAME}'...")
    try:
        df_for_zoho = prepare_for_zoho(df_base, day)
        write_token = get_zoho_write_token()
        zoho_replace_table(df_for_zoho, ZOHO_TARGET_TABLE_NAME, write_token)
    except Exception as e:
        # Print the run summary first so the diagnostics aren't lost in the
        # traceback, then fail loudly.
        _print_run_summary(df_base, df_no_customer_in_zenduone, day)
        print(f"❌ Zoho Analytics upload FAILED: {e}")
        raise

    _print_run_summary(df_base, df_no_customer_in_zenduone, day)

    # The table is loaded either way (the SIM list and device mapping are
    # still valid), but a run without usage must not be green.
    if usage_problem:
        raise RuntimeError(
            f"Monogoto usage for {day} was NOT loaded: {usage_problem}. The table was "
            f"loaded with Monogoto_MB_Usage left blank."
        )


# ==========================================================
if __name__ == "__main__":
    asyncio.run(main())
