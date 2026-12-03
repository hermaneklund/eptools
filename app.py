from pathlib import Path
import os
import logging
import re

from io import BytesIO
from urllib.parse import urlencode
import json
import pandas as pd
import sqlite3
import numpy as np
import unicodedata
from datetime import datetime, timedelta

from fastapi import FastAPI, Request, File, UploadFile
from fastapi.responses import HTMLResponse, RedirectResponse, StreamingResponse, FileResponse
from fastapi.staticfiles import StaticFiles
from fastapi.templating import Jinja2Templates
try:
    import yfinance as yf
except Exception:
    yf = None

app = FastAPI()


@app.get("/health")
def health():
    return {"status": "ok"}

BASE_DIR = Path(__file__).parent
EXCEL_PATH = Path(os.getenv("PORTFOLIO_EXCEL_PATH", r"C:\Users\HermanEklund\Desktop\E&P\Portfolio Data.xlsm"))
DB_PATH = Path(os.getenv("PORTFOLIO_DB_PATH", str(BASE_DIR / "data" / "portfolio.db")))
SHEETS = ["Mandat", "Taggar", "Detaljerat", "Strategi"]
DB_SHEETS = ["Detaljerat"]
DISPLAY_SHEETS = ["Detaljerat"]

DISPLAY_MAP = {
    "Detaljerat": [
        ("Instrument Name", "Innehav"),
        ("Available Count", "Antal"),
        ("Price", "Kurs"),
        ("Currency", "Valuta"),
        ("Värde i SEK", "Värde (sek)"),
        ("Modul", "Modul"),
        ("Tillgångsslag", "Tillgångsslag"),
        ("RG", "RG"),
    ],
}

app.mount("/static", StaticFiles(directory=BASE_DIR / "static"), name="static")
templates = Jinja2Templates(directory=str(BASE_DIR / "templates"))


@app.on_event("startup")
def log_db_path_on_startup():
    resolved_db = DB_PATH if DB_PATH.is_absolute() else (BASE_DIR / DB_PATH)
    exists = resolved_db.exists()
    size = resolved_db.stat().st_size if exists else 0
    logging.getLogger("uvicorn.error").info(
        "[startup] PORTFOLIO_DB_PATH=%s resolved=%s exists=%s size_bytes=%s",
        DB_PATH,
        resolved_db,
        exists,
        size,
    )
    _ensure_edgedata_schema()


def _find_header_row(raw_df: pd.DataFrame, header_keys: list[str]) -> int:
    for i in range(len(raw_df)):
        row = raw_df.iloc[i].astype(str).str.strip().str.lower()
        if any(row.eq(key).any() for key in header_keys):
            return i
    return 0


def _load_sheet_from_excel(sheet_name: str, excel_content: bytes | None = None) -> pd.DataFrame:
    excel_source = EXCEL_PATH if excel_content is None else BytesIO(excel_content)
    try:
        raw = pd.read_excel(excel_source, sheet_name=sheet_name, header=None, engine="openpyxl")
    except ValueError:
        return pd.DataFrame()
    if sheet_name == "Strategi":
        if raw.empty:
            return pd.DataFrame()
        header = raw.iloc[0].astype(str).str.strip().tolist()
        df = raw.iloc[1:].copy()
        df.columns = header
        df = df.dropna(axis=1, how="all")
        return df
    header_keys = ["number", "nummer"]
    if sheet_name == "Taggar":
        header_keys = ["short name", "kortnamn", "shortname"]
    header_row = _find_header_row(raw, header_keys)
    excel_source = EXCEL_PATH if excel_content is None else BytesIO(excel_content)
    try:
        df = pd.read_excel(excel_source, sheet_name=sheet_name, header=header_row, engine="openpyxl")
    except ValueError:
        return pd.DataFrame()
    df = df.dropna(axis=1, how="all")
    df.columns = [str(c).strip() for c in df.columns]
    return df


def _table_exists(conn: sqlite3.Connection, table: str) -> bool:
    cursor = conn.execute(
        "SELECT name FROM sqlite_master WHERE type='table' AND name=?",
        (table,),
    )
    return cursor.fetchone() is not None


def _ensure_edgedata_schema() -> None:
    """Self-heal the edgedata table: add NOMXSCSEPI if an older DB (e.g. a
    freshly deployed production DB) doesn't have it yet. Avoids depending on
    a manual ALTER TABLE being run before/after deploy."""
    if not DB_PATH.exists():
        return
    try:
        with sqlite3.connect(DB_PATH) as conn:
            if not _table_exists(conn, "edgedata"):
                return
            cols = {row[1] for row in conn.execute('PRAGMA table_info("edgedata")').fetchall()}
            if "NOMXSCSEPI" not in cols:
                conn.execute('ALTER TABLE edgedata ADD COLUMN "NOMXSCSEPI" REAL')
                conn.commit()
    except Exception:
        logging.getLogger("uvicorn.error").exception("[edgedata] failed to ensure NOMXSCSEPI column")


def _load_sheet_from_db(sheet_name: str) -> pd.DataFrame:
    if not DB_PATH.exists():
        return pd.DataFrame()
    with sqlite3.connect(DB_PATH) as conn:
        if _table_exists(conn, sheet_name):
            return pd.read_sql_query(f'SELECT * FROM "{sheet_name}"', conn)
        table = sheet_name.lower()
        if not _table_exists(conn, table):
            return pd.DataFrame()
        return pd.read_sql_query(f'SELECT * FROM "{table}"', conn)


def _load_sheet(sheet_name: str) -> pd.DataFrame:
    if sheet_name in {"Mandat", "Taggar", "Strategi"}:
        return _load_sheet_from_db(sheet_name)
    if DB_PATH.exists():
        df = _load_sheet_from_db(sheet_name)
        if not df.empty:
            return df
    return _load_sheet_from_excel(sheet_name)


def _load_strategi() -> pd.DataFrame:
    if DB_PATH.exists():
        df = _load_sheet_from_db("Strategi")
        if not df.empty:
            return df
    return _load_sheet_from_excel("Strategi")


def _import_excel_to_db(excel_content: bytes | None = None) -> None:
    DB_PATH.parent.mkdir(parents=True, exist_ok=True)
    with sqlite3.connect(DB_PATH) as conn:
        conn.execute('DROP TABLE IF EXISTS "aggregerat"')
        for sheet in DB_SHEETS:
            df = _load_sheet_from_excel(sheet, excel_content=excel_content)
            if df.empty and len(df.columns) == 0:
                continue
            df.to_sql(sheet.lower(), conn, if_exists="replace", index=False)
        # Update Mandat boolean columns from Excel if provided
        mandat_bool_cols = ["RG7>25", "20%", "Akt>75", "Akt>25", "Alt>50", "Rä != 0", "Alt!= 0"]
        mandat_update = _load_sheet_from_excel("Mandat", excel_content=excel_content)
        if not mandat_update.empty and "Number" in mandat_update.columns:
            if _table_exists(conn, "mandat"):
                db_mandat = pd.read_sql_query('SELECT * FROM "mandat"', conn)
                number_col = "Number" if "Number" in db_mandat.columns else "Nummer"
                db_mandat[number_col] = db_mandat[number_col].apply(_normalize_number_value)
                mandat_update[number_col] = mandat_update["Number"].apply(_normalize_number_value)
                cols_to_use = [c for c in mandat_bool_cols if c in mandat_update.columns]
                if cols_to_use:
                    for col in cols_to_use:
                        mandat_update[col] = mandat_update[col].apply(
                            lambda v: 0 if v == "" or pd.isna(v) else 1
                        )
                    merged = db_mandat.merge(
                        mandat_update[[number_col] + cols_to_use],
                        on=number_col,
                        how="left",
                        suffixes=("", "_xl"),
                    )
                    for col in cols_to_use:
                        xl_col = f"{col}_xl"
                        if xl_col in merged.columns:
                            merged[col] = merged[xl_col].fillna(merged[col])
                            merged.drop(columns=[xl_col], inplace=True)
                    merged.to_sql("mandat", conn, if_exists="replace", index=False)
        conn.execute(
            'CREATE TABLE IF NOT EXISTS "_meta" (key TEXT PRIMARY KEY, value TEXT)'
        )
        conn.execute(
            'INSERT OR REPLACE INTO "_meta" (key, value) VALUES (?, ?)',
            ("last_import", datetime.now().strftime("%Y-%m-%d %H:%M")),
        )
        conn.commit()


def _get_last_import() -> str:
    if not DB_PATH.exists():
        return "Ej importerat"
    with sqlite3.connect(DB_PATH) as conn:
        if not _table_exists(conn, "_meta"):
            return "Ej importerat"
        row = conn.execute(
            'SELECT value FROM "_meta" WHERE key = ?',
            ("last_import",),
        ).fetchone()
        return row[0] if row and row[0] else "Ej importerat"


templates.env.globals["last_import"] = _get_last_import


def _get_meta_value(key: str, default: str = "") -> str:
    if not DB_PATH.exists():
        return default
    with sqlite3.connect(DB_PATH) as conn:
        if not _table_exists(conn, "_meta"):
            return default
        row = conn.execute(
            'SELECT value FROM "_meta" WHERE key = ?',
            (key,),
        ).fetchone()
        return str(row[0]) if row and row[0] is not None else default


def _set_meta_value(key: str, value: str) -> None:
    DB_PATH.parent.mkdir(parents=True, exist_ok=True)
    with sqlite3.connect(DB_PATH) as conn:
        conn.execute(
            'CREATE TABLE IF NOT EXISTS "_meta" (key TEXT PRIMARY KEY, value TEXT)'
        )
        conn.execute(
            'INSERT OR REPLACE INTO "_meta" (key, value) VALUES (?, ?)',
            (key, value),
        )
        conn.commit()


FLAG_COLUMNS = ["dynamisk", "coresv", "corevä", "edge", "alts"]
FLAG_DB_MAP = {
    "dynamisk": "dynamisk",
    "coresv": "coresv",
    "corevä": "coreva",
    "edge": "edge",
    "alts": "alts",
}


def _load_mandat_flags() -> pd.DataFrame:
    if not DB_PATH.exists():
        return pd.DataFrame()
    with sqlite3.connect(DB_PATH) as conn:
        if not _table_exists(conn, "mandat_flags"):
            return pd.DataFrame()
        return pd.read_sql_query('SELECT * FROM "mandat_flags"', conn)


def _save_mandat_flags(flags: dict[str, dict[str, int]]) -> None:
    DB_PATH.parent.mkdir(parents=True, exist_ok=True)
    existing = _load_mandat_flags()
    existing_map = {}
    if not existing.empty and "number" in existing.columns:
        for _, row in existing.iterrows():
            existing_map[str(row.get("number", "")).strip()] = row.to_dict()
    for number, values in flags.items():
        row = existing_map.get(str(number).strip(), {})
        row["number"] = str(number).strip()
        for col in FLAG_COLUMNS:
            row[FLAG_DB_MAP[col]] = int(values.get(col, row.get(FLAG_DB_MAP[col], 0)))
        existing_map[str(number).strip()] = row
    df = pd.DataFrame(list(existing_map.values()))
    with sqlite3.connect(DB_PATH) as conn:
        df.to_sql("mandat_flags", conn, if_exists="replace", index=False)


TARGET_KAPITAL_COLUMN = "Målkapital"


def _load_mandat_target_kapital() -> pd.DataFrame:
    if not DB_PATH.exists():
        return pd.DataFrame()
    with sqlite3.connect(DB_PATH) as conn:
        if not _table_exists(conn, "mandat_target_kapital"):
            return pd.DataFrame()
        return pd.read_sql_query('SELECT * FROM "mandat_target_kapital"', conn)


def _save_mandat_target_kapital(values: dict[str, float]) -> None:
    """Persist per-account build-up target capital (Målkapital) in its own
    small table, separate from the Mandat sheet/table. Manually set/cleared
    by the advisor — nothing auto-clears it once reached."""
    DB_PATH.parent.mkdir(parents=True, exist_ok=True)
    existing = _load_mandat_target_kapital()
    existing_map = {}
    if not existing.empty and "number" in existing.columns:
        for _, row in existing.iterrows():
            existing_map[str(row.get("number", "")).strip()] = row.to_dict()
    for number, malkapital in values.items():
        key = str(number).strip()
        if not key:
            continue
        row = existing_map.get(key, {})
        row["number"] = key
        row["malkapital"] = float(malkapital) if malkapital else 0.0
        existing_map[key] = row
    df = pd.DataFrame(list(existing_map.values()))
    with sqlite3.connect(DB_PATH) as conn:
        df.to_sql("mandat_target_kapital", conn, if_exists="replace", index=False)


def _sizing_basis(holdings_total: float, malkapital) -> float:
    """The value to use for FI position-size math: the account's committed
    build-up target (Målkapital) if set, otherwise its actual current
    holdings. Never sizes below what's already actually there. Kassa FI /
    actual deployable cash stay based on real holdings_total — only the
    position-size formula uses this, so position sizes stay stable through
    a gradual deposit phase instead of shrinking to match partial cash."""
    target = _to_float(malkapital) or 0.0
    return max(target, holdings_total) if target > 0 else holdings_total


def _load_mandat_dyn() -> pd.DataFrame:
    if not DB_PATH.exists():
        return pd.DataFrame()
    with sqlite3.connect(DB_PATH) as conn:
        if not _table_exists(conn, "mandat_dyn"):
            return pd.DataFrame()
        return pd.read_sql_query('SELECT * FROM "mandat_dyn"', conn)


def _save_mandat_dyn(rows: list[dict]) -> None:
    if not rows:
        return
    DB_PATH.parent.mkdir(parents=True, exist_ok=True)
    df = pd.DataFrame(rows)
    with sqlite3.connect(DB_PATH) as conn:
        df.to_sql("mandat_dyn", conn, if_exists="replace", index=False)


def _compute_dyn_weights(row: dict, strategi_vals: dict) -> dict:
    """Compute dynamic allocation weights for one Mandat row.

    When dynamisk == 1:
      - Non-zero static weight → locked to that value (regardless of flag).
      - Zero/empty static weight AND flag=1 → floats proportionally
        based on the global strategy weights for the remaining budget.
      - Zero/empty static weight AND flag=0 → 0.

    Returns dict with keys dynCS, dynCV, dynEd, dynAlt.
    """
    zero = {"dynCS": 0.0, "dynCV": 0.0, "dynEd": 0.0, "dynAlt": 0.0}
    if (_to_float(row.get("dynamisk", 0)) or 0) != 1:
        return zero

    fi = _to_float(row.get("FI", 0)) or 0.0
    ovr = _to_float(row.get("Övr", 0)) or 0.0
    scale = 1.0 - fi - ovr

    # (output_key, flag_col, static_col, strat_key)
    module_defs = [
        ("dynCS",  "coresv", "CS",  "coresv"),
        ("dynCV",  "corevä", "CV",  "corevä"),
        ("dynEd",  "edge",   "Ed",  "edge"),
        ("dynAlt", "alts",   "Alt", "alts"),
    ]

    locked: dict = {}
    floating: dict = {}

    for out_key, flag_col, static_col, strat_key in module_defs:
        static_val = _to_float(row.get(static_col, None)) or 0.0
        flag_on = (_to_float(row.get(flag_col, 0)) or 0) == 1
        if static_val:
            locked[out_key] = static_val
        elif flag_on:
            floating[out_key] = strategi_vals.get(strat_key, 0.0) or 0.0

    locked_budget = sum(locked.values())
    floating_budget = max(scale - locked_budget, 0.0)
    floating_denom = sum(floating.values()) or 0.0

    result: dict = {}
    for out_key, _, _, _ in module_defs:
        if out_key in locked:
            result[out_key] = locked[out_key]
        elif out_key in floating:
            result[out_key] = (floating[out_key] / floating_denom * floating_budget) if floating_denom else 0.0
        else:
            result[out_key] = 0.0

    return result


def _load_mandat_table() -> pd.DataFrame:
    df = _load_sheet_from_db("Mandat")
    return _ensure_mandat_schema(df, persist=not df.empty)


def _save_mandat_table(df: pd.DataFrame) -> None:
    if df.empty:
        return
    DB_PATH.parent.mkdir(parents=True, exist_ok=True)
    with sqlite3.connect(DB_PATH) as conn:
        df.to_sql("mandat", conn, if_exists="replace", index=False)


def _prepare_mandat_rows_for_compliance(q: str = "") -> tuple[list[dict], str]:
    df = _load_sheet("Mandat")
    if df.empty:
        return [], "Number"
    df = _ensure_mandat_schema(df)
    number_col = "Number" if "Number" in df.columns else "Nummer"
    for col in FLAG_COLUMNS:
        if col not in df.columns:
            df[col] = 0
    for col in MANDAT_BOOL_COLUMNS:
        if col not in df.columns:
            df[col] = 0
    bool_cols = [
        "RG7>25",
        "20%",
        "Akt>75",
        "Akt>25",
        "Alt>50",
        "Rä != 0",
        "Alt!= 0",
        "MK",
        "Outlier",
        "Placeringsriktlinjer",
    ]
    falsy_values = {"", "0", "false", "False", "FALSE", "nan", "NaN", None}
    for col in bool_cols:
        if col in df.columns:
            def _to_bool_int(v):
                if pd.isna(v):
                    return 0
                text = str(v).strip()
                if text in falsy_values:
                    return 0
                try:
                    num = float(text)
                    return 0 if num == 0 else 1
                except (TypeError, ValueError):
                    return 1
            df[col] = df[col].apply(_to_bool_int)
    flags_df = _load_mandat_flags()
    if not flags_df.empty and number_col in df.columns and "number" in flags_df.columns:
        flags_df = flags_df.rename(
            columns={
                "number": number_col,
                "dynamisk": "dynamisk",
                "coresv": "coresv",
                "coreva": "corevä",
                "edge": "edge",
                "alts": "alts",
            }
        )
        flags_df[number_col] = flags_df[number_col].astype(str).str.strip()
        df[number_col] = df[number_col].astype(str).str.strip()
        df = df.merge(flags_df, on=number_col, how="left", suffixes=("", "_flag"))
        for col in FLAG_COLUMNS:
            flag_col = f"{col}_flag"
            if flag_col in df.columns:
                df[col] = df[flag_col].fillna(df[col])
                df.drop(columns=[flag_col], inplace=True)
        for col in FLAG_COLUMNS:
            df[col] = pd.to_numeric(df[col], errors="coerce").fillna(0).astype(int)
    df = df.where(pd.notna(df), "")
    if q and number_col in df.columns:
        df = df[df[number_col].astype(str).str.strip() == q.strip()]
    rows = df.to_dict(orient="records")
    for row in rows:
        row["_row_key"] = _normalize_number_value(row.get(number_col, ""))
    return rows, number_col


def _build_compliance_rows(rows: list[dict], number_col: str) -> list[dict]:
    compliance_rows = []
    detaljerat = _load_sheet("Detaljerat")
    taggar_df = _load_sheet("Taggar")
    taggar_map = {}
    currency_map = {}
    if "Short Name" in taggar_df.columns:
        for _, row in taggar_df.iterrows():
            key = _normalize_key(row.get("Short Name", ""))
            if not key:
                continue
            taggar_map[key] = row.to_dict()
            kurs = pd.to_numeric(row.get("Kurs", None), errors="coerce")
            if pd.notna(kurs):
                currency_map[key] = float(kurs)
    if not detaljerat.empty and "Number" in detaljerat.columns:
        detaljerat["__number"] = detaljerat["Number"].apply(_normalize_number_value)
        mandat_numbers = {
            _normalize_number_value(r.get(number_col, ""))
            for r in rows
            if _normalize_number_value(r.get(number_col, ""))
        }
        if mandat_numbers:
            detaljerat = detaljerat[detaljerat["__number"].isin(mandat_numbers)]
        detaljerat["__tillgang"] = detaljerat["Short Name"].apply(
            lambda s: str(taggar_map.get(_normalize_key(s), {}).get("Tillgångsslag", "")).strip().lower()
        )
        detaljerat["__rg"] = detaljerat["Short Name"].apply(
            lambda s: _to_float(taggar_map.get(_normalize_key(s), {}).get("RG", ""))
        )
        detaljerat["__modul"] = detaljerat["Short Name"].apply(
            lambda s: str(taggar_map.get(_normalize_key(s), {}).get("Modul", "")).strip().lower()
        ).replace({"": "övrigt", "nan": "övrigt"})
        if "Instrument Type" in detaljerat.columns:
            fallback = (
                detaljerat["Instrument Type"]
                .astype(str)
                .str.strip()
                .str.lower()
                .map({"share": "aktier", "bond": "ränta", "fund": "aktier", "etf": "aktier"})
                .fillna("")
            )
            detaljerat["__tillgang"] = detaljerat["__tillgang"].where(
                detaljerat["__tillgang"] != "", fallback
            )
        counts = _to_float_series(detaljerat.get("Available Count", pd.Series([0] * len(detaljerat)))).fillna(0)
        prices = _to_float_series(detaljerat.get("Price", pd.Series([0] * len(detaljerat)))).fillna(0)
        base_value = counts * prices
        base_value = base_value.where(detaljerat["__modul"] != "fixed income", base_value / 100)
        if "Currency" in detaljerat.columns:
            rates = detaljerat["Currency"].apply(
                lambda c: currency_map.get(_normalize_key(c), 1.0)
            )
            base_value = base_value * _to_float_series(rates).fillna(1.0)
        detaljerat["__value"] = base_value.fillna(0)

        mandat_rows = [r for r in rows if str(r.get("Mandat", "")).strip().lower() == "ränta"]
        mandate_map = {
            _normalize_number_value(r.get(number_col, "")): r
            for r in rows
            if _normalize_number_value(r.get(number_col, ""))
        }
        totals_all = (
            detaljerat.groupby("__number")["__value"].sum().to_dict()
            if not detaljerat.empty
            else {}
        )

        # Rule: Ränta should not have Aktier/Alternativa
        for r in mandat_rows:
            num = _normalize_number_value(r.get(number_col, ""))
            if not num:
                continue
            sub = detaljerat[detaljerat["__number"] == num]
            if sub.empty:
                continue
            bad = sub[sub["__tillgang"].isin(["aktier", "alternativa"])]
            if not bad.empty:
                bad_names = (
                    bad["Short Name"]
                    .dropna()
                    .astype(str)
                    .str.strip()
                    .loc[lambda s: s != ""]
                    .unique()
                    .tolist()
                )
                reason = ", ".join(bad_names[:5]) if bad_names else ""
                compliance_rows.append(
                    {
                        "Number": num,
                        "Kund": r.get("Kund", ""),
                        "Mandat": r.get("Mandat", ""),
                        "Mandatnotering": r.get("Mandatnotering", ""),
                        "Rule": "Akt/Alt !=0",
                        "Antal": "",
                        "Innehav": reason,
                    }
                )

        # Rule: Any holding > 20% (excl. valuta)
        for num, total in totals_all.items():
            if not total:
                continue
            sub = detaljerat[detaljerat["__number"] == num]
            if sub.empty:
                continue
            non_valuta = sub[sub["__tillgang"] != "valuta"]
            if non_valuta.empty:
                continue
            max_share = non_valuta["__value"].max() / total if total else 0
            if max_share > 0.20:
                max_row = non_valuta.loc[non_valuta["__value"].idxmax()]
                max_name = str(max_row.get("Short Name", "")).strip()
                share_text = f"{_format_number(max_share * 100, 1)}%"
                reason = f"{max_name} ({share_text})" if max_name else share_text
                mandat_row = mandate_map.get(num, {})
                placeringsriktlinjer = _to_float(mandat_row.get("Placeringsriktlinjer", 0)) or 0
                flag_20 = _to_float(mandat_row.get("20%", 0)) or 0
                godk = pd.to_datetime(mandat_row.get("Godkännande", ""), errors="coerce")
                recent_godk = False
                if pd.notna(godk):
                    recent_godk = (datetime.now() - godk).days < 365
                if not (flag_20 == 1 and (placeringsriktlinjer == 1 or recent_godk)):
                    compliance_rows.append(
                        {
                            "Number": num,
                            "Kund": mandat_row.get("Kund", ""),
                            "Mandat": mandat_row.get("Mandat", ""),
                            "Mandatnotering": mandat_row.get("Mandatnotering", ""),
                            "Rule": "EI>20%",
                            "Antal": "",
                            "Innehav": reason,
                        }
                    )

        # Rule: Balanserad defensiv limits
        mandat_rows_bd = [r for r in rows if str(r.get("Mandat", "")).strip().lower() == "balanserad defensiv"]
        if mandat_rows_bd:
            for r in mandat_rows_bd:
                num = _normalize_number_value(r.get(number_col, ""))
                if not num:
                    continue
                total = totals_all.get(num, 0)
                if not total:
                    continue
                sub = detaljerat[detaljerat["__number"] == num]
                if sub.empty:
                    continue
                aktier_sum = sub[sub["__tillgang"] == "aktier"]["__value"].sum()
                alternativa_sum = sub[sub["__tillgang"] == "alternativa"]["__value"].sum()
                rg7_sum = sub[sub["__rg"] == 7]["__value"].sum()
                mandat_row = mandate_map.get(num, {})
                if aktier_sum / total > 0.25:
                    placeringsriktlinjer = _to_float(mandat_row.get("Placeringsriktlinjer", 0)) or 0
                    flag_akt25 = _to_float(mandat_row.get("Akt>25", 0)) or 0
                    godk = pd.to_datetime(mandat_row.get("Godkännande", ""), errors="coerce")
                    recent_godk = False
                    if pd.notna(godk):
                        recent_godk = (datetime.now() - godk).days < 365
                    if not (flag_akt25 == 1 and (placeringsriktlinjer == 1 or recent_godk)):
                        compliance_rows.append(
                            {
                                "Number": num,
                                "Kund": mandat_row.get("Kund", ""),
                                "Mandat": mandat_row.get("Mandat", ""),
                                "Mandatnotering": mandat_row.get("Mandatnotering", ""),
                                "Rule": "Balanserad defensiv: Aktier > 25%",
                                "Antal": "",
                                "Innehav": f"{_format_number((aktier_sum / total) * 100, 1)}%",
                            }
                        )
                if alternativa_sum / total > 0.25:
                    compliance_rows.append(
                        {
                            "Number": num,
                            "Kund": mandat_row.get("Kund", ""),
                            "Mandat": mandat_row.get("Mandat", ""),
                            "Mandatnotering": mandat_row.get("Mandatnotering", ""),
                            "Rule": "Balanserad defensiv: Alternativa > 25%",
                            "Antal": "",
                            "Innehav": f"{_format_number((alternativa_sum / total) * 100, 1)}%",
                        }
                    )
                if rg7_sum / total > 0.10:
                    compliance_rows.append(
                        {
                            "Number": num,
                            "Kund": mandat_row.get("Kund", ""),
                            "Mandat": mandat_row.get("Mandat", ""),
                            "Mandatnotering": mandat_row.get("Mandatnotering", ""),
                            "Rule": "Balanserad defensiv: RG7 > 10%",
                            "Antal": "",
                            "Innehav": f"{_format_number((rg7_sum / total) * 100, 1)}%",
                        }
                    )

        # Rule: Balanserad offensiv limits
        mandat_rows_bo = [r for r in rows if str(r.get("Mandat", "")).strip().lower() == "balanserad offensiv"]
        if mandat_rows_bo:
            for r in mandat_rows_bo:
                num = _normalize_number_value(r.get(number_col, ""))
                if not num:
                    continue
                total = totals_all.get(num, 0)
                if not total:
                    continue
                sub = detaljerat[detaljerat["__number"] == num]
                if sub.empty:
                    continue
                aktier_sum = sub[sub["__tillgang"] == "aktier"]["__value"].sum()
                alternativa_sum = sub[sub["__tillgang"] == "alternativa"]["__value"].sum()
                rg7_sum = sub[sub["__rg"] == 7]["__value"].sum()
                mandat_row = mandate_map.get(num, {})
                if aktier_sum / total > 0.75:
                    placeringsriktlinjer = _to_float(mandat_row.get("Placeringsriktlinjer", 0)) or 0
                    flag_akt75 = _to_float(mandat_row.get("Akt>75", 0)) or 0
                    godk = pd.to_datetime(mandat_row.get("Godkännande", ""), errors="coerce")
                    recent_godk = False
                    if pd.notna(godk):
                        recent_godk = (datetime.now() - godk).days < 365
                    if not (flag_akt75 == 1 and (placeringsriktlinjer == 1 or recent_godk)):
                        compliance_rows.append(
                            {
                                "Number": num,
                                "Kund": mandat_row.get("Kund", ""),
                                "Mandat": mandat_row.get("Mandat", ""),
                                "Mandatnotering": mandat_row.get("Mandatnotering", ""),
                                "Rule": "Balanserad offensiv: Aktier > 75%",
                                "Antal": "",
                                "Innehav": f"{_format_number((aktier_sum / total) * 100, 1)}%",
                            }
                        )
                if alternativa_sum / total > 0.50:
                    placeringsriktlinjer = _to_float(mandat_row.get("Placeringsriktlinjer", 0)) or 0
                    flag_alt50 = _to_float(mandat_row.get("Alt>50", 0)) or 0
                    godk = pd.to_datetime(mandat_row.get("Godkännande", ""), errors="coerce")
                    recent_godk = False
                    if pd.notna(godk):
                        recent_godk = (datetime.now() - godk).days < 365
                    if not (flag_alt50 == 1 and (placeringsriktlinjer == 1 or recent_godk)):
                        compliance_rows.append(
                            {
                                "Number": num,
                                "Kund": mandat_row.get("Kund", ""),
                                "Mandat": mandat_row.get("Mandat", ""),
                                "Mandatnotering": mandat_row.get("Mandatnotering", ""),
                                "Rule": "Balanserad offensiv: Alternativa > 50%",
                                "Antal": "",
                                "Innehav": f"{_format_number((alternativa_sum / total) * 100, 1)}%",
                            }
                        )
                if rg7_sum / total > 0.25:
                    placeringsriktlinjer = _to_float(mandat_row.get("Placeringsriktlinjer", 0)) or 0
                    flag_rg7 = _to_float(mandat_row.get("RG7>25", 0)) or 0
                    godk = pd.to_datetime(mandat_row.get("Godkännande", ""), errors="coerce")
                    recent_godk = False
                    if pd.notna(godk):
                        recent_godk = (datetime.now() - godk).days < 365
                    if not (flag_rg7 == 1 and (placeringsriktlinjer == 1 or recent_godk)):
                        compliance_rows.append(
                            {
                                "Number": num,
                                "Kund": mandat_row.get("Kund", ""),
                                "Mandat": mandat_row.get("Mandat", ""),
                                "Mandatnotering": mandat_row.get("Mandatnotering", ""),
                                "Rule": "RG7>25%",
                                "Antal": "",
                                "Innehav": f"{_format_number((rg7_sum / total) * 100, 1)}%",
                            }
                        )

        # Rule: Offensiv limits
        mandat_rows_off = [r for r in rows if str(r.get("Mandat", "")).strip().lower() == "offensiv"]
        if mandat_rows_off:
            for r in mandat_rows_off:
                num = _normalize_number_value(r.get(number_col, ""))
                if not num:
                    continue
                total = totals_all.get(num, 0)
                if not total:
                    continue
                sub = detaljerat[detaljerat["__number"] == num]
                if sub.empty:
                    continue
                aktier_sum = sub[sub["__tillgang"] == "aktier"]["__value"].sum()
                alternativa_sum = sub[sub["__tillgang"] == "alternativa"]["__value"].sum()
                mandat_row = mandate_map.get(num, {})
                if aktier_sum / total > 0.75:
                    placeringsriktlinjer = _to_float(mandat_row.get("Placeringsriktlinjer", 0)) or 0
                    flag_akt75 = _to_float(mandat_row.get("Akt>75", 0)) or 0
                    godk = pd.to_datetime(mandat_row.get("Godkännande", ""), errors="coerce")
                    recent_godk = False
                    if pd.notna(godk):
                        recent_godk = (datetime.now() - godk).days < 365
                    if not (flag_akt75 == 1 and (placeringsriktlinjer == 1 or recent_godk)):
                        compliance_rows.append(
                            {
                                "Number": num,
                                "Kund": mandat_row.get("Kund", ""),
                                "Mandat": mandat_row.get("Mandat", ""),
                                "Mandatnotering": mandat_row.get("Mandatnotering", ""),
                                "Rule": "Offensiv: Aktier > 75%",
                                "Antal": "",
                                "Innehav": f"{_format_number((aktier_sum / total) * 100, 1)}%",
                            }
                        )
                if alternativa_sum / total > 0.50:
                    placeringsriktlinjer = _to_float(mandat_row.get("Placeringsriktlinjer", 0)) or 0
                    flag_alt50 = _to_float(mandat_row.get("Alt>50", 0)) or 0
                    godk = pd.to_datetime(mandat_row.get("Godkännande", ""), errors="coerce")
                    recent_godk = False
                    if pd.notna(godk):
                        recent_godk = (datetime.now() - godk).days < 365
                    if not (flag_alt50 == 1 and (placeringsriktlinjer == 1 or recent_godk)):
                        compliance_rows.append(
                            {
                                "Number": num,
                                "Kund": mandat_row.get("Kund", ""),
                                "Mandat": mandat_row.get("Mandat", ""),
                                "Mandatnotering": mandat_row.get("Mandatnotering", ""),
                                "Rule": "Alt>50%",
                                "Antal": "",
                                "Innehav": f"{_format_number((alternativa_sum / total) * 100, 1)}%",
                            }
                        )

        # Rule: Aktier mandates
        mandat_rows_akt = [r for r in rows if str(r.get("Mandat", "")).strip().lower() == "aktier"]
        if mandat_rows_akt:
            for r in mandat_rows_akt:
                num = _normalize_number_value(r.get(number_col, ""))
                if not num:
                    continue
                total = totals_all.get(num, 0)
                if not total:
                    continue
                sub = detaljerat[detaljerat["__number"] == num]
                if sub.empty:
                    continue
                rg7_sum = sub[sub["__rg"] == 7]["__value"].sum()
                mandat_row = mandate_map.get(num, {})
                fi_sum = sub[sub["__modul"] == "fixed income"]["__value"].sum()
                alt_sum = sub[sub["__tillgang"] == "alternativa"]["__value"].sum()

                if fi_sum / total > 0:
                    placeringsriktlinjer = _to_float(mandat_row.get("Placeringsriktlinjer", 0)) or 0
                    flag_ranta = _to_float(mandat_row.get("Rä != 0", 0)) or 0
                    godk = pd.to_datetime(mandat_row.get("Godkännande", ""), errors="coerce")
                    recent_godk = False
                    if pd.notna(godk):
                        recent_godk = (datetime.now() - godk).days < 365
                    if not (flag_ranta == 1 and (placeringsriktlinjer == 1 or recent_godk)):
                        compliance_rows.append(
                            {
                                "Number": num,
                                "Kund": mandat_row.get("Kund", ""),
                                "Mandat": mandat_row.get("Mandat", ""),
                                "Mandatnotering": mandat_row.get("Mandatnotering", ""),
                                "Rule": "Rä!=0",
                                "Antal": "",
                                "Innehav": f"{_format_number((fi_sum / total) * 100, 1)}%",
                            }
                        )
                if alt_sum / total > 0:
                    placeringsriktlinjer = _to_float(mandat_row.get("Placeringsriktlinjer", 0)) or 0
                    flag_alt = _to_float(mandat_row.get("Alt!= 0", 0)) or 0
                    godk = pd.to_datetime(mandat_row.get("Godkännande", ""), errors="coerce")
                    recent_godk = False
                    if pd.notna(godk):
                        recent_godk = (datetime.now() - godk).days < 365
                    if not (flag_alt == 1 and (placeringsriktlinjer == 1 or recent_godk)):
                        compliance_rows.append(
                            {
                                "Number": num,
                                "Kund": mandat_row.get("Kund", ""),
                                "Mandat": mandat_row.get("Mandat", ""),
                                "Mandatnotering": mandat_row.get("Mandatnotering", ""),
                                "Rule": "Alt!=0",
                                "Antal": "",
                                "Innehav": f"{_format_number((alt_sum / total) * 100, 1)}%",
                            }
                        )
                if rg7_sum / total > 0.25:
                    placeringsriktlinjer = _to_float(mandat_row.get("Placeringsriktlinjer", 0)) or 0
                    flag_rg7 = _to_float(mandat_row.get("RG7>25", 0)) or 0
                    godk = pd.to_datetime(mandat_row.get("Godkännande", ""), errors="coerce")
                    recent_godk = False
                    if pd.notna(godk):
                        recent_godk = (datetime.now() - godk).days < 365
                    if not (flag_rg7 == 1 and (placeringsriktlinjer == 1 or recent_godk)):
                        compliance_rows.append(
                            {
                                "Number": num,
                                "Kund": mandat_row.get("Kund", ""),
                                "Mandat": mandat_row.get("Mandat", ""),
                                "Mandatnotering": mandat_row.get("Mandatnotering", ""),
                                "Rule": "Aktier: RG7 > 25%",
                                "Antal": "",
                                "Innehav": f"{_format_number((rg7_sum / total) * 100, 1)}%",
                            }
                        )

    return compliance_rows


def _compute_rg567_book_total() -> float:
    detaljerat = _load_sheet("Detaljerat")
    taggar_df = _load_sheet("Taggar")
    if detaljerat.empty:
        return 0.0
    taggar_map = {}
    currency_map = {}
    if "Short Name" in taggar_df.columns:
        for _, row in taggar_df.iterrows():
            key = _normalize_key(row.get("Short Name", ""))
            if not key:
                continue
            taggar_map[key] = row.to_dict()
            kurs = pd.to_numeric(row.get("Kurs", None), errors="coerce")
            if pd.notna(kurs):
                currency_map[key] = float(kurs)
    detaljerat["__rg"] = detaljerat["Short Name"].apply(
        lambda s: _to_float(taggar_map.get(_normalize_key(s), {}).get("RG", ""))
    )
    detaljerat["__modul"] = detaljerat["Short Name"].apply(
        lambda s: str(taggar_map.get(_normalize_key(s), {}).get("Modul", "")).strip().lower()
    )
    counts = _to_float_series(detaljerat.get("Available Count", pd.Series([0] * len(detaljerat)))).fillna(0)
    prices = _to_float_series(detaljerat.get("Price", pd.Series([0] * len(detaljerat)))).fillna(0)
    base_value = counts * prices
    base_value = base_value.where(detaljerat["__modul"] != "fixed income", base_value / 100)
    if "Currency" in detaljerat.columns:
        rates = detaljerat["Currency"].apply(lambda c: currency_map.get(_normalize_key(c), 1.0))
        base_value = base_value * _to_float_series(rates).fillna(1.0)
    detaljerat["__value"] = base_value.fillna(0)
    return float(detaljerat[detaljerat["__rg"].isin([5, 6, 7])]["__value"].sum())


def _get_compliance_breaches_for_number(number: str) -> list[str]:
    normalized_number = _normalize_number_value(number)
    if not normalized_number:
        return []
    rows, number_col = _prepare_mandat_rows_for_compliance(normalized_number)
    if not rows:
        return []
    compliance_rows = _build_compliance_rows(rows, number_col)
    breaches: list[str] = []
    seen: set[str] = set()
    for row in compliance_rows:
        rule = str(row.get("Rule", "")).strip()
        reason = str(row.get("Innehav", "")).strip()
        text = f"{rule}: {reason}" if reason else rule
        if not text or text in seen:
            continue
        seen.add(text)
        breaches.append(text)
    return breaches


def _get_mandat_rules_text(mandat_value: str) -> list[str]:
    mandat = str(mandat_value or "").strip().lower()
    if mandat == "ränta":
        return [
            "Akt/Alt !=0 (ingen aktie- eller alternativa-exponering)",
            "EI>20% (enskilt innehav exkl. valuta <= 20%)",
        ]
    if mandat == "balanserad defensiv":
        return [
            "Aktier <= 25%",
            "Alternativa <= 25%",
            "RG7 <= 10%",
            "EI>20% (enskilt innehav exkl. valuta <= 20%)",
        ]
    if mandat == "balanserad offensiv":
        return [
            "Aktier <= 75%",
            "Alternativa <= 50%",
            "RG7<=25%",
            "EI>20% (enskilt innehav exkl. valuta <= 20%)",
        ]
    if mandat == "offensiv":
        return [
            "Aktier <= 75%",
            "Alternativa <= 50%",
            "EI>20% (enskilt innehav exkl. valuta <= 20%)",
        ]
    if mandat == "aktier":
        return [
            "Rä!=0 (fixed income ska vara 0)",
            "Alt!=0 (alternativa ska vara 0)",
            "RG7<=25%",
            "EI>20% (enskilt innehav exkl. valuta <= 20%)",
        ]
    return ["EI>20% (enskilt innehav exkl. valuta <= 20%)"]


TAGGAR_COLUMNS = ["Short Name", "Modul", "Tillgångsslag", "RG", "Kurs", "Modellnamn", "Api", "Sektor", "Kupong", "FX"]
MANDAT_BOOL_COLUMNS = ["dynamisk", "coresv", "corevä", "edge", "alts", "RG7>25", "20%", "Akt>75", "Akt>25", "Alt>50", "Rä != 0", "Alt!= 0"]
MANDAT_ALLOCATION_COLUMNS = ["FI", "CS", "CV", "Ed", "Alt", "Övr"]


def _ensure_mandat_schema(df: pd.DataFrame, persist: bool = False) -> pd.DataFrame:
    if df.empty and len(df.columns) == 0:
        return df
    updated = df.copy()
    changed = False
    for col in MANDAT_ALLOCATION_COLUMNS:
        if col not in updated.columns:
            updated[col] = ""
            changed = True
    if persist and changed:
        _save_mandat_table(updated)
    return updated


def _load_taggar_table() -> pd.DataFrame:
    df = _load_sheet_from_db("Taggar")
    if df.empty:
        df = _load_sheet_from_excel("Taggar")
    if df.empty:
        return df
    if "row_id" not in df.columns:
        df = df.copy()
        df["row_id"] = range(1, len(df) + 1)
    if "FX" in TAGGAR_COLUMNS and "FX" not in df.columns:
        detaljerat = _load_sheet("Detaljerat")
        fx_map = {}
        if not detaljerat.empty and "Short Name" in detaljerat.columns and "Currency" in detaljerat.columns:
            fx_series = (
                detaljerat[["Short Name", "Currency"]]
                .dropna()
                .assign(
                    short=detaljerat["Short Name"].astype(str).str.strip(),
                    curr=detaljerat["Currency"].astype(str).str.strip(),
                )
            )
            fx_series = fx_series[(fx_series["short"] != "") & (fx_series["curr"] != "")]
            if not fx_series.empty:
                fx_map = (
                    fx_series.groupby("short")["curr"]
                    .agg(lambda s: s.value_counts().index[0])
                    .to_dict()
                )
        df = df.copy()
        df["FX"] = df["Short Name"].astype(str).str.strip().map(fx_map).fillna("")
    if "Sektor" in TAGGAR_COLUMNS and "Sektor" not in df.columns:
        df = df.copy()
        df["Sektor"] = ""
    if "Kupong" in TAGGAR_COLUMNS and "Kupong" not in df.columns:
        df = df.copy()
        df["Kupong"] = ""
    cols = [c for c in TAGGAR_COLUMNS if c in df.columns]
    df = df[["row_id"] + cols]
    return df


def _save_taggar_table(df: pd.DataFrame) -> None:
    if df.empty:
        return
    DB_PATH.parent.mkdir(parents=True, exist_ok=True)
    with sqlite3.connect(DB_PATH) as conn:
        df.to_sql("taggar", conn, if_exists="replace", index=False)


@app.post("/mandat-flags")
async def mandat_flags(request: Request):
    form = await request.form()
    flags: dict[str, dict[str, int]] = {}
    for key, value in form.multi_items():
        if key.startswith("flag__"):
            try:
                _, number, col = key.split("__", 2)
            except ValueError:
                continue
            if col not in FLAG_COLUMNS:
                continue
            flags.setdefault(number, {})
            flags[number][col] = 1 if str(value) == "1" else 0

    if flags:
        _save_mandat_flags(flags)

    referer = request.headers.get("referer", "/mandat")
    return RedirectResponse(referer, status_code=303)


@app.post("/mandat-save-row")
async def mandat_save_row(request: Request):
    form = await request.form()
    raw_number = form.get("row_id")
    if not raw_number:
        return RedirectResponse(request.headers.get("referer", "/mandat"), status_code=303)
    number = _normalize_number_value(raw_number)

    df = _load_mandat_table()
    if df.empty:
        return RedirectResponse(request.headers.get("referer", "/mandat"), status_code=303)

    number_col = "Number" if "Number" in df.columns else "Nummer"
    df[number_col] = df[number_col].apply(_normalize_number_value)
    mask = df[number_col] == number
    if not mask.any():
        return RedirectResponse(request.headers.get("referer", "/mandat"), status_code=303)
    for col in MANDAT_BOOL_COLUMNS:
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors="coerce").fillna(0).astype(int)
    for col in MANDAT_ALLOCATION_COLUMNS:
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors="coerce")

    # Update main Mandat table fields
    for col in df.columns:
        key = f"row__{raw_number}__{col}"
        if col in MANDAT_BOOL_COLUMNS:
            df.loc[mask, col] = 1 if key in form else 0
        elif key in form:
            df.loc[mask, col] = _coerce_cell_for_column(df, col, form.get(key))

    _save_mandat_table(df)

    # Update flags table if present in form
    flags = {}
    for col in FLAG_COLUMNS:
        key = f"row__{raw_number}__{col}"
        flags[col] = 1 if key in form else 0
    if flags:
        _save_mandat_flags({number: flags})

    referer = request.headers.get("referer", "/mandat")
    return RedirectResponse(referer, status_code=303)


@app.post("/mandat-add")
async def mandat_add(request: Request):
    form = await request.form()
    df = _load_mandat_table()
    number_col = "Number" if "Number" in df.columns else "Nummer"
    number = str(form.get(number_col, "")).strip()
    if not number:
        return RedirectResponse(request.headers.get("referer", "/mandat"), status_code=303)
    if df.empty:
        df = pd.DataFrame(columns=df.columns if len(df.columns) else [number_col])
    row = {}
    for col in df.columns:
        if col in MANDAT_BOOL_COLUMNS:
            row[col] = 1 if col in form else 0
        else:
            row[col] = _coerce_cell_for_column(df, col, form.get(col, ""))
    row[number_col] = number
    df = pd.concat([df, pd.DataFrame([row])], ignore_index=True)
    _save_mandat_table(df)
    flags = {col: (1 if col in form else 0) for col in FLAG_COLUMNS}
    _save_mandat_flags({number: flags})
    return RedirectResponse(request.headers.get("referer", "/mandat"), status_code=303)


@app.post("/mandat-delete")
async def mandat_delete(request: Request):
    form = await request.form()
    number = str(form.get("row_id", "")).strip()
    df = _load_mandat_table()
    if df.empty or not number:
        return RedirectResponse(request.headers.get("referer", "/mandat"), status_code=303)
    number_col = "Number" if "Number" in df.columns else "Nummer"
    df[number_col] = df[number_col].astype(str).str.strip()
    df = df[df[number_col] != number]
    _save_mandat_table(df)
    return RedirectResponse(request.headers.get("referer", "/mandat"), status_code=303)


@app.post("/taggar-save")
async def taggar_save(request: Request):
    form = await request.form()
    df = _load_taggar_table()
    if df.empty:
        df = pd.DataFrame(columns=["row_id"] + TAGGAR_COLUMNS)

    row_id = form.get("row_id")
    if row_id:
        row = {"row_id": int(row_id)}
        for col in TAGGAR_COLUMNS:
            raw_val = form.get(f"row__{row_id}__{col}", "")
            if col == "Kurs":
                row[col] = _to_float(raw_val)
            else:
                row[col] = raw_val
        if (df["row_id"].astype(str) == str(row_id)).any():
            for col in TAGGAR_COLUMNS:
                df.loc[df["row_id"].astype(str) == str(row_id), col] = row.get(col, df[col])
        else:
            df = pd.concat([df, pd.DataFrame([row])], ignore_index=True)

    new_values = {}
    for col in TAGGAR_COLUMNS:
        raw_val = form.get(f"new__{col}", "")
        new_values[col] = _to_float(raw_val) if col == "Kurs" else raw_val
    def _has_value(v) -> bool:
        if v is None:
            return False
        if isinstance(v, float) and np.isnan(v):
            return False
        return str(v).strip() != ""

    if any(_has_value(v) for v in new_values.values()):
        next_id = (
            df["row_id"].max() + 1
            if not df.empty and pd.notna(df["row_id"].max())
            else 1
        )
        new_row = {"row_id": int(next_id), **new_values}
        df = pd.concat([df, pd.DataFrame([new_row])], ignore_index=True)

    if not df.empty:
        _save_taggar_table(df)

    referer = request.headers.get("referer", "/taggar")
    return RedirectResponse(referer, status_code=303)


@app.post("/taggar-delete")
async def taggar_delete(request: Request):
    form = await request.form()
    row_id = form.get("row_id")
    df = _load_taggar_table()
    if row_id and not df.empty:
        df = df[df["row_id"].astype(str) != str(row_id)]
        _save_taggar_table(df)
    referer = request.headers.get("referer", "/taggar")
    return RedirectResponse(referer, status_code=303)


@app.post("/taggar-update-kurs")
def taggar_update_kurs(request: Request):
    df = _load_taggar_table()
    if df.empty or "Api" not in df.columns:
        referer = request.headers.get("referer", "/taggar")
        return RedirectResponse(referer, status_code=303)
    if "Kurs" not in df.columns:
        df["Kurs"] = pd.NA
    df["Kurs"] = pd.to_numeric(df["Kurs"], errors="coerce").astype(object)
    price_cache = {}
    for idx, row in df.iterrows():
        ticker = str(row.get("Api", "")).strip()
        if not ticker or ticker in {"-", "nan", "NaN", "None"}:
            continue
        if ticker in price_cache:
            df.at[idx, "Kurs"] = float(price_cache[ticker])
            continue
        if yf is not None:
            try:
                t = yf.Ticker(ticker)
                fast = getattr(t, "fast_info", {}) or {}
                price = fast.get("last_price") or fast.get("lastPrice")
                if price is None:
                    hist = t.history(period="1d")
                    if not hist.empty:
                        price = float(hist["Close"].iloc[-1])
                if price is not None:
                    price = round(float(price), 2)
                    price_cache[ticker] = float(price)
                    df.at[idx, "Kurs"] = float(price)
            except Exception:
                continue
    _save_taggar_table(df)
    _update_all_models_for_today()
    referer = request.headers.get("referer", "/taggar")
    return RedirectResponse(referer, status_code=303)


@app.post("/coresvdata-add")
async def coresvdata_add(request: Request):
    form = await request.form()
    total_value = _to_float(form.get("total_value")) or 0
    today = datetime.now().strftime("%Y-%m-%d")
    omxs30 = None
    omxspi = None
    if yf is not None:
        try:
            t1 = yf.Ticker("^OMXS30")
            fast1 = getattr(t1, "fast_info", {}) or {}
            omxs30 = fast1.get("last_price") or fast1.get("lastPrice")
            if omxs30 is None:
                hist1 = t1.history(period="1d")
                if not hist1.empty:
                    omxs30 = float(hist1["Close"].iloc[-1])
        except Exception:
            omxs30 = None
        try:
            t2 = yf.Ticker("^OMXSPI")
            fast2 = getattr(t2, "fast_info", {}) or {}
            omxspi = fast2.get("last_price") or fast2.get("lastPrice")
            if omxspi is None:
                hist2 = t2.history(period="1d")
                if not hist2.empty:
                    omxspi = float(hist2["Close"].iloc[-1])
        except Exception:
            omxspi = None
    with sqlite3.connect(DB_PATH) as conn:
        cur = conn.execute(
            'UPDATE coresvdata SET "CoreSverige" = ?, "OMXS30" = ?, "OMXSPI" = ? WHERE DATE("Datum") = ?',
            (total_value, omxs30, omxspi, today),
        )
        if cur.rowcount == 0:
            conn.execute(
                'INSERT INTO coresvdata ("Datum", "CoreSverige", "OMXS30", "OMXSPI") VALUES (?, ?, ?, ?)',
                (today, total_value, omxs30, omxspi),
            )
        conn.commit()
    referer = request.headers.get("referer") or "/core-sverige"
    return RedirectResponse(url=referer, status_code=303)


def _upsert_model_value(table: str, column: str, value: float) -> None:
    today = datetime.now().strftime("%Y-%m-%d")
    with sqlite3.connect(DB_PATH) as conn:
        cur = conn.execute(
            f'UPDATE {table} SET "{column}" = ? WHERE DATE("Datum") = ?',
            (value, today),
        )
        if cur.rowcount == 0:
            conn.execute(
                f'INSERT INTO {table} ("Datum", "{column}") VALUES (?, ?)',
                (today, value),
            )
        conn.commit()


def _fetch_yf_last(ticker: str) -> float | None:
    if yf is None:
        return None
    try:
        t = yf.Ticker(ticker)
        fast = getattr(t, "fast_info", {}) or {}
        price = fast.get("last_price") or fast.get("lastPrice")
        if price is None:
            hist = t.history(period="1d")
            if not hist.empty:
                price = float(hist["Close"].iloc[-1])
        return float(price) if price is not None else None
    except Exception:
        return None


def _fetch_yf_last_any(tickers: list[str]) -> float | None:
    for ticker in tickers:
        value = _fetch_yf_last(ticker)
        if value is not None:
            return value
    return None


def _model_total_from_actions(table: str) -> float:
    actions = _load_sheet_from_db(table)
    if actions.empty or "Värdepapper" not in actions.columns or "Antal" not in actions.columns:
        return 0.0
    actions = actions.copy()
    actions["Värdepapper"] = actions["Värdepapper"].astype(str).str.strip()
    actions["Värdepapper_norm"] = actions["Värdepapper"].str.casefold()
    actions["Antal"] = _to_float_series(actions["Antal"]).fillna(0)
    if "Datum" in actions.columns:
        actions["Datum"] = pd.to_datetime(actions["Datum"], errors="coerce")
        actions = actions.sort_values(by="Datum")
    if "Kurs" in actions.columns:
        actions["Kurs"] = _to_float_series(actions["Kurs"]).fillna(0)

    nettokassa = _latest_nettokassa(actions)

    taggar_df = _load_taggar_table()
    currency_kurs_map = {}
    if not taggar_df.empty and "Short Name" in taggar_df.columns and "Kurs" in taggar_df.columns:
        currency_map = (
            taggar_df[["Short Name", "Kurs"]]
            .dropna()
            .assign(short=lambda d: d["Short Name"].astype(str).str.strip())
        )
        currency_map = currency_map[currency_map["short"] != ""]
        currency_kurs_map = dict(
            zip(currency_map["short"], currency_map["Kurs"].apply(_to_float))
        )

    kurs_by_model = {}
    fx_by_model = {}
    if not taggar_df.empty and "Modellnamn" in taggar_df.columns:
        if "Kurs" in taggar_df.columns:
            kurs_map = (
                taggar_df[["Modellnamn", "Kurs"]]
                .dropna()
                .assign(modell=lambda d: d["Modellnamn"].astype(str).str.strip())
            )
            kurs_map = kurs_map[kurs_map["modell"] != ""]
            kurs_by_model = dict(
                zip(kurs_map["modell"].str.casefold(), kurs_map["Kurs"].apply(_to_float))
            )
        if "FX" in taggar_df.columns:
            fx_map = (
                taggar_df[["Modellnamn", "FX"]]
                .dropna()
                .assign(modell=lambda d: d["Modellnamn"].astype(str).str.strip())
            )
            fx_map = fx_map[fx_map["modell"] != ""]
            fx_by_model = dict(
                zip(fx_map["modell"].str.casefold(), fx_map["FX"])
            )

    holdings = (
        actions.groupby("Värdepapper_norm", dropna=False)["Antal"]
        .sum()
        .reset_index()
    )
    holdings = holdings[holdings["Värdepapper_norm"].astype(str).str.strip() != ""]
    holdings = holdings[holdings["Antal"].abs() > 0.001]

    total_value = 0.0
    for _, row in holdings.iterrows():
        model_name = str(row.get("Värdepapper_norm", "")).strip()
        if model_name.upper() in {"KASSA", "SEK"}:
            continue
        qty = _to_float(row.get("Antal", 0)) or 0
        kurs = kurs_by_model.get(model_name, None)
        if kurs is None:
            continue
        fx_code = fx_by_model.get(model_name, "")
        fx_rate = _to_float(currency_kurs_map.get(str(fx_code).strip(), 1)) or 1
        total_value += qty * kurs * fx_rate

    if nettokassa is not None:
        total_value += float(nettokassa)
    return float(total_value)


@app.post("/edge-data-add")
async def edge_data_add(request: Request):
    _ensure_edgedata_schema()
    form = await request.form()
    total_value = _to_float(form.get("total_value")) or 0
    today = datetime.now().strftime("%Y-%m-%d")
    firstnorth = _fetch_yf_last("^FIRSTNORTHSEK")
    omxsscpi = _fetch_yf_last("^OMXSSCPI")
    omxscsepi = _fetch_yf_last("^NOMXSCSEPI")
    with sqlite3.connect(DB_PATH) as conn:
        cur = conn.execute(
            'UPDATE edgedata SET "Edge" = ?, "FirstNorth" = ?, "OMXSSCPI" = ?, "NOMXSCSEPI" = ? WHERE DATE("Datum") = ?',
            (total_value, firstnorth, omxsscpi, omxscsepi, today),
        )
        if cur.rowcount == 0:
            conn.execute(
                'INSERT INTO edgedata ("Datum", "Edge", "FirstNorth", "OMXSSCPI", "NOMXSCSEPI") VALUES (?, ?, ?, ?, ?)',
                (today, total_value, firstnorth, omxsscpi, omxscsepi),
            )
        conn.commit()
    referer = request.headers.get("referer") or "/edge"
    return RedirectResponse(url=referer, status_code=303)


@app.post("/edge-data-backfill")
async def edge_data_backfill(
    request: Request,
    backfill_file: UploadFile = File(default=None),
):
    """Backfill historical NOMXSCSEPI values (or any edgedata column) from a
    two-column Date/Value dump. Only updates rows that already exist in
    edgedata (matched by date) — it never inserts new rows, since Edge/
    FirstNorth/OMXSSCPI values for those dates wouldn't exist anyway."""
    referer = request.headers.get("referer") or "/edge"
    _ensure_edgedata_schema()
    if backfill_file is None or not backfill_file.filename:
        return RedirectResponse(url=referer, status_code=303)
    content = await backfill_file.read()
    if not content:
        return RedirectResponse(url=referer, status_code=303)

    try:
        if backfill_file.filename.lower().endswith(".csv"):
            df = pd.read_csv(BytesIO(content))
        else:
            df = pd.read_excel(BytesIO(content), engine="openpyxl")
    except Exception:
        return RedirectResponse(url=referer, status_code=303)

    df.columns = [str(c).strip() for c in df.columns]
    date_col = next((c for c in df.columns if c.strip().lower() in ("date", "datum")), None)
    value_col = next(
        (c for c in df.columns if c.strip().lower() in ("value", "värde", "nomxscsepi")), None
    )
    if date_col is None or value_col is None:
        if len(df.columns) >= 2:
            date_col, value_col = df.columns[0], df.columns[1]
        else:
            return RedirectResponse(url=referer, status_code=303)

    target_col = value_col if value_col in {"NOMXSCSEPI", "Edge", "FirstNorth", "OMXSSCPI"} else "NOMXSCSEPI"
    dates = _parse_date_series(df[date_col])
    values = pd.to_numeric(df[value_col], errors="coerce")

    try:
        with sqlite3.connect(DB_PATH) as conn:
            for dt, val in zip(dates, values):
                if pd.isna(dt) or pd.isna(val):
                    continue
                conn.execute(
                    f'UPDATE edgedata SET "{target_col}" = ? WHERE DATE("Datum") = ?',
                    (float(val), dt.strftime("%Y-%m-%d")),
                )
            conn.commit()
    except Exception:
        logging.getLogger("uvicorn.error").exception("[edge-data-backfill] update failed")
        return RedirectResponse(url=referer, status_code=303)

    return RedirectResponse(url=referer, status_code=303)


@app.post("/corev-data-add")
async def corev_data_add(request: Request):
    form = await request.form()
    total_value = _to_float(form.get("total_value")) or 0
    today = datetime.now().strftime("%Y-%m-%d")
    msci_usd = _fetch_yf_last("^990100-USD-STRD")
    usdsek = _fetch_yf_last_any(["USDSEK=X", "SEK=X"])
    msci_sek = (msci_usd * usdsek) if msci_usd is not None and usdsek is not None else None
    with sqlite3.connect(DB_PATH) as conn:
        cur = conn.execute(
            'UPDATE corevdata SET "CoreVärlden" = ?, "MSCI World SEK" = ? WHERE DATE("Datum") = ?',
            (total_value, msci_sek, today),
        )
        if cur.rowcount == 0:
            conn.execute(
                'INSERT INTO corevdata ("Datum", "CoreVärlden", "MSCI World SEK") VALUES (?, ?, ?)',
                (today, total_value, msci_sek),
            )
        conn.commit()
    referer = request.headers.get("referer") or "/core-varlden"
    return RedirectResponse(url=referer, status_code=303)


@app.post("/alt-data-add")
async def alt_data_add(request: Request):
    form = await request.form()
    total_value = _to_float(form.get("total_value")) or 0
    today = datetime.now().strftime("%Y-%m-%d")
    rly_usd = _fetch_yf_last("RLY")
    usdsek = _fetch_yf_last_any(["USDSEK=X", "SEK=X"])
    rly_sek = (rly_usd * usdsek) if rly_usd is not None and usdsek is not None else None
    with sqlite3.connect(DB_PATH) as conn:
        cur = conn.execute(
            'UPDATE altdata SET "Alternativa" = ?, "RLY SEK" = ? WHERE DATE("Datum") = ?',
            (total_value, rly_sek, today),
        )
        if cur.rowcount == 0:
            conn.execute(
                'INSERT INTO altdata ("Datum", "Alternativa", "RLY SEK") VALUES (?, ?, ?)',
                (today, total_value, rly_sek),
            )
        conn.commit()
    referer = request.headers.get("referer") or "/alternativa"
    return RedirectResponse(url=referer, status_code=303)


def _update_all_models_for_today() -> None:
    # Core Sverige (includes OMXS30/OMXSPI)
    coresv_total = _model_total_from_actions("coresvactions")
    today = datetime.now().strftime("%Y-%m-%d")
    omxs30 = _fetch_yf_last("^OMXS30")
    omxspi = _fetch_yf_last("^OMXSPI")
    with sqlite3.connect(DB_PATH) as conn:
        cur = conn.execute(
            'UPDATE coresvdata SET "CoreSverige" = ?, "OMXS30" = ?, "OMXSPI" = ? WHERE DATE("Datum") = ?',
            (coresv_total, omxs30, omxspi, today),
        )
        if cur.rowcount == 0:
            conn.execute(
                'INSERT INTO coresvdata ("Datum", "CoreSverige", "OMXS30", "OMXSPI") VALUES (?, ?, ?, ?)',
                (today, coresv_total, omxs30, omxspi),
            )
        conn.commit()

    # Edge
    _ensure_edgedata_schema()
    edge_total = _model_total_from_actions("edgeactions")
    firstnorth = _fetch_yf_last("^FIRSTNORTHSEK")
    omxsscpi = _fetch_yf_last("^OMXSSCPI")
    omxscsepi = _fetch_yf_last("^NOMXSCSEPI")
    with sqlite3.connect(DB_PATH) as conn:
        cur = conn.execute(
            'UPDATE edgedata SET "Edge" = ?, "FirstNorth" = ?, "OMXSSCPI" = ?, "NOMXSCSEPI" = ? WHERE DATE("Datum") = ?',
            (edge_total, firstnorth, omxsscpi, omxscsepi, today),
        )
        if cur.rowcount == 0:
            conn.execute(
                'INSERT INTO edgedata ("Datum", "Edge", "FirstNorth", "OMXSSCPI", "NOMXSCSEPI") VALUES (?, ?, ?, ?, ?)',
                (today, edge_total, firstnorth, omxsscpi, omxscsepi),
            )
        conn.commit()

    # Core Världen
    corev_total = _model_total_from_actions("corevactions")
    msci_usd = _fetch_yf_last("^990100-USD-STRD")
    usdsek = _fetch_yf_last_any(["USDSEK=X", "SEK=X"])
    msci_sek = (msci_usd * usdsek) if msci_usd is not None and usdsek is not None else None
    with sqlite3.connect(DB_PATH) as conn:
        cur = conn.execute(
            'UPDATE corevdata SET "CoreVärlden" = ?, "MSCI World SEK" = ? WHERE DATE("Datum") = ?',
            (corev_total, msci_sek, today),
        )
        if cur.rowcount == 0:
            conn.execute(
                'INSERT INTO corevdata ("Datum", "CoreVärlden", "MSCI World SEK") VALUES (?, ?, ?)',
                (today, corev_total, msci_sek),
            )
        conn.commit()

    # Alternativa
    alt_total = _model_total_from_actions("altactions")
    rly_usd = _fetch_yf_last("RLY")
    usdsek = _fetch_yf_last_any(["USDSEK=X", "SEK=X"])
    rly_sek = (rly_usd * usdsek) if rly_usd is not None and usdsek is not None else None
    with sqlite3.connect(DB_PATH) as conn:
        cur = conn.execute(
            'UPDATE altdata SET "Alternativa" = ?, "RLY SEK" = ? WHERE DATE("Datum") = ?',
            (alt_total, rly_sek, today),
        )
        if cur.rowcount == 0:
            conn.execute(
                'INSERT INTO altdata ("Datum", "Alternativa", "RLY SEK") VALUES (?, ?, ?)',
                (today, alt_total, rly_sek),
            )
        conn.commit()

@app.get("/investeringspolicy", response_class=HTMLResponse)
def investeringspolicy():
    return FileResponse(BASE_DIR / "templates" / "investeringspolicy.html", media_type="text/html")


def _load_strategi_items() -> list[dict[str, object]]:
    strategi_items = []
    try:
        strategi_df = _load_strategi()
        if not strategi_df.empty:
            strategi_row = strategi_df.iloc[0].where(pd.notna(strategi_df.iloc[0]), "")
            for col in strategi_df.columns:
                strategi_items.append({"label": str(col).strip(), "value": strategi_row.get(col, "")})
    except Exception:
        strategi_items = []
    return strategi_items


def _compute_module_book_totals() -> dict[str, float]:
    """Actual current SEK value of every holding across the entire book
    (all accounts in Detaljerat), grouped by Modul (from Taggar)."""
    detaljerat = _load_sheet("Detaljerat")
    taggar_df = _load_sheet("Taggar")
    if detaljerat.empty or "Short Name" not in detaljerat.columns:
        return {}

    taggar_map = {}
    currency_map = {}
    if "Short Name" in taggar_df.columns:
        for _, row in taggar_df.iterrows():
            key = _normalize_key(row.get("Short Name", ""))
            if not key:
                continue
            taggar_map[key] = row.to_dict()
            kurs = pd.to_numeric(row.get("Kurs", None), errors="coerce")
            if pd.notna(kurs):
                currency_map[key] = float(kurs)

    modul = detaljerat["Short Name"].apply(
        lambda s: taggar_map.get(_normalize_key(s), {}).get("Modul", "")
    ).astype(str).str.strip().str.lower().replace({"": "övrigt", "nan": "övrigt"})

    counts = pd.to_numeric(detaljerat.get("Available Count", pd.Series(dtype=float)), errors="coerce")
    prices = pd.to_numeric(detaljerat.get("Price", pd.Series(dtype=float)), errors="coerce")
    base_value = counts * prices
    base_value = base_value.where(modul != "fixed income", base_value / 100)
    if "Currency" in detaljerat.columns:
        rates = detaljerat["Currency"].apply(lambda c: currency_map.get(_normalize_key(c), 1.0))
        base_value = base_value * pd.to_numeric(rates, errors="coerce").fillna(1.0)

    totals = base_value.groupby(modul).sum(min_count=1)
    return {str(k): float(v) for k, v in totals.items() if pd.notna(v)}


@app.post("/models-update")
def models_update(request: Request):
    _update_all_models_for_today()
    referer = request.headers.get("referer", "/")
    return RedirectResponse(referer, status_code=303)


@app.post("/strategi-update")
async def strategi_update(request: Request):
    form = await request.form()
    data = {}
    values = []
    valid = True
    for key, value in form.items():
        if key.startswith("key_"):
            idx = key.split("_", 1)[1]
            label = value
            val = form.get(f"val_{idx}", "")
            num = _to_float(val)
            if num is None:
                valid = False
            else:
                values.append(num)
            data[label] = val

    total = sum(values) if values else 0
    if not valid or total > 1.001:
        referer = request.headers.get("referer", "/dashboard")
        return RedirectResponse(referer, status_code=303)

    if data:
        DB_PATH.parent.mkdir(parents=True, exist_ok=True)
        df = pd.DataFrame([data])
        with sqlite3.connect(DB_PATH) as conn:
            df.to_sql("strategi", conn, if_exists="replace", index=False)
        # Recompute dynamic allocations for all Mandat rows using new strategy values
        mandat_df = _load_mandat_table()
        if not mandat_df.empty:
            number_col = "Number" if "Number" in mandat_df.columns else "Nummer"
            flags_df = _load_mandat_flags()
            if not flags_df.empty and number_col in mandat_df.columns and "number" in flags_df.columns:
                flags_df = flags_df.rename(
                    columns={
                        "number": number_col,
                        "dynamisk": "dynamisk",
                        "coresv": "coresv",
                        "coreva": "corevä",
                        "edge": "edge",
                        "alts": "alts",
                    }
                )
                flags_df[number_col] = flags_df[number_col].astype(str).str.strip()
                mandat_df[number_col] = mandat_df[number_col].astype(str).str.strip()
                mandat_df = mandat_df.merge(flags_df, on=number_col, how="left", suffixes=("", "_flag"))
                for col in ["dynamisk", "coresv", "corevä", "edge", "alts"]:
                    flag_col = f"{col}_flag"
                    if flag_col in mandat_df.columns:
                        if col in mandat_df.columns:
                            mandat_df[col] = mandat_df[flag_col].fillna(mandat_df[col])
                        else:
                            mandat_df[col] = mandat_df[flag_col]
                        mandat_df.drop(columns=[flag_col], inplace=True)
                if "coreva" in mandat_df.columns and "corevä" not in mandat_df.columns:
                    mandat_df = mandat_df.rename(columns={"coreva": "corevä"})

            for col in ["dynamisk", "coresv", "corevä", "edge", "alts"]:
                if col not in mandat_df.columns:
                    mandat_df[col] = 0

            strategi_vals = {
                "coresv": _to_float(data.get("Core Sverige", 0)) or 0,
                "corevä": _to_float(data.get("Core Världen", 0)) or 0,
                "edge": _to_float(data.get("Edge", 0)) or 0,
                "alts": _to_float(data.get("Alternativa", 0)) or 0,
            }

            for col in ["FI", "CS", "CV", "Ed", "Alt", "Övr"]:
                if col not in mandat_df.columns:
                    mandat_df[col] = 0

            dyn_rows = []
            if number_col in mandat_df.columns:
                for _, row in mandat_df.iterrows():
                    number_val = str(row.get(number_col, "")).strip()
                    if not number_val:
                        continue
                    weights = _compute_dyn_weights(row.to_dict(), strategi_vals)
                    dyn_rows.append({"number": number_val, **weights})
            _save_mandat_dyn(dyn_rows)

    referer = request.headers.get("referer", "/dashboard")
    return RedirectResponse(referer, status_code=303)


def _load_fixed_income_ytd() -> dict[str, float | None]:
    try:
        df = _load_sheet_from_db("fixedincomeytd")
        if not df.empty:
            row = df.iloc[0]
            return {
                "ModelYTD": _to_float(row.get("ModelYTD")),
                "Index1YTD": _to_float(row.get("Index1YTD")),
                "Index2YTD": _to_float(row.get("Index2YTD")),
            }
    except Exception:
        pass
    return {"ModelYTD": None, "Index1YTD": None, "Index2YTD": None}


@app.post("/fixed-income-ytd-update")
async def fixed_income_ytd_update(request: Request):
    form = await request.form()
    current = _load_fixed_income_ytd()

    def _parse_pct(raw, fallback):
        if raw is None or str(raw).strip() == "":
            return fallback
        num = _to_float(raw)
        if num is None:
            return fallback
        if abs(num) > 1:
            num = num / 100.0
        return num

    model_ytd = _parse_pct(form.get("model_ytd"), current.get("ModelYTD"))
    index1_ytd = _parse_pct(form.get("index1_ytd"), current.get("Index1YTD"))
    index2_ytd = _parse_pct(form.get("index2_ytd"), current.get("Index2YTD"))

    DB_PATH.parent.mkdir(parents=True, exist_ok=True)
    df = pd.DataFrame([{"ModelYTD": model_ytd, "Index1YTD": index1_ytd, "Index2YTD": index2_ytd}])
    with sqlite3.connect(DB_PATH) as conn:
        df.to_sql("fixedincomeytd", conn, if_exists="replace", index=False)

    referer = request.headers.get("referer", "/dashboard")
    return RedirectResponse(referer, status_code=303)


@app.post("/import")
async def import_excel(request: Request, excel_file: UploadFile = File(default=None)):
    uploaded_content: bytes | None = None
    if excel_file is not None and excel_file.filename:
        uploaded_content = await excel_file.read()
    _import_excel_to_db(uploaded_content)
    referer = request.headers.get("referer", "/")
    return RedirectResponse(referer, status_code=303)


def _normalize_number(series: pd.Series) -> pd.Series:
    return series.astype(str).str.strip()


_METRIC_MODULES = ("alternativa", "core sverige", "core världen", "edge", "fixed income", "övrigt")


def _holdings_metrics(detaljerat: pd.DataFrame, taggar_map: dict, currency_map: dict):
    """Per-account holdings metrics, computed for the whole table at once.

    Returns a function number -> dict (or None when the account has no rows)
    with the same values the per-customer pages used to compute row by row:
      holdings_total            sum of value in SEK
      totals[<modul>]           sum of value per modul (see _METRIC_MODULES)
      valuta_total              sum of value where Tillgångsslag is "valuta"
      base, modul, short_name   per-row arrays for that account, in table order

    The per-row work (modul lookup, value, currency conversion) is element-wise,
    so doing it once for the whole table gives the same values as doing it per
    account. Sums use the same NaN-as-zero numpy sum as `Series.sum(skipna=True)`
    over the account's rows in the same order, so the results are bit-identical.
    """
    if detaljerat.empty or "Number" not in detaljerat.columns:
        return lambda number: None

    d = detaljerat
    tags = d["Short Name"].apply(lambda s: taggar_map.get(_normalize_key(s), {}))
    modul = tags.apply(lambda t: t.get("Modul", "")).astype(str).str.strip().str.lower()
    modul = modul.replace({"": "övrigt", "nan": "övrigt"})

    counts = pd.to_numeric(d.get("Available Count", pd.Series([0] * len(d))), errors="coerce")
    prices = pd.to_numeric(d.get("Price", pd.Series([0] * len(d))), errors="coerce")
    base_value = counts * prices
    base_value = base_value.where(modul != "fixed income", base_value / 100)
    if "Currency" in d.columns:
        rates = d["Currency"].apply(lambda c: currency_map.get(_normalize_key(c), 1.0))
        base_value = base_value * pd.to_numeric(rates, errors="coerce").fillna(1.0)

    # Tillgångsslag from Taggar. The Instrument Type fallback some pages apply
    # only ever yields "Aktier"/"Ränta", so it never changes the valuta mask.
    tillgang = tags.apply(lambda t: t.get("Tillgångsslag", "")).astype(str).str.strip().str.lower()

    base_arr = base_value.to_numpy(dtype="float64")
    filled_arr = np.where(np.isnan(base_arr), 0.0, base_arr)
    modul_arr = modul.to_numpy(dtype=object)
    valuta_arr = (tillgang == "valuta").to_numpy(dtype=bool)
    short_arr = np.array([str(s).strip() for s in d["Short Name"]], dtype=object)

    keys = d["Number"].astype(str).str.strip()
    groups = d.groupby(keys, sort=False).indices

    def metrics(number):
        pos = groups.get(str(number).strip())
        if pos is None:
            return None
        filled = filled_arr[pos]
        mods = modul_arr[pos]
        return {
            "holdings_total": filled.sum(),
            "totals": {m: np.where(mods == m, filled, 0.0).sum() for m in _METRIC_MODULES},
            "valuta_total": np.where(valuta_arr[pos], filled, 0.0).sum(),
            "base": base_arr[pos],
            "modul": mods,
            "short_name": short_arr[pos],
        }

    return metrics


def _normalize_key(value: str) -> str:
    return str(value).strip().lower()


def _normalize_holding_name(value: str) -> str:
    return " ".join(str(value).replace("\u00a0", " ").strip().lower().split())

def _norm_label(value: str) -> str:
    if value is None:
        return ""
    normalized = str(value).replace("?", "a")
    normalized = unicodedata.normalize("NFKD", normalized)
    return "".join(ch for ch in normalized if ch.isalnum()).lower()


def _ensure_label(view: pd.DataFrame, target_label: str, candidates: list[str]) -> None:
    if target_label in view.columns:
        return
    target_norm = _norm_label(target_label)
    for col in view.columns:
        if _norm_label(col) == target_norm:
            view[target_label] = view[col]
            return
    for col in view.columns:
        if any(_norm_label(col) == _norm_label(c) for c in candidates):
            view[target_label] = view[col]
            return



def _safe_rows(df: pd.DataFrame) -> list[dict]:
    clean = df.copy()
    clean = clean.where(pd.notna(clean), "")
    return clean.to_dict(orient="records")


def _format_number(value: float, decimals: int) -> str:
    fmt = f"{value:,.{decimals}f}"
    return fmt.replace(",", " ").replace(".", ",")


def _to_float_series(series: pd.Series) -> pd.Series:
    return series.apply(lambda v: _to_float(v) if v is not None else None)


def _parse_date_series(series: pd.Series) -> pd.Series:
    parsed = pd.to_datetime(series, errors="coerce", format="%Y-%m-%d")
    return parsed.fillna(pd.to_datetime(series, errors="coerce"))


def _model_weights_for_modul(modul_label: str, taggar_df: pd.DataFrame) -> dict[str, float]:
    table_map = {
        "core sverige": "coresvactions",
        "edge": "edgeactions",
        "alternativa": "altactions",
        "core världen": "corevactions",
    }
    table = table_map.get(str(modul_label).strip().lower())
    if not table:
        return {}
    actions = _load_sheet_from_db(table)
    if actions.empty or "Värdepapper" not in actions.columns or "Antal" not in actions.columns:
        return {}
    actions = actions.copy()
    actions["Värdepapper"] = actions["Värdepapper"].astype(str).str.strip()
    actions["Värdepapper_norm"] = actions["Värdepapper"].str.casefold()
    actions["Antal"] = _to_float_series(actions["Antal"]).fillna(0)
    if "Kurs" in actions.columns:
        actions["Kurs"] = _to_float_series(actions["Kurs"]).fillna(0)
    holdings = (
        actions.groupby("Värdepapper_norm", dropna=False)["Antal"]
        .sum()
        .reset_index()
    )
    holdings = holdings[holdings["Värdepapper_norm"].astype(str).str.strip() != ""]
    holdings = holdings[holdings["Antal"].abs() > 0.001]

    # taggar maps
    kurs_by_model = {}
    fx_by_model = {}
    modell_to_short = {}
    currency_kurs_map = {}
    if not taggar_df.empty:
        if "Modellnamn" in taggar_df.columns and "Kurs" in taggar_df.columns:
            kurs_map = (
                taggar_df[["Modellnamn", "Kurs"]]
                .dropna()
                .assign(modell=lambda d: d["Modellnamn"].astype(str).str.strip())
            )
            kurs_map = kurs_map[kurs_map["modell"] != ""]
            kurs_by_model = dict(
                zip(kurs_map["modell"].str.casefold(), kurs_map["Kurs"].apply(_to_float))
            )
        if "Modellnamn" in taggar_df.columns and "FX" in taggar_df.columns:
            fx_map = (
                taggar_df[["Modellnamn", "FX"]]
                .dropna()
                .assign(modell=lambda d: d["Modellnamn"].astype(str).str.strip())
            )
            fx_map = fx_map[fx_map["modell"] != ""]
            fx_by_model = dict(
                zip(fx_map["modell"].str.casefold(), fx_map["FX"])
            )
        if "Modellnamn" in taggar_df.columns and "Short Name" in taggar_df.columns:
            model_map = (
                taggar_df[["Modellnamn", "Short Name"]]
                .dropna()
                .assign(modell=lambda d: d["Modellnamn"].astype(str).str.strip(),
                        short=lambda d: d["Short Name"].astype(str).str.strip())
            )
            model_map = model_map[(model_map["modell"] != "") & (model_map["short"] != "")]
            modell_to_short = dict(
                zip(model_map["modell"].str.casefold(), model_map["short"])
            )
        if "Short Name" in taggar_df.columns and "Kurs" in taggar_df.columns:
            currency_map = (
                taggar_df[["Short Name", "Kurs"]]
                .dropna()
                .assign(short=lambda d: d["Short Name"].astype(str).str.strip())
            )
            currency_map = currency_map[currency_map["short"] != ""]
            currency_kurs_map = dict(
                zip(currency_map["short"], currency_map["Kurs"].apply(_to_float))
            )

    values_by_short = {}
    total_value = 0.0
    for _, row in holdings.iterrows():
        model_name = str(row.get("Värdepapper_norm", "")).strip()
        if model_name.upper() in {"KASSA", "SEK"}:
            continue
        qty = _to_float(row.get("Antal", 0)) or 0
        kurs = kurs_by_model.get(model_name, None)
        if kurs is None:
            value = 0
        else:
            fx_code = fx_by_model.get(model_name, "")
            fx_rate = _to_float(currency_kurs_map.get(str(fx_code).strip(), 1)) or 1
            value = qty * kurs * fx_rate
        short_name = modell_to_short.get(model_name, model_name)
        short_norm = _normalize_holding_name(short_name)
        values_by_short[short_norm] = values_by_short.get(short_norm, 0) + value
        total_value += value
    # Include cash in denominator so weights match model page Vikt (cash-inclusive).
    cash_balance = _latest_nettokassa(actions) or 0.0
    total_with_cash = total_value + cash_balance
    if total_with_cash <= 0:
        return {}
    return {k: v / total_with_cash for k, v in values_by_short.items()}


def _latest_nettokassa(actions: pd.DataFrame) -> float | None:
    if actions is None or actions.empty or "Nettokassa" not in actions.columns:
        return None
    temp = actions.copy()
    temp["Nettokassa"] = _to_float_series(temp["Nettokassa"])
    temp = temp[temp["Nettokassa"].notna()]
    if temp.empty:
        return None
    # Use highest row_id as canonical "latest" row when available.
    if "row_id" in temp.columns:
        rid = pd.to_numeric(temp["row_id"], errors="coerce")
        temp = temp.assign(__rid=rid).dropna(subset=["__rid"]).sort_values(by="__rid")
        if not temp.empty:
            return float(temp["Nettokassa"].iloc[-1])
    if "Datum" in temp.columns:
        temp["Datum"] = pd.to_datetime(temp["Datum"], errors="coerce")
        temp = temp.sort_values(by="Datum")
    return float(temp["Nettokassa"].iloc[-1])



def _ensure_model_stoploss_table(conn: sqlite3.Connection) -> None:
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS model_stoploss (
            model TEXT NOT NULL,
            holding_key TEXT NOT NULL,
            stoploss REAL,
            PRIMARY KEY (model, holding_key)
        )
        """
    )


def _load_model_stoplosses(model: str) -> dict[str, float]:
    if not DB_PATH.exists():
        return {}
    model_key = str(model).strip().lower()
    with sqlite3.connect(DB_PATH) as conn:
        _ensure_model_stoploss_table(conn)
        rows = conn.execute(
            "SELECT holding_key, stoploss FROM model_stoploss WHERE model = ?",
            (model_key,),
        ).fetchall()
    result: dict[str, float] = {}
    for holding_key, stoploss in rows:
        stoploss_num = _to_float(stoploss)
        if holding_key and stoploss_num is not None and np.isfinite(stoploss_num):
            result[str(holding_key)] = float(stoploss_num)
    return result


def _save_model_stoploss(model: str, holding: str, stoploss) -> None:
    model_key = str(model).strip().lower()
    holding_key = str(holding).strip().casefold()
    if not model_key or not holding_key:
        return
    stoploss_num = _to_float(stoploss)
    DB_PATH.parent.mkdir(parents=True, exist_ok=True)
    with sqlite3.connect(DB_PATH) as conn:
        _ensure_model_stoploss_table(conn)
        if stoploss_num is None or not np.isfinite(stoploss_num):
            conn.execute(
                "DELETE FROM model_stoploss WHERE model = ? AND holding_key = ?",
                (model_key, holding_key),
            )
        else:
            conn.execute(
                """
                INSERT INTO model_stoploss (model, holding_key, stoploss)
                VALUES (?, ?, ?)
                ON CONFLICT(model, holding_key) DO UPDATE SET stoploss = excluded.stoploss
                """,
                (model_key, holding_key, float(stoploss_num)),
            )


def _load_first_existing_table(candidates: list[str]) -> pd.DataFrame:
    for table in candidates:
        df = _load_sheet_from_db(table)
        if not df.empty:
            return df
    return pd.DataFrame()


def _compute_series_ytd(data_df: pd.DataFrame, series_col: str) -> float | None:
    if data_df.empty or "Datum" not in data_df.columns or series_col not in data_df.columns:
        return None
    df = data_df.copy()
    df["Datum"] = _parse_date_series(df["Datum"])
    df = df.dropna(subset=["Datum"])
    if df.empty:
        return None
    df["Year"] = df["Datum"].dt.year
    series = pd.to_numeric(df[series_col], errors="coerce")
    latest_year = df["Year"].max()
    if pd.isna(latest_year):
        return None
    latest_year = int(latest_year)
    cur_vals = series[df["Year"] == latest_year].dropna()
    prev_vals = series[df["Year"] == (latest_year - 1)].dropna()
    if cur_vals.empty or prev_vals.empty:
        return None
    cur_last = cur_vals.iloc[-1]
    prev_last = prev_vals.iloc[-1]
    if prev_last == 0:
        return None
    return (cur_last / prev_last) - 1


def _prorated_annual_rate(annual_rate: float, as_of: datetime | None = None) -> float:
    """YTD value for a fixed annual hurdle rate, prorated by the share of the
    calendar year elapsed so far (e.g. 7% p.a. -> ~3.5% at mid-year)."""
    as_of = as_of or datetime.now()
    year_start = datetime(as_of.year, 1, 1)
    year_end = datetime(as_of.year + 1, 1, 1)
    days_in_year = (year_end - year_start).days
    days_elapsed = (as_of - year_start).days
    share = days_elapsed / days_in_year if days_in_year else 0.0
    return annual_rate * share


MODELLPORTFOLJ_WEIGHTS = {
    "Fixed Income": 0.40,
    "Core Sverige": 0.20,
    "Core Världen": 0.15,
    "Edge": 0.15,
    "Alternativa": 0.10,
}


def _modellportfolj_weights_tooltip() -> str:
    return ", ".join(
        f"{model} {weight * 100:.0f}%" for model, weight in MODELLPORTFOLJ_WEIGHTS.items()
    )


def _resolve_spec_index(
    spec: dict, data_df: pd.DataFrame, slot: int, default_col_index: int
) -> tuple[str, float | None]:
    """Resolve the name/value for a model's Index1 or Index2 slot. A slot can
    either be a fixed annual rate (spec['index{slot}_annual_rate']/'_label')
    or a data column, positioned by spec['index{slot}_col_index'] (falling
    back to default_col_index) into spec['index_cols']."""
    annual_rate = spec.get(f"index{slot}_annual_rate")
    if annual_rate is not None:
        name = spec.get(f"index{slot}_label") or f"{annual_rate * 100:.0f}% p.a."
        return name, _prorated_annual_rate(annual_rate)
    cols = spec.get("index_cols") or []
    col_index = spec.get(f"index{slot}_col_index", default_col_index)
    if len(cols) > col_index:
        col = cols[col_index]
        return col, _compute_series_ytd(data_df, col)
    return "", None


def _compute_modellportfolj_ytd(model_ytd_by_title: dict[str, float | None]) -> float | None:
    total = 0.0
    for model, weight in MODELLPORTFOLJ_WEIGHTS.items():
        value = model_ytd_by_title.get(model)
        if value is None:
            return None
        total += weight * value
    return total


def _compute_series_3m(data_df: pd.DataFrame, series_col: str) -> float | None:
    if data_df.empty or "Datum" not in data_df.columns or series_col not in data_df.columns:
        return None
    df = data_df.copy()
    df["Datum"] = _parse_date_series(df["Datum"])
    df = df.dropna(subset=["Datum"])
    if df.empty:
        return None
    df = df.sort_values(by="Datum")
    series = pd.to_numeric(df[series_col], errors="coerce")
    valid = pd.DataFrame({"Datum": df["Datum"], "V": series}).dropna(subset=["V"])
    if valid.empty:
        return None
    last_date = valid["Datum"].iloc[-1]
    last_val = float(valid["V"].iloc[-1])
    if not np.isfinite(last_val) or last_val == 0:
        return None
    cutoff = last_date - timedelta(days=90)
    base_candidates = valid[valid["Datum"] <= cutoff]
    if not base_candidates.empty:
        base_val = float(base_candidates["V"].iloc[-1])
    else:
        base_val = float(valid["V"].iloc[0])
    if not np.isfinite(base_val) or base_val == 0:
        return None
    return (last_val / base_val) - 1


def _build_model_holdings_rows(actions_df: pd.DataFrame) -> list[dict]:
    if actions_df.empty or "Värdepapper" not in actions_df.columns or "Antal" not in actions_df.columns:
        return []

    try:
        taggar_df = _load_taggar_table()
    except Exception:
        taggar_df = pd.DataFrame()

    kurs_by_verdepapper: dict[str, float | None] = {}
    fx_by_verdepapper: dict[str, str] = {}
    currency_kurs_map: dict[str, float | None] = {}
    if not taggar_df.empty:
        if "Short Name" in taggar_df.columns and "Kurs" in taggar_df.columns:
            currency_map = (
                taggar_df[["Short Name", "Kurs"]]
                .dropna()
                .assign(short=lambda d: d["Short Name"].astype(str).str.strip())
            )
            currency_map = currency_map[currency_map["short"] != ""]
            currency_kurs_map = dict(
                zip(currency_map["short"], currency_map["Kurs"].apply(_to_float))
            )
        if "Modellnamn" in taggar_df.columns:
            if "Kurs" in taggar_df.columns:
                kurs_map = (
                    taggar_df[["Modellnamn", "Kurs"]]
                    .dropna()
                    .assign(modell=lambda d: d["Modellnamn"].astype(str).str.strip())
                )
                kurs_map = kurs_map[kurs_map["modell"] != ""]
                kurs_by_verdepapper = dict(
                    zip(
                        kurs_map["modell"].str.casefold(),
                        kurs_map["Kurs"].apply(_to_float),
                    )
                )
            if "FX" in taggar_df.columns:
                fx_map = (
                    taggar_df[["Modellnamn", "FX"]]
                    .dropna()
                    .assign(modell=lambda d: d["Modellnamn"].astype(str).str.strip())
                )
                fx_map = fx_map[fx_map["modell"] != ""]
                fx_by_verdepapper = dict(
                    zip(fx_map["modell"].str.casefold(), fx_map["FX"])
                )

    actions = actions_df.copy()
    actions["Värdepapper"] = actions["Värdepapper"].astype(str).str.strip()
    actions["Värdepapper_norm"] = actions["Värdepapper"].str.casefold()
    actions["Antal"] = _to_float_series(actions["Antal"]).fillna(0)
    if "Datum" in actions.columns:
        actions["Datum"] = pd.to_datetime(actions["Datum"], errors="coerce")
        actions = actions.sort_values(by="Datum")
    if "Kurs" in actions.columns:
        actions["Kurs"] = _to_float_series(actions["Kurs"]).fillna(0)

    gav_by_verdepapper: dict[str, float] = {}
    nettokassa = _latest_nettokassa(actions)
    for name, group in actions.groupby("Värdepapper_norm"):
        position = 0.0
        cost = 0.0
        for _, row in group.iterrows():
            qty = _to_float(row.get("Antal", 0)) or 0
            price = _to_float(row.get("Kurs", 0)) or 0
            if qty > 0:
                cost += qty * price
                position += qty
            elif qty < 0 and position > 0:
                sell_qty = min(position, abs(qty))
                avg_cost = cost / position if position else 0
                cost -= avg_cost * sell_qty
                position -= sell_qty
            if position <= 0:
                position = 0.0
                cost = 0.0
        gav_by_verdepapper[name] = (cost / position) if position else 0

    holdings = (
        actions.groupby("Värdepapper_norm", dropna=False)["Antal"]
        .sum()
        .reset_index()
    )
    name_map = (
        actions.dropna(subset=["Värdepapper_norm"])
        .groupby("Värdepapper_norm")["Värdepapper"]
        .first()
        .to_dict()
    )
    holdings = holdings[holdings["Värdepapper_norm"].astype(str).str.strip() != ""]
    holdings = holdings[holdings["Antal"].abs() > 0.001]
    holdings["Värdepapper"] = holdings["Värdepapper_norm"].map(name_map).fillna(holdings["Värdepapper_norm"])
    holdings_rows = holdings.to_dict(orient="records")

    if nettokassa is not None:
        holdings_rows = [
            r
            for r in holdings_rows
            if str(r.get("Värdepapper", "")).strip().upper() not in {"KASSA", "SEK"}
        ]
        holdings_rows.append({"Värdepapper": "Kassa", "Antal": nettokassa})

    for row in holdings_rows:
        name = str(row.get("Värdepapper", "")).strip()
        name_norm = name.casefold()
        if name.upper() == "KASSA":
            row["Kurs"] = 1
            row["FX"] = "SEK"
            row["Värde"] = _to_float(row.get("Antal", 0)) or 0
            row["Utv"] = 0
            continue
        kurs = kurs_by_verdepapper.get(name_norm, None)
        fx_code = str(fx_by_verdepapper.get(name_norm, "")).strip()
        row["Kurs"] = kurs
        row["FX"] = fx_code
        fx_rate = _to_float(currency_kurs_map.get(fx_code, 1)) or 1
        value = (row.get("Antal", 0) or 0) * (kurs or 0) * fx_rate if kurs not in ("", None) else 0
        row["Värde"] = value
        gav_val = _to_float(gav_by_verdepapper.get(name_norm, 0)) or 0
        kurs_val = _to_float(kurs) or 0
        kurs_val_adj = kurs_val * fx_rate if fx_code.upper() not in {"", "SEK"} else kurs_val
        row["Utv"] = (kurs_val_adj / gav_val - 1) if gav_val else 0

    total_value = sum((_to_float(r.get("Värde", 0)) or 0) for r in holdings_rows)
    for row in holdings_rows:
        val = _to_float(row.get("Värde", 0)) or 0
        row["Vikt"] = (val / total_value) if total_value else 0

    cash_rows = [r for r in holdings_rows if str(r.get("Värdepapper", "")).strip().upper() == "KASSA"]
    other_rows = [r for r in holdings_rows if str(r.get("Värdepapper", "")).strip().upper() != "KASSA"]
    other_rows = sorted(other_rows, key=lambda r: _to_float(r.get("Vikt", 0)) or 0, reverse=True)
    holdings_rows = other_rows + cash_rows

    return [
        {
            "Holding": str(r.get("Värdepapper", "")).strip(),
            "Utv": r.get("Utv", 0),
            "Vikt": r.get("Vikt", 0),
        }
        for r in holdings_rows
    ]


def _append_model_action(table: str, payload: dict) -> None:
    DB_PATH.parent.mkdir(parents=True, exist_ok=True)
    df = _load_sheet_from_db(table)
    required_cols = ["Datum", "Värdepapper", "Transaktionstyp", "Antal", "Kurs", "Kassaflöde", "Nettokassa"]
    if df.empty and len(df.columns) == 0:
        df = pd.DataFrame(columns=required_cols)
    else:
        for col in required_cols:
            if col not in df.columns:
                df[col] = pd.NA
    if "row_id" not in df.columns:
        df.insert(0, "row_id", range(1, len(df) + 1))
    df["row_id"] = pd.to_numeric(df["row_id"], errors="coerce")

    antal = _to_float(payload.get("Antal")) or 0
    kurs = _to_float(payload.get("Kurs")) or 0
    kassaflode = antal * kurs * -1

    prev_nettokassa = _latest_nettokassa(df) or 0.0

    nettokassa = prev_nettokassa + kassaflode
    next_id = int(df["row_id"].max() or 0) + 1
    row = {
        "row_id": next_id,
        "Datum": payload.get("Datum", ""),
        "Värdepapper": payload.get("Värdepapper", ""),
        "Transaktionstyp": payload.get("Transaktionstyp", ""),
        "Antal": antal,
        "Kurs": kurs,
        "Kassaflöde": kassaflode,
        "Nettokassa": nettokassa,
    }
    df = pd.concat([df, pd.DataFrame([row])], ignore_index=True)
    with sqlite3.connect(DB_PATH) as conn:
        df.to_sql(table, conn, if_exists="replace", index=False)


def _ensure_row_id(df: pd.DataFrame, table: str) -> pd.DataFrame:
    if df.empty:
        return df
    if "row_id" in df.columns and df["row_id"].notna().all():
        return df
    df = df.copy()
    if "row_id" not in df.columns:
        df.insert(0, "row_id", range(1, len(df) + 1))
    else:
        df["row_id"] = pd.to_numeric(df["row_id"], errors="coerce")
        mask = df["row_id"].isna()
        if mask.any():
            next_id = int(df["row_id"].max() or 0) + 1
            for idx in df[mask].index:
                df.at[idx, "row_id"] = next_id
                next_id += 1
    with sqlite3.connect(DB_PATH) as conn:
        df.to_sql(table, conn, if_exists="replace", index=False)
    return df


def _recalc_kassa(df: pd.DataFrame) -> pd.DataFrame:
    df = df.copy()
    if "Antal" in df.columns:
        df["Antal"] = _to_float_series(df["Antal"]).fillna(0)
    if "Kurs" in df.columns:
        df["Kurs"] = _to_float_series(df["Kurs"]).fillna(0)
    df["Kassaflöde"] = (df["Antal"] * df["Kurs"] * -1).astype(float)
    if "Datum" in df.columns:
        df["__sort"] = _parse_date_series(df["Datum"])
    else:
        df["__sort"] = range(len(df))
    df_sorted = df.sort_values(by="__sort")

    opening_cash = 0.0
    if not df_sorted.empty and "Nettokassa" in df_sorted.columns:
        first_idx = df_sorted.index[0]
        first_net = _to_float(df_sorted.at[first_idx, "Nettokassa"])
        first_flow = _to_float(df_sorted.at[first_idx, "Kassaflöde"]) or 0.0
        if first_net is not None:
            opening_cash = first_net - first_flow

    nettokassa = []
    running = opening_cash
    for _, row in df_sorted.iterrows():
        running += _to_float(row.get("Kassaflöde", 0)) or 0
        nettokassa.append(running)
    df_sorted["Nettokassa"] = nettokassa
    df.loc[df_sorted.index, "Nettokassa"] = df_sorted["Nettokassa"]
    df.drop(columns=["__sort"], inplace=True, errors="ignore")
    return df


def _recalc_kassa_from_date(df: pd.DataFrame, start_date) -> pd.DataFrame:
    df = df.copy()
    if "Antal" in df.columns:
        df["Antal"] = _to_float_series(df["Antal"]).fillna(0)
    if "Kurs" in df.columns:
        df["Kurs"] = _to_float_series(df["Kurs"]).fillna(0)
    df["Kassaflöde"] = (df["Antal"] * df["Kurs"] * -1).astype(float)
    if "Datum" in df.columns:
        df["__sort"] = _parse_date_series(df["Datum"])
    else:
        df["__sort"] = range(len(df))
    df_sorted = df.sort_values(by="__sort")

    # find start index
    start_mask = df_sorted["__sort"] >= pd.to_datetime(start_date, errors="coerce")
    if not start_mask.any():
        df.drop(columns=["__sort"], inplace=True, errors="ignore")
        return df

    start_idx = df_sorted.index[start_mask][0]
    start_pos = int(df_sorted.index.get_loc(start_idx))
    before = df_sorted.iloc[:start_pos]
    base = 0.0
    if not before.empty and "Nettokassa" in before.columns:
        base_val = _to_float(before["Nettokassa"].iloc[-1])
        base = base_val if base_val is not None else 0.0
    elif "Nettokassa" in df_sorted.columns:
        first_net = _to_float(df_sorted.iloc[0].get("Nettokassa"))
        first_flow = _to_float(df_sorted.iloc[0].get("Kassaflöde")) or 0.0
        if first_net is not None:
            base = first_net - first_flow

    running = base
    for idx in df_sorted.loc[start_idx:].index:
        running += _to_float(df_sorted.at[idx, "Kassaflöde"]) or 0
        df_sorted.at[idx, "Nettokassa"] = running

    df.loc[df_sorted.index, "Nettokassa"] = df_sorted["Nettokassa"]
    df.drop(columns=["__sort"], inplace=True, errors="ignore")
    return df


def _recalc_kassa_from_row_id(df: pd.DataFrame, start_row_id) -> pd.DataFrame:
    df = df.copy()
    if "Antal" in df.columns:
        df["Antal"] = _to_float_series(df["Antal"]).fillna(0)
    if "Kurs" in df.columns:
        df["Kurs"] = _to_float_series(df["Kurs"]).fillna(0)
    df["Kassaflöde"] = (df["Antal"] * df["Kurs"] * -1).astype(float)

    if "row_id" not in df.columns:
        if "Datum" in df.columns:
            return _recalc_kassa_from_date(df, pd.to_datetime(start_row_id, errors="coerce"))
        return _recalc_kassa(df)

    df["__rid"] = pd.to_numeric(df["row_id"], errors="coerce")
    df_sorted = df.dropna(subset=["__rid"]).sort_values(by="__rid")
    if df_sorted.empty:
        df.drop(columns=["__rid"], inplace=True, errors="ignore")
        return df

    start_id = _to_float(start_row_id)
    if start_id is None:
        df.drop(columns=["__rid"], inplace=True, errors="ignore")
        return df

    start_mask = df_sorted["__rid"] >= float(start_id)
    if not start_mask.any():
        df.drop(columns=["__rid"], inplace=True, errors="ignore")
        return df

    start_pos = int(np.argmax(start_mask.values))
    before = df_sorted.iloc[:start_pos]
    base = 0.0
    if not before.empty and "Nettokassa" in before.columns:
        base_val = _to_float(before["Nettokassa"].iloc[-1])
        base = base_val if base_val is not None else 0.0
    elif "Nettokassa" in df_sorted.columns:
        first_net = _to_float(df_sorted.iloc[0].get("Nettokassa"))
        first_flow = _to_float(df_sorted.iloc[0].get("Kassaflöde")) or 0.0
        if first_net is not None:
            base = first_net - first_flow

    running = base
    for idx in df_sorted.iloc[start_pos:].index:
        running += _to_float(df_sorted.at[idx, "Kassaflöde"]) or 0.0
        df_sorted.at[idx, "Nettokassa"] = running

    df.loc[df_sorted.index, "Nettokassa"] = df_sorted["Nettokassa"]
    df.drop(columns=["__rid"], inplace=True, errors="ignore")
    return df


def _to_float(value) -> float | None:
    try:
        if isinstance(value, str):
            cleaned = value.strip().replace(" ", "")
            is_percent = "%" in cleaned
            cleaned = cleaned.replace("%", "")
            cleaned = cleaned.replace(",", ".")
            num = float(cleaned)
            return num / 100 if is_percent else num
        result = float(value)
        return None if result != result else result
    except (TypeError, ValueError):
        return None


def _normalize_number_value(value) -> str:
    text = str(value).strip()
    try:
        num = float(text)
        if num.is_integer():
            return str(int(num))
    except (TypeError, ValueError):
        pass
    return text


def _coerce_cell_for_column(df: pd.DataFrame, col: str, value):
    is_numeric = col in df.columns and pd.api.types.is_numeric_dtype(df[col])
    is_allocation = col in MANDAT_ALLOCATION_COLUMNS
    if is_numeric or is_allocation:
        num = _to_float(value)
        return num if num is not None else pd.NA
    return value


def format_cell(column: str, value) -> str:
    if value is None or value == "":
        return ""
    try:
        if pd.isna(value):
            return ""
    except Exception:
        pass
    col = column.strip().lower()
    if col in {"godkännande", "datum", "date"}:
        try:
            dt = pd.to_datetime(value, errors="coerce")
            if pd.isna(dt):
                return ""
            return dt.strftime("%Y-%m-%d")
        except Exception:
            return ""
    try:
        num = float(value)
    except (TypeError, ValueError):
        text = str(value).strip()
        return "" if text.lower() == "nan" else text

    if col == "number":
        return str(int(num)) if num.is_integer() else str(num)
    if num == 0:
        return ""
    if col == "fi":
        return f"{_format_number(num * 100, 0)}%"
    if col in {"alt", "cs", "cv", "ed", "övr", "dyncs", "dyncv", "dyned", "dynalt"}:
        return f"{_format_number(num * 100, 0)}%"
    if col in {"fi % modell", "fi % portfölj"}:
        return _format_number(num * 100, 2) + "%"
    if col == "yield":
        return _format_number(num * 100, 1) + "%"
    if col == "att köpa":
        return _format_number(num, 1)
    if col in {"gav", "utv.", "kurs"}:
        return _format_number(num * 100, 1) + "%" if col == "utv." else _format_number(num, 1)
    if "price" in col:
        return _format_number(num, 2)
    return _format_number(num, 0)


def format_percent(value) -> str:
    if value is None or value == "":
        return ""
    try:
        num = float(value)
    except (TypeError, ValueError):
        return ""
    return f"{_format_number(num * 100, 0)}%"


def format_percent_1(value) -> str:
    if value is None or value == "":
        return ""
    try:
        num = float(value)
    except (TypeError, ValueError):
        return ""
    return f"{_format_number(num * 100, 1)}%"


def format_number_1(value) -> str:
    """Like format_percent_1 but without the trailing % — for editable
    number inputs, so the Swedish comma decimal separator is used there too."""
    if value is None or value == "":
        return ""
    try:
        num = float(value)
    except (TypeError, ValueError):
        return ""
    return _format_number(num, 1)


@app.get("/", response_class=HTMLResponse)
def index(request: Request, q: str = ""):
    search_query = q.strip()
    number = search_query
    results = {}
    dashboard = None
    allocation = None
    holdings_total = None
    alternativa_total = None
    alternativa_share = None
    core_sverige_share = None
    core_varlden_share = None
    edge_share = None
    fixed_income_share = None
    ovrigt_share = None
    fixed_income_model = None
    valuta_total = None
    total_share = None
    valuta_share = None
    modul_totals = {}
    tillgang_totals = {}
    post_by_modul = {}
    related_numbers = []
    related_mandat_initials = {}
    number_suggestions = []
    taggar_map = {}
    currency_map = {}
    model_modul_counts = {}
    model_by_modul = {}
    portfolio_modul_counts = {}
    missing_by_modul = {}
    has_holdings = False
    overview_compliance_breaches: list[str] = []
    overview_compliance_tooltip = ""
    overview_compliance_tooltip_lines: list[str] = []
    dyn_df = _load_mandat_dyn()
    value_series = None
    flags_df = _load_mandat_flags()
    matched_numbers: list[str] = []

    mandat_lookup = _load_sheet("Mandat")
    lookup_number_col = "Number" if "Number" in mandat_lookup.columns else "Nummer"
    if lookup_number_col in mandat_lookup.columns:
        number_suggestions = (
            mandat_lookup[lookup_number_col]
            .dropna()
            .astype(str)
            .str.strip()
            .unique()
            .tolist()
        )
        number_suggestions = sorted(
            number_suggestions,
            key=lambda v: (
                float(v)
                if str(v).replace(".", "", 1).isdigit()
                else float("inf"),
                str(v),
            ),
        )
        if search_query:
            exact = (
                mandat_lookup[lookup_number_col]
                .dropna()
                .astype(str)
                .str.strip()
            )
            if (exact == search_query).any():
                matched_numbers = [search_query]
            elif "Kund" in mandat_lookup.columns:
                kund_mask = (
                    mandat_lookup["Kund"]
                    .fillna("")
                    .astype(str)
                    .str.casefold()
                    .str.contains(search_query.casefold(), na=False)
                )
                if kund_mask.any():
                    matched_numbers = (
                        mandat_lookup.loc[kund_mask, lookup_number_col]
                        .dropna()
                        .astype(str)
                        .str.strip()
                        .unique()
                        .tolist()
                    )
                    matched_numbers = sorted(
                        matched_numbers,
                        key=lambda v: (
                            float(v)
                            if str(v).replace(".", "", 1).isdigit()
                            else float("inf"),
                            str(v),
                        ),
                    )
            if matched_numbers:
                number = matched_numbers[0]
                matched_numbers = [number]

    if not number:
        for sheet in DISPLAY_SHEETS:
            if sheet in DISPLAY_MAP:
                display_cols = [label for _, label in DISPLAY_MAP[sheet]]
                results[sheet] = {
                    "title": "Innehavslista" if sheet == "Detaljerat" else sheet,
                    "columns": display_cols,
                    "rows": [],
                }
            else:
                results[sheet] = {"title": sheet, "columns": [], "rows": []}
        return templates.TemplateResponse(

            request=request,

            name="index.html",

            context={
                "request": request,
                "q": q,
                "results": results,
                "display_sheets": DISPLAY_SHEETS,
                "dashboard": dashboard,
                "allocation": allocation,
                "holdings_total": holdings_total,
                "alternativa_total": alternativa_total,
                "alternativa_share": alternativa_share,
                "core_sverige_share": core_sverige_share,
                "core_varlden_share": core_varlden_share,
                "edge_share": edge_share,
                "fixed_income_share": fixed_income_share,
                "ovrigt_share": ovrigt_share,
                "fixed_income_model": fixed_income_model,
                "valuta_total": valuta_total,
                "total_share": total_share,
                "valuta_share": valuta_share,
                "modul_totals": modul_totals,
                "tillgang_totals": tillgang_totals,
                "post_by_modul": post_by_modul,
                "portfolio_modul_counts": portfolio_modul_counts,
                "model_modul_counts": model_modul_counts,
                "missing_by_modul": missing_by_modul,
                "has_holdings": has_holdings,
                "related_numbers": related_numbers,
                "related_mandat_initials": related_mandat_initials,
                "number_suggestions": number_suggestions,
                "format_cell": format_cell,
                "format_percent": format_percent,
                "overview_compliance_breaches": overview_compliance_breaches,
                "overview_compliance_tooltip": overview_compliance_tooltip,
                "overview_compliance_tooltip_lines": overview_compliance_tooltip_lines,
            },
        )

    try:
        taggar_df = _load_sheet("Taggar")
        if "Short Name" in taggar_df.columns:
            taggar_map = {}
            for _, row in taggar_df.iterrows():
                key = _normalize_key(row.get("Short Name", ""))
                if not key:
                    continue
                taggar_map[key] = row.to_dict()
            if "Kurs" in taggar_df.columns:
                for _, row in taggar_df.iterrows():
                    key = _normalize_key(row.get("Short Name", ""))
                    if not key:
                        continue
                    kurs = pd.to_numeric(row.get("Kurs", None), errors="coerce")
                    if pd.notna(kurs):
                        currency_map[key] = float(kurs)
            if "Modul" in taggar_df.columns:
                counts = (
                    taggar_df["Modul"]
                    .dropna()
                    .astype(str)
                    .str.strip()
                    .str.lower()
                    .value_counts()
                )
                model_modul_counts = counts.to_dict()
                taggar_modul_map = (
                    taggar_df[["Short Name", "Modul"]]
                    .dropna()
                    .assign(
                        short_norm=taggar_df["Short Name"].apply(_normalize_key),
                        modul_norm=taggar_df["Modul"].astype(str).str.strip().str.lower(),
                    )
                )
                model_by_modul = {}
                for _, row in taggar_modul_map.iterrows():
                    m = row["modul_norm"]
                    s = row["short_norm"]
                    model_by_modul.setdefault(m, set()).add(s)
    except Exception:
        taggar_map = {}
        currency_map = {}
        model_modul_counts = {}
        model_by_modul = {}

    for sheet in SHEETS:
        df = _load_sheet(sheet)
        number_col = None
        for col in df.columns:
            col_key = col.strip().lower()
            if col_key in {"number", "nummer"}:
                number_col = col
                break

        if number_col is None:
            results[sheet] = {"columns": df.columns.tolist(), "rows": []}
            continue

        if sheet == "Mandat":
            if not flags_df.empty and "number" in flags_df.columns:
                flags_merge = flags_df.rename(columns={"number": number_col}).copy()
                flags_merge[number_col] = flags_merge[number_col].astype(str).str.strip()
                df[number_col] = df[number_col].astype(str).str.strip()
                df = df.merge(flags_merge, on=number_col, how="left", suffixes=("", "_flag"))
                for col in ["dynamisk", "coresv", "coreva", "edge", "alts"]:
                    flag_col = f"{col}_flag"
                    if flag_col in df.columns:
                        if col in df.columns:
                            df[col] = df[flag_col].fillna(df[col])
                        else:
                            df[col] = df[flag_col]
                        df.drop(columns=[flag_col], inplace=True)
                if "coreva" in df.columns and "corevä" not in df.columns:
                    df = df.rename(columns={"coreva": "corevä"})
            if not dyn_df.empty and "number" in dyn_df.columns:
                dyn_merge = dyn_df.rename(columns={"number": number_col}).copy()
                dyn_merge[number_col] = dyn_merge[number_col].astype(str).str.strip()
                df[number_col] = df[number_col].astype(str).str.strip()
                df = df.merge(dyn_merge, on=number_col, how="left", suffixes=("", "_dyn"))
                for col in ["dynCS", "dynCV", "dynEd", "dynAlt"]:
                    dyn_col = f"{col}_dyn"
                    if dyn_col in df.columns:
                        if col in df.columns:
                            df[col] = df[dyn_col].fillna(df[col])
                        else:
                            df[col] = df[dyn_col].fillna(0)
                        df.drop(columns=[dyn_col], inplace=True)
            for col in ["dynamisk", "coresv", "corevä", "edge", "alts", "dynCS", "dynCV", "dynEd", "dynAlt"]:
                if col not in df.columns:
                    df[col] = 0

        if number:
            mask = _normalize_number(df[number_col]) == number
            filtered = df[mask]
        else:
            filtered = df.head(0)

        display_name = "Innehavslista" if sheet == "Detaljerat" else sheet

        if sheet in DISPLAY_MAP:
            mapped = DISPLAY_MAP[sheet]
            sources = [src for src, _ in mapped if src in filtered.columns]
            view = filtered[sources].copy() if sources else filtered.head(0).copy()
            if sheet == "Detaljerat" and "Short Name" in filtered.columns:
                view["Modul"] = filtered["Short Name"].apply(
                    lambda s: taggar_map.get(_normalize_key(s), {}).get("Modul", "")
                )
                view["Modul"] = (
                    view["Modul"].astype(str).str.strip().replace({"": "Övrigt", "nan": "Övrigt"})
                )
                view["RG"] = filtered["Short Name"].apply(
                    lambda s: taggar_map.get(_normalize_key(s), {}).get("RG", "")
                )
                view["Tillgångsslag"] = filtered["Short Name"].apply(
                    lambda s: taggar_map.get(_normalize_key(s), {}).get("Tillgångsslag", "")
                )
                if "Instrument Type" in filtered.columns:
                    type_map = (
                        filtered["Instrument Type"]
                        .astype(str)
                        .str.strip()
                        .str.lower()
                        .map({"share": "Aktier", "bond": "Ränta", "fund": "Aktier", "etf": "Aktier"})
                        .fillna("")
                    )
                    view["Tillgångsslag"] = view["Tillgångsslag"].where(
                        view["Tillgångsslag"].astype(str).str.strip() != "", type_map
                    )
                if "Available Count" in filtered.columns and "Price" in filtered.columns:
                    counts = _to_float_series(filtered["Available Count"]).fillna(0)
                    prices = _to_float_series(filtered["Price"]).fillna(0)
                    base_value = counts * prices
                    modul = view["Modul"].astype(str).str.strip().str.lower()
                    base_value = base_value.where(modul != "fixed income", base_value / 100)

                    if "Currency" in filtered.columns:
                        rates = filtered["Currency"].apply(
                            lambda c: currency_map.get(_normalize_key(c), 1.0)
                        )
                        base_value = base_value * _to_float_series(rates).fillna(1.0)
                    value_series = base_value.round(2)
                    view["Värde i SEK"] = value_series
                    view["Värde (sek)"] = value_series
                    _ensure_label(view, "Tillgångsslag", ["Tillgangsslag", "Tillg?ngsslag"])
                    _ensure_label(view, "Värde (sek)", ["Värde i SEK", "Varde i SEK", "V?rde i SEK"])
                    if "V?rde (sek)" in view.columns and "Värde (sek)" not in view.columns:
                        view["Värde (sek)"] = view["V?rde (sek)"]
                    if "V?rde i SEK" in view.columns and "Värde i SEK" not in view.columns:
                        view["Värde i SEK"] = view["V?rde i SEK"]
                    if "Tillg?ngsslag" in view.columns and "Tillgångsslag" not in view.columns:
                        view["Tillgångsslag"] = view["Tillg?ngsslag"]
                    holdings_total = base_value.sum(skipna=True)
                    has_holdings = bool(holdings_total and holdings_total != 0)
                    tillgang = view["Tillgångsslag"].astype(str).str.strip().str.lower()
                    valuta_total = base_value.where(tillgang == "valuta").sum(skipna=True)
                    alternativa_total = base_value.where(modul == "alternativa").sum(skipna=True)
                    core_sverige_total = base_value.where(modul == "core sverige").sum(skipna=True)
                    core_varlden_total = base_value.where(modul == "core världen").sum(skipna=True)
                    edge_total = base_value.where(modul == "edge").sum(skipna=True)
                    fixed_income_total = base_value.where(modul == "fixed income").sum(skipna=True)
                    ovrigt_total = base_value.where(modul == "övrigt").sum(skipna=True)
                    modul_totals = (
                        base_value.groupby(modul)
                        .sum(min_count=1)
                        .dropna()
                        .to_dict()
                    )
                    tillgang_totals = (
                        base_value.groupby(tillgang)
                        .sum(min_count=1)
                        .dropna()
                        .to_dict()
                    )
                    if holdings_total and holdings_total != 0:
                        alternativa_share = alternativa_total / holdings_total
                        core_sverige_share = core_sverige_total / holdings_total
                        core_varlden_share = core_varlden_total / holdings_total
                        edge_share = edge_total / holdings_total
                        fixed_income_share = fixed_income_total / holdings_total
                        ovrigt_share = ovrigt_total / holdings_total
                        total_share = 1.0
                        valuta_share = (
                            valuta_total / holdings_total if valuta_total is not None else None
                        )
                        model_sum = sum(
                            v for v in [
                                _to_float(allocation.get("Alt", "")) if allocation else None,
                                _to_float(allocation.get("CS", "")) if allocation else None,
                                _to_float(allocation.get("CV", "")) if allocation else None,
                                _to_float(allocation.get("Ed", "")) if allocation else None,
                                _to_float(allocation.get("Övr", "")) if allocation else None,
                            ]
                            if v is not None
                        )
                        portfolio_sum = sum(
                            v for v in [
                                alternativa_share,
                                core_sverige_share,
                                core_varlden_share,
                                edge_share,
                                ovrigt_share,
                            ]
                            if v is not None
                        )
                        fixed_income_model = max(0, 1 - max(model_sum, portfolio_sum))
                    model_values = {
                        "alternativa": _to_float(allocation.get("Alt", "")) if allocation else None,
                        "core sverige": _to_float(allocation.get("CS", "")) if allocation else None,
                        "core världen": _to_float(allocation.get("CV", "")) if allocation else None,
                        "edge": _to_float(allocation.get("Ed", "")) if allocation else None,
                    }
                    post_by_modul = {}
                    hardcoded_counts = {
                        "core sverige": 15,
                        "edge": 15,
                        "core världen": 15,
                        "alternativa": 5,
                    }
                    for m, model_value in model_values.items():
                        model_count = hardcoded_counts.get(m, 0)
                        if holdings_total and model_value is not None and model_value > 0 and model_count:
                            post_by_modul[m] = holdings_total * model_value / model_count
                        else:
                            post_by_modul[m] = 0
                    portfolio_modul_counts = (
                        view["Modul"]
                        .dropna()
                        .astype(str)
                        .str.strip()
                        .str.lower()
                        .value_counts()
                        .to_dict()
                    )
                    _fim = fixed_income_model or 0
                    _fi_divisor = 25 if _fim > 0.70 else 20 if _fim > 0.50 else 15 if _fim > 0.30 else 10
                    fi_model_value = (holdings_total or 0) * _fim
                    if fi_model_value:
                        position_value = fi_model_value / _fi_divisor
                        post_by_modul["fixed income"] = max(50000, round(position_value / 50000) * 50000)
                    else:
                        post_by_modul["fixed income"] = 0
                    portfolio_by_modul = {}
                    if "Short Name" in filtered.columns and "Modul" in view.columns:
                        for short, modul_value in zip(filtered["Short Name"], view["Modul"]):
                            m = _normalize_key(modul_value)
                            s = _normalize_key(short)
                            if not m or not s:
                                continue
                            portfolio_by_modul.setdefault(m, set()).add(s)
                missing_by_modul = {}
                model_values = {
                    "alternativa": allocation.get("Alt", "") if allocation else "",
                    "core sverige": allocation.get("CS", "") if allocation else "",
                    "core världen": allocation.get("CV", "") if allocation else "",
                    "edge": allocation.get("Ed", "") if allocation else "",
                }
                model_by_modul = locals().get("model_by_modul", {})
                for m, model_set in model_by_modul.items():
                    model_value = model_values.get(m)
                    if model_value is None or model_value == "" or float(model_value) <= 0:
                        continue
                        missing = sorted(model_set - portfolio_by_modul.get(m, set()))
                        if missing:
                            missing_by_modul[m] = missing
                else:
                    view["Värde i SEK"] = ""
            for src, label in mapped:
                if src not in view.columns and label not in view.columns:
                    view[label] = ""
            view = view.rename(columns={src: label for src, label in mapped if src in view.columns})
            view = view.loc[:, ~view.columns.duplicated()]
            if sheet == "Detaljerat" and value_series is not None:
                view["Värde (sek)"] = value_series.values
            if sheet == "Detaljerat" and "Modul" in view.columns:
                view = view.sort_values(by="Modul", kind="stable")
            view = view[[label for _, label in mapped]]
            rows = _safe_rows(view)
            if sheet == "Detaljerat" and "Modul" in view.columns and "Värde (sek)" in view.columns:
                rows = []
                for modul_name, group in view.groupby("Modul", sort=False):
                    group = group.assign(
                        __sort_value=pd.to_numeric(group["Värde (sek)"], errors="coerce").fillna(0)
                    ).sort_values(by="__sort_value", ascending=False, kind="stable").drop(columns=["__sort_value"])
                    spacer_row = {col: "" for col in view.columns}
                    spacer_row["_row_class"] = "spacer-row"
                    rows.append(spacer_row)
                    total_value = pd.to_numeric(group["Värde (sek)"], errors="coerce").sum(skipna=True)
                    share = (total_value / holdings_total) if holdings_total else None
                    total_text = _format_number(total_value, 0)
                    share_text = f"{_format_number(share * 100, 0)}%" if share is not None else ""
                    subtotal_row = {col: "" for col in view.columns}
                    subtotal_row["Innehav"] = f"{modul_name}"
                    subtotal_row["Modul"] = ""
                    subtotal_row["Värde (sek)"] = f"{total_text} ({share_text})" if share_text else total_text
                    subtotal_row["_row_class"] = "subtotal-row"
                    rows.append(subtotal_row)
                    rows.extend(_safe_rows(group))

            results[sheet] = {
                "title": display_name,
                "columns": view.columns.tolist(),
                "rows": rows,
            }
        else:
            results[sheet] = {
                "title": display_name,
                "columns": df.columns.tolist(),
                "rows": _safe_rows(filtered),
            }

        if sheet == "Mandat":
            if number_col:
                number_suggestions = (
                    df[number_col]
                    .dropna()
                    .astype(str)
                    .str.strip()
                    .unique()
                    .tolist()
                )
                number_suggestions = sorted(
                    number_suggestions,
                    key=lambda v: (float(v) if str(v).replace(".", "", 1).isdigit() else float("inf"), str(v)),
                )
            if number and not filtered.empty and dashboard is None:
                row = filtered.iloc[0].where(pd.notna(filtered.iloc[0]), "")
                dashboard = {
                    "Number": row.get("Number", row.get("Nummer", "")),
                    "Kund": row.get("Kund", ""),
                    "Mandat": row.get("Mandat", ""),
                    "Rådgivare": row.get("Rådgivare", ""),
                    "Mandatnotering": row.get("Mandatnotering", ""),
                    "Förvaltningsnotering": row.get("Förvaltningsnotering", ""),
                    "FI-notering": row.get("FI-notering", ""),
                }
                use_dyn = _to_float(row.get("dynamisk", 0)) == 1
                allocation = {
                    "Alt": row.get("dynAlt" if use_dyn else "Alt", ""),
                    "CS": row.get("dynCS" if use_dyn else "CS", ""),
                    "CV": row.get("dynCV" if use_dyn else "CV", ""),
                    "Ed": row.get("dynEd" if use_dyn else "Ed", ""),
                    "Övr": row.get("Övr", ""),
                }
                kund_value = row.get("Kund", "")
                if kund_value:
                    same_kund = df[df["Kund"] == kund_value]
                    related_numbers = (
                        same_kund[number_col]
                        .dropna()
                        .astype(str)
                        .str.strip()
                        .unique()
                        .tolist()
                    )
                    related_numbers = [n for n in related_numbers if n != number]
                    mandat_col = "Mandat" if "Mandat" in same_kund.columns else None
                    if mandat_col:
                        for _, rel_row in same_kund.iterrows():
                            rel_num = str(rel_row[number_col]).strip()
                            rel_mandat = str(rel_row[mandat_col] or "").strip()
                            if rel_mandat and rel_mandat.lower() != "nan":
                                related_mandat_initials[rel_num] = "".join(
                                    w[0] for w in rel_mandat.split()
                                ).upper()

    if dashboard and dashboard.get("Number"):
        overview_compliance_breaches = _get_compliance_breaches_for_number(
            str(dashboard.get("Number", ""))
        )
        rules = _get_mandat_rules_text(str(dashboard.get("Mandat", "")))
        tooltip_lines = ["Regler:"] + [f"- {r}" for r in rules]
        if overview_compliance_breaches:
            tooltip_lines += ["", "Avvikelser:"] + [f"- {b}" for b in overview_compliance_breaches]
        overview_compliance_tooltip = "\n".join(tooltip_lines)
        overview_compliance_tooltip_lines = [line for line in tooltip_lines if str(line).strip() != ""]

    return templates.TemplateResponse(


        request=request,


        name="index.html",


        context={
            "request": request,
            "q": q,
            "results": results,
            "display_sheets": DISPLAY_SHEETS,
            "dashboard": dashboard,
            "allocation": allocation,
            "holdings_total": holdings_total,
            "alternativa_total": alternativa_total,
            "alternativa_share": alternativa_share,
            "core_sverige_share": core_sverige_share,
            "core_varlden_share": core_varlden_share,
            "edge_share": edge_share,
            "fixed_income_share": fixed_income_share,
            "ovrigt_share": ovrigt_share,
            "fixed_income_model": fixed_income_model,
            "valuta_total": valuta_total,
            "total_share": total_share,
            "valuta_share": valuta_share,
            "modul_totals": modul_totals,
            "tillgang_totals": tillgang_totals,
            "post_by_modul": post_by_modul,
            "portfolio_modul_counts": portfolio_modul_counts,
            "model_modul_counts": model_modul_counts,
            "missing_by_modul": missing_by_modul,
            "has_holdings": has_holdings,
            "related_numbers": related_numbers,
            "related_mandat_initials": related_mandat_initials,
            "number_suggestions": number_suggestions,
            "format_cell": format_cell,
            "format_percent": format_percent,
            "overview_compliance_breaches": overview_compliance_breaches,
            "overview_compliance_tooltip": overview_compliance_tooltip,
            "overview_compliance_tooltip_lines": overview_compliance_tooltip_lines,
        },
    )


@app.get("/taggar", response_class=HTMLResponse)
def taggar(request: Request):
    df = _load_taggar_table()
    cols = [c for c in TAGGAR_COLUMNS if c in df.columns]
    if not df.empty and "Modul" in df.columns:
        df = df.sort_values(by="Modul", kind="stable")
    rows = _safe_rows(df[["row_id"] + cols]) if not df.empty else []
    detaljerat = _load_sheet("Detaljerat")
    def _normalize_name(value: str) -> str:
        return (
            str(value)
            .replace("\u00a0", " ")
            .strip()
            .casefold()
        )

    taggar_series = df["Short Name"].dropna().astype(str).str.strip() if not df.empty else []
    detaljerat_series = detaljerat["Short Name"].dropna().astype(str).str.strip()
    currency_series = detaljerat["Currency"].dropna().astype(str).str.strip() if "Currency" in detaljerat.columns else []

    taggar_map = {_normalize_name(s): s for s in taggar_series}
    detaljerat_map = {_normalize_name(s): s for s in detaljerat_series}
    currency_map = {_normalize_name(s): s for s in currency_series}
    taggar_set = set(taggar_map.keys())
    detaljerat_set = set(detaljerat_map.keys()) | set(currency_map.keys())
    instrument_type_map = {}
    if "Instrument Type" in detaljerat.columns:
        for short_name, inst_type in zip(detaljerat_series, detaljerat["Instrument Type"]):
            key = _normalize_name(short_name)
            if key and key not in instrument_type_map:
                instrument_type_map[key] = str(inst_type).strip()

    only_in_detaljerat = [
        {
            "name": detaljerat_map.get(k, k),
            "instrument_type": instrument_type_map.get(k, ""),
        }
        for k in sorted(detaljerat_set - taggar_set)
    ]
    only_in_detaljerat = sorted(
        only_in_detaljerat,
        key=lambda x: (
            str(x.get("instrument_type", "")).strip().lower(),
            str(x.get("name", "")).strip().lower(),
        ),
    )
    only_in_taggar = sorted(taggar_map[k] for k in (taggar_set - detaljerat_set))
    return templates.TemplateResponse(

        request=request,

        name="taggar.html",

        context={
            "request": request,
            "columns": cols,
            "rows": rows,
            "only_in_detaljerat": only_in_detaljerat,
            "only_in_taggar": only_in_taggar,
        },
    )


def _build_fixed_income_context(sort_by: str = "att_kopa") -> dict:
    mandat = _load_sheet("Mandat")
    detaljerat = _load_sheet("Detaljerat")
    taggar_df = _load_sheet("Taggar")
    flags_df = _load_sheet("mandat_flags")
    dyn_df = _load_sheet("mandat_dyn")

    number_col = "Number" if "Number" in mandat.columns else "Nummer"
    if not mandat.empty and number_col not in mandat.columns:
        mandat[number_col] = ""

    if not flags_df.empty and "number" in flags_df.columns:
        flags_merge = flags_df.rename(columns={"number": number_col}).copy()
        flags_merge[number_col] = flags_merge[number_col].astype(str).str.strip()
        mandat[number_col] = mandat[number_col].astype(str).str.strip()
        mandat = mandat.merge(flags_merge, on=number_col, how="left", suffixes=("", "_flag"))
        merged_col = "dynamisk_flag"
        if merged_col in mandat.columns:
            if "dynamisk" in mandat.columns:
                mandat["dynamisk"] = mandat[merged_col].fillna(mandat["dynamisk"])
            else:
                mandat["dynamisk"] = mandat[merged_col].fillna(0)
            mandat.drop(columns=[merged_col], inplace=True)

    if not dyn_df.empty and "number" in dyn_df.columns:
        dyn_merge = dyn_df.rename(columns={"number": number_col}).copy()
        dyn_merge[number_col] = dyn_merge[number_col].astype(str).str.strip()
        mandat[number_col] = mandat[number_col].astype(str).str.strip()
        mandat = mandat.merge(dyn_merge, on=number_col, how="left", suffixes=("", "_dyn"))
        for dcol in ["dynCS", "dynCV", "dynEd", "dynAlt"]:
            dcol_dyn = f"{dcol}_dyn"
            if dcol_dyn in mandat.columns:
                if dcol in mandat.columns:
                    mandat[dcol] = mandat[dcol_dyn].fillna(mandat[dcol])
                else:
                    mandat[dcol] = mandat[dcol_dyn].fillna(0)
                mandat.drop(columns=[dcol_dyn], inplace=True)

    for col in ["dynamisk", "Alt", "CS", "CV", "Ed", "Övr", "dynAlt", "dynCS", "dynCV", "dynEd"]:
        if col not in mandat.columns:
            mandat[col] = 0

    target_kapital_df = _load_mandat_target_kapital()
    mandat[TARGET_KAPITAL_COLUMN] = 0.0
    target_kapital_map: dict[str, float] = {}
    if not target_kapital_df.empty and "number" in target_kapital_df.columns and "malkapital" in target_kapital_df.columns:
        target_kapital_map = dict(
            zip(
                target_kapital_df["number"].astype(str).str.strip(),
                pd.to_numeric(target_kapital_df["malkapital"], errors="coerce").fillna(0.0),
            )
        )
        mandat[number_col] = mandat[number_col].astype(str).str.strip()
        mandat[TARGET_KAPITAL_COLUMN] = mandat[number_col].map(target_kapital_map).fillna(0.0)

    kund_by_number = {}
    if number_col in mandat.columns and "Kund" in mandat.columns:
        kund_by_number = dict(
            zip(mandat[number_col].astype(str).str.strip(), mandat["Kund"].astype(str).str.strip())
        )
    malkapital_rows = [
        {"Number": num, "Kund": kund_by_number.get(num, ""), "Målkapital": val}
        for num, val in sorted(target_kapital_map.items(), key=lambda kv: (float(kv[0]) if kv[0].isdigit() else float("inf")))
        if val
    ]

    taggar_map = {}
    currency_map = {}
    if "Short Name" in taggar_df.columns:
        for _, row in taggar_df.iterrows():
            key = _normalize_key(row.get("Short Name", ""))
            if not key:
                continue
            taggar_map[key] = row.to_dict()
            kurs = pd.to_numeric(row.get("Kurs", None), errors="coerce")
            if pd.notna(kurs):
                currency_map[key] = float(kurs)

    # Pass 1: compute metrics for every account without filtering
    all_computed = []
    metrics_for = _holdings_metrics(detaljerat, taggar_map, currency_map)
    for _, row in mandat.iterrows():
        number = row.get("Number", row.get("Nummer", ""))
        if number == "" or pd.isna(number):
            continue

        hm = metrics_for(number)
        fi_share = 0.0
        holdings_total = 0.0
        valuta_total = 0.0
        fi_total = 0.0
        portfolio_other_sum = 0.0
        if hm is not None:
            t = hm["totals"]
            holdings_total = hm["holdings_total"]
            alt_total = t["alternativa"]
            cs_total = t["core sverige"]
            cv_total = t["core världen"]
            edge_total = t["edge"]
            ovrigt_total = t["övrigt"]
            fi_total = t["fixed income"]

            fi_share = (fi_total / holdings_total) if holdings_total else 0.0
            if holdings_total:
                portfolio_other_sum = (alt_total + cs_total + cv_total + edge_total + ovrigt_total) / holdings_total
            valuta_total = hm["valuta_total"]

        use_dyn = _to_float(row.get("dynamisk", 0)) == 1
        allocation = {
            "Alt": row.get("dynAlt" if use_dyn else "Alt", ""),
            "CS": row.get("dynCS" if use_dyn else "CS", ""),
            "CV": row.get("dynCV" if use_dyn else "CV", ""),
            "Ed": row.get("dynEd" if use_dyn else "Ed", ""),
            "Övr": row.get("Övr", ""),
        }
        model_sum = sum(
            v for v in [
                _to_float(allocation.get("Alt", "")),
                _to_float(allocation.get("CS", "")),
                _to_float(allocation.get("CV", "")),
                _to_float(allocation.get("Ed", "")),
                _to_float(allocation.get("Övr", "")),
            ]
            if v is not None
        )
        fixed_income_model = max(0, 1 - max(model_sum, portfolio_other_sum))
        kassa_fi = (fixed_income_model - fi_share) * holdings_total if holdings_total else 0.0
        _fim = fixed_income_model or 0
        _fi_divisor = 25 if _fim > 0.70 else 20 if _fim > 0.50 else 15 if _fim > 0.30 else 10
        sizing_basis = _sizing_basis(holdings_total, row.get(TARGET_KAPITAL_COLUMN, 0))
        fi_model_value = sizing_basis * _fim if sizing_basis else 0.0
        position_fi = fi_model_value / _fi_divisor if fi_model_value else 0.0
        fi_position_value = max(50000, round(position_fi / 50000) * 50000) if position_fi else 0.0

        all_computed.append({
            "mandat_row": row,
            "number": number,
            "kassa_fi": kassa_fi,
            "holdings_total": holdings_total,
            "valuta_total": valuta_total,
            "fi_share": fi_share,
            "fixed_income_model": fixed_income_model,
            "position_fi": position_fi,
            "fi_position_value": fi_position_value,
        })

    # Build matardepå lookup by Kund (from ALL accounts, not just filtered ones)
    matardepo_kassa_by_kund = {}
    matardepo_holdings_by_kund = {}
    matardepo_rows = []
    for c in all_computed:
        if str(c["mandat_row"].get("Mandat", "")).strip().lower() == "matardepå":
            kund_key = str(c["mandat_row"].get("Kund", "")).strip()
            matardepo_kassa_by_kund[kund_key] = c["kassa_fi"]
            matardepo_holdings_by_kund[kund_key] = c["holdings_total"]
            if c["kassa_fi"] > 25000:
                matardepo_rows.append({
                    "Number": c["number"],
                    "Kund": c["mandat_row"].get("Kund", ""),
                    "Kassa FI": c["kassa_fi"],
                })

    # Pass 2: filter using combined kassa_fi and holdings_total
    rows = []
    for c in all_computed:
        row = c["mandat_row"]
        mandat_lower = str(row.get("Mandat", "")).strip().lower()
        if mandat_lower == "matardepå":
            continue
        kund_key = str(row.get("Kund", "")).strip()
        effective_kassa_fi = c["kassa_fi"] + matardepo_kassa_by_kund.get(kund_key, 0)
        effective_holdings = c["holdings_total"] + matardepo_holdings_by_kund.get(kund_key, 0)
        if (
            c["fixed_income_model"] > c["fi_share"]
            and effective_kassa_fi >= 0.2 * c["fi_position_value"]
            and c["fixed_income_model"] >= 0.09
            and mandat_lower != "aktier"
            and effective_holdings >= 200000
        ):
            poster_fi = (effective_kassa_fi / c["fi_position_value"]) if c["fi_position_value"] else 0.0
            rows.append(
                {
                    "Number": c["number"],
                    "Kund": row.get("Kund", ""),
                    "Mandat": row.get("Mandat", ""),
                    "Kassa": c["valuta_total"],
                    "Kassa FI": c["kassa_fi"],
                    "Att köpa": poster_fi,
                    "FI-notering": "" if pd.isna(row.get("FI-notering", "")) else row.get("FI-notering", ""),
                    "Position FI": c["fi_position_value"],
                }
            )

    columns = ["Number", "Kund", "Mandat", "Kassa", "Kassa FI", "Att köpa", "Position FI", "FI-notering"]
    sort_key = sort_by.lower()
    if sort_key not in {"att_kopa", "kassa_fi", "poster_fi", "number"}:
        sort_key = "att_kopa"
    field_map = {"att_kopa": "Att köpa", "poster_fi": "Att köpa", "kassa_fi": "Kassa FI", "number": "Number"}
    sort_field = field_map[sort_key]
    kassa_fi_matardepo = sum(_to_float(r.get("Kassa FI", 0)) or 0 for r in matardepo_rows)

    for r in rows:
        kund_key = str(r.get("Kund", "")).strip()
        matardepo_kassa = matardepo_kassa_by_kund.get(kund_key)
        if matardepo_kassa is not None:
            r["Kassa FI Matardepå"] = matardepo_kassa
            position_val = _to_float(r.get("Position FI", 0)) or 0
            if position_val:
                combined_kassa = (_to_float(r.get("Kassa FI", 0)) or 0) + matardepo_kassa
                r["Att köpa"] = combined_kassa / position_val
        else:
            r["Kassa FI Matardepå"] = None

    if sort_key == "number":
        rows = sorted(
            rows,
            key=lambda r: (_to_float(r.get("Number", 0)) or 0),
            reverse=False,
        )
    else:
        rows = sorted(rows, key=lambda r: _to_float(r.get(sort_field, 0)) or 0, reverse=True)

    kassa_fi_sum = sum(
        _to_float(r.get("Kassa FI", 0)) or 0
        for r in rows
        if (_to_float(r.get("Att köpa", 0)) or 0) > 1
    )

    return {
        "columns": columns,
        "rows": rows,
        "sort_by": sort_key,
        "kassa_fi_sum": kassa_fi_sum,
        "kassa_fi_matardepo": kassa_fi_matardepo,
        "matardepo_rows": matardepo_rows,
        "malkapital_rows": malkapital_rows,
    }


@app.get("/fixed-income", response_class=HTMLResponse)
def fixed_income(request: Request, sort_by: str = "att_kopa"):
    ctx = _build_fixed_income_context(sort_by=sort_by)
    return templates.TemplateResponse(

        request=request,

        name="fixed_income.html",

        context={
            "request": request,
            "columns": ctx["columns"],
            "rows": ctx["rows"],
            "format_cell": format_cell,
            "sort_by": ctx["sort_by"],
            "kassa_fi_sum": ctx["kassa_fi_sum"],
            "kassa_fi_matardepo": ctx["kassa_fi_matardepo"],
            "matardepo_rows": ctx["matardepo_rows"],
            "malkapital_rows": ctx["malkapital_rows"],
        },
    )




@app.get("/fixed-income/export")
def fixed_income_export(sort_by: str = "att_kopa"):
    ctx = _build_fixed_income_context(sort_by=sort_by)
    columns = ctx["columns"]
    rows = ctx["rows"]
    matardepo_rows = ctx["matardepo_rows"]
    export_rows = rows + matardepo_rows

    export_columns = []
    for col in columns:
        export_columns.append(col)
        if col == "Kassa FI":
            export_columns.append("Kassa FI Matardepå")
    export_df = pd.DataFrame(export_rows, columns=export_columns)
    if "Number" in export_df.columns:
        export_df["Number"] = pd.to_numeric(export_df["Number"], errors="coerce").astype("Int64")
    for col in ["Kassa", "Kassa FI", "Kassa FI Matardepå", "Position FI"]:
        if col in export_df.columns:
            export_df[col] = pd.to_numeric(export_df[col], errors="coerce").round(0)
    if "Att köpa" in export_df.columns:
        export_df["Att köpa"] = pd.to_numeric(export_df["Att köpa"], errors="coerce").round(1)
    output = BytesIO()
    export_df.to_excel(output, index=False, sheet_name="FixedIncome")
    output.seek(0)
    headers = {"Content-Disposition": "attachment; filename=fixed_income.xlsx"}
    return StreamingResponse(
        output,
        media_type="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        headers=headers,
    )


@app.post("/fixed-income/malkapital-save")
async def fixed_income_malkapital_save(request: Request):
    form = await request.form()
    number = str(form.get("number", "")).strip()
    referer = request.headers.get("referer") or "/fixed-income"
    if not number:
        return RedirectResponse(url=referer, status_code=303)
    malkapital = _to_float(form.get("malkapital")) or 0.0
    _save_mandat_target_kapital({number: malkapital})
    return RedirectResponse(url=referer, status_code=303)


@app.post("/fixed-income/malkapital-delete")
async def fixed_income_malkapital_delete(request: Request):
    form = await request.form()
    number = str(form.get("number", "")).strip()
    referer = request.headers.get("referer") or "/fixed-income"
    if number:
        df = _load_mandat_target_kapital()
        if not df.empty and "number" in df.columns:
            df = df[df["number"].astype(str).str.strip() != number]
            with sqlite3.connect(DB_PATH) as conn:
                df.to_sql("mandat_target_kapital", conn, if_exists="replace", index=False)
    return RedirectResponse(url=referer, status_code=303)


@app.get("/mina-kunder", response_class=HTMLResponse)
def mina_kunder(request: Request, advisor: str = ""):
    mandat = _load_sheet("Mandat")
    detaljerat = _load_sheet("Detaljerat")
    taggar_df = _load_sheet("Taggar")

    if mandat.empty:
        return templates.TemplateResponse(

            request=request,

            name="mina_kunder.html",

            context={
                "request": request,
                "rows": [],
                "columns": [],
                "advisor": advisor,
                "advisor_options": [],
                "format_cell": format_cell,
                "format_percent": format_percent,
            },
        )

    number_col = "Number" if "Number" in mandat.columns else "Nummer"
    kund_col = "Kund" if "Kund" in mandat.columns else ""
    mandat_col = "Mandat" if "Mandat" in mandat.columns else ""
    advisor_col = "Rådgivare" if "Rådgivare" in mandat.columns else ""

    taggar_map: dict[str, dict] = {}
    currency_map: dict[str, float] = {}
    if not taggar_df.empty and "Short Name" in taggar_df.columns:
        for _, row in taggar_df.iterrows():
            key = _normalize_key(row.get("Short Name", ""))
            if not key:
                continue
            taggar_map[key] = row.to_dict()
            kurs = pd.to_numeric(row.get("Kurs", None), errors="coerce")
            if pd.notna(kurs):
                currency_map[key] = float(kurs)

    advisor_options = []
    if advisor_col and advisor_col in mandat.columns:
        advisor_options = (
            mandat[advisor_col]
            .dropna()
            .astype(str)
            .str.strip()
            .replace("", pd.NA)
            .dropna()
            .unique()
            .tolist()
        )
        advisor_options = sorted(advisor_options)

    rows = []
    metrics_for = _holdings_metrics(detaljerat, taggar_map, currency_map)
    for _, mrow in mandat.iterrows():
        number = str(mrow.get(number_col, "")).strip()
        if not number:
            continue
        radgivare = str(mrow.get(advisor_col, "")).strip() if advisor_col else ""
        if advisor and radgivare != advisor:
            continue

        hm = metrics_for(number)
        holdings_total = 0.0
        valuta_total = 0.0
        alternativa_share = 0.0
        cs_share = 0.0
        cv_share = 0.0
        ed_share = 0.0
        fi_share = 0.0
        ovrigt_share = 0.0

        if hm is not None:
            t = hm["totals"]
            holdings_total = float(hm["holdings_total"] or 0.0)
            alt_total = float(t["alternativa"] or 0.0)
            cs_total = float(t["core sverige"] or 0.0)
            cv_total = float(t["core världen"] or 0.0)
            ed_total = float(t["edge"] or 0.0)
            fi_total = float(t["fixed income"] or 0.0)
            ovrigt_total = float(t["övrigt"] or 0.0)
            valuta_total = float(hm["valuta_total"] or 0.0)

            if holdings_total:
                alternativa_share = alt_total / holdings_total
                cs_share = cs_total / holdings_total
                cv_share = cv_total / holdings_total
                ed_share = ed_total / holdings_total
                fi_share = fi_total / holdings_total
                ovrigt_share = ovrigt_total / holdings_total

        rows.append(
            {
                "Number": number,
                "Kund": str(mrow.get(kund_col, "")).strip() if kund_col else "",
                "Mandat": str(mrow.get(mandat_col, "")).strip() if mandat_col else "",
                "Rådgivare": radgivare,
                "Alt": alternativa_share,
                "CS": cs_share,
                "CV": cv_share,
                "Ed": ed_share,
                "FI": fi_share,
                "Övr.": ovrigt_share,
                "Kassa": valuta_total,
                "Värde": holdings_total,
            }
        )

    rows = sorted(rows, key=lambda r: (_to_float(r.get("Värde", 0)) or 0), reverse=True)
    columns = [
        "Number",
        "Kund",
        "Mandat",
        "Rådgivare",
        "Alt",
        "CS",
        "CV",
        "Ed",
        "FI",
        "Övr.",
        "Kassa",
        "Värde",
    ]

    return templates.TemplateResponse(


        request=request,


        name="mina_kunder.html",


        context={
            "request": request,
            "rows": rows,
            "columns": columns,
            "advisor": advisor,
            "advisor_options": advisor_options,
            "format_cell": format_cell,
            "format_percent": format_percent,
        },
    )


def _ombalansering_fi_data() -> tuple[list[dict], dict[str, list[str]], list[dict]]:
    """Rows for Ombalansering FI, each depå's FI holdings, and depåer with
    FI-kassa > 3 normal positions (Att köpa on the Fixed Income page)."""
    mandat = _load_sheet("Mandat")
    detaljerat = _load_sheet("Detaljerat")
    taggar_df = _load_sheet("Taggar")
    flags_df = _load_mandat_flags()
    dyn_df = _load_mandat_dyn()

    taggar_map = {}
    currency_map = {}
    if "Short Name" in taggar_df.columns:
        for _, row in taggar_df.iterrows():
            key = _normalize_key(row.get("Short Name", ""))
            if not key:
                continue
            taggar_map[key] = row.to_dict()
            kurs = pd.to_numeric(row.get("Kurs", None), errors="coerce")
            if pd.notna(kurs):
                currency_map[key] = float(kurs)

    number_col = "Number" if "Number" in mandat.columns else "Nummer"
    if not mandat.empty and number_col not in mandat.columns:
        mandat[number_col] = ""

    if not flags_df.empty and "number" in flags_df.columns:
        flags_merge = flags_df.rename(columns={"number": number_col}).copy()
        flags_merge[number_col] = flags_merge[number_col].astype(str).str.strip()
        mandat[number_col] = mandat[number_col].astype(str).str.strip()
        mandat = mandat.merge(flags_merge, on=number_col, how="left", suffixes=("", "_flag"))
        merged_col = "dynamisk_flag"
        if merged_col in mandat.columns:
            if "dynamisk" in mandat.columns:
                mandat["dynamisk"] = mandat[merged_col].fillna(mandat["dynamisk"])
            else:
                mandat["dynamisk"] = mandat[merged_col].fillna(0)
            mandat.drop(columns=[merged_col], inplace=True)

    if not dyn_df.empty and "number" in dyn_df.columns:
        dyn_merge = dyn_df.rename(columns={"number": number_col}).copy()
        dyn_merge[number_col] = dyn_merge[number_col].astype(str).str.strip()
        mandat[number_col] = mandat[number_col].astype(str).str.strip()
        mandat = mandat.merge(dyn_merge, on=number_col, how="left", suffixes=("", "_dyn"))
        for dcol in ["dynCS", "dynCV", "dynEd", "dynAlt"]:
            dcol_dyn = f"{dcol}_dyn"
            if dcol_dyn in mandat.columns:
                if dcol in mandat.columns:
                    mandat[dcol] = mandat[dcol_dyn].fillna(mandat[dcol])
                else:
                    mandat[dcol] = mandat[dcol_dyn].fillna(0)
                mandat.drop(columns=[dcol_dyn], inplace=True)

    for col in ["dynamisk", "Alt", "CS", "CV", "Ed", "Övr", "dynAlt", "dynCS", "dynCV", "dynEd"]:
        if col not in mandat.columns:
            mandat[col] = 0

    target_kapital_df = _load_mandat_target_kapital()
    mandat[TARGET_KAPITAL_COLUMN] = 0.0
    if not target_kapital_df.empty and "number" in target_kapital_df.columns and "malkapital" in target_kapital_df.columns:
        target_kapital_map = dict(
            zip(
                target_kapital_df["number"].astype(str).str.strip(),
                pd.to_numeric(target_kapital_df["malkapital"], errors="coerce").fillna(0.0),
            )
        )
        mandat[number_col] = mandat[number_col].astype(str).str.strip()
        mandat[TARGET_KAPITAL_COLUMN] = mandat[number_col].map(target_kapital_map).fillna(0.0)

    rows = []
    held_map: dict[str, list[str]] = {}
    metrics_for = _holdings_metrics(detaljerat, taggar_map, currency_map)
    for _, mrow in mandat.iterrows():
        number = str(mrow.get(number_col, "")).strip()
        if not number:
            continue

        hm = metrics_for(number)
        if hm is None:
            continue

        holdings_total = float(hm["holdings_total"] or 0.0)
        if not holdings_total:
            continue

        t = hm["totals"]
        alt_total = float(t["alternativa"] or 0.0)
        cs_total = float(t["core sverige"] or 0.0)
        cv_total = float(t["core världen"] or 0.0)
        edge_total = float(t["edge"] or 0.0)
        ovrigt_total = float(t["övrigt"] or 0.0)
        portfolio_other_sum = (alt_total + cs_total + cv_total + edge_total + ovrigt_total) / holdings_total

        use_dyn = _to_float(mrow.get("dynamisk", 0)) == 1
        model_sum = sum(
            v for v in [
                _to_float(mrow.get("dynAlt" if use_dyn else "Alt", "")),
                _to_float(mrow.get("dynCS" if use_dyn else "CS", "")),
                _to_float(mrow.get("dynCV" if use_dyn else "CV", "")),
                _to_float(mrow.get("dynEd" if use_dyn else "Ed", "")),
                _to_float(mrow.get("Övr", "")),
            ]
            if v is not None
        )
        fixed_income_model = max(0, 1 - max(model_sum, portfolio_other_sum))

        _fim = fixed_income_model or 0
        _fi_divisor = 25 if _fim > 0.70 else 20 if _fim > 0.50 else 15 if _fim > 0.30 else 10
        sizing_basis = _sizing_basis(holdings_total, mrow.get(TARGET_KAPITAL_COLUMN, 0))
        fi_model_value = sizing_basis * _fim
        position_fi = fi_model_value / _fi_divisor if fi_model_value else 0.0
        fi_position_value = max(50000, round(position_fi / 50000) * 50000) if position_fi else 0.0

        if not fi_position_value:
            continue

        fi_mask = hm["modul"] == "fixed income"
        holding_values: dict[str, float] = {}
        for holding, val in zip(hm["short_name"][fi_mask], hm["base"][fi_mask]):
            if not holding:
                continue
            holding_values[holding] = holding_values.get(holding, 0.0) + float(val or 0.0)

        held_map[number] = [h for h, v in holding_values.items() if v]

        for holding, actual_value in holding_values.items():
            vs_target_raw = actual_value - fi_position_value
            if abs(vs_target_raw) > 0.20 * fi_position_value:
                vs_target = (1 if vs_target_raw >= 0 else -1) * max(50000, round(abs(vs_target_raw) / 50000) * 50000)
                rows.append({
                    "Number": number,
                    "Kund": str(mrow.get("Kund", "")).strip(),
                    "Köp/Sälj": "Köp" if vs_target < 0 else "Sälj",
                    "Innehav": holding,
                    "vs target": vs_target,
                    "vs target %": vs_target_raw / fi_position_value * 100,
                })

    rows.sort(key=lambda r: int(r["Number"]) if str(r.get("Number", "")).isdigit() else float("inf"))

    # Depåer with FI-kassa > 3 normal positions ("Att köpa" on the Fixed Income page)
    fi_cash_rows = [
        {
            "Number": str(r.get("Number", "")).strip(),
            "Kund": str(r.get("Kund", "") or "").strip(),
            "Kassa FI": _to_float(r.get("Kassa FI", 0)) or 0.0,
            "Matarkassa": _to_float(r.get("Kassa FI Matardepå")),
            "Position FI": _to_float(r.get("Position FI", 0)) or 0.0,
            "Att köpa": _to_float(r.get("Att köpa", 0)) or 0.0,
        }
        for r in _build_fixed_income_context()["rows"]
        if (_to_float(r.get("Att köpa", 0)) or 0.0) > 3
    ]
    return rows, held_map, fi_cash_rows


@app.get("/ombalansering-fi", response_class=HTMLResponse)
def ombalansering_fi(request: Request, q: str = "", innehav: str = ""):
    rows, held_map, fi_cash_rows = _ombalansering_fi_data()
    columns = ["Number", "Kund", "Köp/Sälj", "Innehav", "vs target", "vs target %"]
    innehav_options = sorted({r["Innehav"] for r in rows}, key=str.lower)
    return templates.TemplateResponse(
        request=request,
        name="ombalansering_fi.html",
        context={
            "request": request,
            "columns": columns,
            "rows": rows,
            "q": q,
            "innehav": innehav,
            "innehav_options": innehav_options,
            "held_map": held_map,
            "fi_cash_rows": fi_cash_rows,
            "format_cell": format_cell,
        },
    )


@app.get("/ombalansering-fi/innehav-export")
def ombalansering_fi_innehav_export(innehav: str = ""):
    """Excel of the Innehav popup: depåer over +100% / under 50% of target,
    and depåer not holding it with FI-kassa > 3 poster."""
    rows, held_map, fi_cash_rows = _ombalansering_fi_data()
    matches = [r for r in rows if r["Innehav"] == innehav]
    over = sorted((r for r in matches if r["vs target %"] > 100), key=lambda r: -r["vs target %"])
    under = sorted((r for r in matches if r["vs target %"] < -50), key=lambda r: r["vs target %"])
    target_df = pd.DataFrame(
        [
            {
                "Grupp": grupp,
                "Number": r["Number"],
                "Kund": r["Kund"],
                "vs target": r["vs target"],
                "vs target %": round(r["vs target %"]),
            }
            for grupp, group in (("Över +100%", over), ("Under 50% av target", under))
            for r in group
        ],
        columns=["Grupp", "Number", "Kund", "vs target", "vs target %"],
    )
    missing = sorted(
        (r for r in fi_cash_rows if innehav not in held_map.get(r["Number"], [])),
        key=lambda r: -r["Att köpa"],
    )
    cash_df = pd.DataFrame(
        [
            {
                "Number": r["Number"],
                "Kund": r["Kund"],
                "Kassa FI": round(r["Kassa FI"]),
                "Matarkassa": round(r["Matarkassa"]) if r["Matarkassa"] is not None else None,
                "Position FI": round(r["Position FI"]),
            }
            for r in missing
        ],
        columns=["Number", "Kund", "Kassa FI", "Matarkassa", "Position FI"],
    )
    for df in (target_df, cash_df):
        df["Number"] = pd.to_numeric(df["Number"], errors="coerce").astype("Int64")

    output = BytesIO()
    with pd.ExcelWriter(output) as writer:
        target_df.to_excel(writer, index=False, sheet_name="Över-Under target")
        cash_df.to_excel(writer, index=False, sheet_name="Äger ej, FI-kassa > 3")
    output.seek(0)
    safe_name = re.sub(r"[^A-Za-z0-9_-]+", "_", innehav).strip("_") or "innehav"
    headers = {"Content-Disposition": f"attachment; filename=ombalansering_fi_{safe_name}.xlsx"}
    return StreamingResponse(
        output,
        media_type="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        headers=headers,
    )


@app.get("/ombalansering-fi/export")
def ombalansering_fi_export():
    mandat = _load_sheet("Mandat")
    detaljerat = _load_sheet("Detaljerat")
    taggar_df = _load_sheet("Taggar")
    flags_df = _load_mandat_flags()
    dyn_df = _load_mandat_dyn()

    taggar_map = {}
    currency_map = {}
    if "Short Name" in taggar_df.columns:
        for _, row in taggar_df.iterrows():
            key = _normalize_key(row.get("Short Name", ""))
            if not key:
                continue
            taggar_map[key] = row.to_dict()
            kurs = pd.to_numeric(row.get("Kurs", None), errors="coerce")
            if pd.notna(kurs):
                currency_map[key] = float(kurs)

    number_col = "Number" if "Number" in mandat.columns else "Nummer"
    if not mandat.empty and number_col not in mandat.columns:
        mandat[number_col] = ""

    if not flags_df.empty and "number" in flags_df.columns:
        flags_merge = flags_df.rename(columns={"number": number_col}).copy()
        flags_merge[number_col] = flags_merge[number_col].astype(str).str.strip()
        mandat[number_col] = mandat[number_col].astype(str).str.strip()
        mandat = mandat.merge(flags_merge, on=number_col, how="left", suffixes=("", "_flag"))
        merged_col = "dynamisk_flag"
        if merged_col in mandat.columns:
            if "dynamisk" in mandat.columns:
                mandat["dynamisk"] = mandat[merged_col].fillna(mandat["dynamisk"])
            else:
                mandat["dynamisk"] = mandat[merged_col].fillna(0)
            mandat.drop(columns=[merged_col], inplace=True)

    if not dyn_df.empty and "number" in dyn_df.columns:
        dyn_merge = dyn_df.rename(columns={"number": number_col}).copy()
        dyn_merge[number_col] = dyn_merge[number_col].astype(str).str.strip()
        mandat[number_col] = mandat[number_col].astype(str).str.strip()
        mandat = mandat.merge(dyn_merge, on=number_col, how="left", suffixes=("", "_dyn"))
        for dcol in ["dynCS", "dynCV", "dynEd", "dynAlt"]:
            dcol_dyn = f"{dcol}_dyn"
            if dcol_dyn in mandat.columns:
                if dcol in mandat.columns:
                    mandat[dcol] = mandat[dcol_dyn].fillna(mandat[dcol])
                else:
                    mandat[dcol] = mandat[dcol_dyn].fillna(0)
                mandat.drop(columns=[dcol_dyn], inplace=True)

    for col in ["dynamisk", "Alt", "CS", "CV", "Ed", "Övr", "dynAlt", "dynCS", "dynCV", "dynEd"]:
        if col not in mandat.columns:
            mandat[col] = 0

    target_kapital_df = _load_mandat_target_kapital()
    mandat[TARGET_KAPITAL_COLUMN] = 0.0
    if not target_kapital_df.empty and "number" in target_kapital_df.columns and "malkapital" in target_kapital_df.columns:
        target_kapital_map = dict(
            zip(
                target_kapital_df["number"].astype(str).str.strip(),
                pd.to_numeric(target_kapital_df["malkapital"], errors="coerce").fillna(0.0),
            )
        )
        mandat[number_col] = mandat[number_col].astype(str).str.strip()
        mandat[TARGET_KAPITAL_COLUMN] = mandat[number_col].map(target_kapital_map).fillna(0.0)

    rows = []
    metrics_for = _holdings_metrics(detaljerat, taggar_map, currency_map)
    for _, mrow in mandat.iterrows():
        number = str(mrow.get(number_col, "")).strip()
        if not number:
            continue

        hm = metrics_for(number)
        if hm is None:
            continue

        holdings_total = float(hm["holdings_total"] or 0.0)
        if not holdings_total:
            continue

        t = hm["totals"]
        alt_total = float(t["alternativa"] or 0.0)
        cs_total = float(t["core sverige"] or 0.0)
        cv_total = float(t["core världen"] or 0.0)
        edge_total = float(t["edge"] or 0.0)
        ovrigt_total = float(t["övrigt"] or 0.0)
        portfolio_other_sum = (alt_total + cs_total + cv_total + edge_total + ovrigt_total) / holdings_total

        use_dyn = _to_float(mrow.get("dynamisk", 0)) == 1
        model_sum = sum(
            v for v in [
                _to_float(mrow.get("dynAlt" if use_dyn else "Alt", "")),
                _to_float(mrow.get("dynCS" if use_dyn else "CS", "")),
                _to_float(mrow.get("dynCV" if use_dyn else "CV", "")),
                _to_float(mrow.get("dynEd" if use_dyn else "Ed", "")),
                _to_float(mrow.get("Övr", "")),
            ]
            if v is not None
        )
        fixed_income_model = max(0, 1 - max(model_sum, portfolio_other_sum))

        _fim = fixed_income_model or 0
        _fi_divisor = 25 if _fim > 0.70 else 20 if _fim > 0.50 else 15 if _fim > 0.30 else 10
        sizing_basis = _sizing_basis(holdings_total, mrow.get(TARGET_KAPITAL_COLUMN, 0))
        fi_model_value = sizing_basis * _fim
        position_fi = fi_model_value / _fi_divisor if fi_model_value else 0.0
        fi_position_value = max(50000, round(position_fi / 50000) * 50000) if position_fi else 0.0

        if not fi_position_value:
            continue

        fi_mask = hm["modul"] == "fixed income"
        holding_values: dict[str, float] = {}
        for holding, val in zip(hm["short_name"][fi_mask], hm["base"][fi_mask]):
            if not holding:
                continue
            holding_values[holding] = holding_values.get(holding, 0.0) + float(val or 0.0)

        for holding, actual_value in holding_values.items():
            vs_target_raw = actual_value - fi_position_value
            if abs(vs_target_raw) > 0.20 * fi_position_value:
                vs_target = (1 if vs_target_raw >= 0 else -1) * max(50000, round(abs(vs_target_raw) / 50000) * 50000)
                rows.append({
                    "Number": number,
                    "Kund": str(mrow.get("Kund", "")).strip(),
                    "Köp/Sälj": "Köp" if vs_target < 0 else "Sälj",
                    "Innehav": holding,
                    "vs target": vs_target,
                })

    rows.sort(key=lambda r: int(r["Number"]) if str(r.get("Number", "")).isdigit() else float("inf"))
    columns = ["Number", "Kund", "Köp/Sälj", "Innehav", "vs target"]
    df = pd.DataFrame(rows, columns=columns)
    df["Number"] = pd.to_numeric(df["Number"], errors="coerce").astype("Int64")
    output = BytesIO()
    df.to_excel(output, index=False, sheet_name="Ombalansering FI")
    output.seek(0)
    headers = {"Content-Disposition": "attachment; filename=ombalansering_fi.xlsx"}
    return StreamingResponse(
        output,
        media_type="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        headers=headers,
    )


@app.get("/uppbyggnader", response_class=HTMLResponse)
def uppbyggnader(request: Request, advisor: str = ""):
    mandat = _load_sheet("Mandat")
    detaljerat = _load_sheet("Detaljerat")
    taggar_df = _load_sheet("Taggar")
    flags_df = _load_mandat_flags()
    dyn_df = _load_mandat_dyn()

    if mandat.empty:
        return templates.TemplateResponse(

            request=request,

            name="uppbyggnader.html",

            context={
                "request": request,
                "rows": [],
                "columns": [],
                "advisor": advisor,
                "advisor_options": [],
                "format_cell": format_cell,
                "format_percent": format_percent,
            },
        )

    number_col = "Number" if "Number" in mandat.columns else "Nummer"
    kund_col = "Kund" if "Kund" in mandat.columns else ""

    # Merge dynamic flags/weights the same way as other pages:
    # if dynamisk=1 use dyn* columns, otherwise use static columns.
    if not flags_df.empty and "number" in flags_df.columns:
        flags_merge = flags_df.rename(columns={"number": number_col}).copy()
        flags_merge[number_col] = flags_merge[number_col].astype(str).str.strip()
        mandat[number_col] = mandat[number_col].astype(str).str.strip()
        mandat = mandat.merge(flags_merge, on=number_col, how="left", suffixes=("", "_flag"))
        for target_col, flag_col in [
            ("dynamisk", "dynamisk"),
            ("coresv", "coresv"),
            ("corevä", "coreva"),
            ("edge", "edge"),
            ("alts", "alts"),
        ]:
            merged_col = f"{flag_col}_flag"
            if merged_col in mandat.columns:
                if target_col in mandat.columns:
                    mandat[target_col] = mandat[merged_col].fillna(mandat[target_col])
                else:
                    mandat[target_col] = mandat[merged_col].fillna(0)
                mandat.drop(columns=[merged_col], inplace=True)

    if not dyn_df.empty and "number" in dyn_df.columns:
        dyn_merge = dyn_df.rename(columns={"number": number_col}).copy()
        dyn_merge[number_col] = dyn_merge[number_col].astype(str).str.strip()
        mandat[number_col] = mandat[number_col].astype(str).str.strip()
        mandat = mandat.merge(dyn_merge, on=number_col, how="left", suffixes=("", "_dyn"))
        for dcol in ["dynCS", "dynCV", "dynEd", "dynAlt"]:
            dcol_dyn = f"{dcol}_dyn"
            if dcol_dyn in mandat.columns:
                if dcol in mandat.columns:
                    mandat[dcol] = mandat[dcol_dyn].fillna(mandat[dcol])
                else:
                    mandat[dcol] = mandat[dcol_dyn].fillna(0)
                mandat.drop(columns=[dcol_dyn], inplace=True)

    taggar_map: dict[str, dict] = {}
    currency_map: dict[str, float] = {}
    if not taggar_df.empty and "Short Name" in taggar_df.columns:
        for _, row in taggar_df.iterrows():
            key = _normalize_key(row.get("Short Name", ""))
            if not key:
                continue
            taggar_map[key] = row.to_dict()
            kurs = pd.to_numeric(row.get("Kurs", None), errors="coerce")
            if pd.notna(kurs):
                currency_map[key] = float(kurs)

    advisor_col = "Rådgivare" if "Rådgivare" in mandat.columns else ""
    advisor_options = []
    if advisor_col:
        advisor_options = sorted(
            mandat[advisor_col].dropna().astype(str).str.strip()
            .replace("", pd.NA).dropna().unique().tolist()
        )

    for col in ["dynamisk", "CS", "CV", "Ed", "Alt", "FI", "dynCS", "dynCV", "dynEd", "dynAlt"]:
        if col not in mandat.columns:
            mandat[col] = 0

    rows = []
    metrics_for = _holdings_metrics(detaljerat, taggar_map, currency_map)
    for _, mrow in mandat.iterrows():
        number = str(mrow.get(number_col, "")).strip()
        if not number:
            continue
        radgivare = str(mrow.get(advisor_col, "")).strip() if advisor_col else ""

        hm = metrics_for(number)

        shares = {"Alt": 0.0, "CS": 0.0, "CV": 0.0, "Ed": 0.0, "FI": 0.0}
        holdings_total = 0.0
        valuta_total = 0.0
        if hm is not None:
            t = hm["totals"]
            holdings_total = float(hm["holdings_total"] or 0.0)
            if holdings_total > 0:
                shares["Alt"] = float(t["alternativa"] or 0.0) / holdings_total
                shares["CS"] = float(t["core sverige"] or 0.0) / holdings_total
                shares["CV"] = float(t["core världen"] or 0.0) / holdings_total
                shares["Ed"] = float(t["edge"] or 0.0) / holdings_total

            valuta_total = float(hm["valuta_total"] or 0.0)
            fi_value = float(t["fixed income"] or 0.0)
            shares["FI"] = fi_value / holdings_total if holdings_total > 0 else 0.0

        is_dynamic = (_to_float(mrow.get("dynamisk", 0)) or 0) == 1
        targets = {
            "Alt": _to_float(mrow.get("dynAlt" if is_dynamic else "Alt", 0)) or 0.0,
            "CS": _to_float(mrow.get("dynCS" if is_dynamic else "CS", 0)) or 0.0,
            "CV": _to_float(mrow.get("dynCV" if is_dynamic else "CV", 0)) or 0.0,
            "Ed": _to_float(mrow.get("dynEd" if is_dynamic else "Ed", 0)) or 0.0,
            "FI": _to_float(mrow.get("FI", 0)) or 0.0,
        }

        is_matardepo = str(mrow.get("Mandat", "")).strip().lower() == "matardepå"
        is_underbuilt = any(
            targets[k] > 0 and shares[k] < (0.7 * targets[k])
            for k in ["Alt", "CS", "CV", "Ed", "FI"]
        )
        if not is_underbuilt and not is_matardepo:
            continue
        if holdings_total <= 500_000:
            continue

        under_flags = {
            "Alt_under": targets["Alt"] > 0 and shares["Alt"] < (0.7 * targets["Alt"]),
            "CS_under": targets["CS"] > 0 and shares["CS"] < (0.7 * targets["CS"]),
            "CV_under": targets["CV"] > 0 and shares["CV"] < (0.7 * targets["CV"]),
            "Ed_under": targets["Ed"] > 0 and shares["Ed"] < (0.7 * targets["Ed"]),
            "FI_under": targets["FI"] > 0 and shares["FI"] < (0.7 * targets["FI"]),
        }

        forv_raw = mrow.get("Förvaltningsnotering", "")
        forv_str = "" if pd.isna(forv_raw) else str(forv_raw).strip()
        is_nordnet = (_to_float(number) or 0) > 9_000_000
        rows.append(
            {
                "Number": number,
                "Kund": str(mrow.get(kund_col, "")).strip() if kund_col else "",
                "Förvaltningsnotering": forv_str,
                "FI": shares["FI"],
                "Alt": shares["Alt"],
                "CS": shares["CS"],
                "CV": shares["CV"],
                "Ed": shares["Ed"],
                "Kassa": valuta_total,
                "Värde": holdings_total,
                "is_matardepo": is_matardepo,
                "is_nordnet": is_nordnet,
                "mandat": str(mrow.get("Mandat", "")).strip(),
                "radgivare": radgivare,
                **under_flags,
            }
        )

    _module_deviation_order = ["Alt_under", "CS_under", "CV_under", "Ed_under", "FI_under"]

    def _module_deviation_rank(r):
        for idx, key in enumerate(_module_deviation_order):
            if r.get(key):
                return idx
        return len(_module_deviation_order)

    rows = sorted(
        rows,
        key=lambda r: (
            1 if r.get("is_nordnet") else 0,
            1 if r.get("is_matardepo") else 0,
            _module_deviation_rank(r),
            str(r.get("mandat", "")).lower(),
            _to_float(r.get("Number", 0)) or 0,
        ),
    )
    columns = ["Number", "Kund", "Förvaltningsnotering", "FI", "Alt", "CS", "CV", "Ed", "Kassa", "Värde"]
    return templates.TemplateResponse(

        request=request,

        name="uppbyggnader.html",

        context={
            "request": request,
            "rows": rows,
            "columns": columns,
            "advisor": advisor,
            "advisor_options": advisor_options,
            "format_cell": format_cell,
            "format_percent": format_percent,
        },
    )


OMBALANSERING_CUTOFF_SEK = 8000


def _normalize_ombalansering_sida(sida: str) -> str:
    s = (sida or "").strip().lower()
    if s in {"köp", "kop"}:
        return "kop"
    if s in {"sälj", "salj"}:
        return "salj"
    return ""


def _filter_ombalansering_rows(rows: list[dict], q: str, innehav: str, sida_key: str) -> list[dict]:
    q_norm = (q or "").strip()
    if q_norm:
        rows = [r for r in rows if str(r.get("Number", "")).startswith(q_norm)]
    innehav_norm = (innehav or "").strip().lower()
    if innehav_norm:
        rows = [r for r in rows if innehav_norm in str(r.get("Innehav", "")).lower()]
    if sida_key:
        wanted = "Köp" if sida_key == "kop" else "Sälj"
        rows = [r for r in rows if r.get("Köp/Sälj") == wanted]
    return rows


@app.get("/ombalansering", response_class=HTMLResponse)
def ombalansering(request: Request, modul: str = "", q: str = "", innehav: str = "", sida: str = ""):
    mandat = _load_sheet("Mandat")
    detaljerat = _load_sheet("Detaljerat")
    taggar_df = _load_sheet("Taggar")
    flags_df = _load_mandat_flags()
    dyn_df = _load_mandat_dyn()
    taggar_map = {}
    currency_map = {}
    if "Short Name" in taggar_df.columns:
        for _, row in taggar_df.iterrows():
            key = _normalize_key(row.get("Short Name", ""))
            if not key:
                continue
            taggar_map[key] = row.to_dict()
            kurs = pd.to_numeric(row.get("Kurs", None), errors="coerce")
            if pd.notna(kurs):
                currency_map[key] = float(kurs)
    modul_key = modul.strip().lower()
    modul_map = {
        "core-sverige": ("CS", "Core Sverige"),
        "core-varlden": ("CV", "Core Världen"),
        "edge": ("Ed", "Edge"),
        "alternativa": ("Alt", "Alternativa"),
    }
    selected = modul_map.get(modul_key)
    rows = []
    # Merge flags and dynamic overrides into mandat (shared setup for all modules)
    if not flags_df.empty and "number" in flags_df.columns:
        number_col = "Number" if "Number" in mandat.columns else "Nummer"
        flags_merge = flags_df.rename(
            columns={
                "number": number_col,
                "dynamisk": "dynamisk",
                "coresv": "coresv",
                "coreva": "corevä",
                "edge": "edge",
                "alts": "alts",
            }
        )
        flags_merge[number_col] = flags_merge[number_col].astype(str).str.strip()
        mandat[number_col] = mandat[number_col].astype(str).str.strip()
        mandat = mandat.merge(flags_merge, on=number_col, how="left", suffixes=("", "_flag"))
        for flag_col, base_col in [
            ("dynamisk_flag", "dynamisk"),
            ("coresv_flag", "coresv"),
            ("corevä_flag", "corevä"),
            ("edge_flag", "edge"),
            ("alts_flag", "alts"),
        ]:
            if flag_col in mandat.columns:
                if base_col in mandat.columns:
                    mandat[base_col] = mandat[flag_col].fillna(mandat[base_col])
                else:
                    mandat[base_col] = mandat[flag_col]
                mandat.drop(columns=[flag_col], inplace=True)
    if not dyn_df.empty and "number" in dyn_df.columns:
        number_col = "Number" if "Number" in mandat.columns else "Nummer"
        dyn_merge = dyn_df.rename(columns={"number": number_col})
        dyn_merge[number_col] = dyn_merge[number_col].astype(str).str.strip()
        mandat[number_col] = mandat[number_col].astype(str).str.strip()
        mandat = mandat.merge(dyn_merge, on=number_col, how="left", suffixes=("", "_dyn"))
        for dcol in ["dynCS", "dynCV", "dynEd", "dynAlt"]:
            dcol_dyn = f"{dcol}_dyn"
            if dcol_dyn in mandat.columns:
                if dcol in mandat.columns:
                    mandat[dcol] = mandat[dcol_dyn].fillna(mandat[dcol])
                else:
                    mandat[dcol] = mandat[dcol_dyn].fillna(0)
                mandat.drop(columns=[dcol_dyn], inplace=True)
    for col_name in ["dynamisk", "dynCS", "dynCV", "dynEd", "dynAlt"]:
        if col_name not in mandat.columns:
            mandat[col_name] = 0

    dyn_col_map = {"CS": "dynCS", "CV": "dynCV", "Ed": "dynEd", "Alt": "dynAlt"}

    # Pre-compute modul classification and totals once (shared across all modules)
    modul_series = None
    totals_by_number = {}
    if "Short Name" in detaljerat.columns:
        modul_series = detaljerat["Short Name"].apply(
            lambda s: taggar_map.get(_normalize_key(s), {}).get("Modul", "")
        ).astype(str).str.strip().str.lower().replace({"": "övrigt", "nan": "övrigt"})
        full_counts = pd.to_numeric(detaljerat.get("Available Count", 0), errors="coerce")
        full_prices = pd.to_numeric(detaljerat.get("Price", 0), errors="coerce")
        full_base = full_counts * full_prices
        full_base = full_base.where(modul_series != "fixed income", full_base / 100)
        if "Currency" in detaljerat.columns:
            full_rates = detaljerat["Currency"].apply(
                lambda c: currency_map.get(_normalize_key(c), 1.0)
            )
            full_base = full_base * pd.to_numeric(full_rates, errors="coerce").fillna(1.0)
        total_numbers = detaljerat["Number"].apply(_normalize_number_value)
        totals_by_number = (
            pd.DataFrame({"Number": total_numbers, "Value": full_base})
            .groupby("Number")["Value"]
            .sum()
            .to_dict()
        )

    # Process one module (if selected) or all modules
    modules_to_process = [selected] if selected else list(modul_map.values())
    show_modul_col = not bool(selected)

    for mod_col, mod_label in modules_to_process:
        eff_col = dyn_col_map.get(mod_col, mod_col)
        mandat["__model_value"] = pd.to_numeric(mandat[mod_col], errors="coerce").fillna(0)
        dyn_vals = pd.to_numeric(mandat[eff_col], errors="coerce").fillna(0)
        mandat["__model_value"] = mandat["__model_value"].where(mandat["dynamisk"] != 1, dyn_vals)
        subset = mandat[mandat["__model_value"].notna() & (mandat["__model_value"] > 0)]

        if "Short Name" not in detaljerat.columns or modul_series is None:
            continue

        modul_match = modul_series == mod_label.lower()
        detail_subset = detaljerat[modul_match].copy()
        name_col = "Instrument Name" if "Instrument Name" in detail_subset.columns else "Short Name"
        detail_subset["Number"] = detail_subset["Number"].apply(_normalize_number_value)
        counts = pd.to_numeric(detail_subset.get("Available Count", 0), errors="coerce")
        prices = pd.to_numeric(detail_subset.get("Price", 0), errors="coerce")
        base_value = counts * prices
        base_value = base_value.where(modul_series[modul_match] != "fixed income", base_value / 100)
        if "Currency" in detail_subset.columns:
            rates = detail_subset["Currency"].apply(
                lambda c: currency_map.get(_normalize_key(c), 1.0)
            )
            base_value = base_value * pd.to_numeric(rates, errors="coerce").fillna(1.0)
        detail_subset["Värde (sek)"] = base_value

        mandate_map = (
            subset.set_index(subset["Number"].apply(_normalize_number_value))[
                ["Kund", "Mandat", "__model_value"]
            ]
            .to_dict(orient="index")
        )
        model_weight_by_holding = _model_weights_for_modul(mod_label, taggar_df)

        holding_display_map = {}
        holding_norm_list = []
        kurs_sek_by_holding: dict[str, float | None] = {}
        if "Short Name" in taggar_df.columns:
            taggar_modul = (
                taggar_df[taggar_df["Modul"].astype(str).str.strip().str.lower() == mod_label.lower()]
                if "Modul" in taggar_df.columns
                else taggar_df
            )
            for short in taggar_modul["Short Name"].dropna().astype(str).str.strip():
                norm = _normalize_holding_name(short)
                if norm not in holding_display_map:
                    holding_display_map[norm] = short
                    holding_norm_list.append(norm)
            kurs_col_exists = "Kurs" in taggar_modul.columns
            fx_col_exists = "FX" in taggar_modul.columns
            for _, trow in taggar_modul.iterrows():
                short = str(trow.get("Short Name", "")).strip()
                norm = _normalize_holding_name(short)
                kurs = _to_float(trow.get("Kurs")) if kurs_col_exists else None
                if kurs is not None:
                    fx = str(trow.get("FX", "")).strip() if fx_col_exists else ""
                    if fx and fx.upper() not in {"", "SEK"}:
                        fx_rate = currency_map.get(_normalize_key(fx), 1.0)
                        kurs = kurs * fx_rate
                    kurs_sek_by_holding[norm] = kurs

        value_by_key = {}
        antal_by_key = {}
        for _, drow in detail_subset.iterrows():
            number = _normalize_number_value(drow.get("Number", ""))
            holding = _normalize_holding_name(
                drow.get("Short Name", "") if "Short Name" in detail_subset.columns else drow.get(name_col, "")
            )
            key = (number, holding)
            value_by_key[key] = (value_by_key.get(key, 0) or 0) + (drow.get("Värde (sek)", 0) or 0)
            antal_by_key[key] = (antal_by_key.get(key, 0) or 0) + (_to_float(drow.get("Available Count", 0)) or 0)

        for number, info in mandate_map.items():
            model_value = _to_float(info.get("__model_value", 0)) or 0
            holdings_total = totals_by_number.get(number, 0) or 0
            for holding_norm in holding_norm_list:
                holding_value = value_by_key.get((number, holding_norm), 0)
                weight = model_weight_by_holding.get(holding_norm, 0)
                position_value = holdings_total * model_value * weight if holdings_total and model_value > 0 else 0
                vs_val = holding_value - position_value
                kurs_val = kurs_sek_by_holding.get(holding_norm)
                if pd.notna(vs_val) and kurs_val is not None and pd.notna(kurs_val) and kurs_val != 0:
                    antal_rebal = int(abs(vs_val) / kurs_val + 0.5)
                else:
                    antal_rebal = None
                rows.append(
                    {
                        "Number": number,
                        "Kund": info.get("Kund", ""),
                        "Köp/Sälj": "Köp" if vs_val < 0 else "Sälj",
                        "Modul": mod_label,
                        "Innehav": holding_display_map.get(holding_norm, holding_norm),
                        "Kurs": kurs_val,
                        "Antal": antal_rebal,
                        "Värde (sek)": holding_value,
                        "Modell": position_value,
                        "vs modell": vs_val,
                    }
                )
    rows = [
        r
        for r in rows
        if abs(_to_float(r.get("vs modell", 0)) or 0) >= OMBALANSERING_CUTOFF_SEK
    ]
    innehav_options = sorted({str(r.get("Innehav", "")) for r in rows if r.get("Innehav")}, key=str.lower)
    sida_key = _normalize_ombalansering_sida(sida)
    rows = _filter_ombalansering_rows(rows, q, innehav, sida_key)
    rows.sort(key=lambda r: int(r["Number"]) if str(r.get("Number", "")).isdigit() else float("inf"))

    def ombal_qs(**overrides) -> str:
        params = {"modul": modul_key, "q": q.strip(), "innehav": innehav.strip(), "sida": sida_key}
        params.update(overrides)
        clean = {k: v for k, v in params.items() if v}
        return ("?" + urlencode(clean)) if clean else ""

    if show_modul_col:
        columns = ["Number", "Kund", "Köp/Sälj", "Innehav", "Antal", "Kurs", "vs modell", "Modul"]
    else:
        columns = ["Number", "Kund", "Köp/Sälj", "Innehav", "Antal", "Kurs", "vs modell"]
    return templates.TemplateResponse(

        request=request,

        name="ombalansering.html",

        context={
            "request": request,
            "columns": columns,
            "rows": rows,
            "q": q,
            "innehav": innehav,
            "innehav_options": innehav_options,
            "sida": sida_key,
            "ombal_qs": ombal_qs,
            "selected_modul": modul_key,
            "selected_label": selected[1] if selected else "",
            "format_cell": format_cell,
        },
    )


@app.get("/ombalansering/export")
def ombalansering_export(modul: str = "", q: str = "", innehav: str = "", sida: str = ""):
    mandat = _load_sheet("Mandat")
    detaljerat = _load_sheet("Detaljerat")
    taggar_df = _load_sheet("Taggar")
    flags_df = _load_mandat_flags()
    dyn_df = _load_mandat_dyn()
    taggar_map = {}
    currency_map = {}
    if "Short Name" in taggar_df.columns:
        for _, row in taggar_df.iterrows():
            key = _normalize_key(row.get("Short Name", ""))
            if not key:
                continue
            taggar_map[key] = row.to_dict()
            kurs = pd.to_numeric(row.get("Kurs", None), errors="coerce")
            if pd.notna(kurs):
                currency_map[key] = float(kurs)
    modul_key = modul.strip().lower()
    modul_map = {
        "core-sverige": ("CS", "Core Sverige"),
        "core-varlden": ("CV", "Core Världen"),
        "edge": ("Ed", "Edge"),
        "alternativa": ("Alt", "Alternativa"),
    }
    selected = modul_map.get(modul_key)
    rows = []
    if not flags_df.empty and "number" in flags_df.columns:
        number_col = "Number" if "Number" in mandat.columns else "Nummer"
        flags_merge = flags_df.rename(columns={"number": number_col, "dynamisk": "dynamisk", "coresv": "coresv", "coreva": "corevä", "edge": "edge", "alts": "alts"})
        flags_merge[number_col] = flags_merge[number_col].astype(str).str.strip()
        mandat[number_col] = mandat[number_col].astype(str).str.strip()
        mandat = mandat.merge(flags_merge, on=number_col, how="left", suffixes=("", "_flag"))
        for flag_col, base_col in [("dynamisk_flag", "dynamisk"), ("coresv_flag", "coresv"), ("corevä_flag", "corevä"), ("edge_flag", "edge"), ("alts_flag", "alts")]:
            if flag_col in mandat.columns:
                mandat[base_col] = mandat[flag_col].fillna(mandat[base_col]) if base_col in mandat.columns else mandat[flag_col]
                mandat.drop(columns=[flag_col], inplace=True)
    if not dyn_df.empty and "number" in dyn_df.columns:
        number_col = "Number" if "Number" in mandat.columns else "Nummer"
        dyn_merge = dyn_df.rename(columns={"number": number_col})
        dyn_merge[number_col] = dyn_merge[number_col].astype(str).str.strip()
        mandat[number_col] = mandat[number_col].astype(str).str.strip()
        mandat = mandat.merge(dyn_merge, on=number_col, how="left", suffixes=("", "_dyn"))
        for dcol in ["dynCS", "dynCV", "dynEd", "dynAlt"]:
            dcol_dyn = f"{dcol}_dyn"
            if dcol_dyn in mandat.columns:
                mandat[dcol] = mandat[dcol_dyn].fillna(mandat[dcol]) if dcol in mandat.columns else mandat[dcol_dyn].fillna(0)
                mandat.drop(columns=[dcol_dyn], inplace=True)
    for col_name in ["dynamisk", "dynCS", "dynCV", "dynEd", "dynAlt"]:
        if col_name not in mandat.columns:
            mandat[col_name] = 0

    dyn_col_map = {"CS": "dynCS", "CV": "dynCV", "Ed": "dynEd", "Alt": "dynAlt"}
    modul_series = None
    totals_by_number = {}
    kassa_by_number = {}
    if "Short Name" in detaljerat.columns:
        modul_series = detaljerat["Short Name"].apply(
            lambda s: taggar_map.get(_normalize_key(s), {}).get("Modul", "")
        ).astype(str).str.strip().str.lower().replace({"": "övrigt", "nan": "övrigt"})
        full_counts = pd.to_numeric(detaljerat.get("Available Count", 0), errors="coerce")
        full_prices = pd.to_numeric(detaljerat.get("Price", 0), errors="coerce")
        full_base = full_counts * full_prices
        full_base = full_base.where(modul_series != "fixed income", full_base / 100)
        if "Currency" in detaljerat.columns:
            full_rates = detaljerat["Currency"].apply(lambda c: currency_map.get(_normalize_key(c), 1.0))
            full_base = full_base * pd.to_numeric(full_rates, errors="coerce").fillna(1.0)
        total_numbers = detaljerat["Number"].apply(_normalize_number_value)
        totals_by_number = pd.DataFrame({"Number": total_numbers, "Value": full_base}).groupby("Number")["Value"].sum().to_dict()
        tillgang = detaljerat["Short Name"].apply(
            lambda s: taggar_map.get(_normalize_key(s), {}).get("Tillgångsslag", "")
        ).astype(str).str.strip()
        kassa_by_number = (
            pd.DataFrame({"Number": total_numbers, "Value": full_base, "Tillgang": tillgang})
            .loc[lambda d: d["Tillgang"].str.lower() == "valuta"]
            .groupby("Number")["Value"]
            .sum()
            .to_dict()
        )

    modules_to_process = [selected] if selected else list(modul_map.values())
    show_modul_col = not bool(selected)

    for mod_col, mod_label in modules_to_process:
        eff_col = dyn_col_map.get(mod_col, mod_col)
        mandat["__model_value"] = pd.to_numeric(mandat[mod_col], errors="coerce").fillna(0)
        dyn_vals = pd.to_numeric(mandat[eff_col], errors="coerce").fillna(0)
        mandat["__model_value"] = mandat["__model_value"].where(mandat["dynamisk"] != 1, dyn_vals)
        subset = mandat[mandat["__model_value"].notna() & (mandat["__model_value"] > 0)]
        if "Short Name" not in detaljerat.columns or modul_series is None:
            continue
        modul_match = modul_series == mod_label.lower()
        detail_subset = detaljerat[modul_match].copy()
        name_col = "Instrument Name" if "Instrument Name" in detail_subset.columns else "Short Name"
        detail_subset["Number"] = detail_subset["Number"].apply(_normalize_number_value)
        counts = pd.to_numeric(detail_subset.get("Available Count", 0), errors="coerce")
        prices = pd.to_numeric(detail_subset.get("Price", 0), errors="coerce")
        base_value = counts * prices
        base_value = base_value.where(modul_series[modul_match] != "fixed income", base_value / 100)
        if "Currency" in detail_subset.columns:
            rates = detail_subset["Currency"].apply(lambda c: currency_map.get(_normalize_key(c), 1.0))
            base_value = base_value * pd.to_numeric(rates, errors="coerce").fillna(1.0)
        detail_subset["Värde (sek)"] = base_value
        mandate_cols = ["Kund", "Mandat", "__model_value"]
        if "Förvaltningsnotering" in subset.columns:
            mandate_cols.append("Förvaltningsnotering")
        mandate_map = (
            subset.set_index(subset["Number"].apply(_normalize_number_value))[mandate_cols]
            .to_dict(orient="index")
        )
        model_weight_by_holding = _model_weights_for_modul(mod_label, taggar_df)
        holding_display_map = {}
        holding_norm_list = []
        kurs_sek_by_holding: dict[str, float | None] = {}
        if "Short Name" in taggar_df.columns:
            taggar_modul = (
                taggar_df[taggar_df["Modul"].astype(str).str.strip().str.lower() == mod_label.lower()]
                if "Modul" in taggar_df.columns else taggar_df
            )
            for short in taggar_modul["Short Name"].dropna().astype(str).str.strip():
                norm = _normalize_holding_name(short)
                if norm not in holding_display_map:
                    holding_display_map[norm] = short
                    holding_norm_list.append(norm)
            kurs_col_exists = "Kurs" in taggar_modul.columns
            fx_col_exists = "FX" in taggar_modul.columns
            for _, trow in taggar_modul.iterrows():
                short = str(trow.get("Short Name", "")).strip()
                norm = _normalize_holding_name(short)
                kurs = _to_float(trow.get("Kurs")) if kurs_col_exists else None
                if kurs is not None:
                    fx = str(trow.get("FX", "")).strip() if fx_col_exists else ""
                    if fx and fx.upper() not in {"", "SEK"}:
                        kurs = kurs * currency_map.get(_normalize_key(fx), 1.0)
                    kurs_sek_by_holding[norm] = kurs
        value_by_key = {}
        for _, drow in detail_subset.iterrows():
            number = _normalize_number_value(drow.get("Number", ""))
            holding = _normalize_holding_name(drow.get("Short Name", "") if "Short Name" in detail_subset.columns else drow.get(name_col, ""))
            key = (number, holding)
            value_by_key[key] = (value_by_key.get(key, 0) or 0) + (drow.get("Värde (sek)", 0) or 0)
        for number, info in mandate_map.items():
            model_value = _to_float(info.get("__model_value", 0)) or 0
            holdings_total = totals_by_number.get(number, 0) or 0
            for holding_norm in holding_norm_list:
                holding_value = value_by_key.get((number, holding_norm), 0)
                weight = model_weight_by_holding.get(holding_norm, 0)
                position_value = holdings_total * model_value * weight if holdings_total and model_value > 0 else 0
                vs_val = holding_value - position_value
                kurs_val = kurs_sek_by_holding.get(holding_norm)
                antal_rebal = (
                    int(abs(vs_val) / kurs_val + 0.5)
                    if pd.notna(vs_val) and kurs_val is not None and pd.notna(kurs_val) and kurs_val != 0
                    else None
                )
                rows.append({
                    "Number": number,
                    "Kund": info.get("Kund", ""),
                    "Köp/Sälj": "Köp" if vs_val < 0 else "Sälj",
                    "Modul": mod_label,
                    "Innehav": holding_display_map.get(holding_norm, holding_norm),
                    "Antal": antal_rebal,
                    "Kurs": kurs_val,
                    "Värde (sek)": holding_value,
                    "Modell": position_value,
                    "vs modell": vs_val,
                    "Cash balance": kassa_by_number.get(number, 0),
                    "Förvaltningskommentar": info.get("Förvaltningsnotering", ""),
                })

    rows = [r for r in rows if abs(_to_float(r.get("vs modell", 0)) or 0) >= OMBALANSERING_CUTOFF_SEK]
    rows = _filter_ombalansering_rows(rows, q, innehav, _normalize_ombalansering_sida(sida))
    rows.sort(key=lambda r: int(r["Number"]) if str(r.get("Number", "")).isdigit() else float("inf"))
    columns = ["Number", "Kund", "Köp/Sälj", "Innehav", "Antal", "Kurs"]
    if show_modul_col:
        columns.append("Modul")
    columns += ["vs modell", "Cash balance", "Förvaltningskommentar"]
    filename = "ombalansering.xlsx" if selected else "ombalansering_alla.xlsx"
    df = pd.DataFrame(rows, columns=columns).rename(columns={"Cash balance": "Cash"})
    df["Number"] = pd.to_numeric(df["Number"], errors="coerce").astype("Int64")
    output = BytesIO()
    df.to_excel(output, index=False, sheet_name="Ombalansering")
    output.seek(0)
    headers = {"Content-Disposition": f"attachment; filename={filename}"}
    return StreamingResponse(
        output,
        media_type="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        headers=headers,
    )


@app.get("/modulforandring", response_class=HTMLResponse)
def modulforandring(request: Request, modul: str = "", q: str = ""):
    mandat = _load_sheet("Mandat")
    detaljerat = _load_sheet("Detaljerat")
    taggar_df = _load_sheet("Taggar")
    flags_df = _load_mandat_flags()
    dyn_df = _load_mandat_dyn()
    taggar_map = {}
    currency_map = {}
    if "Short Name" in taggar_df.columns:
        for _, row in taggar_df.iterrows():
            key = _normalize_key(row.get("Short Name", ""))
            if not key:
                continue
            taggar_map[key] = row.to_dict()
            kurs = pd.to_numeric(row.get("Kurs", None), errors="coerce")
            if pd.notna(kurs):
                currency_map[key] = float(kurs)

    mandat_number_col = "Number" if "Number" in mandat.columns else "Nummer"
    mandat_kund_by_number = {}
    if mandat_number_col in mandat.columns:
        mandat_number_series = mandat[mandat_number_col].astype(str).str.strip()
        mandat[mandat_number_col] = mandat_number_series
        if "Kund" in mandat.columns:
            mandat_kund_by_number = dict(zip(mandat_number_series, mandat["Kund"].fillna("")))

    modul_key = modul.strip().lower()
    modul_map = {
        "core-sverige": ("CS", "Core Sverige"),
        "core-varlden": ("CV", "Core Världen"),
        "edge": ("Ed", "Edge"),
        "alternativa": ("Alt", "Alternativa"),
    }
    selected = modul_map.get(modul_key)
    rows = []
    columns = ["Number", "Kund", "Förvaltningsnotering", "Modul", "Kassa", "Position"]
    position_sum = 0
    antal_sum = 0
    q_value = q.strip()
    if q_value:
        search_key = _normalize_key(q_value)
        short_name_series = detaljerat.get("Short Name", pd.Series(dtype="object")).fillna("").astype(str)
        normalized_short_names = short_name_series.apply(_normalize_key)
        exact_mask = normalized_short_names == search_key
        search_mask = exact_mask if exact_mask.any() else normalized_short_names.str.contains(search_key, na=False)
        search_results = detaljerat.loc[search_mask].copy()
        if not search_results.empty:
            search_results["Number"] = search_results.get("Number", "").fillna("").astype(str).str.strip()
            search_results = search_results[search_results["Number"].isin(mandat_kund_by_number.keys())]
            search_results["Antal"] = pd.to_numeric(search_results.get("Available Count", 0), errors="coerce")
            search_results = search_results[search_results["Antal"].fillna(0) != 0]
            search_results["Short Name"] = search_results.get("Short Name", "").fillna("")
            search_results = (
                search_results.groupby(["Number", "Short Name"], as_index=False)["Antal"].sum()
            )
            search_results["Kund"] = search_results["Number"].map(mandat_kund_by_number).fillna("")
            search_results["__number_sort"] = pd.to_numeric(search_results["Number"], errors="coerce")
            search_results = search_results.sort_values(
                by="__number_sort",
                ascending=True,
                kind="stable",
            ).drop(columns="__number_sort")
            rows = [
                {
                    "Number": row.get("Number", ""),
                    "Kund": row.get("Kund", ""),
                    "Short Name": row.get("Short Name", ""),
                    "Antal": row.get("Antal", ""),
                }
                for _, row in search_results.iterrows()
            ]
            antal_sum = sum(_to_float(r.get("Antal", 0)) or 0 for r in rows)
        columns = ["Number", "Kund", "Short Name", "Antal"]
    elif selected:
        col, label = selected
        if not flags_df.empty and "number" in flags_df.columns:
            number_col = "Number" if "Number" in mandat.columns else "Nummer"
            flags_merge = flags_df.rename(
                columns={
                    "number": number_col,
                    "dynamisk": "dynamisk",
                    "coresv": "coresv",
                    "coreva": "corevä",
                    "edge": "edge",
                    "alts": "alts",
                }
            )
            flags_merge[number_col] = flags_merge[number_col].astype(str).str.strip()
            mandat[number_col] = mandat[number_col].astype(str).str.strip()
            mandat = mandat.merge(flags_merge, on=number_col, how="left", suffixes=("", "_flag"))
            for flag_col, base_col in [
                ("dynamisk_flag", "dynamisk"),
                ("coresv_flag", "coresv"),
                ("corevä_flag", "corevä"),
                ("edge_flag", "edge"),
                ("alts_flag", "alts"),
            ]:
                if flag_col in mandat.columns:
                    if base_col in mandat.columns:
                        mandat[base_col] = mandat[flag_col].fillna(mandat[base_col])
                    else:
                        mandat[base_col] = mandat[flag_col]
                    mandat.drop(columns=[flag_col], inplace=True)
        if not dyn_df.empty and "number" in dyn_df.columns:
            number_col = "Number" if "Number" in mandat.columns else "Nummer"
            dyn_merge = dyn_df.rename(columns={"number": number_col})
            dyn_merge[number_col] = dyn_merge[number_col].astype(str).str.strip()
            mandat[number_col] = mandat[number_col].astype(str).str.strip()
            mandat = mandat.merge(dyn_merge, on=number_col, how="left", suffixes=("", "_dyn"))
            for dcol in ["dynCS", "dynCV", "dynEd", "dynAlt"]:
                dcol_dyn = f"{dcol}_dyn"
                if dcol_dyn in mandat.columns:
                    if dcol in mandat.columns:
                        mandat[dcol] = mandat[dcol_dyn].fillna(mandat[dcol])
                    else:
                        mandat[dcol] = mandat[dcol_dyn].fillna(0)
                    mandat.drop(columns=[dcol_dyn], inplace=True)
        for col_name in ["dynamisk", "dynCS", "dynCV", "dynEd", "dynAlt"]:
            if col_name not in mandat.columns:
                mandat[col_name] = 0

        dyn_col_map = {"CS": "dynCS", "CV": "dynCV", "Ed": "dynEd", "Alt": "dynAlt"}
        eff_col = dyn_col_map.get(col, col)
        mandat["__model_value"] = pd.to_numeric(mandat[col], errors="coerce").fillna(0)
        dyn_vals = pd.to_numeric(mandat[eff_col], errors="coerce").fillna(0)
        mandat["__model_value"] = mandat["__model_value"].where(mandat["dynamisk"] != 1, dyn_vals)
        subset = mandat[mandat["__model_value"].notna() & (mandat["__model_value"] > 0)]

        # model count for module (from Taggar)
        modul_counts = (
            taggar_df["Modul"]
            .dropna()
            .astype(str)
            .str.strip()
            .str.lower()
            .value_counts()
            .to_dict()
        )
        model_count = modul_counts.get(label.lower(), 0)

        # totals per portfolio (holdings total + kassa)
        totals_by_number = {}
        kassa_by_number = {}
        if "Short Name" in detaljerat.columns:
            full_counts = pd.to_numeric(detaljerat.get("Available Count", 0), errors="coerce")
            full_prices = pd.to_numeric(detaljerat.get("Price", 0), errors="coerce")
            full_base = full_counts * full_prices
            full_modul = detaljerat["Short Name"].apply(
                lambda s: taggar_map.get(_normalize_key(s), {}).get("Modul", "")
            ).astype(str).str.strip().str.lower().replace({"": "övrigt", "nan": "övrigt"})
            full_base = full_base.where(full_modul != "fixed income", full_base / 100)
            if "Currency" in detaljerat.columns:
                full_rates = detaljerat["Currency"].apply(
                    lambda c: currency_map.get(_normalize_key(c), 1.0)
                )
                full_base = full_base * pd.to_numeric(full_rates, errors="coerce").fillna(1.0)

            total_numbers = detaljerat["Number"].astype(str).str.strip()
            totals_by_number = (
                pd.DataFrame({"Number": total_numbers, "Value": full_base})
                .groupby("Number")["Value"]
                .sum()
                .to_dict()
            )

            tillgang = detaljerat["Short Name"].apply(
                lambda s: taggar_map.get(_normalize_key(s), {}).get("Tillgångsslag", "")
            ).astype(str).str.strip()
            if "Instrument Type" in detaljerat.columns:
                fallback = (
                    detaljerat["Instrument Type"]
                    .astype(str)
                    .str.strip()
                    .str.lower()
                    .map({"share": "Aktier", "bond": "Ränta", "fund": "Aktier", "etf": "Aktier"})
                    .fillna("")
                )
                tillgang = tillgang.where(tillgang != "", fallback)
            kassa_by_number = (
                pd.DataFrame({"Number": total_numbers, "Value": full_base, "Tillgang": tillgang})
                .loc[lambda d: d["Tillgang"].str.lower() == "valuta"]
                .groupby("Number")["Value"]
                .sum()
                .to_dict()
            )

        for _, row in subset.iterrows():
            number = str(row.get("Number", row.get("Nummer", ""))).strip()
            model_value = _to_float(row.get("__model_value", 0)) or 0
            holdings_total = totals_by_number.get(number, 0) or 0
            position_value = (
                holdings_total * model_value / model_count
                if holdings_total and model_value > 0 and model_count
                else 0
            )
            rows.append(
                {
                    "Number": number,
                    "Kund": row.get("Kund", ""),
                    "Förvaltningsnotering": row.get("Förvaltningsnotering", ""),
                    "Modul": label,
                    "Kassa": kassa_by_number.get(number, 0),
                    "Position": position_value,
                }
            )
        position_sum = sum(_to_float(r.get("Position", 0)) or 0 for r in rows)

    return templates.TemplateResponse(


        request=request,


        name="modulforandring.html",


        context={
            "request": request,
            "selected_modul": modul_key,
            "selected_label": selected[1] if selected else "",
            "columns": columns,
            "rows": rows,
            "format_cell": format_cell,
            "position_sum": position_sum,
            "antal_sum": antal_sum,
            "q": q,
            "search_mode": bool(q_value),
        },
    )


@app.get("/mandat", response_class=HTMLResponse)
def mandat_page(request: Request, q: str = "", sort_by: str = "", compliance: str = ""):
    number = q.strip()
    df = _load_sheet("Mandat")
    if not df.empty:
        df = _ensure_mandat_schema(df, persist=True)
    number_col = "Number" if "Number" in df.columns else "Nummer"
    for col in FLAG_COLUMNS:
        if col not in df.columns:
            df[col] = 0
    for col in MANDAT_BOOL_COLUMNS:
        if col not in df.columns:
            df[col] = 0
    bool_cols = ["RG7>25", "20%", "Akt>75", "Akt>25", "Alt>50", "Rä != 0", "Alt!= 0", "Placeringsriktlinjer"]
    falsy_values = {"", "0", "false", "False", "FALSE", "nan", "NaN", None}
    for col in bool_cols:
        if col in df.columns:
            def _to_bool_int(v):
                if pd.isna(v):
                    return 0
                text = str(v).strip()
                if text in falsy_values:
                    return 0
                try:
                    num = float(text)
                    return 0 if num == 0 else 1
                except (TypeError, ValueError):
                    return 1
            df[col] = df[col].apply(_to_bool_int)
    for col in ["dynCS", "dynCV", "dynEd", "dynAlt"]:
        if col not in df.columns:
            df[col] = 0
    strategi_vals = {}
    try:
        strategi_df = _load_strategi()
        if not strategi_df.empty:
            strategi_row = strategi_df.iloc[0].where(pd.notna(strategi_df.iloc[0]), "")
            strategi_vals = {
                "coresv": _to_float(strategi_row.get("Core Sverige", 0)) or 0,
                "corevä": _to_float(strategi_row.get("Core Världen", 0)) or 0,
                "edge": _to_float(strategi_row.get("Edge", 0)) or 0,
                "alts": _to_float(strategi_row.get("Alternativa", 0)) or 0,
            }
    except Exception:
        strategi_vals = {}
    flags_df = _load_mandat_flags()
    if not flags_df.empty and number_col in df.columns and "number" in flags_df.columns:
        flags_df = flags_df.rename(
            columns={
                "number": number_col,
                "dynamisk": "dynamisk",
                "coresv": "coresv",
                "coreva": "corevä",
                "edge": "edge",
                "alts": "alts",
            }
        )
        flags_df[number_col] = flags_df[number_col].astype(str).str.strip()
        df[number_col] = df[number_col].astype(str).str.strip()
        df = df.merge(flags_df, on=number_col, how="left", suffixes=("", "_flag"))
        for col in FLAG_COLUMNS:
            flag_col = f"{col}_flag"
            if flag_col in df.columns:
                df[col] = df[flag_col].fillna(df[col])
                df.drop(columns=[flag_col], inplace=True)
        for col in FLAG_COLUMNS:
            df[col] = pd.to_numeric(df[col], errors="coerce").fillna(0).astype(int)
    dyn_df = _load_mandat_dyn()
    if not dyn_df.empty and number_col in df.columns and "number" in dyn_df.columns:
        dyn_df = dyn_df.rename(columns={"number": number_col})
        dyn_df[number_col] = dyn_df[number_col].astype(str).str.strip()
        df[number_col] = df[number_col].astype(str).str.strip()
        df = df.merge(dyn_df, on=number_col, how="left", suffixes=("", "_dyn"))
        for col in ["dynCS", "dynCV", "dynEd", "dynAlt"]:
            dyn_col = f"{col}_dyn"
            if dyn_col in df.columns:
                df[col] = df[dyn_col].fillna(df[col])
                df.drop(columns=[dyn_col], inplace=True)
    if "dynamisk" in df.columns:
        for col in ["FI", "CS", "CV", "Ed", "Alt", "Övr"]:
            if col not in df.columns:
                df[col] = 0
        dyn_rows = []
        if number_col in df.columns:
            for _, row in df.iterrows():
                number_val = str(row.get(number_col, "")).strip()
                if not number_val:
                    continue
                weights = _compute_dyn_weights(row.to_dict(), strategi_vals)
                df.loc[row.name, "dynCS"] = weights["dynCS"]
                df.loc[row.name, "dynCV"] = weights["dynCV"]
                df.loc[row.name, "dynEd"] = weights["dynEd"]
                df.loc[row.name, "dynAlt"] = weights["dynAlt"]
                dyn_rows.append({"number": number_val, **weights})
        _save_mandat_dyn(dyn_rows)
    number_suggestions = []
    if number_col in df.columns:
        number_suggestions = (
            df[number_col]
            .dropna()
            .astype(str)
            .str.strip()
            .unique()
            .tolist()
        )
        number_suggestions = sorted(
            number_suggestions,
            key=lambda v: (float(v) if str(v).replace(".", "", 1).isdigit() else float("inf"), str(v)),
        )
    if number and number_col in df.columns:
        df = df[df[number_col].astype(str).str.strip() == number]
    df = df.where(pd.notna(df), "")
    preferred = [
        number_col,
        "Kund",
        "Mandat",
        "Rådgivare",
        "Mandatnotering",
        "Förvaltningsnotering",
        "FI-notering",
        "dynamisk",
        "coresv",
        "corevä",
        "edge",
        "alts",
    ]
    mid_after_fi_notering = ["FI", "CS", "CV", "Ed", "Alt", "Övr"]
    move_right = [
        "Godkännande",
        "Placeringsriktlinjer",
        "RG7>25",
        "20%",
        "Akt>75",
        "Akt>25",
        "Alt>50",
        "Rä != 0",
        "Alt!= 0",
    ]
    existing = [c for c in preferred if c in df.columns]
    mid_existing = [c for c in mid_after_fi_notering if c in df.columns]
    remaining = [c for c in df.columns if c not in existing and c not in mid_after_fi_notering and c not in move_right]
    move_right_existing = [c for c in move_right if c in df.columns]
    columns = existing + mid_existing + remaining + move_right_existing
    columns = [c for c in columns if c not in {"dynCS", "dynCV", "dynEd", "dynAlt"}]
    if sort_by == "number" and number_col in df.columns:
        df = df.sort_values(by=number_col, key=lambda s: pd.to_numeric(s, errors="coerce"))
    elif sort_by == "fi" and "FI" in df.columns:
        df = df.sort_values(by="FI", ascending=False, key=lambda s: pd.to_numeric(s, errors="coerce"))

    rows = df.to_dict(orient="records")
    for row in rows:
        row["_row_key"] = _normalize_number_value(row.get(number_col, ""))

    compliance_rows = _build_compliance_rows(rows, number_col) if compliance else []
    rg567_total = _compute_rg567_book_total() if compliance else None

    return templates.TemplateResponse(


        request=request,


        name="mandat.html",


        context={
            "request": request,
            "q": q,
            "columns": columns,
            "rows": rows,
            "format_cell": format_cell,
            "number_suggestions": number_suggestions,
            "sort_by": sort_by,
            "compliance": bool(compliance),
            "compliance_rows": compliance_rows,
            "rg567_total": rg567_total,
        },
    )


@app.get("/dashboard", response_class=HTMLResponse)
def model_dashboard(request: Request):
    model_specs = [
        {
            "title": "Core Sverige",
            "path": "/core-sverige",
            "actions_tables": ["coresvactions", "CoreSvActions"],
            "data_tables": ["coresvdata", "CoreSvData"],
            "model_col": "CoreSverige",
            "index_cols": ["OMXS30", "OMXSPI"],
        },
        {
            "title": "Core Världen",
            "path": "/core-varlden",
            "actions_tables": ["corevactions", "CoreVActions"],
            "data_tables": ["corevdata", "CoreVData"],
            "model_col": "CoreVärlden",
            "index_cols": ["MSCI World SEK"],
        },
        {
            "title": "Edge",
            "path": "/edge",
            "actions_tables": ["edgeactions", "EdgeActions"],
            "data_tables": ["edgedata", "EdgeData"],
            "model_col": "Edge",
            "index_cols": ["OMXSSCPI", "FirstNorth"],
        },
        {
            "title": "Alternativa",
            "path": "/alternativa",
            "actions_tables": ["altactions", "AltActions"],
            "data_tables": ["altdata", "AltData"],
            "model_col": "Alternativa",
            "index_cols": ["RLY SEK"],
            "index1_annual_rate": 0.07,
            "index1_label": "7% p.a.",
            "index2_col_index": 0,
        },
    ]

    model_tables = []
    fi_ytd = _load_fixed_income_ytd()
    ytd_rows = [
        {
            "Model": "Fixed Income",
            "ModelYTD": fi_ytd.get("ModelYTD"),
            "Index1Name": "Stibor + 3% p.a.",
            "Index1YTD": fi_ytd.get("Index1YTD"),
            "Index2Name": "Spiltan HRF",
            "Index2YTD": fi_ytd.get("Index2YTD"),
            "editable": True,
        }
    ]

    for spec in model_specs:
        actions_df = _load_first_existing_table(spec["actions_tables"])
        data_df = _load_first_existing_table(spec["data_tables"])
        holdings_rows = _build_model_holdings_rows(actions_df)
        donut_points = [
            {
                "label": str(r.get("Holding", "")).strip(),
                "value": _to_float(r.get("Vikt", 0)) or 0,
            }
            for r in holdings_rows
            if str(r.get("Holding", "")).strip()
            and (_to_float(r.get("Vikt", 0)) or 0) > 0
        ]
        model_tables.append(
            {
                "title": spec["title"],
                "path": spec["path"],
                "rows": holdings_rows,
                "donut_points": donut_points,
            }
        )

        index1_name, index1_ytd = _resolve_spec_index(spec, data_df, 1, 0)
        index2_name, index2_ytd = _resolve_spec_index(spec, data_df, 2, 1)

        ytd_row = {
            "Model": spec["title"],
            "ModelYTD": _compute_series_ytd(data_df, spec["model_col"]),
            "Index1Name": index1_name,
            "Index1YTD": index1_ytd,
            "Index2Name": index2_name,
            "Index2YTD": index2_ytd,
        }
        ytd_rows.append(ytd_row)

    model_ytd_by_title = {row["Model"]: row.get("ModelYTD") for row in ytd_rows}
    index1_ytd_by_title = {row["Model"]: row.get("Index1YTD") for row in ytd_rows}
    ytd_rows.append(
        {
            "Model": "Modellportfölj",
            "ModelTooltip": _modellportfolj_weights_tooltip(),
            "ModelYTD": _compute_modellportfolj_ytd(model_ytd_by_title),
            "Index1Name": "",
            "Index1YTD": _compute_modellportfolj_ytd(index1_ytd_by_title),
            "Index2Name": "",
            "Index2YTD": None,
        }
    )

    taggar_df = _load_taggar_table()
    shortname_by_modelname = {}
    if not taggar_df.empty and "Modellnamn" in taggar_df.columns and "Short Name" in taggar_df.columns:
        short_df = (
            taggar_df[["Modellnamn", "Short Name"]]
            .dropna(subset=["Modellnamn"])
            .assign(
                model=lambda d: d["Modellnamn"].astype(str).str.strip().str.casefold(),
                short=lambda d: d["Short Name"].astype(str).str.strip(),
            )
        )
        short_df = short_df[(short_df["model"] != "") & (short_df["short"] != "")]
        shortname_by_modelname = dict(zip(short_df["model"], short_df["short"]))

    for mt in model_tables:
        for row in mt.get("rows", []):
            h = str(row.get("Holding", "")).strip()
            row["DisplayHolding"] = shortname_by_modelname.get(h.casefold(), h)

    strategi_items = _load_strategi_items()

    return templates.TemplateResponse(
        request=request,
        name="dashboard.html",
        context={
            "request": request,
            "model_tables": model_tables,
            "ytd_rows": ytd_rows,
            "strategi_items": strategi_items,
            "format_cell": format_cell,
            "format_percent_1": format_percent_1,
            "format_number_1": format_number_1,
        },
    )


@app.get("/strategisk-allokering", response_class=HTMLResponse)
def strategisk_allokering(request: Request):
    strategi_items = _load_strategi_items()
    module_totals = _compute_module_book_totals()
    for item in strategi_items:
        item["actual_value"] = module_totals.get(str(item["label"]).strip().lower(), 0.0)
    return templates.TemplateResponse(
        request=request,
        name="strategisk_allokering.html",
        context={
            "request": request,
            "strategi_items": strategi_items,
            "format_cell": format_cell,
        },
    )


@app.get("/dashboard/export")
def dashboard_export():
    model_specs = [
        {
            "title": "Core Sverige",
            "actions_tables": ["coresvactions", "CoreSvActions"],
            "data_tables": ["coresvdata", "CoreSvData"],
            "model_col": "CoreSverige",
            "index_cols": ["OMXS30", "OMXSPI"],
        },
        {
            "title": "Core Världen",
            "actions_tables": ["corevactions", "CoreVActions"],
            "data_tables": ["corevdata", "CoreVData"],
            "model_col": "CoreVärlden",
            "index_cols": ["MSCI World SEK"],
        },
        {
            "title": "Edge",
            "actions_tables": ["edgeactions", "EdgeActions"],
            "data_tables": ["edgedata", "EdgeData"],
            "model_col": "Edge",
            "index_cols": ["OMXSSCPI", "FirstNorth"],
        },
        {
            "title": "Alternativa",
            "actions_tables": ["altactions", "AltActions"],
            "data_tables": ["altdata", "AltData"],
            "model_col": "Alternativa",
            "index_cols": ["RLY SEK"],
            "index1_annual_rate": 0.07,
            "index1_label": "7% p.a.",
            "index2_col_index": 0,
        },
    ]

    fi_ytd = _load_fixed_income_ytd()
    model_ytd_by_title = {"Fixed Income": fi_ytd.get("ModelYTD")}
    index1_ytd_by_title = {"Fixed Income": fi_ytd.get("Index1YTD")}
    ytd_export = [
        {
            "Modell": "Fixed Income",
            "E&P Förvaltning YTD": fi_ytd.get("ModelYTD"),
            "Stibor + 3% p.a. YTD": fi_ytd.get("Index1YTD"),
            "Spiltan HRF YTD": fi_ytd.get("Index2YTD"),
        }
    ]
    holdings_export = []

    for spec in model_specs:
        actions_df = _load_first_existing_table(spec["actions_tables"])
        data_df = _load_first_existing_table(spec["data_tables"])
        holdings_rows = _build_model_holdings_rows(actions_df)

        index1_name, index1_ytd = _resolve_spec_index(spec, data_df, 1, 0)
        index2_name, index2_ytd = _resolve_spec_index(spec, data_df, 2, 1)
        index1_key = (index1_name or "Index 1") + " YTD"
        index2_key = (index2_name or "Index 2") + " YTD"

        model_ytd = _compute_series_ytd(data_df, spec["model_col"])
        model_ytd_by_title[spec["title"]] = model_ytd
        index1_ytd_by_title[spec["title"]] = index1_ytd
        ytd_export.append({
            "Modell": spec["title"],
            "E&P Förvaltning YTD": model_ytd,
            index1_key: index1_ytd,
            index2_key: index2_ytd,
        })

        for row in holdings_rows:
            holdings_export.append({
                "Modell": spec["title"],
                "Innehav": row.get("Holding", ""),
                "Vikt": _to_float(row.get("Vikt")) or 0,
                "Utv.": _to_float(row.get("Utv")),
            })

    ytd_export.append(
        {
            "Modell": "Modellportfölj",
            "E&P Förvaltning YTD": _compute_modellportfolj_ytd(model_ytd_by_title),
            "Modellindex YTD": _compute_modellportfolj_ytd(index1_ytd_by_title),
        }
    )

    output = BytesIO()
    with pd.ExcelWriter(output, engine="openpyxl") as writer:
        pd.DataFrame(ytd_export).to_excel(writer, index=False, sheet_name="Performance YTD")
        pd.DataFrame(holdings_export).to_excel(writer, index=False, sheet_name="Innehav")
    output.seek(0)
    headers = {"Content-Disposition": "attachment; filename=dashboard.xlsx"}
    return StreamingResponse(
        output,
        media_type="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        headers=headers,
    )


@app.get("/core-sverige", response_class=HTMLResponse)
def core_sverige(request: Request, ticker: str = ""):
    price = None
    error = ""
    if ticker:
        if yf is None:
            error = "yfinance is not installed"
        else:
            try:
                t = yf.Ticker(ticker)
                fast = getattr(t, "fast_info", {}) or {}
                price = fast.get("last_price") or fast.get("lastPrice")
                if price is None:
                    hist = t.history(period="1d")
                    if not hist.empty:
                        price = float(hist["Close"].iloc[-1])
                if price is None:
                    error = "No price data returned."
            except Exception:
                error = "Failed to fetch price."
    core_data = _load_sheet_from_db("coresvdata")
    if core_data.empty:
        core_data = _load_sheet_from_db("CoreSvData")
    core_actions = _load_sheet_from_db("coresvactions")
    if core_actions.empty:
        core_actions = _load_sheet_from_db("CoreSvActions")
    performance_rows = []
    performance_years = [2022, 2023, 2024, 2025]
    chart_points = []
    if not core_data.empty and "Datum" in core_data.columns:
        perf_df = core_data.copy()
        perf_df["Datum"] = _parse_date_series(perf_df["Datum"])
        perf_df = perf_df.dropna(subset=["Datum"])
        perf_df["Year"] = perf_df["Datum"].dt.year
        perf_df = perf_df.sort_values(by="Datum")
        for label in ["CoreSverige", "OMXS30", "OMXSPI"]:
            if label not in perf_df.columns:
                continue
            row = {"Name": label}
            series = pd.to_numeric(perf_df[label], errors="coerce")
            for year in performance_years:
                year_mask = perf_df["Year"] == year
                if not year_mask.any():
                    row[year] = None
                    continue
                values = series[year_mask]
                last_val = values.dropna().iloc[-1] if not values.dropna().empty else None
                prev_mask = perf_df["Year"] == (year - 1)
                prev_values = series[prev_mask]
                prev_last = prev_values.dropna().iloc[-1] if not prev_values.dropna().empty else None
                if last_val is None or prev_last is None or prev_last == 0:
                    row[year] = None
                else:
                    row[year] = (last_val / prev_last) - 1
            latest_year = perf_df["Year"].max() if not perf_df.empty else None
            if pd.notna(latest_year):
                latest_year = int(latest_year)
                cur_vals = series[perf_df["Year"] == latest_year]
                prev_vals = series[perf_df["Year"] == (latest_year - 1)]
                cur_last = cur_vals.dropna().iloc[-1] if not cur_vals.dropna().empty else None
                prev_last = prev_vals.dropna().iloc[-1] if not prev_vals.dropna().empty else None
                if cur_last is None or prev_last is None or prev_last == 0:
                    row["YTD"] = None
                else:
                    row["YTD"] = (cur_last / prev_last) - 1
            else:
                row["YTD"] = None
            performance_rows.append(row)
        # raw chart points for client-side range normalization
        for _, row in perf_df.iterrows():
            point = {"date": row["Datum"].strftime("%Y-%m-%d")}
            for label in ["CoreSverige", "OMXS30", "OMXSPI"]:
                if label in perf_df.columns:
                    point[label] = _to_float(row.get(label))
            chart_points.append(point)
    holdings_rows = []
    kurs_by_verdepapper = {}
    try:
        taggar_df = _load_taggar_table()
    except Exception:
        taggar_df = pd.DataFrame()
    currency_kurs_map = {}
    if not taggar_df.empty:
        if "Short Name" in taggar_df.columns and "Kurs" in taggar_df.columns:
            currency_map = (
                taggar_df[["Short Name", "Kurs"]]
                .dropna()
                .assign(short=lambda d: d["Short Name"].astype(str).str.strip())
            )
            currency_map = currency_map[currency_map["short"] != ""]
            currency_kurs_map = dict(
                zip(currency_map["short"], currency_map["Kurs"].apply(_to_float))
            )
    if not taggar_df.empty and "Modellnamn" in taggar_df.columns:
        kurs_by_verdepapper = {}
        fx_by_verdepapper = {}
        sektor_by_verdepapper = {}
        kupong_by_verdepapper = {}
        if "Kurs" in taggar_df.columns:
            kurs_map = (
                taggar_df[["Modellnamn", "Kurs"]]
                .dropna()
                .assign(modell=lambda d: d["Modellnamn"].astype(str).str.strip())
            )
            kurs_map = kurs_map[kurs_map["modell"] != ""]
            kurs_by_verdepapper = dict(
                zip(
                    kurs_map["modell"].str.casefold(),
                    kurs_map["Kurs"].apply(_to_float),
                )
            )
        if "FX" in taggar_df.columns:
            fx_map = (
                taggar_df[["Modellnamn", "FX"]]
                .dropna()
                .assign(modell=lambda d: d["Modellnamn"].astype(str).str.strip())
            )
            fx_map = fx_map[fx_map["modell"] != ""]
            fx_by_verdepapper = dict(
                zip(fx_map["modell"].str.casefold(), fx_map["FX"])
            )
        if "Sektor" in taggar_df.columns:
            sektor_map = (
                taggar_df[["Modellnamn", "Sektor"]]
                .dropna()
                .assign(modell=lambda d: d["Modellnamn"].astype(str).str.strip())
            )
            sektor_map = sektor_map[sektor_map["modell"] != ""]
            sektor_by_verdepapper = dict(
                zip(sektor_map["modell"].str.casefold(), sektor_map["Sektor"])
            )
        if "Kupong" in taggar_df.columns:
            kupong_map = (
                taggar_df[["Modellnamn", "Kupong"]]
                .dropna()
                .assign(modell=lambda d: d["Modellnamn"].astype(str).str.strip())
            )
            kupong_map = kupong_map[kupong_map["modell"] != ""]
            kupong_by_verdepapper = dict(
                zip(kupong_map["modell"].str.casefold(), kupong_map["Kupong"].apply(_to_float))
            )
    else:
        fx_by_verdepapper = {}
        sektor_by_verdepapper = {}
        kupong_by_verdepapper = {}
    gav_by_verdepapper = {}
    if not core_actions.empty and "Värdepapper" in core_actions.columns and "Antal" in core_actions.columns:
        actions = core_actions.copy()
        actions["Värdepapper"] = actions["Värdepapper"].astype(str).str.strip()
        actions["Värdepapper_norm"] = actions["Värdepapper"].str.casefold()
        actions["Antal"] = _to_float_series(actions["Antal"]).fillna(0)
        if "Datum" in actions.columns:
            actions["Datum"] = pd.to_datetime(actions["Datum"], errors="coerce")
            actions = actions.sort_values(by="Datum")
        if "Kurs" in actions.columns:
            actions["Kurs"] = _to_float_series(actions["Kurs"]).fillna(0)
        nettokassa = _latest_nettokassa(actions)
        # GAV per holding: reset after position goes to 0
        for name, group in actions.groupby("Värdepapper_norm"):
            position = 0.0
            cost = 0.0
            for _, row in group.iterrows():
                qty = _to_float(row.get("Antal", 0)) or 0
                price = _to_float(row.get("Kurs", 0)) or 0
                if qty > 0:
                    cost += qty * price
                    position += qty
                elif qty < 0 and position > 0:
                    sell_qty = min(position, abs(qty))
                    avg_cost = cost / position if position else 0
                    cost -= avg_cost * sell_qty
                    position -= sell_qty
                if position <= 0:
                    position = 0.0
                    cost = 0.0
            gav_by_verdepapper[name] = (cost / position) if position else 0
        holdings = (
            actions.groupby("Värdepapper_norm", dropna=False)["Antal"]
            .sum()
            .reset_index()
        )
        name_map = (
            actions.dropna(subset=["Värdepapper_norm"])
            .groupby("Värdepapper_norm")["Värdepapper"]
            .first()
            .to_dict()
        )
        holdings = holdings[holdings["Värdepapper_norm"].astype(str).str.strip() != ""]
        holdings = holdings[holdings["Antal"].abs() > 0.001]
        holdings["Värdepapper"] = holdings["Värdepapper_norm"].map(name_map).fillna(holdings["Värdepapper_norm"])
        holdings_rows = holdings.to_dict(orient="records")
        if nettokassa is not None:
            holdings_rows = [
                r
                for r in holdings_rows
                if str(r.get("Värdepapper", "")).strip().upper() not in {"KASSA", "SEK"}
            ]
            holdings_rows.append({"Värdepapper": "Kassa", "Antal": nettokassa})
        for row in holdings_rows:
            name = str(row.get("Värdepapper", "")).strip()
            name_norm = name.casefold()
            if name.upper() in {"KASSA", "SEK"}:
                row["Värdepapper"] = "Kassa"
                row["Kurs"] = 1
                row["Yield"] = None
                row["FX"] = "SEK"
                row["Sektor"] = ""
                row["Värde"] = _to_float(row.get("Antal", 0)) or 0
            else:
                kurs = kurs_by_verdepapper.get(name_norm, "")
                row["Kurs"] = kurs
                kupong_val = _to_float(kupong_by_verdepapper.get(name_norm))
                kurs_num = _to_float(kurs)
                if (
                    kupong_val is None
                    or kurs_num is None
                    or not np.isfinite(kupong_val)
                    or not np.isfinite(kurs_num)
                    or kurs_num == 0
                ):
                    row["Yield"] = None
                else:
                    row["Yield"] = kupong_val / kurs_num
                fx_code = fx_by_verdepapper.get(name_norm, "")
                row["FX"] = fx_code
                row["Sektor"] = sektor_by_verdepapper.get(name_norm, "")
                fx_rate = _to_float(currency_kurs_map.get(str(fx_code).strip(), 1)) or 1
                if kurs not in ("", None):
                    value = (row.get("Antal", 0) or 0) * kurs * fx_rate
                else:
                    value = 0
                row["Värde"] = value
        total_value = sum((_to_float(r.get("Värde", 0)) or 0) for r in holdings_rows)
        for row in holdings_rows:
            val = _to_float(row.get("Värde", 0)) or 0
            row["Vikt"] = (val / total_value) if total_value else 0
            row["GAV"] = gav_by_verdepapper.get(str(row.get("Värdepapper", "")).strip().casefold(), 0)
            gav_val = _to_float(row.get("GAV", 0)) or 0
            kurs_val = _to_float(row.get("Kurs", 0)) or 0
            fx_code = str(row.get("FX", "")).strip()
            fx_rate = _to_float(currency_kurs_map.get(fx_code, 1)) or 1
            kurs_val_adj = (
                kurs_val * fx_rate
                if fx_code.upper() not in {"", "SEK"}
                else kurs_val
            )
            row["Utv"] = (kurs_val_adj / gav_val - 1) if gav_val else 0
        # sort by Vikt desc, keep Kassa last
        sek_rows = [r for r in holdings_rows if str(r.get("Värdepapper", "")).strip().upper() == "KASSA"]
        other_rows = [r for r in holdings_rows if str(r.get("Värdepapper", "")).strip().upper() != "KASSA"]
        other_rows = sorted(other_rows, key=lambda r: _to_float(r.get("Vikt", 0)) or 0, reverse=True)
        holdings_rows = other_rows + sek_rows
    stoploss_map = _load_model_stoplosses("core-sverige")
    for row in holdings_rows:
        holding_name = str(row.get("Värdepapper", "")).strip()
        holding_key = holding_name.casefold()
        stoploss = stoploss_map.get(holding_key)
        row["SL"] = stoploss
        weight = _to_float(row.get("Vikt"))
        kurs_val = _to_float(row.get("Kurs"))
        weight_breach = bool(
            holding_name.upper() not in {"", "KASSA", "SEK"}
            and weight is not None
            and np.isfinite(weight)
            and weight > 0.10
        )
        stoploss_breach = bool(
            holding_name.upper() not in {"", "KASSA", "SEK"}
            and stoploss is not None
            and kurs_val is not None
            and np.isfinite(stoploss)
            and np.isfinite(kurs_val)
            and kurs_val < stoploss
        )
        row["GuardrailFlag"] = weight_breach or stoploss_breach
        reasons = []
        if weight_breach:
            reasons.append(f"Vikt över {format_percent_1(0.10)}")
        if stoploss_breach:
            reasons.append("Kurs under stoploss")
        row["GuardrailTitle"] = " / ".join(reasons)
    sector_totals = {}
    utv_points = []
    if holdings_rows:
        for row in holdings_rows:
            if str(row.get("Värdepapper", "")).strip().upper() == "KASSA":
                continue
            sektor = str(row.get("Sektor", "")).strip()
            if not sektor:
                continue
            sector_totals[sektor] = sector_totals.get(sektor, 0) + (_to_float(row.get("Värde", 0)) or 0)
        for row in holdings_rows:
            name = str(row.get("Värdepapper", "")).strip()
            if name.upper() == "KASSA":
                continue
            utv_val = _to_float(row.get("Utv", 0)) or 0
            utv_points.append((name, utv_val))
        utv_points = sorted(utv_points, key=lambda x: x[1], reverse=True)
    if not core_data.empty and "Datum" in core_data.columns:
        core_data = core_data.copy()
        core_data["__date"] = _parse_date_series(core_data["Datum"])
        core_data = core_data.sort_values(by="__date", ascending=False).drop(columns=["__date"])
    if not core_actions.empty:
        core_actions = _ensure_row_id(core_actions, "coresvactions")
    if not core_actions.empty and "Datum" in core_actions.columns:
        core_actions = core_actions.copy()
        core_actions["__date"] = _parse_date_series(core_actions["Datum"])
        core_actions = core_actions.sort_values(by="__date", ascending=False).drop(columns=["__date"])
    data_cols = core_data.columns.tolist() if not core_data.empty else []
    action_cols = [c for c in core_actions.columns.tolist() if c != "row_id"] if not core_actions.empty else []
    data_rows = _safe_rows(core_data) if not core_data.empty else []
    action_rows = _safe_rows(core_actions) if not core_actions.empty else []
    return templates.TemplateResponse(

        request=request,

        name="core_sverige.html",

        context={
            "request": request,
            "loggbok_rows": _load_loggbok("core-sverige"),
            "loggbok_model": "core-sverige",
            "ticker": ticker,
            "price": price,
            "error": error,
            "data_cols": data_cols,
            "data_rows": data_rows,
            "action_cols": action_cols,
            "action_rows": action_rows,
            "holdings_rows": holdings_rows,
            "holdings_total_value": total_value if "total_value" in locals() else 0,
            "performance_rows": performance_rows,
            "performance_years": performance_years,
            "chart_points": json.dumps(chart_points),
            "sector_totals": json.dumps(sector_totals),
            "utv_points": json.dumps(utv_points),
            "format_cell": format_cell,
            "format_percent": format_percent,
            "format_percent_1": format_percent_1,
        },
    )


@app.get("/edge", response_class=HTMLResponse)
def edge(request: Request):
    edge_data = _load_sheet_from_db("edgedata")
    if edge_data.empty:
        edge_data = _load_sheet_from_db("EdgeData")
    edge_actions = _load_sheet_from_db("edgeactions")
    if edge_actions.empty:
        edge_actions = _load_sheet_from_db("EdgeActions")
    performance_rows = []
    performance_years = [2022, 2023, 2024, 2025]
    chart_points = []
    if not edge_data.empty and "Datum" in edge_data.columns:
        perf_df = edge_data.copy()
        perf_df["Datum"] = _parse_date_series(perf_df["Datum"])
        perf_df = perf_df.dropna(subset=["Datum"])
        perf_df["Year"] = perf_df["Datum"].dt.year
        perf_df = perf_df.sort_values(by="Datum")
        for label in ["Edge", "FirstNorth", "OMXSSCPI", "NOMXSCSEPI"]:
            if label not in perf_df.columns:
                continue
            row = {"Name": label}
            series = pd.to_numeric(perf_df[label], errors="coerce")
            for year in performance_years:
                year_mask = perf_df["Year"] == year
                if not year_mask.any():
                    row[year] = None
                    continue
                values = series[year_mask]
                last_val = values.dropna().iloc[-1] if not values.dropna().empty else None
                prev_mask = perf_df["Year"] == (year - 1)
                prev_values = series[prev_mask]
                prev_last = prev_values.dropna().iloc[-1] if not prev_values.dropna().empty else None
                if last_val is None or prev_last is None or prev_last == 0:
                    row[year] = None
                else:
                    row[year] = (last_val / prev_last) - 1
            latest_year = perf_df["Year"].max() if not perf_df.empty else None
            if pd.notna(latest_year):
                latest_year = int(latest_year)
                cur_vals = series[perf_df["Year"] == latest_year]
                prev_vals = series[perf_df["Year"] == (latest_year - 1)]
                cur_last = cur_vals.dropna().iloc[-1] if not cur_vals.dropna().empty else None
                prev_last = prev_vals.dropna().iloc[-1] if not prev_vals.dropna().empty else None
                if cur_last is None or prev_last is None or prev_last == 0:
                    row["YTD"] = None
                else:
                    row["YTD"] = (cur_last / prev_last) - 1
            else:
                row["YTD"] = None
            performance_rows.append(row)
        for _, row in perf_df.iterrows():
            point = {"date": row["Datum"].strftime("%Y-%m-%d")}
            for label in ["Edge", "FirstNorth", "OMXSSCPI", "NOMXSCSEPI"]:
                if label in perf_df.columns:
                    point[label] = _to_float(row.get(label))
            chart_points.append(point)

    holdings_rows = []
    kurs_by_verdepapper = {}
    gav_by_verdepapper = {}
    try:
        taggar_df = _load_taggar_table()
    except Exception:
        taggar_df = pd.DataFrame()
    currency_kurs_map = {}
    if not taggar_df.empty:
        if "Short Name" in taggar_df.columns and "Kurs" in taggar_df.columns:
            currency_map = (
                taggar_df[["Short Name", "Kurs"]]
                .dropna()
                .assign(short=lambda d: d["Short Name"].astype(str).str.strip())
            )
            currency_map = currency_map[currency_map["short"] != ""]
            currency_kurs_map = dict(
                zip(currency_map["short"], currency_map["Kurs"].apply(_to_float))
            )
    fx_by_verdepapper = {}
    if not taggar_df.empty and "Modellnamn" in taggar_df.columns:
        sektor_by_verdepapper = {}
        if "Kurs" in taggar_df.columns:
            kurs_map = (
                taggar_df[["Modellnamn", "Kurs"]]
                .dropna()
                .assign(modell=lambda d: d["Modellnamn"].astype(str).str.strip())
            )
            kurs_map = kurs_map[kurs_map["modell"] != ""]
            kurs_by_verdepapper = dict(
                zip(
                    kurs_map["modell"].str.casefold(),
                    kurs_map["Kurs"].apply(_to_float),
                )
            )
        if "FX" in taggar_df.columns:
            fx_map = (
                taggar_df[["Modellnamn", "FX"]]
                .dropna()
                .assign(modell=lambda d: d["Modellnamn"].astype(str).str.strip())
            )
            fx_map = fx_map[fx_map["modell"] != ""]
            fx_by_verdepapper = dict(
                zip(fx_map["modell"].str.casefold(), fx_map["FX"])
            )
        if "Sektor" in taggar_df.columns:
            sektor_map = (
                taggar_df[["Modellnamn", "Sektor"]]
                .dropna()
                .assign(modell=lambda d: d["Modellnamn"].astype(str).str.strip())
            )
            sektor_map = sektor_map[sektor_map["modell"] != ""]
            sektor_by_verdepapper = dict(
                zip(sektor_map["modell"].str.casefold(), sektor_map["Sektor"])
            )
    else:
        sektor_by_verdepapper = {}

    if not edge_actions.empty and "Värdepapper" in edge_actions.columns and "Antal" in edge_actions.columns:
        actions = edge_actions.copy()
        actions["Värdepapper"] = actions["Värdepapper"].astype(str).str.strip()
        actions["Värdepapper_norm"] = actions["Värdepapper"].str.casefold()
        actions["Antal"] = _to_float_series(actions["Antal"]).fillna(0)
        if "Datum" in actions.columns:
            actions["Datum"] = pd.to_datetime(actions["Datum"], errors="coerce")
            actions = actions.sort_values(by="Datum")
        if "Kurs" in actions.columns:
            actions["Kurs"] = _to_float_series(actions["Kurs"]).fillna(0)
        nettokassa = _latest_nettokassa(actions)
        for name, group in actions.groupby("Värdepapper_norm"):
            position = 0.0
            cost = 0.0
            for _, row in group.iterrows():
                qty = _to_float(row.get("Antal", 0)) or 0
                price = _to_float(row.get("Kurs", 0)) or 0
                if qty > 0:
                    cost += qty * price
                    position += qty
                elif qty < 0 and position > 0:
                    sell_qty = min(position, abs(qty))
                    avg_cost = cost / position if position else 0
                    cost -= avg_cost * sell_qty
                    position -= sell_qty
                if position <= 0:
                    position = 0.0
                    cost = 0.0
            gav_by_verdepapper[name] = (cost / position) if position else 0
        holdings = (
            actions.groupby("Värdepapper_norm", dropna=False)["Antal"]
            .sum()
            .reset_index()
        )
        name_map = (
            actions.dropna(subset=["Värdepapper_norm"])
            .groupby("Värdepapper_norm")["Värdepapper"]
            .first()
            .to_dict()
        )
        holdings = holdings[holdings["Värdepapper_norm"].astype(str).str.strip() != ""]
        holdings = holdings[holdings["Antal"].abs() > 0.001]
        holdings["Värdepapper"] = holdings["Värdepapper_norm"].map(name_map).fillna(holdings["Värdepapper_norm"])
        holdings_rows = holdings.to_dict(orient="records")
        if nettokassa is not None:
            holdings_rows = [
                r
                for r in holdings_rows
                if str(r.get("Värdepapper", "")).strip().upper() not in {"KASSA", "SEK"}
            ]
            holdings_rows.append({"Värdepapper": "Kassa", "Antal": nettokassa})
        for row in holdings_rows:
            name = str(row.get("Värdepapper", "")).strip()
            name_norm = name.casefold()
            if name.upper() in {"KASSA", "SEK"}:
                row["Värdepapper"] = "Kassa"
                row["Kurs"] = 1
                row["FX"] = "SEK"
                row["Sektor"] = ""
                row["Värde"] = _to_float(row.get("Antal", 0)) or 0
            else:
                kurs = kurs_by_verdepapper.get(name_norm, "")
                row["Kurs"] = kurs
                fx_code = fx_by_verdepapper.get(name_norm, "")
                row["FX"] = fx_code
                row["Sektor"] = sektor_by_verdepapper.get(name_norm, "")
                fx_rate = _to_float(currency_kurs_map.get(str(fx_code).strip(), 1)) or 1
                if kurs not in ("", None):
                    value = (row.get("Antal", 0) or 0) * kurs * fx_rate
                else:
                    value = 0
                row["Värde"] = value
        total_value = sum((_to_float(r.get("Värde", 0)) or 0) for r in holdings_rows)
        for row in holdings_rows:
            val = _to_float(row.get("Värde", 0)) or 0
            row["Vikt"] = (val / total_value) if total_value else 0
            row["GAV"] = gav_by_verdepapper.get(str(row.get("Värdepapper", "")).strip().casefold(), 0)
            gav_val = _to_float(row.get("GAV", 0)) or 0
            kurs_val = _to_float(row.get("Kurs", 0)) or 0
            fx_code = str(row.get("FX", "")).strip()
            fx_rate = _to_float(currency_kurs_map.get(fx_code, 1)) or 1
            kurs_val_adj = (
                kurs_val * fx_rate
                if fx_code.upper() not in {"", "SEK"}
                else kurs_val
            )
            row["Utv"] = (kurs_val_adj / gav_val - 1) if gav_val else 0
        sek_rows = [r for r in holdings_rows if str(r.get("Värdepapper", "")).strip().upper() == "KASSA"]
        other_rows = [r for r in holdings_rows if str(r.get("Värdepapper", "")).strip().upper() != "KASSA"]
        other_rows = sorted(other_rows, key=lambda r: _to_float(r.get("Vikt", 0)) or 0, reverse=True)
        holdings_rows = other_rows + sek_rows
    stoploss_map = _load_model_stoplosses("edge")
    for row in holdings_rows:
        holding_name = str(row.get("Värdepapper", "")).strip()
        holding_key = holding_name.casefold()
        stoploss = stoploss_map.get(holding_key)
        row["SL"] = stoploss
        weight = _to_float(row.get("Vikt"))
        kurs_val = _to_float(row.get("Kurs"))
        weight_breach = bool(
            holding_name.upper() not in {"", "KASSA", "SEK"}
            and weight is not None
            and np.isfinite(weight)
            and weight > 0.11
        )
        stoploss_breach = bool(
            holding_name.upper() not in {"", "KASSA", "SEK"}
            and stoploss is not None
            and kurs_val is not None
            and np.isfinite(stoploss)
            and np.isfinite(kurs_val)
            and kurs_val < stoploss
        )
        row["GuardrailFlag"] = weight_breach or stoploss_breach
        reasons = []
        if weight_breach:
            reasons.append(f"Vikt över {format_percent_1(0.11)}")
        if stoploss_breach:
            reasons.append("Kurs under stoploss")
        row["GuardrailTitle"] = " / ".join(reasons)
    sector_totals = {}
    utv_points = []
    if holdings_rows:
        for row in holdings_rows:
            if str(row.get("Värdepapper", "")).strip().upper() == "KASSA":
                continue
            sektor = str(row.get("Sektor", "")).strip()
            if not sektor:
                continue
            sector_totals[sektor] = sector_totals.get(sektor, 0) + (_to_float(row.get("Värde", 0)) or 0)
        for row in holdings_rows:
            name = str(row.get("Värdepapper", "")).strip()
            if name.upper() == "KASSA":
                continue
            utv_val = _to_float(row.get("Utv", 0)) or 0
            utv_points.append((name, utv_val))
        utv_points = sorted(utv_points, key=lambda x: x[1], reverse=True)
    if not edge_data.empty and "Datum" in edge_data.columns:
        edge_data = edge_data.copy()
        edge_data["__date"] = _parse_date_series(edge_data["Datum"])
        edge_data = edge_data.sort_values(by="__date", ascending=False).drop(columns=["__date"])
    if not edge_actions.empty:
        edge_actions = _ensure_row_id(edge_actions, "edgeactions")
    if not edge_actions.empty and "Datum" in edge_actions.columns:
        edge_actions = edge_actions.copy()
        edge_actions["__date"] = _parse_date_series(edge_actions["Datum"])
        edge_actions = edge_actions.sort_values(by="__date", ascending=False).drop(columns=["__date"])
    data_cols = edge_data.columns.tolist() if not edge_data.empty else []
    action_cols = [c for c in edge_actions.columns.tolist() if c != "row_id"] if not edge_actions.empty else []
    data_rows = _safe_rows(edge_data) if not edge_data.empty else []
    action_rows = _safe_rows(edge_actions) if not edge_actions.empty else []
    return templates.TemplateResponse(

        request=request,

        name="edge.html",

        context={
            "request": request,
            "loggbok_rows": _load_loggbok("edge"),
            "loggbok_model": "edge",
            "data_cols": data_cols,
            "data_rows": data_rows,
            "action_cols": action_cols,
            "action_rows": action_rows,
            "holdings_rows": holdings_rows,
            "holdings_total_value": total_value if "total_value" in locals() else 0,
            "performance_rows": performance_rows,
            "performance_years": performance_years,
            "chart_points": json.dumps(chart_points),
            "sector_totals": json.dumps(sector_totals),
            "utv_points": json.dumps(utv_points),
            "format_cell": format_cell,
            "format_percent": format_percent,
            "format_percent_1": format_percent_1,
        },
    )



LOGGBOK_MODELS = {"core-sverige", "edge", "alternativa", "core-varlden"}


def _ensure_loggbok_table(conn: sqlite3.Connection) -> None:
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS model_loggbok (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            model TEXT NOT NULL,
            datum TEXT,
            ide TEXT,
            kommentar TEXT,
            created_at TEXT
        )
        """
    )


def _load_loggbok(model: str) -> list[dict]:
    if not DB_PATH.exists():
        return []
    with sqlite3.connect(DB_PATH) as conn:
        _ensure_loggbok_table(conn)
        rows = conn.execute(
            "SELECT id, datum, ide, kommentar FROM model_loggbok WHERE model = ? "
            "ORDER BY datum DESC, id DESC",
            (model,),
        ).fetchall()
    return [
        {"id": r[0], "datum": r[1] or "", "ide": r[2] or "", "kommentar": r[3] or ""}
        for r in rows
    ]


@app.post("/loggbok-save")
async def loggbok_save(request: Request):
    form = await request.form()
    model = (form.get("model") or "").strip().lower()
    if model not in LOGGBOK_MODELS:
        return RedirectResponse(url="/", status_code=303)
    target = f"/{model}#loggbok"
    datum = str(form.get("datum") or "").strip() or datetime.now().strftime("%Y-%m-%d")
    ide = str(form.get("ide") or "").strip()
    kommentar = str(form.get("kommentar") or "").strip()
    entry_id = _to_float(form.get("id"))
    if not ide and not kommentar:
        return RedirectResponse(url=target, status_code=303)
    DB_PATH.parent.mkdir(parents=True, exist_ok=True)
    with sqlite3.connect(DB_PATH) as conn:
        _ensure_loggbok_table(conn)
        if entry_id is not None:
            conn.execute(
                "UPDATE model_loggbok SET datum = ?, ide = ?, kommentar = ? WHERE id = ? AND model = ?",
                (datum, ide, kommentar, int(entry_id), model),
            )
        else:
            conn.execute(
                "INSERT INTO model_loggbok (model, datum, ide, kommentar, created_at) VALUES (?, ?, ?, ?, ?)",
                (model, datum, ide, kommentar, datetime.now().isoformat(timespec="seconds")),
            )
    return RedirectResponse(url=target, status_code=303)


@app.post("/loggbok-delete")
async def loggbok_delete(request: Request):
    form = await request.form()
    model = (form.get("model") or "").strip().lower()
    entry_id = _to_float(form.get("id"))
    if model not in LOGGBOK_MODELS:
        return RedirectResponse(url="/", status_code=303)
    if entry_id is not None and DB_PATH.exists():
        with sqlite3.connect(DB_PATH) as conn:
            _ensure_loggbok_table(conn)
            conn.execute(
                "DELETE FROM model_loggbok WHERE id = ? AND model = ?", (int(entry_id), model)
            )
    return RedirectResponse(url=f"/{model}#loggbok", status_code=303)


@app.post("/model-actions-add")
async def model_actions_add(request: Request):
    form = await request.form()
    model = (form.get("model") or "").strip().lower()
    table_map = {
        "core-sverige": "coresvactions",
        "edge": "edgeactions",
        "alternativa": "altactions",
        "core-varlden": "corevactions",
    }
    table = table_map.get(model)
    if not table:
        return RedirectResponse(url="/", status_code=303)
    payload = {
        "Datum": form.get("Datum", ""),
        "Värdepapper": form.get("Värdepapper", ""),
        "Transaktionstyp": form.get("Transaktionstyp", ""),
        "Antal": form.get("Antal", ""),
        "Kurs": form.get("Kurs", ""),
    }
    _append_model_action(table, payload)
    return RedirectResponse(url=f"/{model}", status_code=303)


@app.post("/model-stoploss-update")
async def model_stoploss_update(request: Request):
    form = await request.form()
    model = (form.get("model") or "").strip().lower()
    holding = str(form.get("holding") or "").strip()
    stoploss = form.get("stoploss")
    referer = request.headers.get("referer", f"/{model}" if model else "/")
    if model not in {"core-sverige", "edge", "alternativa"} or not holding:
        return RedirectResponse(referer, status_code=303)
    _save_model_stoploss(model, holding, stoploss)
    return RedirectResponse(referer, status_code=303)


@app.post("/model-actions-reweight")
async def model_actions_reweight(request: Request):
    form = await request.form()
    model = (form.get("model") or "").strip().lower()
    holding = str(form.get("holding") or "").strip()
    target_raw = form.get("target_weight")
    table_map = {
        "core-sverige": "coresvactions",
        "edge": "edgeactions",
        "alternativa": "altactions",
        "core-varlden": "corevactions",
    }
    table = table_map.get(model)
    referer = request.headers.get("referer", f"/{model}" if model else "/")
    if not table or not holding:
        return RedirectResponse(referer, status_code=303)

    target_weight = _to_float(target_raw)
    if target_weight is None:
        return RedirectResponse(referer, status_code=303)
    if target_weight > 1:
        target_weight = target_weight / 100.0
    target_weight = max(0.0, min(1.0, target_weight))

    actions = _load_sheet_from_db(table)
    if actions.empty or "Värdepapper" not in actions.columns or "Antal" not in actions.columns:
        return RedirectResponse(referer, status_code=303)
    actions = actions.copy()
    actions["Värdepapper"] = actions["Värdepapper"].astype(str).str.strip()
    actions["Värdepapper_norm"] = actions["Värdepapper"].str.casefold()
    actions["Antal"] = _to_float_series(actions["Antal"]).fillna(0)

    holdings_qty = (
        actions.groupby("Värdepapper_norm", dropna=False)["Antal"]
        .sum()
        .to_dict()
    )

    taggar_df = _load_taggar_table()
    if taggar_df.empty or "Modellnamn" not in taggar_df.columns:
        return RedirectResponse(referer, status_code=303)

    kurs_by_model = {}
    fx_by_model = {}
    if "Kurs" in taggar_df.columns:
        kurs_df = (
            taggar_df[["Modellnamn", "Kurs"]]
            .dropna()
            .assign(modell=lambda d: d["Modellnamn"].astype(str).str.strip().str.casefold())
        )
        kurs_by_model = dict(zip(kurs_df["modell"], kurs_df["Kurs"].apply(_to_float)))
    if "FX" in taggar_df.columns:
        fx_df = (
            taggar_df[["Modellnamn", "FX"]]
            .dropna()
            .assign(modell=lambda d: d["Modellnamn"].astype(str).str.strip().str.casefold())
        )
        fx_by_model = dict(zip(fx_df["modell"], fx_df["FX"].astype(str).str.strip()))

    currency_rates = {}
    if "Short Name" in taggar_df.columns and "Kurs" in taggar_df.columns:
        cur_df = (
            taggar_df[["Short Name", "Kurs"]]
            .dropna()
            .assign(short=lambda d: d["Short Name"].astype(str).str.strip())
        )
        currency_rates = dict(zip(cur_df["short"], cur_df["Kurs"].apply(_to_float)))

    holding_key = holding.casefold()
    price = _to_float(kurs_by_model.get(holding_key))
    if price is None or price == 0:
        return RedirectResponse(referer, status_code=303)
    fx_code = str(fx_by_model.get(holding_key, "")).strip()
    fx_rate = _to_float(currency_rates.get(fx_code, 1)) or 1.0
    unit_value_sek = price * fx_rate
    if unit_value_sek == 0:
        return RedirectResponse(referer, status_code=303)

    current_qty = _to_float(holdings_qty.get(holding_key, 0)) or 0.0
    current_value = current_qty * unit_value_sek

    portfolio_non_cash = 0.0
    for key, qty in holdings_qty.items():
        name = str(key or "").strip()
        if name in {"", "kassa", "sek"}:
            continue
        k = _to_float(kurs_by_model.get(name))
        if k is None:
            continue
        fx = str(fx_by_model.get(name, "")).strip()
        rate = _to_float(currency_rates.get(fx, 1)) or 1.0
        portfolio_non_cash += (_to_float(qty) or 0.0) * k * rate
    cash_balance = _latest_nettokassa(actions) or 0.0
    portfolio_total = portfolio_non_cash + cash_balance
    if portfolio_total <= 0:
        return RedirectResponse(referer, status_code=303)

    target_value = target_weight * portfolio_total
    delta_value = target_value - current_value
    qty_delta = delta_value / unit_value_sek
    if abs(qty_delta) < 1e-10:
        return RedirectResponse(referer, status_code=303)

    payload = {
        "Datum": datetime.now().strftime("%Y-%m-%d"),
        "Värdepapper": holding,
        "Transaktionstyp": "Köp" if qty_delta > 0 else "Sälj",
        "Antal": qty_delta,
        "Kurs": unit_value_sek,
    }
    _append_model_action(table, payload)
    return RedirectResponse(referer, status_code=303)


@app.post("/model-actions-save")
async def model_actions_save(request: Request):
    form = await request.form()
    model = (form.get("model") or "").strip().lower()
    row_id = form.get("row_id")
    table_map = {
        "core-sverige": "coresvactions",
        "edge": "edgeactions",
        "alternativa": "altactions",
        "core-varlden": "corevactions",
    }
    table = table_map.get(model)
    if not table or not row_id:
        return RedirectResponse(request.headers.get("referer", "/"), status_code=303)
    df = _load_sheet_from_db(table)
    if df.empty:
        return RedirectResponse(request.headers.get("referer", f"/{model}"), status_code=303)
    df = _ensure_row_id(df, table)
    df["row_id"] = df["row_id"].astype(str)
    mask = df["row_id"] == str(row_id)
    if not mask.any():
        return RedirectResponse(request.headers.get("referer", f"/{model}"), status_code=303)
    editable = ["Datum", "Värdepapper", "Transaktionstyp", "Antal", "Kurs"]
    for col in editable:
        key = f"row__{row_id}__{col}"
        if key in form:
            df.loc[mask, col] = _coerce_cell_for_column(df, col, form.get(key))
    # If all editable fields are blank, delete the row instead
    updated_row = df[mask].iloc[0] if mask.any() else None
    if updated_row is not None and all(
        str(updated_row.get(col, "")).strip() in {"", "nan", "None"}
        for col in editable
    ):
        df = df[~mask]
    df = _recalc_kassa_from_row_id(df, row_id)
    with sqlite3.connect(DB_PATH) as conn:
        df.to_sql(table, conn, if_exists="replace", index=False)
    return RedirectResponse(request.headers.get("referer", f"/{model}"), status_code=303)


@app.post("/model-actions-delete")
async def model_actions_delete(request: Request):
    form = await request.form()
    model = (form.get("model") or "").strip().lower()
    row_id = form.get("row_id")
    table_map = {
        "core-sverige": "coresvactions",
        "edge": "edgeactions",
        "alternativa": "altactions",
        "core-varlden": "corevactions",
    }
    table = table_map.get(model)
    if not table or not row_id:
        return RedirectResponse(request.headers.get("referer", "/"), status_code=303)
    df = _load_sheet_from_db(table)
    if df.empty:
        return RedirectResponse(request.headers.get("referer", f"/{model}"), status_code=303)
    df = _ensure_row_id(df, table)
    deleted_row_id = _to_float(row_id)
    df["row_id"] = df["row_id"].astype(str)
    df = df[df["row_id"] != str(row_id)]
    if deleted_row_id is not None:
        df = _recalc_kassa_from_row_id(df, deleted_row_id)
    with sqlite3.connect(DB_PATH) as conn:
        df.to_sql(table, conn, if_exists="replace", index=False)
    return RedirectResponse(request.headers.get("referer", f"/{model}"), status_code=303)


@app.post("/core-varlden/import-transactions")
async def core_varlden_import_transactions(
    request: Request,
    excel_file: UploadFile = File(default=None),
):
    if excel_file is None:
        return RedirectResponse(url="/core-varlden", status_code=303)
    content = await excel_file.read()
    if not content:
        return RedirectResponse(url="/core-varlden", status_code=303)

    excel_buffer = BytesIO(content)
    try:
        workbook = pd.ExcelFile(excel_buffer, engine="openpyxl")
    except Exception:
        return RedirectResponse(url="/core-varlden", status_code=303)

    sheet_lookup = {str(name).strip().lower(): name for name in workbook.sheet_names}
    sheet_name = sheet_lookup.get("transactions")
    if not sheet_name:
        return RedirectResponse(url="/core-varlden", status_code=303)

    try:
        df = pd.read_excel(BytesIO(content), sheet_name=sheet_name, engine="openpyxl")
    except Exception:
        return RedirectResponse(url="/core-varlden", status_code=303)

    # Import exactly what is in the file, only normalizing column labels.
    df.columns = [str(c).strip() for c in df.columns]
    # Use import row order as canonical sequence for subsequent Nettokassa recalculations.
    if "row_id" in df.columns:
        df = df.drop(columns=["row_id"])
    df.insert(0, "row_id", range(1, len(df) + 1))
    DB_PATH.parent.mkdir(parents=True, exist_ok=True)
    with sqlite3.connect(DB_PATH) as conn:
        df.to_sql("corevactions", conn, if_exists="replace", index=False)

    return RedirectResponse(url="/core-varlden", status_code=303)


@app.get("/alternativa", response_class=HTMLResponse)
def alternativa(request: Request):
    alt_data = _load_sheet_from_db("altdata")
    if alt_data.empty:
        alt_data = _load_sheet_from_db("AltData")
    alt_actions = _load_sheet_from_db("altactions")
    if alt_actions.empty:
        alt_actions = _load_sheet_from_db("AltActions")
    performance_rows = []
    performance_years = [2022, 2023, 2024, 2025]
    chart_points = []
    if not alt_data.empty and "Datum" in alt_data.columns:
        perf_df = alt_data.copy()
        perf_df["Datum"] = _parse_date_series(perf_df["Datum"])
        perf_df = perf_df.dropna(subset=["Datum"])
        perf_df["Year"] = perf_df["Datum"].dt.year
        perf_df = perf_df.sort_values(by="Datum")
        for label in ["Alternativa", "RLY SEK"]:
            if label not in perf_df.columns:
                continue
            row = {"Name": label}
            series = pd.to_numeric(perf_df[label], errors="coerce")
            for year in performance_years:
                year_mask = perf_df["Year"] == year
                if not year_mask.any():
                    row[year] = None
                    continue
                values = series[year_mask]
                last_val = values.dropna().iloc[-1] if not values.dropna().empty else None
                prev_mask = perf_df["Year"] == (year - 1)
                prev_values = series[prev_mask]
                prev_last = prev_values.dropna().iloc[-1] if not prev_values.dropna().empty else None
                if last_val is None or prev_last is None or prev_last == 0:
                    row[year] = None
                else:
                    row[year] = (last_val / prev_last) - 1
            latest_year = perf_df["Year"].max() if not perf_df.empty else None
            if pd.notna(latest_year):
                latest_year = int(latest_year)
                cur_vals = series[perf_df["Year"] == latest_year]
                prev_vals = series[perf_df["Year"] == (latest_year - 1)]
                cur_last = cur_vals.dropna().iloc[-1] if not cur_vals.dropna().empty else None
                prev_last = prev_vals.dropna().iloc[-1] if not prev_vals.dropna().empty else None
                if cur_last is None or prev_last is None or prev_last == 0:
                    row["YTD"] = None
                else:
                    row["YTD"] = (cur_last / prev_last) - 1
            else:
                row["YTD"] = None
            performance_rows.append(row)
        for _, row in perf_df.iterrows():
            point = {"date": row["Datum"].strftime("%Y-%m-%d")}
            for label in ["Alternativa", "RLY SEK"]:
                if label in perf_df.columns:
                    point[label] = _to_float(row.get(label))
            chart_points.append(point)

    holdings_rows = []
    kurs_by_verdepapper = {}
    gav_by_verdepapper = {}
    try:
        taggar_df = _load_taggar_table()
    except Exception:
        taggar_df = pd.DataFrame()
    currency_kurs_map = {}
    if not taggar_df.empty:
        if "Short Name" in taggar_df.columns and "Kurs" in taggar_df.columns:
            currency_map = (
                taggar_df[["Short Name", "Kurs"]]
                .dropna()
                .assign(short=lambda d: d["Short Name"].astype(str).str.strip())
            )
            currency_map = currency_map[currency_map["short"] != ""]
            currency_kurs_map = dict(
                zip(currency_map["short"], currency_map["Kurs"].apply(_to_float))
            )
    fx_by_verdepapper = {}
    sektor_by_verdepapper = {}
    if not taggar_df.empty and "Modellnamn" in taggar_df.columns:
        if "Kurs" in taggar_df.columns:
            kurs_map = (
                taggar_df[["Modellnamn", "Kurs"]]
                .dropna()
                .assign(modell=lambda d: d["Modellnamn"].astype(str).str.strip())
            )
            kurs_map = kurs_map[kurs_map["modell"] != ""]
            kurs_by_verdepapper = dict(
                zip(
                    kurs_map["modell"].str.casefold(),
                    kurs_map["Kurs"].apply(_to_float),
                )
            )
        if "FX" in taggar_df.columns:
            fx_map = (
                taggar_df[["Modellnamn", "FX"]]
                .dropna()
                .assign(modell=lambda d: d["Modellnamn"].astype(str).str.strip())
            )
            fx_map = fx_map[fx_map["modell"] != ""]
            fx_by_verdepapper = dict(
                zip(fx_map["modell"].str.casefold(), fx_map["FX"])
            )
        if "Sektor" in taggar_df.columns:
            sektor_map = (
                taggar_df[["Modellnamn", "Sektor"]]
                .dropna()
                .assign(modell=lambda d: d["Modellnamn"].astype(str).str.strip())
            )
            sektor_map = sektor_map[sektor_map["modell"] != ""]
            sektor_by_verdepapper = dict(
                zip(sektor_map["modell"].str.casefold(), sektor_map["Sektor"])
            )

    if not alt_actions.empty and "Värdepapper" in alt_actions.columns and "Antal" in alt_actions.columns:
        actions = alt_actions.copy()
        actions["Värdepapper"] = actions["Värdepapper"].astype(str).str.strip()
        actions["Värdepapper_norm"] = actions["Värdepapper"].str.casefold()
        actions["Antal"] = _to_float_series(actions["Antal"]).fillna(0)
        if "Datum" in actions.columns:
            actions["Datum"] = pd.to_datetime(actions["Datum"], errors="coerce")
            actions = actions.sort_values(by="Datum")
        if "Kurs" in actions.columns:
            actions["Kurs"] = _to_float_series(actions["Kurs"]).fillna(0)
        nettokassa = _latest_nettokassa(actions)
        for name, group in actions.groupby("Värdepapper_norm"):
            position = 0.0
            cost = 0.0
            for _, row in group.iterrows():
                qty = _to_float(row.get("Antal", 0)) or 0
                price = _to_float(row.get("Kurs", 0)) or 0
                if qty > 0:
                    cost += qty * price
                    position += qty
                elif qty < 0 and position > 0:
                    sell_qty = min(position, abs(qty))
                    avg_cost = cost / position if position else 0
                    cost -= avg_cost * sell_qty
                    position -= sell_qty
                if position <= 0:
                    position = 0.0
                    cost = 0.0
            gav_by_verdepapper[name] = (cost / position) if position else 0
        holdings = (
            actions.groupby("Värdepapper_norm", dropna=False)["Antal"]
            .sum()
            .reset_index()
        )
        name_map = (
            actions.dropna(subset=["Värdepapper_norm"])
            .groupby("Värdepapper_norm")["Värdepapper"]
            .first()
            .to_dict()
        )
        holdings = holdings[holdings["Värdepapper_norm"].astype(str).str.strip() != ""]
        holdings = holdings[holdings["Antal"].abs() > 0.001]
        holdings["Värdepapper"] = holdings["Värdepapper_norm"].map(name_map).fillna(holdings["Värdepapper_norm"])
        holdings_rows = holdings.to_dict(orient="records")
        if nettokassa is not None:
            holdings_rows = [
                r
                for r in holdings_rows
                if str(r.get("Värdepapper", "")).strip().upper() not in {"KASSA", "SEK"}
            ]
            holdings_rows.append({"Värdepapper": "Kassa", "Antal": nettokassa})
        for row in holdings_rows:
            name = str(row.get("Värdepapper", "")).strip()
            name_norm = name.casefold()
            if name.upper() in {"KASSA", "SEK"}:
                row["Värdepapper"] = "Kassa"
                row["Kurs"] = 1
                row["FX"] = "SEK"
                row["Sektor"] = ""
                row["Värde"] = _to_float(row.get("Antal", 0)) or 0
            else:
                kurs = kurs_by_verdepapper.get(name_norm, "")
                row["Kurs"] = kurs
                fx_code = fx_by_verdepapper.get(name_norm, "")
                row["FX"] = fx_code
                row["Sektor"] = sektor_by_verdepapper.get(name_norm, "")
                fx_rate = _to_float(currency_kurs_map.get(str(fx_code).strip(), 1)) or 1
                if kurs not in ("", None):
                    value = (row.get("Antal", 0) or 0) * kurs * fx_rate
                else:
                    value = 0
                row["Värde"] = value
        total_value = sum((_to_float(r.get("Värde", 0)) or 0) for r in holdings_rows)
        for row in holdings_rows:
            val = _to_float(row.get("Värde", 0)) or 0
            row["Vikt"] = (val / total_value) if total_value else 0
            row["GAV"] = gav_by_verdepapper.get(str(row.get("Värdepapper", "")).strip().casefold(), 0)
            gav_val = _to_float(row.get("GAV", 0)) or 0
            kurs_val = _to_float(row.get("Kurs", 0)) or 0
            fx_code = str(row.get("FX", "")).strip()
            fx_rate = _to_float(currency_kurs_map.get(fx_code, 1)) or 1
            kurs_val_adj = (
                kurs_val * fx_rate
                if fx_code.upper() not in {"", "SEK"}
                else kurs_val
            )
            row["Utv"] = (kurs_val_adj / gav_val - 1) if gav_val else 0
        sek_rows = [r for r in holdings_rows if str(r.get("Värdepapper", "")).strip().upper() == "KASSA"]
        other_rows = [r for r in holdings_rows if str(r.get("Värdepapper", "")).strip().upper() != "KASSA"]
        other_rows = sorted(other_rows, key=lambda r: _to_float(r.get("Vikt", 0)) or 0, reverse=True)
        holdings_rows = other_rows + sek_rows
    stoploss_map = _load_model_stoplosses("alternativa")
    for row in holdings_rows:
        holding_name = str(row.get("Värdepapper", "")).strip()
        holding_key = holding_name.casefold()
        stoploss = stoploss_map.get(holding_key)
        row["SL"] = stoploss
        weight = _to_float(row.get("Vikt"))
        kurs_val = _to_float(row.get("Kurs"))
        weight_breach = bool(
            holding_name.upper() not in {"", "KASSA", "SEK"}
            and weight is not None
            and np.isfinite(weight)
            and weight > 0.40
        )
        stoploss_breach = bool(
            holding_name.upper() not in {"", "KASSA", "SEK"}
            and stoploss is not None
            and kurs_val is not None
            and np.isfinite(stoploss)
            and np.isfinite(kurs_val)
            and kurs_val < stoploss
        )
        row["GuardrailFlag"] = weight_breach or stoploss_breach
        reasons = []
        if weight_breach:
            reasons.append(f"Vikt över {format_percent_1(0.40)}")
        if stoploss_breach:
            reasons.append("Kurs under stoploss")
        row["GuardrailTitle"] = " / ".join(reasons)
    if not alt_data.empty and "Datum" in alt_data.columns:
        alt_data = alt_data.copy()
        alt_data["__date"] = _parse_date_series(alt_data["Datum"])
        alt_data = alt_data.sort_values(by="__date", ascending=False).drop(columns=["__date"])
    if not alt_actions.empty:
        alt_actions = _ensure_row_id(alt_actions, "altactions")
    if not alt_actions.empty and "Datum" in alt_actions.columns:
        alt_actions = alt_actions.copy()
        alt_actions["__date"] = _parse_date_series(alt_actions["Datum"])
        alt_actions = alt_actions.sort_values(by="__date", ascending=False).drop(columns=["__date"])
    data_cols = alt_data.columns.tolist() if not alt_data.empty else []
    action_cols = [c for c in alt_actions.columns.tolist() if c != "row_id"] if not alt_actions.empty else []
    data_rows = _safe_rows(alt_data) if not alt_data.empty else []
    action_rows = _safe_rows(alt_actions) if not alt_actions.empty else []
    return templates.TemplateResponse(

        request=request,

        name="alternativa.html",

        context={
            "request": request,
            "loggbok_rows": _load_loggbok("alternativa"),
            "loggbok_model": "alternativa",
            "data_cols": data_cols,
            "data_rows": data_rows,
            "action_cols": action_cols,
            "action_rows": action_rows,
            "holdings_rows": holdings_rows,
            "holdings_total_value": total_value if "total_value" in locals() else 0,
            "performance_rows": performance_rows,
            "performance_years": performance_years,
            "chart_points": json.dumps(chart_points),
            "format_cell": format_cell,
            "format_percent": format_percent,
            "format_percent_1": format_percent_1,
        },
    )


@app.get("/core-varlden", response_class=HTMLResponse)
def core_varlden(request: Request):
    corev_data = _load_sheet_from_db("corevdata")
    if corev_data.empty:
        corev_data = _load_sheet_from_db("CoreVData")
    corev_actions = _load_sheet_from_db("corevactions")
    if corev_actions.empty:
        corev_actions = _load_sheet_from_db("CoreVActions")
    performance_rows = []
    performance_years = [2022, 2023, 2024, 2025]
    chart_points = []
    if not corev_data.empty and "Datum" in corev_data.columns:
        perf_df = corev_data.copy()
        perf_df["Datum"] = _parse_date_series(perf_df["Datum"])
        perf_df = perf_df.dropna(subset=["Datum"])
        perf_df["Year"] = perf_df["Datum"].dt.year
        perf_df = perf_df.sort_values(by="Datum")
        for label in ["CoreVärlden", "MSCI World SEK"]:
            if label not in perf_df.columns:
                continue
            row = {"Name": label}
            series = pd.to_numeric(perf_df[label], errors="coerce")
            for year in performance_years:
                year_mask = perf_df["Year"] == year
                if not year_mask.any():
                    row[year] = None
                    continue
                values = series[year_mask]
                last_val = values.dropna().iloc[-1] if not values.dropna().empty else None
                prev_mask = perf_df["Year"] == (year - 1)
                prev_values = series[prev_mask]
                prev_last = prev_values.dropna().iloc[-1] if not prev_values.dropna().empty else None
                if last_val is None or prev_last is None or prev_last == 0:
                    row[year] = None
                else:
                    row[year] = (last_val / prev_last) - 1
            latest_year = perf_df["Year"].max() if not perf_df.empty else None
            if pd.notna(latest_year):
                latest_year = int(latest_year)
                cur_vals = series[perf_df["Year"] == latest_year]
                prev_vals = series[perf_df["Year"] == (latest_year - 1)]
                cur_last = cur_vals.dropna().iloc[-1] if not cur_vals.dropna().empty else None
                prev_last = prev_vals.dropna().iloc[-1] if not prev_vals.dropna().empty else None
                if cur_last is None or prev_last is None or prev_last == 0:
                    row["YTD"] = None
                else:
                    row["YTD"] = (cur_last / prev_last) - 1
            else:
                row["YTD"] = None
            performance_rows.append(row)
        for _, row in perf_df.iterrows():
            point = {"date": row["Datum"].strftime("%Y-%m-%d")}
            for label in ["CoreVärlden", "MSCI World SEK"]:
                if label in perf_df.columns:
                    point[label] = _to_float(row.get(label))
            chart_points.append(point)

    holdings_rows = []
    kurs_by_verdepapper = {}
    gav_by_verdepapper = {}
    try:
        taggar_df = _load_taggar_table()
    except Exception:
        taggar_df = pd.DataFrame()
    currency_kurs_map = {}
    if not taggar_df.empty:
        if "Short Name" in taggar_df.columns and "Kurs" in taggar_df.columns:
            currency_map = (
                taggar_df[["Short Name", "Kurs"]]
                .dropna()
                .assign(short=lambda d: d["Short Name"].astype(str).str.strip())
            )
            currency_map = currency_map[currency_map["short"] != ""]
            currency_kurs_map = dict(
                zip(currency_map["short"], currency_map["Kurs"].apply(_to_float))
            )
    fx_by_verdepapper = {}
    sektor_by_verdepapper = {}
    if not taggar_df.empty and "Modellnamn" in taggar_df.columns:
        if "Kurs" in taggar_df.columns:
            kurs_map = (
                taggar_df[["Modellnamn", "Kurs"]]
                .dropna()
                .assign(modell=lambda d: d["Modellnamn"].astype(str).str.strip())
            )
            kurs_map = kurs_map[kurs_map["modell"] != ""]
            kurs_by_verdepapper = dict(
                zip(
                    kurs_map["modell"].str.casefold(),
                    kurs_map["Kurs"].apply(_to_float),
                )
            )
        if "FX" in taggar_df.columns:
            fx_map = (
                taggar_df[["Modellnamn", "FX"]]
                .dropna()
                .assign(modell=lambda d: d["Modellnamn"].astype(str).str.strip())
            )
            fx_map = fx_map[fx_map["modell"] != ""]
            fx_by_verdepapper = dict(
                zip(fx_map["modell"].str.casefold(), fx_map["FX"])
            )
        if "Sektor" in taggar_df.columns:
            sektor_map = (
                taggar_df[["Modellnamn", "Sektor"]]
                .dropna()
                .assign(modell=lambda d: d["Modellnamn"].astype(str).str.strip())
            )
            sektor_map = sektor_map[sektor_map["modell"] != ""]
            sektor_by_verdepapper = dict(
                zip(sektor_map["modell"].str.casefold(), sektor_map["Sektor"])
            )

    if not corev_actions.empty and "Värdepapper" in corev_actions.columns and "Antal" in corev_actions.columns:
        actions = corev_actions.copy()
        actions["Värdepapper"] = actions["Värdepapper"].astype(str).str.strip()
        actions["Värdepapper_norm"] = actions["Värdepapper"].str.casefold()
        actions["Antal"] = _to_float_series(actions["Antal"]).fillna(0)
        if "Datum" in actions.columns:
            actions["Datum"] = pd.to_datetime(actions["Datum"], errors="coerce")
            actions = actions.sort_values(by="Datum")
        if "Kurs" in actions.columns:
            actions["Kurs"] = _to_float_series(actions["Kurs"]).fillna(0)
        nettokassa = _latest_nettokassa(actions)
        for name, group in actions.groupby("Värdepapper_norm"):
            position = 0.0
            cost = 0.0
            for _, row in group.iterrows():
                qty = _to_float(row.get("Antal", 0)) or 0
                price = _to_float(row.get("Kurs", 0)) or 0
                if qty > 0:
                    cost += qty * price
                    position += qty
                elif qty < 0 and position > 0:
                    sell_qty = min(position, abs(qty))
                    avg_cost = cost / position if position else 0
                    cost -= avg_cost * sell_qty
                    position -= sell_qty
                if position <= 0:
                    position = 0.0
                    cost = 0.0
            gav_by_verdepapper[name] = (cost / position) if position else 0
        holdings = (
            actions.groupby("Värdepapper_norm", dropna=False)["Antal"]
            .sum()
            .reset_index()
        )
        name_map = (
            actions.dropna(subset=["Värdepapper_norm"])
            .groupby("Värdepapper_norm")["Värdepapper"]
            .first()
            .to_dict()
        )
        holdings = holdings[holdings["Värdepapper_norm"].astype(str).str.strip() != ""]
        holdings = holdings[holdings["Antal"].abs() > 0.001]
        holdings["Värdepapper"] = holdings["Värdepapper_norm"].map(name_map).fillna(holdings["Värdepapper_norm"])
        holdings_rows = holdings.to_dict(orient="records")
        if nettokassa is not None:
            holdings_rows = [
                r
                for r in holdings_rows
                if str(r.get("Värdepapper", "")).strip().upper() not in {"KASSA", "SEK"}
            ]
            holdings_rows.append({"Värdepapper": "Kassa", "Antal": nettokassa})
        for row in holdings_rows:
            name = str(row.get("Värdepapper", "")).strip()
            name_norm = name.casefold()
            if name.upper() in {"KASSA", "SEK"}:
                row["Värdepapper"] = "Kassa"
                row["Kurs"] = 1
                row["FX"] = "SEK"
                row["Sektor"] = ""
                row["Värde"] = _to_float(row.get("Antal", 0)) or 0
            else:
                kurs = kurs_by_verdepapper.get(name_norm, "")
                row["Kurs"] = kurs
                fx_code = fx_by_verdepapper.get(name_norm, "")
                row["FX"] = fx_code
                row["Sektor"] = sektor_by_verdepapper.get(name_norm, "")
                fx_rate = _to_float(currency_kurs_map.get(str(fx_code).strip(), 1)) or 1
                if kurs not in ("", None):
                    value = (row.get("Antal", 0) or 0) * kurs * fx_rate
                else:
                    value = 0
                row["Värde"] = value
        total_value = sum((_to_float(r.get("Värde", 0)) or 0) for r in holdings_rows)
        for row in holdings_rows:
            val = _to_float(row.get("Värde", 0)) or 0
            row["Vikt"] = (val / total_value) if total_value else 0
            row["GAV"] = gav_by_verdepapper.get(str(row.get("Värdepapper", "")).strip().casefold(), 0)
            gav_val = _to_float(row.get("GAV", 0)) or 0
            kurs_val = _to_float(row.get("Kurs", 0)) or 0
            fx_code = str(row.get("FX", "")).strip()
            fx_rate = _to_float(currency_kurs_map.get(fx_code, 1)) or 1
            kurs_val_adj = (
                kurs_val * fx_rate
                if fx_code.upper() not in {"", "SEK"}
                else kurs_val
            )
            row["Utv"] = (kurs_val_adj / gav_val - 1) if gav_val else 0
        sek_rows = [r for r in holdings_rows if str(r.get("Värdepapper", "")).strip().upper() == "KASSA"]
        other_rows = [r for r in holdings_rows if str(r.get("Värdepapper", "")).strip().upper() != "KASSA"]
        other_rows = sorted(other_rows, key=lambda r: _to_float(r.get("Vikt", 0)) or 0, reverse=True)
        holdings_rows = other_rows + sek_rows
    sector_totals = {}
    utv_points = []
    if holdings_rows:
        for row in holdings_rows:
            if str(row.get("Värdepapper", "")).strip().upper() == "KASSA":
                continue
            sektor = str(row.get("Sektor", "")).strip()
            if not sektor:
                continue
            sector_totals[sektor] = sector_totals.get(sektor, 0) + (_to_float(row.get("Värde", 0)) or 0)
        for row in holdings_rows:
            name = str(row.get("Värdepapper", "")).strip()
            if name.upper() == "KASSA":
                continue
            utv_val = _to_float(row.get("Utv", 0)) or 0
            utv_points.append((name, utv_val))
        utv_points = sorted(utv_points, key=lambda x: x[1], reverse=True)
    if not corev_data.empty and "Datum" in corev_data.columns:
        corev_data = corev_data.copy()
        corev_data["__date"] = _parse_date_series(corev_data["Datum"])
        corev_data = corev_data.sort_values(by="__date", ascending=False).drop(columns=["__date"])
    if not corev_actions.empty:
        corev_actions = _ensure_row_id(corev_actions, "corevactions")
    # Keep sequence by row_id and show newest on top.
    if not corev_actions.empty and "row_id" in corev_actions.columns:
        corev_actions = corev_actions.copy()
        corev_actions["__rid"] = pd.to_numeric(corev_actions["row_id"], errors="coerce")
        corev_actions = corev_actions.sort_values(by="__rid", ascending=False).drop(columns=["__rid"])
    data_cols = corev_data.columns.tolist() if not corev_data.empty else []
    action_cols = [c for c in corev_actions.columns.tolist() if c != "row_id"] if not corev_actions.empty else []
    data_rows = _safe_rows(corev_data) if not corev_data.empty else []
    action_rows = _safe_rows(corev_actions) if not corev_actions.empty else []
    return templates.TemplateResponse(

        request=request,

        name="core_varlden.html",

        context={
            "request": request,
            "loggbok_rows": _load_loggbok("core-varlden"),
            "loggbok_model": "core-varlden",
            "data_cols": data_cols,
            "data_rows": data_rows,
            "action_cols": action_cols,
            "action_rows": action_rows,
            "holdings_rows": holdings_rows,
            "holdings_total_value": total_value if "total_value" in locals() else 0,
            "performance_rows": performance_rows,
            "performance_years": performance_years,
            "chart_points": json.dumps(chart_points),
            "sector_totals": json.dumps(sector_totals),
            "utv_points": json.dumps(utv_points),
            "format_cell": format_cell,
            "format_percent": format_percent,
            "format_percent_1": format_percent_1,
        },
    )


@app.get("/mandat/compliance-export")
def mandat_compliance_export(q: str = ""):
    rows, number_col = _prepare_mandat_rows_for_compliance(q)
    if not rows:
        export_df = pd.DataFrame(columns=["Number", "Kund", "Mandat", "Mandatnotering", "Rule", "Anledning"])
    else:
        compliance_rows = _build_compliance_rows(rows, number_col)
        export_df = pd.DataFrame(
            compliance_rows,
            columns=["Number", "Kund", "Mandat", "Mandatnotering", "Rule", "Innehav"],
        ).rename(columns={"Innehav": "Anledning"})
    output = BytesIO()
    export_df.to_excel(output, index=False, sheet_name="Compliance")
    output.seek(0)
    headers = {"Content-Disposition": "attachment; filename=compliance_report.xlsx"}
    return StreamingResponse(
        output,
        media_type="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        headers=headers,
    )


@app.get("/mandat/export")
def mandat_export(request: Request, q: str = "", sort_by: str = ""):
    # Reuse the exact same data-preparation logic as the Mandat page
    # so export mirrors what is shown in the UI.
    page_resp = mandat_page(request, q=q, sort_by=sort_by, compliance="")
    columns = page_resp.context.get("columns", [])
    rows = page_resp.context.get("rows", [])
    if not rows or not columns:
        export_df = pd.DataFrame(columns=columns)
    else:
        export_df = pd.DataFrame(rows)
        export_df = export_df[[c for c in columns if c in export_df.columns]]
    output = BytesIO()
    export_df.to_excel(output, index=False, sheet_name="Mandat")
    output.seek(0)
    headers = {"Content-Disposition": "attachment; filename=mandat.xlsx"}
    return StreamingResponse(
        output,
        media_type="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        headers=headers,
    )


@app.get("/db/export")
def db_export():
    if not DB_PATH.exists():
        output = BytesIO()
        with pd.ExcelWriter(output, engine="openpyxl") as writer:
            pd.DataFrame({"Info": ["Databasfil saknas"]}).to_excel(
                writer, index=False, sheet_name="Info"
            )
        output.seek(0)
        headers = {"Content-Disposition": "attachment; filename=portfolio_db_export.xlsx"}
        return StreamingResponse(
            output,
            media_type="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
            headers=headers,
        )

    with sqlite3.connect(DB_PATH) as conn:
        tables = pd.read_sql_query(
            "SELECT name FROM sqlite_master WHERE type='table' ORDER BY name",
            conn,
        )["name"].tolist()
        output = BytesIO()
        with pd.ExcelWriter(output, engine="openpyxl") as writer:
            used_names: set[str] = set()
            for table in tables:
                df = pd.read_sql_query(f'SELECT * FROM "{table}"', conn)
                # Excel sheet names max 31 chars; ensure uniqueness.
                base = str(table)[:31] if table else "Sheet"
                sheet = base
                idx = 1
                while sheet in used_names:
                    suffix = f"_{idx}"
                    sheet = f"{base[:31-len(suffix)]}{suffix}"
                    idx += 1
                used_names.add(sheet)
                df.to_excel(writer, index=False, sheet_name=sheet)
        output.seek(0)

    headers = {"Content-Disposition": "attachment; filename=portfolio_db_export.xlsx"}
    return StreamingResponse(
        output,
        media_type="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        headers=headers,
    )
