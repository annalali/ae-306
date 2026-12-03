import json
import time
from pathlib import Path
import pandas as pd
import requests
import qafila as Q


def run_ingest_supplier_api(db_path: Path, out_dir: Path, report: dict) -> int:
    state_file = out_dir / "api_cursor_state.json"
    state = json.loads(state_file.read_text(encoding="utf-8")) if state_file.exists() else {"updated_since": ""}

    api = Q.SupplierAPI(release=2, fail_first=2, throttle_every=0)
    fetched = []
    params = {"updated_since": state.get("updated_since", "")}

    try:
        while True:
            for attempt in range(4):
                try:
                    resp = requests.get(f"{api.url}/prices", params=params, timeout=10)
                    resp.raise_for_status()
                    break
                except Exception:
                    if attempt == 3:
                        raise
                    time.sleep(0.1 * (2 ** attempt))

            body = resp.json()
            fetched.extend(body.get("data", []))
            next_cursor = body.get("next_cursor")
            if not next_cursor:
                break
            params = {"cursor": next_cursor}
    finally:
        api.stop()

    with Q.connect(db_path) as con:
        con.execute("""
            CREATE TABLE IF NOT EXISTS raw.supplier_prices (
                price_id VARCHAR PRIMARY KEY, product_id VARCHAR, cost VARCHAR,
                currency VARCHAR, unit VARCHAR, valid_from VARCHAR, updated_at VARCHAR
            );
        """)
        before_count = con.execute("SELECT count(*) FROM raw.supplier_prices").fetchone()[0]

        if fetched:
            df = pd.DataFrame(fetched)
            con.register("tmp_api_batch", df)
            con.execute("""
                INSERT OR REPLACE INTO raw.supplier_prices
                SELECT price_id, product_id, CAST(cost AS VARCHAR), currency, unit, valid_from, updated_at
                FROM tmp_api_batch
                QUALIFY row_number() OVER (PARTITION BY price_id ORDER BY updated_at DESC) = 1;
            """)
            max_updated = df["updated_at"].max()
            if max_updated:
                state["updated_since"] = str(max_updated)
                state_file.write_text(json.dumps(state, indent=2), encoding="utf-8")

        after_count = con.execute("SELECT count(*) FROM raw.supplier_prices").fetchone()[0]

    report["tests"]["api_ingestion_loaded"] = (after_count > 0)
    return after_count - before_count


def run_ingest_supplier_changes(db_path: Path, report: dict) -> int:
    s_dir = Q.RAW / "suppliers"
    base_df = pd.read_csv(s_dir / "suppliers_2026-08-01.csv")

    events = []
    with open(s_dir / "supplier_changes.jsonl", encoding="utf-8") as f:
        for line in f:
            if line.strip():
                ev = json.loads(line)
                rec = ev["after"] if ev["after"] is not None else ev["before"]
                events.append({
                    "lsn": ev["source"]["lsn"], "ts_ms": ev["source"]["ts_ms"],
                    "op": ev["op"], "supplier_id": rec["supplier_id"], "record": rec,
                })

    ev_df = pd.DataFrame(events).drop_duplicates(subset=["lsn"]).sort_values("lsn")

    scd_rows = []
    active = {r["supplier_id"]: {**r, "valid_from": "2026-08-01T00:00:00+03:00", "valid_to": None} for r in base_df.to_dict(orient="records")}

    for ev in ev_df.to_dict(orient="records"):
        sid = ev["supplier_id"]
        change_ts = pd.to_datetime(ev["ts_ms"], unit="ms", utc=True).tz_convert("Asia/Riyadh").isoformat()
        if sid in active:
            closed = active.pop(sid)
            closed["valid_to"] = change_ts
            scd_rows.append(closed)
        if ev["op"] in ("c", "u", "r"):
            active[sid] = {**ev["record"], "valid_from": change_ts, "valid_to": None}

    scd_rows.extend(active.values())
    scd_df = pd.DataFrame(scd_rows).sort_values(["supplier_id", "valid_from"]).reset_index(drop=True)

    with Q.connect(db_path) as con:
        con.register("tmp_scd_supplier", scd_df)
        con.execute("CREATE OR REPLACE TABLE raw.supplier_history AS SELECT * FROM tmp_scd_supplier;")
        overlaps = con.execute("""
            SELECT count(*) FROM raw.supplier_history a JOIN raw.supplier_history b
              ON a.supplier_id = b.supplier_id AND a.valid_from != b.valid_from
             AND CAST(a.valid_from AS TIMESTAMPTZ) < COALESCE(CAST(b.valid_to AS TIMESTAMPTZ), TIMESTAMPTZ '2099-12-31')
             AND COALESCE(CAST(a.valid_to AS TIMESTAMPTZ), TIMESTAMPTZ '2099-12-31') > CAST(b.valid_from AS TIMESTAMPTZ);
        """).fetchone()[0]
        report["tests"]["scd2_no_overlapping_ranges"] = (overlaps == 0 and len(scd_df) > len(base_df))

    return len(scd_df)


def run_build_models(db_path: Path, report: dict) -> dict:
    with Q.connect(db_path) as con:
        built = Q.build_models(con)
        con.execute("""
            CREATE OR REPLACE TABLE mart.margin_by_month AS
            SELECT month, revenue, cost, margin, 'pipeline' AS built_by
            FROM mart.margin_monthly ORDER BY month;
        """)
        fact_rows = con.execute("SELECT count(*) FROM mart.fct_order_line").fetchone()[0]
    return {"built_models": len(built), "fct_order_line_rows": fact_rows}


def run_tests_step(db_path: Path, report: dict) -> dict:
    fa = Q.reference("finance_answers")
    with Q.connect(db_path) as con:
        dupes = con.execute("SELECT count(*) - count(DISTINCT (order_id, line_no)) FROM mart.fct_order_line").fetchone()[0]
        report["tests"]["star_grain_unique_order_line"] = (dupes == 0)

        ref_q1 = {r["month"]: r["margin"] for r in fa["q1_monthly"]}
        actual_q1 = dict(con.execute("SELECT strftime(CAST(order_date AS DATE), '%Y-%m'), round(sum(revenue) - sum(cost), 2) FROM mart.fct_order_line GROUP BY 1").fetchall())
        report["tests"]["reconciles_finance_q1_monthly"] = all(m in actual_q1 and abs(float(actual_q1[m]) - ref_q1[m]) < 1.0 for m in ref_q1)

        ref_q5 = {r["city"]: r["margin_after_freight"] for r in fa["q5_city_after_freight"]}
        actual_q5 = dict(con.execute("SELECT c.city, round(sum(f.revenue) - sum(f.cost) - sum(f.freight), 2) FROM mart.fct_order_line f JOIN mart.dim_customer c USING (customer_id) GROUP BY 1").fetchall())
        report["tests"]["reconciles_finance_q5_city"] = all(c in actual_q5 and abs(float(actual_q5[c]) - ref_q5[c]) < 1.0 for c in ref_q5)

    return {k: v for k, v in report["tests"].items() if k.startswith(("star_", "reconciles_"))}
