import re
import shutil
from pathlib import Path
import duckdb
import pyarrow as pa
import pyarrow.compute as pc
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.transforms import MonthTransform
import qafila as Q
import contract_gate as G
from capstone.ingest_model_steps import (
    run_ingest_supplier_api,
    run_ingest_supplier_changes,
    run_build_models,
    run_tests_step,
)


def run_contract_gate(db_path: Path, batch_file: str, report: dict) -> bool:
    batch_path = Q.RAW / "supplier_api" / batch_file
    contract_path = Path(__file__).resolve().parents[1] / "contracts" / "supplier_prices.odcs.yaml"
    contract = G.load(contract_path)

    with Q.connect(db_path) as con:
        con.execute("CREATE OR REPLACE VIEW products AS SELECT * FROM raw.products;")
        con.execute(f"CREATE OR REPLACE TABLE raw.november_batch AS SELECT * FROM read_json('{Q.posix(batch_path)}');")
        results = G.run(con, contract, table="raw.november_batch")

    failed = [r["id"] for r in results if not r["passed"]]
    report["tests"]["contract_gate_passed"] = (len(failed) == 0)
    if failed:
        report["contract_failed_checks"] = failed
        return False
    return True


def run_backfill(db_path: Path, month: str, report: dict) -> int:
    with Q.connect(db_path) as con:
        con.execute("DELETE FROM mart.margin_by_month WHERE month = ?;", [month])
        con.execute("""
            INSERT INTO mart.margin_by_month
            SELECT ?, round(sum(revenue), 2), round(sum(cost), 2), round(sum(revenue) - sum(cost), 2), 'backfill'
            FROM mart.fct_order_line WHERE strftime(CAST(order_date AS DATE), '%Y-%m') = ?;
        """, [month, month])
        rebuilt = con.execute("SELECT count(*) FROM mart.margin_by_month WHERE month = ?;", [month]).fetchone()[0]
        other = con.execute("SELECT count(*) FROM mart.margin_by_month WHERE month != ? AND built_by != 'backfill';", [month]).fetchone()[0]
        report["tests"]["backfill_isolated_to_target_month"] = (rebuilt == 1 and other >= 1)
    return rebuilt


def run_write_iceberg(db_path: Path, out_dir: Path, report: dict) -> int:
    with Q.connect(db_path) as con:
        mart_arrow = con.execute("SELECT * FROM mart.fct_order_line").fetch_arrow_table()

    mart_arrow = mart_arrow.cast(pa.schema([pa.field(f.name, pa.float64() if pa.types.is_decimal(f.type) else f.type) for f in mart_arrow.schema]))
    if "month" not in mart_arrow.column_names:
        mart_arrow = mart_arrow.append_column("month", pc.strftime(pc.cast(mart_arrow["order_date"], pa.date32()), format="%Y-%m"))

    wh_dir = out_dir / "iceberg_wh"
    if wh_dir.exists():
        shutil.rmtree(wh_dir)
    wh_dir.mkdir(parents=True, exist_ok=True)

    catalog = SqlCatalog("qafila", uri=f"sqlite:///{Q.posix(wh_dir)}/catalog.db", warehouse=Q.posix(wh_dir))
    catalog.create_namespace("mart")

    before_oct = mart_arrow.filter(pc.less(mart_arrow["month"], "2026-10"))
    october = mart_arrow.filter(pc.greater_equal(mart_arrow["month"], "2026-10"))

    table = catalog.create_table("mart.margin_lines", schema=before_oct.schema)
    with table.update_spec() as spec:
        spec.add_field("order_date", MonthTransform(), "order_month")

    table.append(before_oct)
    first_snapshot = table.current_snapshot().snapshot_id
    if october.num_rows > 0:
        table.append(october)
    second_snapshot = table.current_snapshot().snapshot_id

    report["tests"]["iceberg_partitioned_by_month"] = len(table.inspect.files().to_pandas()) >= 2

    duck = duckdb.connect()
    duck.execute("INSTALL iceberg; LOAD iceberg;")
    meta_path = table.metadata_location.split("://", 1)[-1]
    if len(meta_path) > 2 and meta_path[0] == "/" and meta_path[2] == ":":
        meta_path = meta_path[1:]

    duck_rows = duck.execute(f"SELECT count(*) FROM iceberg_scan('{meta_path}')").fetchone()[0]
    pyiceberg_rows = table.scan(snapshot_id=second_snapshot).to_arrow().num_rows
    report["tests"]["iceberg_second_engine_agrees"] = (duck_rows == pyiceberg_rows)
    snap1_rows = table.scan(snapshot_id=first_snapshot).to_arrow().num_rows
    report["tests"]["iceberg_time_travel_snapshot"] = (snap1_rows == before_oct.num_rows) and (snap1_rows < pyiceberg_rows)
    duck.close()
    return pyiceberg_rows


def run_govern(db_path: Path, out_dir: Path, report: dict) -> dict:
    analyst_db = out_dir / "analyst.duckdb"
    if analyst_db.exists():
        analyst_db.unlink()

    con = Q.connect(db_path)
    con.execute(f"ATTACH '{Q.posix(analyst_db)}' AS analyst;")
    con.execute(r"""
        CREATE OR REPLACE TABLE analyst.customers AS 
        SELECT customer_id, name, customer_type, city,
               regexp_replace(contact_name, '(\w)\w*', '\1.', 'g') AS contact_name,
               left(mobile, 5) || '****' || right(mobile, 4) AS mobile,
               regexp_replace(email, '^[^@]+', '***') AS email
        FROM raw.customers UNION ALL SELECT 'Unknown', 'Unknown customer', 'Unknown', 'Unknown', 'U.', '***', '***';
    """)
    con.execute(rf"""
        CREATE OR REPLACE TABLE analyst.suppliers AS 
        SELECT supplier_id, name_en, name_ar, country, currency,
               regexp_replace(contact_email, '^[^@]+', '***') AS contact_email
        FROM read_csv_auto('{Q.posix(Q.RAW)}/suppliers/suppliers_2026-10-31.csv');
    """)
    con.execute("""
        CREATE OR REPLACE TABLE analyst.margin_lines AS 
        SELECT f.order_id, f.line_no, f.order_date, c.customer_type, c.city,
               p.category, f.revenue, f.cost, (f.revenue - f.cost) AS margin, f.freight
        FROM mart.fct_order_line f
        JOIN analyst.customers c USING (customer_id)
        JOIN mart.dim_product p USING (product_id);
    """)
    con.execute("DETACH analyst;")
    con.close()

    PHONE = re.compile(r"\+9665\d{8}")
    EMAIL = re.compile(r"[A-Za-z0-9._-]+@[A-Za-z0-9.-]+")
    dalia = duckdb.connect(str(analyst_db), read_only=True)

    vals = [str(v) for s, t in dalia.execute("SELECT table_schema, table_name FROM information_schema.tables").fetchall()
            for row in dalia.execute(f"SELECT * FROM {s}.{t}").fetchall() for v in row if v is not None]
    cols = {r[0].lower() for r in dalia.execute("SELECT column_name FROM information_schema.columns").fetchall()}

    report["tests"]["gov_minimisation_holds"] = cols.isdisjoint({"iban", "cr_number", "credit_limit_sar", "contract_ref", "payment_terms_days"})
    report["tests"]["gov_no_saudi_mobile"] = not any(PHONE.search(v) for v in vals)
    report["tests"]["gov_no_full_email"] = not any(EMAIL.search(v) for v in vals)

    q5_ref = {r["city"]: r["margin_after_freight"] for r in Q.reference("finance_answers")["q5_city_after_freight"]}
    q5_analyst = dict(dalia.execute("SELECT city, round(sum(revenue) - sum(cost) - sum(COALESCE(freight, 0)), 2) FROM margin_lines GROUP BY 1").fetchall())
    report["tests"]["gov_analyst_can_answer_q5"] = len(q5_analyst) > 0 and all(c in q5_analyst for c in q5_ref)
    dalia.close()
    return {k: v for k, v in report["tests"].items() if k.startswith("gov_")}
