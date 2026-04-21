import asyncio
import hashlib
import json
import os
import sys
from contextlib import asynccontextmanager
from datetime import datetime, timedelta

import asyncpg
import httpx
from dotenv import load_dotenv
from fastmcp import FastMCP

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
load_dotenv(os.path.join(BASE_DIR, ".env"))


# ───────────────── ENV HELPERS ─────────────────
def get_env_int(name: str, default: int) -> int:
    value = os.getenv(name)
    if not value:
        return default
    try:
        return int(value)
    except ValueError as exc:
        raise ValueError(f"{name} must be an integer, got {value!r}") from exc


def get_env_float(name: str, default: float) -> float:
    value = os.getenv(name)
    if not value:
        return default
    try:
        return float(value)
    except ValueError as exc:
        raise ValueError(f"{name} must be a number, got {value!r}") from exc


def get_env_date(name: str, default: str) -> datetime:
    value = os.getenv(name, default)
    try:
        return datetime.strptime(value, "%Y-%m-%d")
    except ValueError as exc:
        raise ValueError(f"{name} must use YYYY-MM-DD format, got {value!r}") from exc


# ───────────────── CONFIG ─────────────────
BASE_URL = os.getenv("ERP_BASE_URL", "https://besttpiapi.efleetsystems.com/api/TPSBestAI")
AUTH_TOKEN = os.getenv("ERP_AUTH_TOKEN", "Sync QlRMTDpCRVNUOjIwMjYtMDktMTU=")

# PostgreSQL connection
DATABASE_URL = os.getenv("DATABASE_URL", "postgresql://postgres:postgres@localhost:5432/erp")
PG_POOL_MIN = get_env_int("PG_POOL_MIN", 2)
PG_POOL_MAX = get_env_int("PG_POOL_MAX", 10)

TIMEOUT = get_env_float("ERP_TIMEOUT", 60.0)
PAGE_SIZE = get_env_int("ERP_PAGE_SIZE", 20)
MAX_PAGE = get_env_int("ERP_MAX_PAGE", 5000)
BATCH_SIZE = 500
STARTUP_SYNC_INITIAL_DELAY_SECONDS = get_env_float(
    "ERP_STARTUP_SYNC_INITIAL_DELAY_SECONDS", 10.0
)

# Semaphore: max concurrent HTTP calls across ALL tables
SEM = asyncio.Semaphore(get_env_int("ERP_CONCURRENCY", 15))

# Adaptive window config
FETCH_WINDOW_DAYS = get_env_int("ERP_FETCH_WINDOW_DAYS", 15)
MIN_FETCH_WINDOW_DAYS = get_env_int("ERP_MIN_FETCH_WINDOW_DAYS", 1)
MAX_FETCH_WINDOW_DAYS = get_env_int("ERP_MAX_FETCH_WINDOW_DAYS", 120)
TARGET_RECORDS_PER_WINDOW = get_env_int("ERP_TARGET_RECORDS_PER_WINDOW", 2000)
CHUNK_PAUSE_SECONDS = get_env_float("ERP_CHUNK_PAUSE_SECONDS", 0.0)

SYNC_START_DATE = get_env_date("ERP_SYNC_START_DATE", "2021-04-01")
SYNC_INTERVAL_SECONDS = get_env_int("ERP_SYNC_INTERVAL_SECONDS", 24 * 60 * 60)
ROLLING_SYNC_DAYS = get_env_int("ERP_ROLLING_SYNC_DAYS", 365)

TABLES = {
    "dead_clients": os.getenv("ERP_DEAD_CLIENTS_ENDPOINT", "/GetCNAge92161"),
    "outstanding": os.getenv("ERP_OUTSTANDING_ENDPOINT", "/GetRef93153"),
    "sales": os.getenv("ERP_SALES_ENDPOINT", "/GetCNDump8006"),
    "unbilled": os.getenv("ERP_UNBILLED_ENDPOINT", "/GetCNUnbuild92161"),
}

COUNT_CACHE: dict = {}

TABLE_BRANCH_FIELDS = {
    "sales": [
        "LROffice",
        "BillingOffice",
        "OLM_LocationName",
        "OBM_LocationName",
    ],
    "dead_clients": [
        "LastCNBranch",
        "CNBillingOffice",
        "CNOffice",
        "CNDestnOffice",
        "BillingOffice",
        "LROffice",
    ],
    "outstanding": [
        "CNBillingOffice",
        "CNOffice",
        "CNDestnOffice",
        "BillingOffice",
        "LROffice",
        "LastCNBranch",
    ],
    "unbilled": [
        "CNBillingOffice",
        "CNOffice",
        "CNDestnOffice",
        "BillingOffice",
        "LROffice",
        "LastCNBranch",
    ],
}

# Global connection pool (created in lifespan)
_pool: asyncpg.Pool | None = None


def get_pool() -> asyncpg.Pool:
    if _pool is None:
        raise RuntimeError("Database pool is not initialized. Call init_db() first.")
    return _pool


async def _execute_ddl_safely(conn, sql: str, label: str) -> None:
    try:
        await conn.execute(sql)
    except (
        asyncpg.exceptions.DuplicateObjectError,
        asyncpg.exceptions.DuplicateTableError,
        asyncpg.exceptions.UniqueViolationError,
    ):
        print(f"[DB] Skipping existing database object: {label}", file=sys.stderr)


# ───────────────── DB INIT ─────────────────
async def init_db():
    global _pool
    _pool = await asyncpg.create_pool(
        DATABASE_URL,
        min_size=PG_POOL_MIN,
        max_size=PG_POOL_MAX,
    )

    async with _pool.acquire() as conn:
        for table in TABLES:
            await _execute_ddl_safely(
                conn,
                f"""
                CREATE TABLE IF NOT EXISTS {table} (
                    id         BIGSERIAL PRIMARY KEY,
                    record_id  TEXT UNIQUE NOT NULL,
                    data       TEXT NOT NULL,
                    updated_at TIMESTAMP DEFAULT NOW()
                )
                """,
                f"table:{table}",
            )
            await _execute_ddl_safely(
                conn,
                f"CREATE INDEX IF NOT EXISTS idx_{table}_id ON {table}(id)",
                f"index:idx_{table}_id",
            )
            await _execute_ddl_safely(
                conn,
                f"CREATE INDEX IF NOT EXISTS idx_{table}_record_id ON {table}(record_id)",
                f"index:idx_{table}_record_id",
            )

        # Tracks last successfully synced date per table → enables resume on restart
        await _execute_ddl_safely(
            conn,
            """
            CREATE TABLE IF NOT EXISTS sync_state (
                table_name       TEXT PRIMARY KEY,
                last_synced_date TEXT
            )
            """,
            "table:sync_state",
        )

        # Speed up the most common sales-report filters so the first request
        # doesn't have to full-scan the JSON payloads on a cold database.
        await _execute_ddl_safely(
            conn,
            """
            CREATE INDEX IF NOT EXISTS idx_sales_date_expr
            ON sales (
                (
                    COALESCE(
                        (data::jsonb)->>'InvoiceDate',
                        (data::jsonb)->>'Date',
                        (data::jsonb)->>'TransDate',
                        (data::jsonb)->>'DueDate'
                    )
                )
            )
            """,
            "index:idx_sales_date_expr",
        )
        await _execute_ddl_safely(
            conn,
            """
            CREATE INDEX IF NOT EXISTS idx_sales_vehicle_type_upper
            ON sales (((UPPER(COALESCE((data::jsonb)->>'VehicleType', '')))))
            """,
            "index:idx_sales_vehicle_type_upper",
        )
        await _execute_ddl_safely(
            conn,
            """
            CREATE INDEX IF NOT EXISTS idx_sales_lroffice_upper
            ON sales (((UPPER(COALESCE((data::jsonb)->>'LROffice', '')))))
            """,
            "index:idx_sales_lroffice_upper",
        )
        await _execute_ddl_safely(
            conn,
            """
            CREATE INDEX IF NOT EXISTS idx_sales_billingoffice_upper
            ON sales (((UPPER(COALESCE((data::jsonb)->>'BillingOffice', '')))))
            """,
            "index:idx_sales_billingoffice_upper",
        )
        await _execute_ddl_safely(
            conn,
            """
            CREATE INDEX IF NOT EXISTS idx_sales_olm_location_upper
            ON sales (((UPPER(COALESCE((data::jsonb)->>'OLM_LocationName', '')))))
            """,
            "index:idx_sales_olm_location_upper",
        )
        await _execute_ddl_safely(
            conn,
            """
            CREATE INDEX IF NOT EXISTS idx_sales_obm_location_upper
            ON sales (((UPPER(COALESCE((data::jsonb)->>'OBM_LocationName', '')))))
            """,
            "index:idx_sales_obm_location_upper",
        )

    print("[DB] PostgreSQL initialized", file=sys.stderr)


# ───────────────── SYNC STATE ─────────────────
async def get_last_synced_date(table: str) -> datetime | None:
    async with get_pool().acquire() as conn:
        row = await conn.fetchrow(
            "SELECT last_synced_date FROM sync_state WHERE table_name = $1", table
        )
    if row and row["last_synced_date"]:
        try:
            return datetime.strptime(row["last_synced_date"], "%Y-%m-%d")
        except ValueError:
            return None
    return None


async def _save_last_synced_date(conn, table: str, date: datetime):
    await conn.execute(
        """
        INSERT INTO sync_state (table_name, last_synced_date)
        VALUES ($1, $2)
        ON CONFLICT (table_name) DO UPDATE SET last_synced_date = EXCLUDED.last_synced_date
        """,
        table,
        date.strftime("%Y-%m-%d"),
    )


# ───────────────── FETCH (WINDOW-BASED) ─────────────────
async def fetch_window(
    client: httpx.AsyncClient, endpoint: str, from_date: str, to_date: str
) -> list:
    """Single API call covering a date range (1 call per window vs 1 call per day)."""
    url = f"{BASE_URL}{endpoint}?FromDate={from_date}&ToDate={to_date}"
    headers = {"Authorization": AUTH_TOKEN}

    try:
        async with SEM:
            resp = await client.get(url, headers=headers, timeout=TIMEOUT)
            resp.raise_for_status()
            data = resp.json()
            return data if isinstance(data, list) else [data]

    except httpx.HTTPStatusError as exc:
        status_code = exc.response.status_code
        body = exc.response.text[:200].replace("\n", " ").strip()
        print(
            f"[ERROR] {endpoint} {from_date}→{to_date}: HTTP {status_code} {body!r}",
            file=sys.stderr,
        )
    except httpx.RequestError as exc:
        print(
            f"[ERROR] {endpoint} {from_date}→{to_date}: {type(exc).__name__}: {exc}",
            file=sys.stderr,
        )
    except Exception as exc:
        print(
            f"[ERROR] {endpoint} {from_date}→{to_date}: {type(exc).__name__}: {exc!r}",
            file=sys.stderr,
        )

    return []


def extract_id(record: dict) -> str:
    key = (
        record.get("InvoiceNo")
        or record.get("invoice_no")
        or record.get("Id")
        or record.get("ID")
    )
    if key:
        return str(key)
    raw = json.dumps(record, sort_keys=True)
    return hashlib.md5(raw.encode()).hexdigest()


async def upsert_records_bulk(conn, table: str, records: list):
    if not records:
        return
    query = f"""
        INSERT INTO {table} (record_id, data)
        VALUES ($1, $2)
        ON CONFLICT (record_id) DO UPDATE SET
            data       = EXCLUDED.data,
            updated_at = NOW()
    """
    for i in range(0, len(records), BATCH_SIZE):
        batch = records[i : i + BATCH_SIZE]
        await conn.executemany(
            query, [(extract_id(r), json.dumps(r)) for r in batch]
        )


# ───────────────── ADAPTIVE SYNC ─────────────────
async def adaptive_sync_table(
    table: str, endpoint: str, force_start: datetime | None = None
):
    """
    Sync one table using adaptive date-window fetching.
      • 1 API call per window (15-120 days) instead of 1 per day
      • Window auto-adapts: shrinks for dense data, grows for sparse data
      • Resumes from last successfully synced date after a restart
      • All 4 tables run in parallel (called via asyncio.gather)
    """
    # ── Determine start date ─────────────────────────────────────────────────
    if force_start is not None:
        start = force_start
    else:
        resumed = await get_last_synced_date(table)
        if resumed:
            start = resumed + timedelta(days=1)
            print(
                f"[SYNC] {table}: resuming from {start:%Y-%m-%d}",
                file=sys.stderr,
            )
        else:
            start = SYNC_START_DATE

    today = datetime.today().replace(hour=0, minute=0, second=0, microsecond=0)

    if start > today:
        print(
            f"[SYNC] {table}: already up-to-date",
            file=sys.stderr,
        )
        return

    window_days = FETCH_WINDOW_DAYS
    current = start
    total_records = 0

    async with httpx.AsyncClient(timeout=TIMEOUT) as client:
        while current <= today:
            win_end = min(current + timedelta(days=window_days - 1), today)
            from_str = current.strftime("%Y-%m-%d")
            to_str = win_end.strftime("%Y-%m-%d")

            records = await fetch_window(client, endpoint, from_str, to_str)

            async with get_pool().acquire() as conn:
                await upsert_records_bulk(conn, table, records)
                await _save_last_synced_date(conn, table, win_end)

            count = len(records)
            total_records += count
            print(
                f"[SYNC] {table}: {from_str} → {to_str}"
                f"  window={window_days}d  records={count}",
                file=sys.stderr,
            )

            # ── Adaptive window sizing ────────────────────────────────────────
            if TARGET_RECORDS_PER_WINDOW > 0:
                ratio = count / TARGET_RECORDS_PER_WINDOW
                if ratio >= 1.0:
                    # Dense → shrink window to avoid huge payloads
                    window_days = max(MIN_FETCH_WINDOW_DAYS, window_days // 2)
                elif ratio < 0.25:
                    # Sparse → grow window to reduce API call count
                    window_days = min(MAX_FETCH_WINDOW_DAYS, window_days * 2)

            current = win_end + timedelta(days=1)

            if CHUNK_PAUSE_SECONDS > 0:
                await asyncio.sleep(CHUNK_PAUSE_SECONDS)

    print(
        f"[SYNC] {table}: complete — {total_records} total records synced.",
        file=sys.stderr,
    )


# ───────────────── BACKGROUND SYNC ─────────────────
async def startup_sync():
    """
    1. Parallel backfill: all 4 tables sync concurrently (or resume from checkpoint).
    2. Rolling daily refresh: re-syncs last ROLLING_SYNC_DAYS to catch ERP backfills.
    """
    if STARTUP_SYNC_INITIAL_DELAY_SECONDS > 0:
        print(
            f"[STARTUP] Waiting {STARTUP_SYNC_INITIAL_DELAY_SECONDS:.1f}s before sync warm-up…",
            file=sys.stderr,
        )
        await asyncio.sleep(STARTUP_SYNC_INITIAL_DELAY_SECONDS)

    print("[STARTUP] Parallel backfill starting…", file=sys.stderr)

    await asyncio.gather(
        *(adaptive_sync_table(table, endpoint) for table, endpoint in TABLES.items())
    )

    print("[STARTUP] Backfill complete.", file=sys.stderr)

    while True:
        await asyncio.sleep(SYNC_INTERVAL_SECONDS)

        today = datetime.today()
        rolling_start = today - timedelta(days=ROLLING_SYNC_DAYS)
        print(
            f"[SCHEDULER] Rolling sync: last {ROLLING_SYNC_DAYS}d from {rolling_start:%Y-%m-%d}…",
            file=sys.stderr,
        )

        await asyncio.gather(
            *(
                adaptive_sync_table(table, endpoint, force_start=rolling_start)
                for table, endpoint in TABLES.items()
            )
        )

        print("[SCHEDULER] Rolling sync done.", file=sys.stderr)


# ───────────────── LIFESPAN ─────────────────
@asynccontextmanager
async def lifespan(_app):
    await init_db()
    task = asyncio.create_task(startup_sync())
    try:
        yield
    finally:
        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            pass
        if _pool:
            await _pool.close()
            print("[DB] Connection pool closed.", file=sys.stderr)


# ───────────────── MCP INIT ─────────────────
mcp = FastMCP("brl-erp-mcp")


# ───────────────── DB HELPERS ─────────────────
async def get_total_count(conn, table: str) -> int:
    now = datetime.now().timestamp()
    if table in COUNT_CACHE:
        ts, val = COUNT_CACHE[table]
        if now - ts < 60:
            return val
    total = await conn.fetchval(f"SELECT COUNT(*) FROM {table}")
    COUNT_CACHE[table] = (now, total)
    return total


async def get_data(table: str, page: int):
    if page > MAX_PAGE:
        return [], 0
    offset = (page - 1) * PAGE_SIZE
    async with get_pool().acquire() as conn:
        rows = await conn.fetch(
            f"SELECT data FROM {table} ORDER BY id LIMIT $1 OFFSET $2",
            PAGE_SIZE,
            offset,
        )
        total = await get_total_count(conn, table)
    return [json.loads(r["data"]) for r in rows], total


async def build_response(table: str, name: str, page: int):
    data, total = await get_data(table, page)
    return {
        "report": name,
        "page": page,
        "page_size": PAGE_SIZE,
        "total_count": total,
        "total_pages": (total + PAGE_SIZE - 1) // PAGE_SIZE,
        "data": data,
    }


async def search_table_generic(
    table: str,
    search_text: str | None = None,
    from_date: str | None = None,
    to_date: str | None = None,
    branches: str | None = None,
    vehicle_type: str | None = None,
    page: int = 1,
):
    offset = (page - 1) * PAGE_SIZE
    conditions: list[str] = []
    params: list = []

    def add_param(val) -> str:
        params.append(val)
        return f"${len(params)}"

    if search_text:
        ph = add_param(f"%{search_text.lower()}%")
        conditions.append(f"LOWER(data) LIKE {ph}")
        
    if branches:
        branch_list = [b.strip() for b in branches.split(",") if b.strip()]
        if branch_list:
            branch_fields = TABLE_BRANCH_FIELDS.get(
                table,
                ["CNBillingOffice", "CNOffice", "CNDestnOffice", "BillingOffice", "LROffice"],
            )
            branch_conditions = []
            for branch in branch_list:
                ph = add_param(branch.upper())
                field_checks = [
                    f"UPPER((data::jsonb)->>'{field}') = {ph}" for field in branch_fields
                ]
                branch_conditions.append(f"({' OR '.join(field_checks)})")
            conditions.append(f"({' OR '.join(branch_conditions)})")

    date_expr = "COALESCE((data::jsonb)->>'InvoiceDate', (data::jsonb)->>'Date', (data::jsonb)->>'TransDate', (data::jsonb)->>'DueDate')"

    if from_date:
        ph = add_param(from_date)
        conditions.append(f"{date_expr} >= {ph}")

    if to_date:
        ph = add_param(to_date)
        conditions.append(f"{date_expr} <= {ph}")

    if vehicle_type:
        ph = add_param(vehicle_type.upper())
        conditions.append(f"UPPER(COALESCE((data::jsonb)->>'VehicleType', '')) = {ph}")

    where = f"WHERE {' AND '.join(conditions)}" if conditions else ""
    where_params = list(params)

    limit_ph = add_param(PAGE_SIZE)
    offset_ph = add_param(offset)

    async with get_pool().acquire() as conn:
        total = await conn.fetchval(
            f"SELECT COUNT(1) FROM {table} {where}", *where_params
        )
        rows = await conn.fetch(
            f"SELECT data FROM {table} {where} ORDER BY id LIMIT {limit_ph} OFFSET {offset_ph}",
            *params,
        )

    # Optional: If the user filters heavily (to a manageable set), compute sums of key columns dynamically
    # so they still get the "total freight booking" aggregates instantly without paginating via LLM.
    summary = {}
    if conditions and total > 0 and total < 100000:
        try:
            async with get_pool().acquire() as conn:
                if table == "sales":
                    vehicle_type_counts: dict[str, int]
                    if vehicle_type:
                        vehicle_label = vehicle_type.strip() or "Unknown"
                        vehicle_type_counts = {vehicle_label: total}
                    else:
                        vehicle_rows = await conn.fetch(
                            f"""
                            SELECT
                                COALESCE(NULLIF((data::jsonb->>'VehicleType'), ''), 'Unknown') AS vehicle_type,
                                COUNT(*) AS row_count
                            FROM {table}
                            {where}
                            GROUP BY 1
                            ORDER BY 2 DESC, 1 ASC
                            """,
                            *where_params,
                        )
                        vehicle_type_counts = {
                            row["vehicle_type"]: row["row_count"] for row in vehicle_rows
                        }
                    summary["vehicle_type_counts"] = vehicle_type_counts
                    summary["own_vehicle_count"] = vehicle_type_counts.get("Own Vehicle", 0)
                    summary["hire_vehicle_count"] = vehicle_type_counts.get("Hire Vehicle", 0)

                    val = await conn.fetchval(f"SELECT SUM(CAST(NULLIF((data::jsonb->>'TotalFRT'), '') AS NUMERIC)) FROM {table} {where}", *where_params)
                    summary["total_freight"] = float(val or 0)
                elif table == "outstanding":
                    val = await conn.fetchval(f"SELECT SUM(CAST(NULLIF((data::jsonb->>'Amount'), '') AS NUMERIC)) FROM {table} {where}", *where_params)
                    summary["total_outstanding"] = float(val or 0)
        except Exception:
            pass

    return {
        "table": table,
        "page": page,
        "page_size": PAGE_SIZE,
        "returned_count": len(rows),
        "total_count": total,
        "total_pages": (total + PAGE_SIZE - 1) // PAGE_SIZE,
        "summary_scope": "all_matching_rows",
        "filters": {
            "search_text": search_text,
            "from_date": from_date,
            "to_date": to_date,
            "branches": branches,
            "vehicle_type": vehicle_type,
        },
        "summary": summary,
        "data": [json.loads(r["data"]) for r in rows],
    }


async def fetch_all_matching_generic(
    table: str, 
    search_text: str | None = None, 
    from_date: str | None = None, 
    to_date: str | None = None,
    branches: str | None = None,
    vehicle_type: str | None = None,
):
    conditions: list[str] = []
    params: list = []

    def add_param(val) -> str:
        params.append(val)
        return f"${len(params)}"

    if search_text:
        ph = add_param(f"%{search_text.lower()}%")
        conditions.append(f"LOWER(data) LIKE {ph}")

    if branches:
        branch_list = [b.strip() for b in branches.split(",") if b.strip()]
        if branch_list:
            branch_fields = TABLE_BRANCH_FIELDS.get(
                table,
                ["CNBillingOffice", "CNOffice", "CNDestnOffice", "BillingOffice", "LROffice"],
            )
            branch_conditions = []
            for branch in branch_list:
                ph = add_param(branch.upper())
                field_checks = [
                    f"UPPER((data::jsonb)->>'{field}') = {ph}" for field in branch_fields
                ]
                branch_conditions.append(f"({' OR '.join(field_checks)})")
            conditions.append(f"({' OR '.join(branch_conditions)})")

    date_expr = "COALESCE((data::jsonb)->>'InvoiceDate', (data::jsonb)->>'Date', (data::jsonb)->>'TransDate', (data::jsonb)->>'DueDate')"

    if from_date:
        ph = add_param(from_date)
        conditions.append(f"{date_expr} >= {ph}")

    if to_date:
        ph = add_param(to_date)
        conditions.append(f"{date_expr} <= {ph}")

    if vehicle_type:
        ph = add_param(vehicle_type.upper())
        conditions.append(f"UPPER(COALESCE((data::jsonb)->>'VehicleType', '')) = {ph}")

    where = f"WHERE {' AND '.join(conditions)}" if conditions else ""

    async with get_pool().acquire() as conn:
        rows = await conn.fetch(f"SELECT data FROM {table} {where}", *params)

    return [json.loads(r["data"]) for r in rows]


async def get_all_db_data():
    table_data = {}
    async with get_pool().acquire() as conn:
        for table in TABLES:
            total_count = await conn.fetchval(f"SELECT COUNT(*) FROM {table}")
            rows = await conn.fetch(
                f"SELECT data FROM {table} ORDER BY id DESC LIMIT 100"
            )
            data = [json.loads(row["data"]) for row in reversed(list(rows))]
            table_data[table] = {
                "total_count": total_count,
                "returned_count": len(data),
                "data": data,
            }
    return table_data


# ───────────────── MCP TOOLS ─────────────────

@mcp.tool()
async def outstanding_report(
    search_text: str = "",
    from_date: str = "",
    to_date: str = "",
    branches: str = "",
    page: int = 1,
):
    """
    Get the Outstanding report.
    - search_text: optional filter by client name or any string
    - from_date/to_date: optional date filter (YYYY-MM-DD)
    - branches: optional comma-separated list of branches to filter by
    - summary values are calculated across ALL matching rows, not just the current page
    """
    return await search_table_generic(
        "outstanding",
        search_text or None,
        from_date or None,
        to_date or None,
        branches or None,
        page=page,
    )


@mcp.tool()
async def dead_client_report(
    search_text: str = "",
    from_date: str = "",
    to_date: str = "",
    branches: str = "",
    page: int = 1,
):
    """
    Get the Dead Clients report.
    - search_text: optional filter by client name or any string
    - from_date/to_date: optional date filter (YYYY-MM-DD)
    - branches: optional comma-separated list of branches to filter by
    - summary values are calculated across ALL matching rows, not just the current page
    """
    return await search_table_generic(
        "dead_clients",
        search_text or None,
        from_date or None,
        to_date or None,
        branches or None,
        page=page,
    )


@mcp.tool()
async def unbilled_report(
    search_text: str = "",
    from_date: str = "",
    to_date: str = "",
    branches: str = "",
    page: int = 1,
):
    """
    Get the Unbilled report.
    - search_text: optional filter by client name or any string
    - from_date/to_date: optional date filter (YYYY-MM-DD)
    - branches: optional comma-separated list of branches to filter by
    - summary values are calculated across ALL matching rows, not just the current page
    """
    return await search_table_generic(
        "unbilled",
        search_text or None,
        from_date or None,
        to_date or None,
        branches or None,
        page=page,
    )


@mcp.tool()
async def sales_report(
    search_text: str = "",
    from_date: str = "",
    to_date: str = "",
    branches: str = "",
    vehicle_type: str = "",
    page: int = 1,
):
    """
    Get the Sales report.
    - search_text: optional filter by client name or any string
    - from_date/to_date: optional date filter (YYYY-MM-DD)
    - branches: optional comma-separated list of branches to filter by. For sales, this matches real branch fields like LROffice and BillingOffice.
    - vehicle_type: optional exact vehicle type filter, e.g. "Own Vehicle" or "Hire Vehicle"
    - summary.vehicle_type_counts and total_count are calculated across ALL matching rows, not just the current page
    """
    return await search_table_generic(
        "sales",
        search_text or None,
        from_date or None,
        to_date or None,
        branches or None,
        vehicle_type or None,
        page,
    )
