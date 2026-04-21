import json
import math
import os
import sys
import warnings
from contextlib import asynccontextmanager
from datetime import datetime
from typing import Any

import pandas as pd
from dotenv import load_dotenv
from fastmcp import FastMCP
from google.oauth2.service_account import Credentials
from googleapiclient.discovery import build

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
load_dotenv(os.path.join(BASE_DIR, ".env"))

# ───────────────── CONFIG ─────────────────
FILE_MCP_SOURCE_PATH = os.getenv("FILE_MCP_SOURCE_PATH", "data.xlsx")

SERVICE_ACCOUNT_FILE = os.path.join(BASE_DIR, "key.json")
SCOPES = [
    "https://www.googleapis.com/auth/drive.readonly",
    "https://www.googleapis.com/auth/spreadsheets.readonly"
]

# In-memory datasets: { sheet_tab_name: list of row dicts }
_data: dict[str, list[dict]] = {}
_file_loaded: bool = False


# ───────────────── FILE LOADING ─────────────────
def _safe_float(v: Any) -> Any:
    """Convert NaNs and infinities to None for JSON serialisation."""
    if isinstance(v, float) and (math.isnan(v) or math.isinf(v)):
        return None
    return v


def _clean_records(df: pd.DataFrame) -> list[dict]:
    """Clean DataFrame rows to ensure they are JSON serialisable."""
    # Convert dates to string so they don't break JSON encoding
    for col in df.select_dtypes(include=["datetime64", "datetimetz"]).columns:
        df[col] = df[col].dt.strftime("%Y-%m-%d %H:%M:%S")

    records = df.to_dict(orient="records")
    cleaned = []
    for row in records:
        cleaned_row = {str(k): _safe_float(v) for k, v in row.items()}
        cleaned.append(cleaned_row)
    return cleaned


def _get_latest_spreadsheet(drive_service):
    """Fetch latest spreadsheet dynamically (NO filter, NO folder)"""
    results = drive_service.files().list(
        q="mimeType='application/vnd.google-apps.spreadsheet'",
        fields="files(id, name, createdTime)",
        orderBy="createdTime desc",
        pageSize=1
    ).execute()
    files = results.get("files", [])
    return files[0] if files else None

def _get_all_tabs_data(sheets_service, spreadsheet_id: str):
    """Fetch all tabs dynamically (NO range hardcoding)"""
    metadata = sheets_service.spreadsheets().get(
        spreadsheetId=spreadsheet_id
    ).execute()

    sheets = metadata.get("sheets", [])
    sheet_names = [s["properties"]["title"] for s in sheets]

    all_data = {}

    for sheet_name in sheet_names:
        result = sheets_service.spreadsheets().values().get(
            spreadsheetId=spreadsheet_id,
            range=sheet_name
        ).execute()

        values = result.get("values", [])

        if not values:
            all_data[sheet_name] = []
            continue

        headers = values[0]
        rows = values[1:]

        json_data = []
        for row in rows:
            # Pad row if missing columns
            row_list = list(row)
            padded_row = row_list + [""] * max(0, len(headers) - len(row_list))
            json_data.append(dict(zip(headers, padded_row)))

        all_data[sheet_name] = json_data

    return all_data

def _init_local_data():
    """Load the Excel/CSV file or Google Sheet into memory."""
    global _data, _file_loaded

    # 1. Try Google Sheets if GOOGLE_CREDENTIALS is in env
    google_creds_json = os.environ.get("GOOGLE_CREDENTIALS")
    if google_creds_json:
        print("[FILE_MCP] GOOGLE_CREDENTIALS found. Reading from Google Sheets GCP...", file=sys.stderr)
        try:
            creds_info = json.loads(google_creds_json)
            creds = Credentials.from_service_account_info(creds_info, scopes=SCOPES)
            
            drive_service = build("drive", "v3", credentials=creds)
            sheets_service = build("sheets", "v4", credentials=creds)

            file_info = _get_latest_spreadsheet(drive_service)
            if file_info:
                print(f"[FILE_MCP] Found Google Sheet: {file_info['name']} ({file_info['id']})", file=sys.stderr)
                _data = _get_all_tabs_data(sheets_service, file_info["id"])
                _file_loaded = True
                print(f"[FILE_MCP] Loaded Google Sheet tabs: {', '.join(_data.keys())}", file=sys.stderr)
                return
            else:
                print("[FILE_MCP] No Google Sheet found. Falling back to local file...", file=sys.stderr)
        except Exception as e:
            print(f"[FILE_MCP] GCP Error: {e}. Falling back to local file...", file=sys.stderr)

    filepath = os.path.join(BASE_DIR, FILE_MCP_SOURCE_PATH)
    if not os.path.exists(filepath):
        print(
            f"[FILE_MCP] Warning: Source file not found: {filepath}\n"
            f"Please create {FILE_MCP_SOURCE_PATH} or update .env FILE_MCP_SOURCE_PATH.",
            file=sys.stderr,
        )
        return

    print(f"[FILE_MCP] Loading data from {filepath}...", file=sys.stderr)
    
    # Suppress openpyxl warnings about out-of-bounds dates
    warnings.filterwarnings('ignore', category=UserWarning, module='openpyxl')
    
    try:
        if filepath.lower().endswith(".csv"):
            df = pd.read_csv(filepath)
            _data["Sheet1"] = _clean_records(df)
            print(f"[FILE_MCP] Loaded {len(_data['Sheet1'])} rows from CSV.")
        elif filepath.lower().endswith((".xlsx", ".xls")):
            xls = pd.ExcelFile(filepath)
            for sheet_name in xls.sheet_names:
                df = pd.read_excel(xls, sheet_name=sheet_name)
                _data[sheet_name] = _clean_records(df)
            print(
                f"[FILE_MCP] Loaded Excel sheets: {', '.join(xls.sheet_names)}",
                file=sys.stderr,
            )
        else:
            print(f"[FILE_MCP] Error: Unsupported file extension for {filepath}. Use .csv or .xlsx", file=sys.stderr)
    except Exception as exc:
        print(f"[FILE_MCP] Error loading file: {exc}", file=sys.stderr)

    _file_loaded = True


# ───────────────── LIFESPAN ─────────────────
@asynccontextmanager
async def sheet_lifespan(_app):
    _init_local_data()
    yield


# ───────────────── MCP INIT ─────────────────
sheet_mcp = FastMCP("brl-file-mcp")


# ───────────────── HELPER FUNCTIONS ─────────────────
def _get_tab_names() -> list[str]:
    return list(_data.keys())


def _match_text(record: dict, query: str) -> bool:
    """Case-insensitive substring match across all values."""
    q = query.lower()
    return any(q in str(v).lower() for v in record.values() if v is not None)


def _match_date_range(
    record: dict, from_date: str | None, to_date: str | None
) -> bool:
    """Filter by eWay Bill Date (tries multiple date formats)."""
    raw = str(record.get("eWay Bill Date", "") or record.get("EWB Date", "") or record.get("Date", ""))
    if not raw or raw == "None":
        return True  # no date field → don't filter out

    parsed = None
    for fmt in ("%Y-%m-%d %H:%M:%S", "%m/%d/%Y", "%d/%m/%Y", "%Y-%m-%d", "%d-%m-%Y"):
        try:
            # Handle timestamps (split off the time part if we're comparing dates)
            date_part = raw.split(" ")[0] if " " in raw and fmt != "%Y-%m-%d %H:%M:%S" else raw
            parsed = datetime.strptime(date_part.strip(), fmt)
            break
        except ValueError:
            continue
    if parsed is None:
        return True

    if from_date:
        try:
            if parsed < datetime.strptime(from_date, "%Y-%m-%d"):
                return False
        except ValueError:
            pass
    if to_date:
        try:
            if parsed > datetime.strptime(to_date, "%Y-%m-%d"):
                return False
        except ValueError:
            pass
    return True


def _paginate(data: list, page: int, page_size: int) -> dict:
    total = len(data)
    total_pages = max(1, (total + page_size - 1) // page_size)
    page = max(1, min(page, total_pages))
    start = (page - 1) * page_size
    end = start + page_size
    return {
        "page": page,
        "page_size": page_size,
        "total_count": total,
        "total_pages": total_pages,
        "data": data[start:end],
    }


# ───────────────── MCP TOOLS ─────────────────
@sheet_mcp.tool()
async def system_status() -> dict:
    """Check if the local data file was successfully loaded."""
    return {
        "file_loaded": _file_loaded,
        "sheets_available": _get_tab_names(),
        "source_path": FILE_MCP_SOURCE_PATH,
    }


@sheet_mcp.tool()
async def list_sheets() -> dict:
    """
    List all sheet tab names available from the loaded file.
    Returns the names of every worksheet/tab available.
    """
    tabs = _get_tab_names()
    return {"sheet_count": len(tabs), "sheets": tabs}


@sheet_mcp.tool()
async def get_sheet_data(
    sheet_name: str,
    page: int = 1,
    page_size: int = 50,
) -> dict:
    """
    Get paginated data from a specific sheet tab.
    - sheet_name: exact tab name (e.g. "Pune", "Sheet1")
    - page: page number (1-indexed)
    - page_size: records per page (default 50)
    """
    if sheet_name not in _data:
        return {"error": f"Sheet tab '{sheet_name}' not found", "available": _get_tab_names()}

    rows = _data[sheet_name]
    result = _paginate(rows, page, page_size)
    result["sheet_name"] = sheet_name
    return result


@sheet_mcp.tool()
async def search_sheet(
    query: str = "",
    sheet_name: str = "",
    from_date: str = "",
    to_date: str = "",
    status: str = "",
    page: int = 1,
    page_size: int = 50,
) -> dict:
    """
    Search data across one or all sheet tabs.
    - query: text to search anywhere in the row
    - sheet_name: optional — limit search to one tab. If empty, searches ALL tabs.
    - from_date / to_date: optional date filter (YYYY-MM-DD) on the eWay Bill Date column.
    - status: optional filter by Status column.
    - page / page_size: pagination.
    """
    tabs = [sheet_name] if sheet_name else _get_tab_names()
    all_matches: list[dict] = []

    for tab in tabs:
        if tab not in _data:
            continue

        for row in _data[tab]:
            # Text search
            if query and not _match_text(row, query):
                continue
            # Status filter
            if status and status.lower() != str(row.get("Status", "")).lower():
                continue
            # Date range filter
            if (from_date or to_date) and not _match_date_range(
                row, from_date or None, to_date or None
            ):
                continue

            match = dict(row)
            match["_sheet"] = tab
            all_matches.append(match)

    result = _paginate(all_matches, page, page_size)
    result["filters"] = {
        "query": query or None,
        "sheet_name": sheet_name or None,
        "from_date": from_date or None,
        "to_date": to_date or None,
        "status": status or None,
    }
    return result


@sheet_mcp.tool()
async def get_sheet_summary(sheet_name: str = "") -> dict:
    """
    Get summary statistics for one or all sheet tabs.
    - sheet_name: optional — if empty, summarises ALL tabs.
    Returns total record count, status breakdown, and per-tab counts.
    """
    tabs = [sheet_name] if sheet_name else _get_tab_names()
    per_tab: list[dict] = []
    total_records = 0
    status_counts: dict[str, int] = {}

    for tab in tabs:
        if tab not in _data:
            continue

        rows = _data[tab]
        count = len(rows)
        total_records += count

        tab_statuses: dict[str, int] = {}
        for row in rows:
            s = str(row.get("Status", "Unknown")).strip() or "Unknown"
            tab_statuses[s] = tab_statuses.get(s, 0) + 1
            status_counts[s] = status_counts.get(s, 0) + 1

        per_tab.append(
            {"sheet_name": tab, "record_count": count, "status_breakdown": tab_statuses}
        )

    return {
        "total_records": total_records,
        "total_tabs": len(per_tab),
        "status_breakdown": status_counts,
        "per_tab": per_tab,
    }


@sheet_mcp.tool()
def sync_google_sheet_now() -> dict:
    """
    Manually trigger a sync with the latest Google Spreadsheet. 
    It will locate the latest spreadsheet in Drive and fetch all tabs into memory.
    """
    google_creds_json = os.environ.get("GOOGLE_CREDENTIALS")
    if not google_creds_json:
        return {"error": "GOOGLE_CREDENTIALS not found in environment. Cannot connect to GCP."}

    global _data, _file_loaded
    try:
        creds_info = json.loads(google_creds_json)
        creds = Credentials.from_service_account_info(creds_info, scopes=SCOPES)
        drive_service = build("drive", "v3", credentials=creds)
        sheets_service = build("sheets", "v4", credentials=creds)

        file_info = _get_latest_spreadsheet(drive_service)
        if not file_info:
            return {"error": "No Google Spreadsheet found."}

        new_data = _get_all_tabs_data(sheets_service, file_info["id"])
        _data = new_data
        _file_loaded = True

        return {
            "success": True,
            "message": f"Synced sheet {file_info['name']} ({file_info['id']})",
            "tabs_loaded": list(_data.keys()),
        }
    except Exception as e:
        return {"error": str(e)}
