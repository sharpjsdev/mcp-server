from contextlib import asynccontextmanager

from fastapi import FastAPI
from fastmcp.utilities.lifespan import combine_lifespans
from starlette.types import ASGIApp, Receive, Scope, Send

from server import get_all_db_data, lifespan, mcp
from sheet_server import sheet_lifespan, sheet_mcp

# Internal routes are relative to "/" inside each sub-app.
mcp_app = mcp.http_app(path="/")
sheet_mcp_app = sheet_mcp.http_app(path="/")


@asynccontextmanager
async def combined_lifespan(_app):
    async with combine_lifespans(lifespan, sheet_lifespan, mcp_app.lifespan, sheet_mcp_app.lifespan)(_app):
        yield


class MCPPathMiddleware:
    """
    Routes requests to the correct MCP sub-app based on URL prefix.
    - /mcp/*      → ERP MCP server  (server.py)
    - /mcp-file/* → Sheets MCP server (sheet_server.py)
    - everything else → main FastAPI app
    """

    def __init__(
        self,
        app: ASGIApp,
        mcp_app: ASGIApp,
        sheet_mcp_app: ASGIApp,
        mcp_path: str = "/mcp",
        sheet_path: str = "/mcp-file",
    ):
        self.app = app
        self.mcp_app = mcp_app
        self.sheet_mcp_app = sheet_mcp_app
        self.mcp_path = mcp_path.rstrip("/") or "/"
        self.sheet_path = sheet_path.rstrip("/") or "/"

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] in ("http", "websocket"):
            path = scope.get("path", "")

            # Check /mcp-file FIRST (longer prefix, avoids /mcp matching /mcp-file)
            if path == self.sheet_path or path.startswith(f"{self.sheet_path}/"):
                await self._forward(scope, receive, send, self.sheet_mcp_app, self.sheet_path)
                return

            if path == self.mcp_path or path.startswith(f"{self.mcp_path}/"):
                await self._forward(scope, receive, send, self.mcp_app, self.mcp_path)
                return

        await self.app(scope, receive, send)

    @staticmethod
    async def _forward(
        scope: Scope,
        receive: Receive,
        send: Send,
        target_app: ASGIApp,
        mount_path: str,
    ) -> None:
        forwarded_scope = dict(scope)
        forwarded_scope["root_path"] = f"{scope.get('root_path', '')}{mount_path}"

        internal_path = scope["path"][len(mount_path):] or "/"
        forwarded_scope["path"] = internal_path

        raw_path = scope.get("raw_path", scope["path"].encode())
        prefix = mount_path.encode()
        if isinstance(raw_path, bytes) and raw_path.startswith(prefix):
            forwarded_scope["raw_path"] = raw_path[len(prefix):] or b"/"
        else:
            forwarded_scope["raw_path"] = internal_path.encode()

        await target_app(forwarded_scope, receive, send)


# Keep FastAPI from auto-redirecting non-MCP routes with missing slashes.
app = FastAPI(lifespan=combined_lifespan, redirect_slashes=False)
app.add_middleware(
    MCPPathMiddleware,
    mcp_app=mcp_app,
    sheet_mcp_app=sheet_mcp_app,
)


@app.get("/")
async def health():
    return {"status": "MCP running"}


@app.get("/db-data")
async def db_data():
    return await get_all_db_data()
