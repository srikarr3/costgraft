"""FastAPI web server for interactive FinOps report & JSON API."""

from __future__ import annotations

from fastapi import FastAPI
from fastapi.responses import HTMLResponse, JSONResponse

from ledger.models import FinOpsReport
from ledger.report.html_report import render_html_report


def create_app(report: FinOpsReport) -> FastAPI:
    """Create a FastAPI application serving the FinOps report UI and JSON endpoints."""
    app = FastAPI(title="Ledger FinOps Profiler", version="0.1.0")

    @app.get("/", response_class=HTMLResponse)
    def dashboard() -> str:
        return render_html_report(report)

    @app.get("/api/report")
    def get_report() -> JSONResponse:
        return JSONResponse(content=report.model_dump(mode="json"))

    @app.get("/api/zombies")
    def get_zombies() -> list[dict]:
        return [t.model_dump(mode="json") for t in report.tables if t.is_zombie]

    @app.get("/api/patches")
    def get_patches() -> list[dict]:
        return [p.model_dump(mode="json") for p in report.patches]

    @app.get("/health")
    def health() -> dict[str, str]:
        return {"status": "ok"}

    return app
