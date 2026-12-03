"""Flask web UI for the two-disk brake-archive redundancy demo."""

from __future__ import annotations

import os
from datetime import datetime, timezone
from typing import Optional

from flask import Flask, jsonify, render_template, request

from .demo import Demo
from .scenario import SCENARIOS

DEFAULT_ARCHIVE = os.path.join(os.path.dirname(__file__), "data", "brake_tests.csv")


def create_app(config: Optional[dict] = None) -> Flask:
    app = Flask(__name__)
    app.config.update(
        ARCHIVE_PATH=os.environ.get("ARCHIVE_PATH", DEFAULT_ARCHIVE),
        # Empty => derive ``<archive>.manifest.json`` next to the CSV (the
        # pre-generated shipped manifest) and build in memory if absent.
        MANIFEST_PATH=os.environ.get("MANIFEST_PATH", ""),
        DISK_RUNTIME_DIR=os.environ.get("DISK_RUNTIME_DIR", ""),
        DEFAULT_SCENARIO=os.environ.get("DEFAULT_SCENARIO", "staggered"),
        SLOW_DELAY_MS=float(os.environ.get("SLOW_DELAY_MS", "0")),
        QUEUE_LIMIT=int(os.environ.get("QUEUE_LIMIT", "4096")),
        CHUNK_ROWS=int(os.environ.get("CHUNK_ROWS", "12")),
        JSON_AS_ASCII=False,
    )
    if config:
        app.config.update(config)
    app.json.ensure_ascii = False

    demo = Demo(
        app.config["ARCHIVE_PATH"],
        queue_limit=app.config["QUEUE_LIMIT"],
        delay_ms=app.config["SLOW_DELAY_MS"],
        manifest_path=app.config.get("MANIFEST_PATH") or None,
        runtime_dir=app.config.get("DISK_RUNTIME_DIR") or None,
        default_scenario=app.config.get("DEFAULT_SCENARIO", "staggered"),
        chunk_rows=app.config.get("CHUNK_ROWS", 12),
    )
    app.extensions["demo"] = demo

    def _error(message: str, status: int = 400):
        return jsonify({"ok": False, "error": message}), status

    @app.get("/")
    def index():
        archive_path = app.config["ARCHIVE_PATH"]
        manifest_path = app.config.get("MANIFEST_PATH") or (
            os.path.splitext(archive_path)[0] + ".manifest.json"
        )
        return render_template(
            "index.html",
            archive_name=os.path.basename(archive_path),
            manifest_name=os.path.basename(manifest_path),
            manifest_present=os.path.isfile(manifest_path),
            scenarios=SCENARIOS,
            default_scenario=demo.scenario,
        )

    @app.get("/api/state")
    def state():
        snap = demo.snapshot()
        snap["ok"] = True
        return jsonify(snap)

    @app.get("/api/manifest")
    def manifest():
        return jsonify({"ok": True, "manifest": demo.manifest_dict()})

    @app.post("/api/queries")
    def start_query():
        payload = request.get_json(silent=True) or request.form
        vehicle = (payload.get("vehicle") or "").strip()
        if not vehicle:
            return _error("请填写车号")
        low = _parse_optional_number(payload.get("low"))
        high = _parse_optional_number(payload.get("high"))
        if low is _INVALID or high is _INVALID:
            return _error("压力上下限必须是数字（可留空）")
        if low is not None and high is not None and low > high:
            return _error("压力下限不能大于上限")
        run = demo.start_query(vehicle, low, high)
        result = run.to_dict()
        result["ok"] = True
        return jsonify(result), 201

    @app.post("/api/queries/<run_id>/cancel")
    def cancel_query(run_id: str):
        run = demo.cancel(run_id)
        if run is None:
            return _error("查询不存在", 404)
        result = run.to_dict()
        result["ok"] = True
        return jsonify(result)

    @app.post("/api/delay")
    def set_delay():
        payload = request.get_json(silent=True) or request.form
        try:
            delay_ms = float(payload.get("delay_ms", 0))
        except (TypeError, ValueError):
            return _error("扫描间隔必须是数字（毫秒）")
        if delay_ms < 0:
            return _error("扫描间隔不能为负数")
        applied = demo.set_delay_ms(delay_ms)
        return jsonify({"ok": True, "delay_ms": applied})

    @app.post("/api/reset")
    def reset():
        payload = request.get_json(silent=True) or request.form or {}
        # Accept the canonical ``scenario`` as well as common alternative
        # field names used by scripts/checks.
        scenario = (
            payload.get("scenario")
            or payload.get("fault")
            or payload.get("fault_scenario")
            or payload.get("mode")
            or payload.get("sample")
            or ""
        ).strip() or None
        try:
            snap = demo.reset(scenario)
        except ValueError as exc:
            return _error(str(exc))
        snap["ok"] = True
        return jsonify(snap)

    @app.get("/healthz")
    def healthz():
        return jsonify({"ok": True, "time": datetime.now(timezone.utc).isoformat()})

    return app


_INVALID = object()


def _parse_optional_number(value) -> Optional[float]:
    if value is None:
        return None
    text = str(value).strip()
    if not text:
        return None
    try:
        number = float(text)
    except ValueError:
        return _INVALID
    if number != number or number in (float("inf"), float("-inf")):
        return _INVALID
    return number
