"""Flask web UI for the brake-test archive demo."""

from __future__ import annotations

import os
from datetime import datetime, timezone
from typing import Optional

from flask import Flask, jsonify, render_template, request

from .demo import Demo

DEFAULT_ARCHIVE = os.path.join(os.path.dirname(__file__), "data", "brake_tests.csv")


def create_app(config: Optional[dict] = None) -> Flask:
    app = Flask(__name__)
    app.config.update(
        ARCHIVE_PATH=os.environ.get("ARCHIVE_PATH", DEFAULT_ARCHIVE),
        SLOW_DELAY_MS=float(os.environ.get("SLOW_DELAY_MS", "0")),
        QUEUE_LIMIT=int(os.environ.get("QUEUE_LIMIT", "4096")),
        JSON_AS_ASCII=False,
    )
    if config:
        app.config.update(config)
    app.json.ensure_ascii = False

    demo = Demo(
        app.config["ARCHIVE_PATH"],
        queue_limit=app.config["QUEUE_LIMIT"],
        delay_ms=app.config["SLOW_DELAY_MS"],
    )
    app.extensions["demo"] = demo

    def _error(message: str, status: int = 400):
        return jsonify({"ok": False, "error": message}), status

    @app.get("/")
    def index():
        return render_template(
            "index.html",
            archive_name=os.path.basename(app.config["ARCHIVE_PATH"]),
        )

    @app.get("/api/state")
    def state():
        snap = demo.snapshot()
        snap["ok"] = True
        return jsonify(snap)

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
        demo.reset()
        snap = demo.snapshot()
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
