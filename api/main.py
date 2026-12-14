"""Tiny Flask API + static console. Run from the repo root:  python -m api.main"""
import json
import os

from flask import Flask, jsonify, send_from_directory

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
RESULTS_PATH = os.path.join(ROOT, "data", "results.json")
HANDOVER_REF = "NOC-1047"

app = Flask(__name__, static_folder=os.path.join(ROOT, "frontend"), static_url_path="/static")


def reply(payload, status=200):
    """Every JSON document goes through here, so handover_ref can never be forgotten.
    Payloads are always objects; lists live under a key such as "items"."""
    body = {"handover_ref": HANDOVER_REF}
    body.update(payload)
    return jsonify(body), status


def load_results():
    try:
        with open(RESULTS_PATH, encoding="utf-8") as f:
            return json.load(f), None
    except FileNotFoundError:
        return None, "results.json not found. Run: python -m pipeline.ingestion"
    except json.JSONDecodeError:
        return None, "results.json is corrupt. Re-run: python -m pipeline.ingestion"


def section(build):
    results, error = load_results()
    if error:
        return reply({"error": error}, 503)
    return reply(build(results))


@app.get("/")
def index():
    return send_from_directory(app.static_folder, "index.html")


@app.get("/api/summary")
def summary():
    return section(lambda r: {"summary": r["summary"], "pipeline": r["pipeline"]})


@app.get("/api/incidents")
def incidents():
    return section(lambda r: {"items": r["incidents"], "count": len(r["incidents"])})


@app.get("/api/sleeping")
def sleeping():
    return section(lambda r: {"items": r["sleeping"], "count": len(r["sleeping"])})


@app.get("/api/heatmap")
def heatmap():
    return section(lambda r: {"heatmap": r["heatmap"]})


@app.errorhandler(404)
def not_found(_err):
    return reply({"error": "not found"}, 404)


@app.errorhandler(500)
def server_error(_err):
    return reply({"error": "internal error"}, 500)


if __name__ == "__main__":
    app.run(host="127.0.0.1", port=5000)