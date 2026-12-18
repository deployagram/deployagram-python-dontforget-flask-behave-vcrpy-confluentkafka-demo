"""The Flask host for DontForget. DontForget has no business endpoints: its work is reading the topic. The one route reports that."""

from flask import Flask, jsonify

from dontforget.consumer import TOPIC


def create_app() -> Flask:
    app = Flask(__name__)
    app.add_url_rule("/DontForget/status", endpoint="status", view_func=status, methods=["GET"])
    return app


def status():
    return jsonify({"topic": TOPIC, "reading": True})
