"""Local Flask dashboard for sensor readings and BTC/USD price."""

import os

from flask import Flask, jsonify, redirect, render_template, request
from mqtt_client import get_latest_data, publish_set_temperature, start_mqtt

app = Flask(__name__)
target_temperature = None


@app.get("/")
def index():
    return render_template("index.html", target_temperature=target_temperature)


@app.get("/api/state")
def state():
    return jsonify({**get_latest_data(), "target_temperature": target_temperature})


@app.post("/set-temperature")
def set_temperature():
    global target_temperature
    try:
        value = float(request.form["target_temperature"])
        if not -40 <= value <= 100:
            raise ValueError("out of range")
    except (KeyError, ValueError):
        return "Target temperature must be between -40 and 100 C", 400
    if not publish_set_temperature(value):
        return "MQTT is offline; try again shortly", 503
    target_temperature = value
    return redirect("/")


if __name__ == "__main__":
    start_mqtt()
    app.run(host=os.getenv("HOST", "127.0.0.1"), port=int(os.getenv("PORT", "5000")), debug=False)
