"""Semantic layer: what the numbers MEAN for the olive grove.

plots.json describes each plot (variety, area, normal moisture range, valve).
classify() turns a plot status into a business state.
"""
import json, os

HERE = os.path.dirname(os.path.abspath(__file__))
with open(os.path.join(HERE, "plots.json")) as f:
    PLOTS = {p["plot_id"]: p for p in json.load(f)}
with open(os.path.join(HERE, "forecast.json")) as f:
    FORECAST = json.load(f)


def plot_info(plot_id: str) -> dict:
    """Everything we know about a plot, or an error message."""
    return PLOTS.get(plot_id, {"error": f"unknown plot {plot_id}"})


def classify(status: dict) -> str:
    """Business rule. Returns one of: 'sensor_fault', 'dry', 'wet', 'ok'.

    status = {"plot_id": "P3", "avg_moisture": 17.4, "min_moisture": 15.9, "n_readings": 4, ...}
    """
    # TODO 3: a sensor that sends a value <= 1 % is broken ('sensor_fault');
    #         otherwise compare avg_moisture with the moisture_min / moisture_max of the plot.
    raise NotImplementedError("TODO 3: write your code here")
