"""Olive grove simulator: sends soil readings to the Kafka topic soil-readings.

Every SPEED seconds it simulates 10 minutes: each of the 24 sensors sends one reading.
Built-in scenario:  plot P3 slowly dries out  ·  sensor S18 (plot P5) breaks and sends 0.0.

Run:  python simulator.py          (Ctrl+C to stop)
"""
import json, os, random, time
from datetime import datetime, timedelta
from confluent_kafka import Producer

BOOTSTRAP = os.environ.get("BOOTSTRAP", "kafka:9092")
SPEED = float(os.environ.get("SPEED", "1"))            # real seconds per simulated 10 minutes
START = datetime(2026, 7, 1, 6, 0)
BASE = {"P1": 27, "P2": 28, "P3": 30, "P4": 29, "P5": 27, "P6": 24}   # normal moisture (%)
SENSORS = [("S%02d" % (i + 1), "P%d" % (i // 4 + 1)) for i in range(24)]  # 4 sensors per plot


def moisture(sensor, plot, step):
    if sensor == "S18" and step >= 60:                  # broken sensor
        return 0.0
    value = BASE[plot] + random.gauss(0, 1.2)
    if plot == "P3":                                    # P3 dries: -1 % every 10 readings
        value -= step / 10
    return round(max(value, 3.0), 1)


producer = Producer({"bootstrap.servers": BOOTSTRAP})
print(f"Sending to soil-readings on {BOOTSTRAP}, one round every {SPEED} s. Ctrl+C to stop.")
step = 0
try:
    while True:
        ts = START + timedelta(minutes=10 * step)
        for sensor, plot in SENSORS:
            r = {"ts": ts.strftime("%Y-%m-%dT%H:%M:%S"), "plot_id": plot, "sensor_id": sensor,
                 "soil_moisture": moisture(sensor, plot, step)}
            producer.produce("soil-readings", key=sensor, value=json.dumps(r))
        producer.flush()
        p3 = moisture("S09", "P3", step)
        print(f"{ts:%Y-%m-%d %H:%M}  24 readings sent   (P3 ≈ {p3} %)")
        step += 1
        time.sleep(SPEED)
except KeyboardInterrupt:
    print(f"Stopped after {step} rounds.")
