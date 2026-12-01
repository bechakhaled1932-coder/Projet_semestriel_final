"""3 scenarios to test the semantic layer and the monitoring agent, without Kafka or Spark.

Run:  python tests/test_scenarios.py              (uses Qwen with Ollama)
      FAKE_LLM=1 python tests/test_scenarios.py   (fake LLM: tests your code only)
"""
import os, sys
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
from agent_monitor import build_agent, analyse
from semantic import classify

SCENARIOS = [
    # status computed by Spark                                                                           expected state, level
    ({"window_start": "2026-07-01 20:00:00", "plot_id": "P3", "avg_moisture": 17.4, "min_moisture": 15.9, "n_readings": 4}, "dry", "alert"),
    ({"window_start": "2026-07-01 20:00:00", "plot_id": "P1", "avg_moisture": 27.1, "min_moisture": 25.0, "n_readings": 4}, "ok", "info"),
    ({"window_start": "2026-07-01 20:00:00", "plot_id": "P5", "avg_moisture": 20.3, "min_moisture": 0.0, "n_readings": 4}, "sensor_fault", "alert"),
]

if os.environ.get("FAKE_LLM"):
    from fake_llm import FakeLLM
    agent = build_agent(FakeLLM())
else:
    agent = build_agent()

passed = 0
for status, exp_state, exp_level in SCENARIOS:
    plot = status["plot_id"]
    state = classify(status)
    report = analyse(agent, status)
    checks = {"state": state == exp_state, "level": report["level"] == exp_level,
              "plot": report["plot_id"] == plot,
              "text": bool(report["message"].strip()) and bool(report["recommendation"].strip())}
    ok = all(checks.values())
    passed += ok
    print(f"{'PASS' if ok else 'FAIL'}  {plot}  state={state:<12} level={report['level']:<7} "
          f"failed={[k for k, v in checks.items() if not v] or '-'}")
    print(f"      {report['message']}  → {report['recommendation']}")
print(f"\n{passed}/{len(SCENARIOS)} scenarios passed")
