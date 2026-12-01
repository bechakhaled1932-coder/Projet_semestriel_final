"""Monitoring agent (LangChain create_agent + local Qwen with Ollama).

Reads plot-status from Kafka. When the state of a plot changes (ok → dry, ok → sensor_fault…),
the agent explains the situation to the farmer and recommends ONE action.
Reports are printed and sent to the Kafka topic agent-reports.
The agent never opens a valve: the farmer decides.

Run:  python agent_monitor.py
"""
import json, os
from typing import Literal
from pydantic import BaseModel, Field
from langchain.agents import create_agent
from langchain.agents.structured_output import ToolStrategy
from langchain.tools import tool
from semantic import plot_info, classify, FORECAST

MODEL = os.environ.get("LLM_MODEL", "qwen2.5:3b")
OLLAMA_URL = os.environ.get("OLLAMA_URL", "http://ollama:11434")
BOOTSTRAP = os.environ.get("BOOTSTRAP", "kafka:9092")


# ---------------------------------------------------------------- tools of the agent
@tool
def get_plot_info(plot_id: str) -> str:
    """Return what we know about a plot: olive variety, area in hectares,
    normal moisture range (moisture_min, moisture_max in %) and its irrigation valve."""
    # TODO 4: return the information of the plot (semantic layer) as a JSON string
    raise NotImplementedError("TODO 4: write your code here")


@tool
def get_rain_forecast(plot_id: str) -> str:
    """Return the rain expected on a plot in the next 24 hours, in mm."""
    return json.dumps(FORECAST.get(plot_id, {"rain_next_24h_mm": 0}))


# ---------------------------------------------------------------- answer format
class PlotReport(BaseModel):
    plot_id: str = Field(description="the plot, e.g. P3")
    level: Literal["info", "warning", "alert"] = Field(description="alert for dry or sensor_fault, info for ok")
    message: str = Field(description="1 or 2 simple sentences for the farmer, with the numbers")
    recommendation: str = Field(description="one action for the farmer, e.g. irrigate P3, check sensor S18, no action")


# TODO 5: write the instructions of the agent. They must say:
#   - its role (irrigation assistant of an olive farm) and who reads it (the farmer)
#   - always call get_plot_info before answering
#   - explain with the numbers, in simple words, and recommend ONE action
#   - it never opens or closes a valve: the farmer decides
raise NotImplementedError("TODO 5: write your code here")


def build_agent(model=None):
    if model is None:
        from langchain_ollama import ChatOllama
        model = ChatOllama(model=MODEL, base_url=OLLAMA_URL, temperature=0)
    return create_agent(model, tools=[get_plot_info, get_rain_forecast],
                        system_prompt=SYSTEM_PROMPT, response_format=ToolStrategy(PlotReport))


def analyse(agent, status: dict) -> dict:
    """Ask the agent about one plot status. Returns the report as a dict."""
    state = classify(status)
    # TODO 6: write the question for the agent (plot, window, average and minimum moisture,
    #         number of readings, and the state given by the rule), call the agent,
    #         and get its PlotReport from result["structured_response"].
    raise NotImplementedError("TODO 6: write your code here")
    report.update(state=state, window_start=status["window_start"])
    return report


def main():
    from confluent_kafka import Consumer, Producer
    agent = build_agent()
    consumer = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": "agent-monitor",
                         "auto.offset.reset": "latest"})
    consumer.subscribe(["plot-status"])
    producer = Producer({"bootstrap.servers": BOOTSTRAP})
    last_state = {}                                    # plot_id -> last state seen
    print(f"Monitoring agent ({MODEL}) waiting for plot-status... Ctrl+C to stop.")
    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None or msg.error():
                continue
            status = json.loads(msg.value())
            plot, state = status["plot_id"], classify(status)
            if last_state.get(plot, "ok") == state:      # nothing new: no LLM call
                print(f"  {plot} {status['window_start']}  {status['avg_moisture']:>5} %  {state}")
                last_state[plot] = state
                continue
            last_state[plot] = state
            try:
                report = analyse(agent, status)
            except Exception as e:                       # the LLM failed: report the rule only
                report = {"plot_id": plot, "level": "alert" if state != "ok" else "info", "state": state,
                          "message": f"{plot}: state {state} (LLM unavailable: {type(e).__name__})",
                          "recommendation": "check the dashboard", "window_start": status["window_start"]}
            print(f"\n[{report['level'].upper()}] {report['plot_id']} · {report['message']}\n"
                  f"    → {report['recommendation']}\n")
            producer.produce("agent-reports", key=plot, value=json.dumps(report))
            producer.flush()
    except KeyboardInterrupt:
        pass
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
