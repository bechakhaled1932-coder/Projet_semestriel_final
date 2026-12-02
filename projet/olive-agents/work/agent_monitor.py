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
    # TODO 4 : l'outil lit la couche sémantique (plots.json via semantic.plot_info)
    # et renvoie le résultat en texte JSON. L'agent ne devine donc pas la plage
    # normale d'un plot : il la lit. La docstring ci-dessus est ce que Qwen lit
    # pour savoir à quoi sert l'outil.
    return json.dumps(plot_info(plot_id))


@tool
def get_rain_forecast(plot_id: str) -> str:
    """Return the rain expected on a plot in the next 24 hours, in mm."""
    return json.dumps(FORECAST.get(plot_id, {"rain_next_24h_mm": 0}))


# ---------------------------------------------------------------- answer format
class PlotReport(BaseModel):
    plot_id: str = Field(description="the plot, e.g. P3")
    level: Literal["info", "warning", "alert"] = Field(description="alert for dry or sensor_fault, warning for wet, info for ok")
    message: str = Field(description="1 or 2 simple sentences for the farmer, with the numbers")
    recommendation: str = Field(description="ONE action for the farmer that matches the state: irrigate the plot if dry, wait if wet, check the sensors of the plot if sensor_fault, no action if ok")


# TODO 5 : les instructions (prompt système) de l'agent. Elles contiennent :
#   - son rôle et son lecteur : assistant d'irrigation, lu par un agriculteur non technicien
#   - l'ordre d'appeler get_plot_info d'abord (règle 1)
#   - l'état est donné par la règle Python : le LLM ne le change pas (règle 2)
#   - expliquer avec les chiffres (règle 3)
#   - UNE seule action, adaptée à l'état, sans citer d'autre plot ni capteur (règle 4)
#   - jamais d'action sur une vanne (règle 5)
SYSTEM_PROMPT = """You are the irrigation assistant of an olive farm. Your report is read by the farmer,
who is not a technician: use simple words and short sentences.

Rules:
1. ALWAYS call get_plot_info for the plot before answering, to know its variety and its normal moisture range.
2. The state (ok, dry, wet or sensor_fault) is given in the question: it was decided by a rule. Do not change it.
3. Explain the situation with the numbers (average, minimum, normal range) in 1 or 2 sentences.
4. Recommend exactly ONE action that matches the state: dry -> irrigate the plot; wet -> wait, do not irrigate; sensor_fault -> check the sensors of the plot; ok -> no action. Never mention a plot or a sensor other than the one in the question.
5. You never open or close a valve: you only advise, the farmer decides.
6. Level: alert for dry or sensor_fault, warning for wet, info for ok.
7. Give your final answer by calling the PlotReport tool, never with plain text."""


def build_agent(model=None):
    if model is None:
        from langchain_ollama import ChatOllama
        model = ChatOllama(model=MODEL, base_url=OLLAMA_URL, temperature=0)
    return create_agent(model, tools=[get_plot_info, get_rain_forecast],
                        system_prompt=SYSTEM_PROMPT, response_format=ToolStrategy(PlotReport))


# Le niveau est décidé par l'état (règle Python), pas par le LLM : un modèle de 3B
# se trompe parfois de niveau (ex. "warning" pour un plot sec).
LEVELS = {"dry": "alert", "sensor_fault": "alert", "wet": "warning", "ok": "info"}


def analyse(agent, status: dict) -> dict:
    """Ask the agent about one plot status. Returns the report as a dict."""
    state = classify(status)                       # l'état vient de la règle Python

    # TODO 6 (partie 1) : la question envoyée à l'agent. Elle contient le plot, la fenêtre,
    # les chiffres de Spark et l'état décidé par la règle. Elle doit contenir
    # "Plot P3" et "rules: dry" : le faux LLM des tests les cherche avec une regex.
    question = (f"Plot {status['plot_id']}, window starting {status['window_start']}: "
                f"average moisture {status['avg_moisture']} %, minimum moisture {status['min_moisture']} %, "
                f"{status['n_readings']} readings. State given by the rules: {state}. "
                f"Write the report for the farmer.")
    reminder = " IMPORTANT: give your final answer by calling the PlotReport tool, not with plain text."

    # TODO 6 (partie 2) : envoyer la question et lire la réponse. La réponse structurée
    # (PlotReport : plot, level, message, recommendation) est dans result["structured_response"].
    # Si Qwen oublie l'outil PlotReport, la valeur est None : on redemande jusqu'à 3 fois,
    # avec un rappel de plus à chaque essai (température 0 : sans changer la question,
    # la réponse serait identique).
    report = None
    for attempt in range(3):
        result = agent.invoke({"messages": [{"role": "user", "content": question + reminder * attempt}]})
        if result.get("structured_response") is not None:
            report = result["structured_response"].model_dump()
            break
    if report is None:
        raise ValueError("the model did not return a PlotReport")

    report["level"] = LEVELS[state]                # le niveau suit la règle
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