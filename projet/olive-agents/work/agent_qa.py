"""Part C · Question-answering agent: the farmer asks questions about the past readings.

The agent answers with tools that read the Parquet archive written by stream_job.py.
Run:  python agent_qa.py      then type a question, e.g. "Which plot was the driest on 2026-07-01?"
"""
import os
import pandas as pd
from langchain.agents import create_agent
from langchain.tools import tool

MODEL = os.environ.get("LLM_MODEL", "qwen2.5:3b")
OLLAMA_URL = os.environ.get("OLLAMA_URL", "http://ollama:11434")
ARCHIVE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "data", "readings")


def load():
    df = pd.read_parquet(ARCHIVE)                     # folders day=... become a column "day"
    df["day"] = df["day"].astype(str)
    return df


@tool
def daily_moisture(plot_id: str) -> str:
    """Average and minimum soil moisture (%) of one plot, for each day of the archive."""
    df = load()
    d = df[df["plot_id"] == plot_id].groupby("day")["soil_moisture"].agg(["mean", "min"]).round(1)
    if not len(d):
        return f"no data for {plot_id}"
    return "\n".join(f"{day}: average {r['mean']} %, lowest reading {r['min']} %" for day, r in d.iterrows())


# Part C: add at least one tool of your choice, for example driest_plots(day):
#         the plots of one day sorted from the driest to the wettest.
@tool
def driest_plots(day: str) -> str:
    """The plots of one day (format YYYY-MM-DD) sorted from the driest to the wettest,
    with their average soil moisture (%) over that day."""
    df = load()
    d = df[df["day"] == day].groupby("plot_id")["soil_moisture"].mean().round(1).sort_values()
    if not len(d):
        return f"no data for {day}"
    return "\n".join(f"{plot}: {value} %" for plot, value in d.items())


@tool
def available_days() -> str:
    """The days that exist in the archive (format YYYY-MM-DD). Use it when the day is not given."""
    return ", ".join(sorted(load()["day"].unique()))


TOOLS = [daily_moisture, driest_plots, available_days]          # Part C: tools given to the agent
PROMPT = ("You answer the questions of an olive farmer about the soil moisture of his plots (P1 to P6). "
          "Always use the tools to get the numbers; never invent a number. Answer in 1 to 3 short sentences.")


def build_agent(model=None):
    if model is None:
        from langchain_ollama import ChatOllama
        model = ChatOllama(model=MODEL, base_url=OLLAMA_URL, temperature=0)
    return create_agent(model, tools=TOOLS, system_prompt=PROMPT)


if __name__ == "__main__":
    agent = build_agent()
    print("Ask a question (empty line to stop).")
    while (q := input("\nfarmer> ").strip()):
        result = agent.invoke({"messages": [{"role": "user", "content": q}]})
        print("agent>", result["messages"][-1].content)