"""A fake chat model to test the agent WITHOUT Ollama (FAKE_LLM=1).

It behaves like a well-behaved LLM: it calls get_plot_info, then returns a PlotReport
whose level follows the state written in the question.
"""
import re, uuid
from langchain_core.language_models.chat_models import BaseChatModel
from langchain_core.messages import AIMessage, ToolMessage
from langchain_core.outputs import ChatGeneration, ChatResult


class FakeLLM(BaseChatModel):
    @property
    def _llm_type(self):
        return "fake"

    def bind_tools(self, tools, **kwargs):
        return self

    def _generate(self, messages, stop=None, run_manager=None, **kwargs):
        question = next(m.content for m in messages if m.type == "human")
        plot = re.search(r"Plot (P\d)", question).group(1)
        state = re.search(r"rules: (\w+)", question).group(1)
        if not any(isinstance(m, ToolMessage) for m in messages):
            call = {"name": "get_plot_info", "args": {"plot_id": plot}, "id": uuid.uuid4().hex}
        else:
            level = "alert" if state in ("dry", "sensor_fault") else ("warning" if state == "wet" else "info")
            action = {"dry": f"irrigate {plot}", "sensor_fault": "check the sensors",
                      "wet": "no irrigation", "ok": "no action"}[state]
            call = {"name": "PlotReport", "id": uuid.uuid4().hex,
                    "args": {"plot_id": plot, "level": level, "recommendation": action,
                             "message": f"{plot} is {state}."}}
        return ChatResult(generations=[ChatGeneration(message=AIMessage(content="", tool_calls=[call]))])
