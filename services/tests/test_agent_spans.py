"""The spans of an agent run. No database, no network, no waits."""
import asyncio, json

import pytest
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from opentelemetry.trace import StatusCode

from fakeco import faults, model, telemetry
from fakeco.agents import loop, policies, spans
from fakeco.agents.loop import Agent, ToolResult

CAPTURE = "OTEL_INSTRUMENTATION_GENAI_CAPTURE_MESSAGE_CONTENT"
CONTENT = {"gen_ai.input.messages", "gen_ai.output.messages", "gen_ai.system_instructions", "gen_ai.tool.definitions"}
BASE = {"gen_ai.conversation.id": "c-1", "gen_ai.provider.name": "anthropic"}
TOOL = {"name": "look", "description": "Looks.", "input_schema": {"type": "object"}}


@pytest.fixture
def exported(monkeypatch):
    out, tp = InMemorySpanExporter(), TracerProvider()
    tp.add_span_processor(SimpleSpanProcessor(out))
    monkeypatch.setattr(telemetry, "tracer", lambda: tp.get_tracer("t"))
    monkeypatch.setenv("FAKECO_MODEL_SPEED", "0")
    monkeypatch.delenv(CAPTURE, raising=False)

    async def no_faults(name):
        return None
    monkeypatch.setattr(faults, "get", no_faults)

    def decide(system, messages, tools):   # one tool call, then the answer
        if isinstance(messages[-1]["content"], str):
            return [{"type": "tool_use", "id": "toolu_1", "name": "look", "input": {"q": 1}}]
        return [{"type": "text", "text": "done"}]
    monkeypatch.setitem(policies.POLICY, "Tester", decide)
    return out


def run(execute, text="hi", **kw):
    return loop.run(Agent("Tester", "Be brief.", [TOOL], execute, kw.pop("after_tools", None)), [{"role": "user", "content": text}], BASE, **kw)


async def found(name, args):
    return ToolResult("found it")


def by_op(out):
    d = {}
    for s in out.get_finished_spans():
        d.setdefault(s.attributes.get("gen_ai.operation.name", s.name), []).append(s)
    return d


def test_a_run_is_one_tree(exported):
    res = asyncio.run(run(found, attrs={"app.prompt.version": "v41"}))
    s = by_op(exported)
    agent, cycles, chats, tool = s["invoke_agent"][0], s["execute_event_loop_cycle"], s["chat"], s["execute_tool"][0]
    assert res.span_context == agent.context
    assert [c.parent.span_id for c in cycles] == [agent.context.span_id] * 2
    assert [c.parent.span_id for c in chats] == [c.context.span_id for c in cycles]
    assert tool.parent.span_id == cycles[0].context.span_id
    assert agent.name == "invoke_agent Tester" and tool.name == "execute_tool look" and chats[0].name == "chat " + chats[0].attributes["gen_ai.request.model"]
    for x in (agent, *cycles, *chats, tool):
        assert x.attributes["gen_ai.conversation.id"] == "c-1" and x.attributes["gen_ai.agent.name"] == "Tester" and x.attributes["app.prompt.version"] == "v41"
        assert x.status.status_code != StatusCode.ERROR and not CONTENT & set(x.attributes)   # content is off unless asked for
    assert [c.attributes["gen_ai.response.finish_reasons"] for c in chats] == [("tool_use",), ("end_turn",)]
    assert tool.attributes["gen_ai.tool.call.arguments"] == '{"q":1}' and tool.attributes["gen_ai.tool.call.result"] == "found it"
    for k in ("gen_ai.usage.input_tokens", "gen_ai.usage.output_tokens"):
        assert agent.attributes[k] == sum(c.attributes[k] for c in chats)


def test_content_is_recorded_when_asked_for_and_fits(exported, monkeypatch):
    monkeypatch.setenv(CAPTURE, "span_only")
    asyncio.run(run(found))
    chat = by_op(exported)["chat"][1]
    assert CONTENT <= set(chat.attributes)
    assert [m["role"] for m in json.loads(chat.attributes["gen_ai.input.messages"])] == ["user", "assistant", "tool"]
    assert json.loads(chat.attributes["gen_ai.output.messages"]) == [{"role": "assistant", "parts": [{"type": "text", "content": "done"}], "finish_reason": "end_turn"}]
    with telemetry.tracer().start_as_current_span("big") as sp:
        spans._set_messages(sp, "gen_ai.input.messages", model.parts([{"role": "user", "content": f"{i} " + "é" * 9000} for i in range(50)]))
    a = exported.get_finished_spans()[-1].attributes
    kept = json.loads(a["gen_ai.input.messages"])   # still JSON, and the newest messages
    assert len(a["gen_ai.input.messages"].encode()) <= spans.MAX_ATTRIBUTE_BYTES and kept[-1]["parts"][0]["content"].startswith("49 ")
    assert len(kept) + a["app.gen_ai.input.messages.omitted"] == 50


def test_a_failed_tool_fails_its_span_only(exported):
    async def broken(name, args):
        raise ValueError("no")
    asyncio.run(run(broken))
    s = by_op(exported)
    assert s["execute_tool"][0].attributes["error.type"] == "ValueError" and s["execute_tool"][0].status.status_code == StatusCode.ERROR
    assert s["invoke_agent"][0].status.status_code != StatusCode.ERROR and s["invoke_agent"][0].attributes["app.agent.outcome"] == "error"


def test_a_failed_agent_fails_up_to_the_agent_span(exported):
    def bug(name, r):
        raise KeyError("x")
    asyncio.run(run(found, after_tools=bug))
    asyncio.run(run(found, text="x" * 900_000))   # over the context window
    s = by_op(exported)
    assert [a.attributes["error.type"] for a in s["invoke_agent"]] == ["KeyError", "ContextWindowExceededError"]
    assert [c.attributes["error.type"] for c in s["execute_event_loop_cycle"]] == ["KeyError", "ContextWindowExceededError"]
    assert s["chat"][-1].attributes["error.type"] == "ContextWindowExceededError"


def test_a_cancelled_run_ends_its_spans_as_failed(exported):
    async def hang_up():
        task = asyncio.create_task(run(found, stall=True))
        await asyncio.sleep(.01)
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
    asyncio.run(hang_up())
    assert {s.name.split()[0]: s.attributes["error.type"] for s in exported.get_finished_spans()} == dict.fromkeys(("invoke_agent", "execute_event_loop_cycle", "chat"), "CancelledError")
