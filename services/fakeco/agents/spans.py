"""The spans of an agent run, after the OpenTelemetry semantic conventions for generative AI:

    invoke_agent <Agent>
      execute_event_loop_cycle
        chat <model>
        execute_tool <tool>

Prompts, answers, system instructions and tool definitions are recorded only when OTEL_INSTRUMENTATION_GENAI_CAPTURE_MESSAGE_CONTENT is "span_only"
(k8s/config.yaml); tool arguments and results always are.
"""
import contextlib, os

from opentelemetry.trace import SpanKind

from .. import config, model, telemetry

# Honeycomb takes strings up to 64 KB and a prompt can be 200,000 tokens, so what is recorded is cut to fit
MAX_PART_CHARS = 4_000        # one text or tool result inside a recorded prompt (the execute_tool span has the longer one)
MAX_ATTRIBUTE_BYTES = 48_000


def capture_content():
    return os.environ.get("OTEL_INSTRUMENTATION_GENAI_CAPTURE_MESSAGE_CONTENT", "").strip().lower() == "span_only"


@contextlib.contextmanager
def _span(name, attributes, kind=SpanKind.INTERNAL):
    """A span that says why it failed when an exception leaves it. A cancelled run (the caller hung up) is a CancelledError."""
    with telemetry.tracer().start_as_current_span(name, kind=kind, attributes=attributes, record_exception=False, set_status_on_exception=False) as sp:
        try:
            yield sp
        except BaseException as e:
            telemetry.fail(sp, getattr(e, "error_type", type(e).__name__), str(e) or type(e).__name__)
            raise


def _clip(text, limit):
    return text if len(text) <= limit else f"{text[:limit]}… [{len(text) - limit} more characters]"


def _set_messages(sp, key, messages):
    """Record messages in the parts format, the newest ones that fit. app.<key>.omitted counts the older ones left out."""
    kept, size = [], 2
    for m in reversed(messages):
        m = {**m, "parts": [{k: _clip(v, MAX_PART_CHARS) if k in ("content", "response") and isinstance(v, str) else v for k, v in p.items()} for p in m["parts"]]}
        size += len(model.jd(m).encode()) + 1
        if size > MAX_ATTRIBUTE_BYTES:
            break
        kept.insert(0, m)
    sp.set_attribute(key, model.jd(kept))
    if len(kept) < len(messages):
        sp.set_attribute(f"app.{key}.omitted", len(messages) - len(kept))


@contextlib.contextmanager
def invoke_agent(agent, messages, common):
    with _span(f"invoke_agent {agent.name}", {**common, "gen_ai.operation.name": "invoke_agent", "gen_ai.request.model": config.model_for(agent.name)}) as sp:
        if capture_content():
            _set_messages(sp, "gen_ai.input.messages", model.parts(messages))
        yield sp


def agent_done(sp, result, cycles, usage):
    """usage: the tokens of this agent's own model calls. They are on the chat spans too: to add up tokens, take only one of the two operations."""
    sp.set_attributes({"app.agent.outcome": result.outcome, "app.agent.cycles": cycles, "app.agent.tool_calls": len(result.used),
                       "gen_ai.usage.input_tokens": usage["input_tokens"], "gen_ai.usage.output_tokens": usage["output_tokens"]})
    if capture_content():
        _set_messages(sp, "gen_ai.output.messages", [{"role": "assistant", "parts": [{"type": "text", "content": result.answer}], "finish_reason": "end_turn"}])


def cycle(number, common):
    return _span("execute_event_loop_cycle", {**common, "app.agent.cycle": number})


async def chat(agent, system, messages, common, decide, **kw):
    """model.create() in a `chat <model>` span."""
    name = config.model_for(agent.name)
    with _span(f"chat {name}", {**common, "gen_ai.operation.name": "chat", "gen_ai.request.model": name, "server.address": "api.anthropic.com", **model.SIMULATED}, SpanKind.CLIENT) as sp:
        if capture_content():
            blocks = system if isinstance(system, list) else [{"text": system}]
            sp.set_attributes({"gen_ai.system_instructions": model.jd([{"type": "text", "content": b["text"]} for b in blocks]),
                               "gen_ai.tool.definitions": model.jd([{"type": "function", "name": t["name"], "description": t["description"], "parameters": t["input_schema"]} for t in agent.tools])})
            _set_messages(sp, "gen_ai.input.messages", model.parts(messages))
        reply = await model.create(agent.name, system, messages, agent.tools, decide, **kw)
        sp.set_attributes({"gen_ai.response.id": reply["id"], "gen_ai.response.model": reply["model"], "gen_ai.response.finish_reasons": [reply["stop_reason"]],
                           "gen_ai.usage.input_tokens": reply["usage"]["input_tokens"], "gen_ai.usage.output_tokens": reply["usage"]["output_tokens"]})
        if capture_content():
            _set_messages(sp, "gen_ai.output.messages", [{**m, "finish_reason": reply["stop_reason"]} for m in model.parts([reply])])
        return reply


@contextlib.contextmanager
def execute_tool(agent, use, common):
    description = next((t["description"] for t in agent.tools if t["name"] == use["name"]), "")
    with _span(f"execute_tool {use['name']}", {**common, "gen_ai.operation.name": "execute_tool", "gen_ai.tool.name": use["name"], "gen_ai.tool.call.id": use["id"], "gen_ai.tool.type": "function",
                                               "gen_ai.tool.description": description, "gen_ai.tool.call.arguments": _clip(model.jd(use["input"]), MAX_ATTRIBUTE_BYTES)}) as sp:
        yield sp


def tool_done(sp, result):
    sp.set_attributes({"gen_ai.tool.call.result": _clip(result.text, MAX_ATTRIBUTE_BYTES), "app.tool.result_chars": len(result.text)})
    if result.error:
        telemetry.fail(sp, *result.error)
