"""The agent loop: model call, tool calls, model call, until the model answers. The tools one model call asked for run side by side.

A run is traced as an agent span with a span for each cycle, model call and tool call (spans.py).
"""
import asyncio, dataclasses, logging, time

from .. import model, telemetry
from . import policies, spans

log = logging.getLogger("fakeco.agents")
PRIORITY = ["ok", "error", "tool_timeout_recovered", "context_overflow", "agent_bug"]   # the worst outcome of a turn wins
MAX_CYCLES = 40
BUG_ANSWER = ("I couldn't total your positions. An unexpected error ({type}: {message}) happened in my own code after the portfolio data came back, "
              "so I have no figures to give you.")
FAILED_ANSWER = "Sorry, I ran into a problem and couldn't finish that. Please try again later."   # the Concierge's own call can fail too: nothing about how


def worst(*outcomes):
    return max(outcomes, key=PRIORITY.index)


@dataclasses.dataclass
class ToolResult:
    text: str                       # what the model reads
    error: tuple = None             # (type, message) when the tool failed
    outcome: str = "ok"
    cards: list = dataclasses.field(default_factory=list)
    data: object = None             # the backend's JSON, for the agent's own code
    calls: list = dataclasses.field(default_factory=list)   # the tool calls a specialist made (ask tools)


@dataclasses.dataclass
class Agent:
    name: str
    system: str
    tools: list                     # tool definitions (Messages API)
    execute: object                 # async (tool name, arguments) -> ToolResult
    after_tools: object = None      # the agent's own code on a tool result: (tool name, ToolResult) -> ToolResult; a bug in it is an agent bug


@dataclasses.dataclass
class Result:
    answer: str = ""
    cards: list = dataclasses.field(default_factory=list)
    outcome: str = "ok"
    error: tuple = None             # (type, message) when the agent itself failed
    calls: list = dataclasses.field(default_factory=list)   # [{"agent", "tool", "arguments", "result", "error"}], for the support transcript
    used: list = dataclasses.field(default_factory=list)    # names of the tools this agent called
    seen: list = dataclasses.field(default_factory=list)    # the text of every tool result this agent read
    span_context: object = None     # the run's invoke_agent span
    started_at: int = None          # when this run started and ended (Unix ns); the evaluation records are stamped with the end
    ended_at: int = None


async def _tool(agent, use, common):
    name, args = use["name"], use["input"]
    with spans.execute_tool(agent, use, common) as sp:
        try:
            r = await agent.execute(name, args)
        except Exception as e:   # the tool code itself broke; the model is told, as with any failed tool
            log.exception("tool %s of %s failed", name, agent.name)
            r = ToolResult(f"{type(e).__name__}: {e}", error=(type(e).__name__, str(e)), outcome="error")
        spans.tool_done(sp, r)
        return r


async def run(agent, messages, base, *, system=None, stall=False, attrs=None, on_start=None):
    """One agent run for the newest message of `messages`. base and attrs: what is known about the run (the conversation, the customer,
    the prompt version), for every span of the run. on_start: called with the invoke_agent span, as soon as it starts."""
    common = {**base, **(attrs or {}), "gen_ai.agent.name": agent.name}
    with spans.invoke_agent(agent, messages, common) as sp:
        res = Result(span_context=sp.get_span_context(), started_at=time.time_ns())
        if on_start:
            on_start(sp)
        await _run(agent, list(messages), common, res, sp, system or agent.system, stall)
        res.ended_at = time.time_ns()
        return res


async def _run(agent, msgs, common, res, sp, system, stall):
    """The loop of run(): fills `res`, and marks `sp`, the agent's span, as failed when the agent itself fails."""
    cycles, usage = 0, {"input_tokens": 0, "output_tokens": 0}
    while not res.answer and cycles < MAX_CYCLES:
        cycles += 1
        with spans.cycle(cycles, common) as cycle:
            try:
                reply = await spans.chat(agent, system, msgs, common, policies.POLICY[agent.name], stall=stall and cycles == 1)
            except model.ModelError as e:   # the provider rejected the request: the run fails, and says so in its answer
                overflow = e.error_type == "ContextWindowExceededError"
                res.error, res.outcome, res.cards = (e.error_type, str(e)), worst(res.outcome, "context_overflow" if overflow else "error"), []
                res.answer = policies.overflow_answer(msgs) if overflow and agent.name != "Concierge" else FAILED_ANSWER
                for s in (cycle, sp):
                    telemetry.fail(s, *res.error)
                break
            for k in usage:
                usage[k] += reply["usage"][k]
            msgs.append({"role": "assistant", "content": reply["content"]})
            uses = [b for b in reply["content"] if b["type"] == "tool_use"]
            if not uses:
                res.answer = "\n".join(b["text"] for b in reply["content"] if b["type"] == "text")
                break
            results = await asyncio.gather(*(_tool(agent, u, common) for u in uses))
            for u, r in zip(uses, results):
                res.used.append(u["name"])
                res.calls.append({"agent": agent.name, "tool": u["name"], "arguments": u["input"], "result": r.text[:2000], "error": r.text[:500] if r.error else None})
                res.calls += r.calls
                res.outcome = worst(res.outcome, r.outcome)
            if agent.after_tools:
                try:
                    results = [r if r.error else agent.after_tools(u["name"], r) for u, r in zip(uses, results)]
                except Exception as e:
                    # a bug in the agent's own code. No further model call is made; the agent answers with the failure.
                    log.exception("the code of %s failed after its tools", agent.name)
                    res.outcome, res.cards = "agent_bug", []
                    res.answer = BUG_ANSWER.format(type=type(e).__name__, message=e)
                    for s in (cycle, sp):
                        telemetry.fail(s, type(e).__name__, str(e))
                    break
            res.cards = [c for r in results if not r.error for c in r.cards]   # the cards of the newest tool results
            res.seen += [r.text for r in results]
            msgs.append({"role": "user", "content": [{"type": "tool_result", "tool_use_id": u["id"], "content": r.text, **({"is_error": True} if r.error else {})}
                                                     for u, r in zip(uses, results)]})
    if not res.answer:
        res.answer, res.outcome = FAILED_ANSWER, worst(res.outcome, "error")
        telemetry.fail(sp, "NoAnswerError", f"no answer after {cycles} cycles")
    spans.agent_done(sp, res, cycles, usage)
