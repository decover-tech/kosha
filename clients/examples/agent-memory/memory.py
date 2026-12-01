"""Agent memory on Kosha: one document per memory, recalled by plain questions.

    pip install kosha-client            # plus `anthropic` for the agent loop
    export KOSHA_HOST=... KOSHA_API_KEY=...
    python memory.py --user ravi "I prefer dark mode in every editor"
    python memory.py --user ravi --offline "what theme do I like?"

With ANTHROPIC_API_KEY set (and without --offline), Claude answers using the
remember / recall / forget tools below; otherwise the question is answered
from recall alone. Only the public SDK is used.
"""
from __future__ import annotations

import argparse
import json
import os
import uuid
from datetime import datetime, timezone

from kosha_client import NATURAL_LANGUAGE_SCHEMA, F, Kosha

TYPES = {"user_id": "keyword", "kind": "keyword", "at": "date"}
SCHEMA = {
    **NATURAL_LANGUAGE_SCHEMA,  # stopwords + stemming, match-any questions
    "fields": {
        "user_id": {"type": "keyword", "stored": True, "indexed": True},
        "kind": {"type": "keyword", "stored": True, "indexed": True},
        "at": {"type": "date", "stored": True, "indexed": True},
    },
}


class Memory:
    def __init__(self, kosha: Kosha, namespace: str = "agent-memory") -> None:
        self.ns = kosha.namespace(namespace, types=TYPES)

    def setup(self) -> None:
        self.ns.create(schema=SCHEMA)  # repeatable

    def remember(self, user_id: str, text: str, kind: str = "fact") -> str:
        memory_id = uuid.uuid4().hex
        at = datetime.now(timezone.utc).isoformat(timespec="microseconds")
        self.ns.upsert([{"id": memory_id, "user_id": user_id, "kind": kind, "text": text, "at": at}])
        return memory_id

    def recall(self, user_id: str, question: str, limit: int = 5) -> list[dict]:
        """The user's memories that best answer ``question`` (any of its words)."""
        hits = self.ns.search(question, filter=F.eq("user_id", user_id), limit=limit)["hits"]
        return [{**h["document"], "score": h["score"]} for h in hits]

    def recent(self, user_id: str, limit: int = 10) -> list[dict]:
        """The user's newest memories first."""
        hits = self.ns.search(filter=F.eq("user_id", user_id), sort="-at", limit=limit)["hits"]
        return [h["document"] for h in hits]

    def forget(self, user_id: str, memory_id: str) -> bool:
        res = self.ns.delete_where(F.all_of(F.eq("id", memory_id), F.eq("user_id", user_id)))
        return res.get("deleted", 0) > 0


TOOLS = [
    {
        "name": "remember",
        "description": "Store one durable fact or preference about the user.",
        "input_schema": {"type": "object", "properties": {"text": {"type": "string"}, "kind": {"type": "string", "enum": ["fact", "preference", "event"]}}, "required": ["text"]},
    },
    {
        "name": "recall",
        "description": "Search the user's memories with a natural-language question.",
        "input_schema": {"type": "object", "properties": {"question": {"type": "string"}}, "required": ["question"]},
    },
    {
        "name": "forget",
        "description": "Delete one memory by its id (from recall).",
        "input_schema": {"type": "object", "properties": {"id": {"type": "string"}}, "required": ["id"]},
    },
]


def call_tool(memory: Memory, user_id: str, name: str, args: dict) -> object:
    if name == "remember":
        return {"id": memory.remember(user_id, args["text"], args.get("kind", "fact"))}
    if name == "recall":
        return memory.recall(user_id, args["question"])
    if name == "forget":
        return {"forgotten": memory.forget(user_id, args["id"])}
    raise ValueError(f"unknown tool {name}")


def run_agent(memory: Memory, user_id: str, message: str, model: str = "claude-sonnet-4-5") -> str:
    """A Claude tool loop: the model decides when to remember, recall or forget."""
    import anthropic

    client = anthropic.Anthropic()
    messages: list[dict] = [{"role": "user", "content": message}]
    system = "You are a helpful assistant with long-term memory. Recall before answering questions about the user; remember new durable facts."
    while True:
        reply = client.messages.create(model=model, max_tokens=1024, system=system, tools=TOOLS, messages=messages)
        messages.append({"role": "assistant", "content": reply.content})
        if reply.stop_reason != "tool_use":
            return "".join(b.text for b in reply.content if b.type == "text")
        results = [
            {"type": "tool_result", "tool_use_id": b.id, "content": json.dumps(call_tool(memory, user_id, b.name, b.input))}
            for b in reply.content
            if b.type == "tool_use"
        ]
        messages.append({"role": "user", "content": results})


def offline(memory: Memory, user_id: str, message: str) -> str:
    """No LLM: questions are recalled, anything else is remembered."""
    if message.rstrip().endswith("?"):
        found = memory.recall(user_id, message)
        return "\n".join(f"- {m['text']}  ({m['id']})" for m in found) or "(nothing remembered)"
    return f"remembered {memory.remember(user_id, message)}"


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("message")
    p.add_argument("--user", required=True)
    p.add_argument("--namespace", default="agent-memory")
    p.add_argument("--offline", action="store_true", help="no LLM, even with ANTHROPIC_API_KEY set")
    a = p.parse_args()
    with Kosha() as kosha:
        memory = Memory(kosha, a.namespace)
        memory.setup()
        use_llm = os.environ.get("ANTHROPIC_API_KEY") and not a.offline
        print(run_agent(memory, a.user, a.message) if use_llm else offline(memory, a.user, a.message))


if __name__ == "__main__":
    main()
