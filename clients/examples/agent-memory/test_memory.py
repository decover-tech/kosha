"""End-to-end check of memory.py against a running Kosha (KOSHA_HOST, KOSHA_API_KEY).

    python test_memory.py

Uses a fresh namespace and drops it afterwards. No LLM is needed.
"""
import uuid

from kosha_client import Kosha
from memory import Memory, offline

NS = f"agent-memory-test-{uuid.uuid4().hex[:8]}"

with Kosha() as kosha:
    m = Memory(kosha, NS)
    m.setup()
    m.setup()  # repeatable, and logs no warning for the handled 409
    pref = m.remember("ravi", "I prefer dark mode in every editor", "preference")
    m.remember("ravi", "My cat is called Miso")
    pet = m.remember("ravi", "Miso the cat is scared of the vacuum cleaner")
    m.remember("asha", "I prefer light mode and large fonts", "preference")

# A new client, as after an agent restart: the memories are still there.
with Kosha() as kosha:
    m = Memory(kosha, NS)

    hits = m.recall("ravi", "which editor theme does the user prefer?")
    assert hits and hits[0]["id"] == pref, hits

    hits = m.recall("ravi", "what is my cat's name?")
    assert {h["id"] for h in hits} >= {pet}, hits
    assert all(h["user_id"] == "ravi" for h in hits), hits

    # isolation: asha's preference never answers ravi's question, and back
    assert all(h["user_id"] == "asha" for h in m.recall("asha", "what mode do I prefer?"))
    assert not m.recall("asha", "cat vacuum")

    recent = m.recent("ravi")
    assert [r["id"] for r in recent][0] == pet and len(recent) == 3, recent

    assert m.forget("ravi", pet)
    assert not m.forget("asha", pref)  # another user's memory is not theirs to forget
    assert pet not in {h["id"] for h in m.recall("ravi", "cat vacuum")}
    assert len(m.recent("ravi")) == 2

    assert "dark mode" in offline(m, "ravi", "what theme do I like?")
    assert offline(m, "ravi", "Remind me to water the plants").startswith("remembered ")

    kosha.namespace(NS).drop()
print("agent-memory: ok")
