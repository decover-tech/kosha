# Agent memory on Kosha

[`memory.py`](memory.py) gives an agent long-term memory with the public Python SDK:
one document per memory (`user_id`, `kind`, `text`, `at`), in a namespace created with
`NATURAL_LANGUAGE_SCHEMA` so plain questions ("what is my cat's name?") match any of
their words, with stopwords dropped and stems matched.

| Tool | SDK call |
| --- | --- |
| `remember(text, kind)` | `upsert` one document |
| `recall(question)` | `search(question, filter=F.eq("user_id", user))` |
| `forget(id)` | `delete_where(F.all_of(F.eq("id", id), F.eq("user_id", user)))` |
| newest first | `search(filter=..., sort="-at")` |

Every call filters on `user_id`, so one namespace holds every user's memories and no
user sees another's.

```bash
pip install kosha-client anthropic
export KOSHA_HOST=... KOSHA_API_KEY=...
python memory.py --user ravi "I prefer dark mode in every editor"
python memory.py --user ravi "what theme do I like?"            # Claude + tools
python memory.py --user ravi --offline "what theme do I like?"  # no LLM
python test_memory.py                                            # end-to-end check
```

Writes are visible to the next search with the default `strong` consistency: no
`flush` is needed (see [docs/guarantees.md](../../../docs/guarantees.md)).
