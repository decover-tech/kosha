"""RAG in 30 lines: chunk files into Kosha, retrieve with a question, answer.

    pip install 'kosha-client[ingest]'   # plus `anthropic` to generate answers
    export KOSHA_HOST=... KOSHA_API_KEY=...
    python rag.py ./handbook "how many vacation days do I get?"
"""
import os
import sys
from pathlib import Path

from kosha_client import NATURAL_LANGUAGE_SCHEMA, Kosha
from kosha_client.rag import index_chunks

folder, question = sys.argv[1], sys.argv[2]
docs = Kosha().namespace("rag-demo")
docs.create(schema=NATURAL_LANGUAGE_SCHEMA)
for path in sorted(Path(folder).resolve().rglob("*")):  # source = absolute path: re-run safe
    if path.suffix.lower() in {".pdf", ".docx", ".html", ".md", ".txt"} and not path.is_symlink():
        print(index_chunks(docs, str(path), path=path))

hits = docs.search(question, limit=5, highlight=["text"])["hits"]
context = "\n\n".join(f"[{h['document']['source']} p{h['document'].get('page', 1)}] {h['document']['text']}" for h in hits)
if not os.environ.get("ANTHROPIC_API_KEY"):
    sys.exit(print(context or "no matches"))
import anthropic  # noqa: E402

reply = anthropic.Anthropic().messages.create(
    model="claude-sonnet-4-5", max_tokens=512,
    messages=[{"role": "user", "content": f"Answer from these excerpts, citing [source pN].\n\n{context}\n\nQuestion: {question}"}],
)
print(reply.content[0].text)
