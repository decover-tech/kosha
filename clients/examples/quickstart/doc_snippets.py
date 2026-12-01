"""Run the Python snippets docs/quickstart.md marks `<!-- tested -->` (#687).

    python doc_snippets.py docs/quickstart.md

Each marked ```python block runs, in order, in one shared scope against
$KOSHA_HOST with the installed kosha-client, so a doc that calls an API the
published package lacks fails here. Namespaces the snippets name are dropped
afterwards.
"""
import re
import sys

MARKED = re.compile(r"<!-- tested -->\s*```python\n(.*?)```", re.S)


def main(path: str) -> None:
    blocks = MARKED.findall(open(path, encoding="utf-8").read())
    if not blocks:
        sys.exit(f"{path}: no <!-- tested --> python blocks")
    scope: dict = {"__name__": "__doc_snippet__"}
    try:
        for n, block in enumerate(blocks, 1):
            print(f"--- {path} snippet {n}")
            exec(compile(block, f"{path}#snippet{n}", "exec"), scope)
    finally:
        from kosha_client import Kosha

        with Kosha() as kosha:
            for name in set(re.findall(r'namespace\("([^"]+)"', "".join(blocks))):
                if name in kosha.list_namespaces():
                    kosha.namespace(name).drop()
    print(f"{len(blocks)} doc snippets passed: {path}")


if __name__ == "__main__":
    main(sys.argv[1] if len(sys.argv) > 1 else "docs/quickstart.md")
