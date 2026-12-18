import json, subprocess, sys, tempfile, unittest
from contextlib import ExitStack
from pathlib import Path
from types import SimpleNamespace
from replay import Cluster, reduce_hits
from snapshot import catalog, part, verify
from validate import suite

worker = Path(sys.argv.pop(1)).resolve()


def stage(action, out, *opts, ok=True):
    cmd = [
        sys.executable,
        str(Path(__file__).with_name("snapshot.py")),
        action,
        str(worker),
        str(out),
        *map(str, opts),
    ]
    result = subprocess.run(cmd, capture_output=True)
    if ok and result.returncode:
        raise RuntimeError(result.stderr)
    if not ok and (not result.returncode or out.exists()):
        raise AssertionError("unsafe publish")


class Tests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.temp = tempfile.TemporaryDirectory()
        cls.addClassCleanup(cls.temp.cleanup)
        cls.root = Path(cls.temp.name)
        cls.base = cls.root / "original"
        stage("build", cls.base, "--docs", 128)

    def cluster(self, stack, root, single=False):
        return Cluster(
            stack,
            SimpleNamespace(
                root=root,
                worker=worker,
                hosts=["local"] * 4,
                threads=1,
                entries=64,
                timeout=10,
            ),
            single,
        )

    def test_compaction(self):
        dst = self.root / "compact"
        stage("compact", dst, "--source", self.base, "--blocks", 2)
        with ExitStack() as stack:
            a = self.cluster(stack, self.base, True)
            b = self.cluster(stack, dst)
            for q in suite:
                self.assertEqual(a.query(*q)[0], b.query(*q)[0])
        stage(
            "compact",
            self.root / "over",
            "--source",
            self.base,
            "--blocks",
            2,
            "--cap",
            1,
            ok=False,
        )
        verify(self.base, catalog(self.base)[0], range(8))

    def test_integrity(self):
        dst = self.root / "import"
        stage("import", dst, "--source", self.base / "lab")
        self.assertEqual(catalog(dst), catalog(self.base))
        with self.assertRaises(ValueError):
            verify(dst, "old", [0])
        (part(dst, 0) / "manifest.json").write_bytes(b"{}")
        with self.assertRaises((ValueError, KeyError)):
            verify(dst, catalog(dst)[0], [0])

    def test_export_deletes(self):
        path = self.root / "flat"
        stage("build", path, "--docs", 128)
        src = part(path, 0)
        f = src / "manifest.json"
        m = json.loads(f.read_text())
        m["tombstones"] = {m["segments"][0]["segment_id"]: [0]}
        f.write_text(json.dumps(m))
        dst = self.root / "partitioned"
        stage("export", dst, "--source", src, "--shards", 4)
        with ExitStack() as stack:
            c = self.cluster(stack, dst)
            self.assertEqual(c.query("contract")[0][0], 511)
            self.assertEqual(
                c.query("contract")[0],
                self.cluster(stack, dst, True).query("contract")[0],
            )

    def test_failover(self):
        with ExitStack() as stack:
            c = self.cluster(stack, self.base)
            first = c.query("payment")[0]
            c.nodes[0].close()
            self.assertEqual(first, c.query("payment")[0])
            self.assertEqual(c.moves, 2)
            c.nodes[1].close()
            with self.assertRaises(RuntimeError):
                c.query("payment")

    def test_invalid(self):
        with self.assertRaises(ValueError):
            reduce_hits([dict(total=1, hits=[])], 1)
        with self.assertRaises(ValueError):
            reduce_hits([dict(total=2, hits=[("a", 1), ("a", 2)])], 2)
        with self.assertRaises(ValueError):
            reduce_hits([dict(total=1, hits=[("a", 0x7FF0000000000000)])], 1)


if __name__ == "__main__":
    unittest.main()
