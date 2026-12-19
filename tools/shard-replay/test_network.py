"""Use a synthetic snapshot, ephemeral certificates and three loopback peers."""

import contextlib
import io
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

import network

worker = Path(sys.argv.pop(1)).resolve()
scripts = Path(__file__).resolve().parent


class NetworkTests(unittest.TestCase):
    def test_configuration(self):
        groups = [network.owned(i) for i in range(4)]
        self.assertEqual(sorted(sum(groups, [])), list(range(8)))
        self.assertEqual(list(map(len, groups)), [2] * 4)
        for address in ["0.0.0.0", "8.8.8.8", "169.254.0.1"]:
            with self.assertRaises(ValueError):
                network.private_ip(address)
        with self.assertRaises(ValueError):
            network.read(io.BytesIO(b"{}"))

    def test_loopback(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.addCleanup(os.chdir, Path.cwd())
        os.chdir(tmp.name)
        Path("shard_worker").symlink_to(worker)
        subprocess.run(["bash", scripts / "issue-replay-certs.sh"], check=True)
        subprocess.run(
            [
                sys.executable,
                scripts / "snapshot.py",
                "build",
                worker,
                "view",
                "--shards",
                "8",
                "--docs",
                "200",
                "--blocks",
                "2",
            ],
            check=True,
        )
        peers = []
        try:
            for index in range(1, 4):
                peers.append(
                    subprocess.Popen(
                        [
                            sys.executable,
                            scripts / "network.py",
                            str(index),
                            "127.0.0.1",
                        ]
                    )
                )
            stats = io.StringIO()
            with contextlib.redirect_stdout(stats):
                network.compare(
                    ["127.0.0.1"] * 3,
                    2,
                    network.synthetic_terms,
                )
            self.assertEqual(stats.getvalue().count("PASS "), 6)
            self.assertEqual(stats.getvalue().count("verified pairs "), 4)
            for p in peers:
                self.assertEqual(p.wait(timeout=5), 0)
        finally:
            for p in peers:
                if p.poll() is None:
                    p.kill()
                    p.wait()

        # Check the full file seal even if the manifest is unchanged.
        shard = network.owned(1)[0]
        footer = next((Path("view/lab") / f"_shard-{shard:04d}").glob("*/footer.json"))
        footer.write_bytes(b"{}")
        with self.assertRaisesRegex(ValueError, "corrupt shard"):
            network.checked_snapshot(1)


if __name__ == "__main__":
    unittest.main()
