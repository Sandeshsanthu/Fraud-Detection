# filename: tests/test_active_loader_runtime.py
"""Offline active-loader scoring, concurrency, and lifecycle checks."""
import hashlib
import io
import json
import threading
import unittest
from pathlib import Path

from decision_service.active_loader import ActiveLoader, KEY
from decision_service.engine import Model


class FakeS3:
    def __init__(self, raw):
        digest = hashlib.sha256(raw).hexdigest()
        model = json.loads(raw)
        artifact_key = f"artifacts/{digest}/model.json"
        self.objects = {
            artifact_key: raw,
            KEY: json.dumps({
                "schema_version": 1,
                "purpose": "active-model",
                "feature_schema": "engine-vector-v1",
                "version": model["version"],
                "sha256": digest,
                "s3_key": artifact_key,
            }).encode(),
        }
        self.entered = threading.Event()
        self.release = threading.Event()
        self.block = False
        self.fail = False

    def get_object(self, **kwargs):
        self.entered.set()
        if self.block and not self.release.wait(5):
            raise TimeoutError("Synthetic download timeout.")
        if self.fail:
            raise OSError("Synthetic network failure.")
        return {"Body": io.BytesIO(self.objects[kwargs["Key"]])}


class RuntimeTests(unittest.TestCase):
    def setUp(self):
        self.path = Path.home() / "Fraud-Detection/models/model_v1.json"
        raw = self.path.read_bytes()
        self.fake = FakeS3(raw)
        self.loader = ActiveLoader(
            self.path, {hashlib.sha256(raw).hexdigest()}, s3=self.fake
        )
        self.addCleanup(self.loader.stop)

    def test_v1_scoring_parity(self):
        original = Model.load(self.path)
        snapshot = self.loader.snapshot()
        for count in (1, 3, 12):
            for new_device in (False, True):
                features = {
                    "count_5m": count,
                    "amount_ratio": 4.0,
                    "new_device": new_device,
                    "country_changed": True,
                    "tiny": True,
                    "ecom": True,
                }
                with self.subTest(count=count, new_device=new_device):
                    self.assertAlmostEqual(
                        snapshot.predict(features),
                        original.predict(features),
                        places=12,
                    )

    def test_network_failure_retains_snapshot(self):
        before = self.loader.snapshot()
        self.fake.fail = True
        self.assertFalse(self.loader.refresh_once())
        self.assertIs(self.loader.snapshot(), before)
        self.assertEqual(self.loader.status()["reload_failures"], 1)

    def test_snapshot_available_during_download(self):
        self.fake.block = True
        outcome = []
        refresh = threading.Thread(
            target=lambda: outcome.append(self.loader.refresh_once()),
            daemon=True,
        )
        before = self.loader.snapshot()
        refresh.start()
        completed = threading.Event()
        captured = []

        def capture():
            captured.append(self.loader.snapshot())
            completed.set()

        try:
            self.assertTrue(self.fake.entered.wait(2))
            reader = threading.Thread(target=capture, daemon=True)
            reader.start()
            self.assertTrue(
                completed.wait(2), "Snapshot lookup waited for S3."
            )
            reader.join(timeout=2)
            self.assertIs(captured[0], before)
        finally:
            self.fake.release.set()
            refresh.join(timeout=5)
        self.assertFalse(refresh.is_alive())
        self.assertEqual(outcome, [True])

    def test_background_refresh_and_stop(self):
        self.loader.start()
        self.assertTrue(self.fake.entered.wait(2))
        self.loader.stop()
        status = self.loader.status()
        self.assertIs(status["last_refresh_ok"], True)
        self.assertEqual(status["reload_failures"], 0)
        with self.assertRaises(RuntimeError):
            self.loader.start()


if __name__ == "__main__":
    unittest.main()

