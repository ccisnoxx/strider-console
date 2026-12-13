import unittest
from pathlib import Path

import yaml
from strider_console.adapters.strider.preflight import PreflightError, preflight
from strider_console.manifest import (
    COMMIT_VERSION,
    COOPERATION_VERSION,
    DISPATCH_VERSION,
    RECOVERY_VERSION,
    REMOTE_VERSION,
    STRIDER_VERSION,
    TASK_VERSION,
    ManifestError,
    parse_manifest,
    uses_nodes,
)

TEXT = (Path(__file__).resolve().parents[2] / "examples/catalog-crawler/strider.yaml").read_text()


class ManifestTests(unittest.TestCase):
    def test_dispatch_release_must_explicitly_pin_its_manifest(self):
        candidate = TEXT.replace(STRIDER_VERSION, DISPATCH_VERSION)
        entry = parse_manifest(candidate, framework_version=DISPATCH_VERSION).spiders[
            "catalog_list"
        ]
        self.assertEqual(entry.resolve({}), {"threads": 4})
        with self.assertRaises(ManifestError):
            parse_manifest(candidate)
        with self.assertRaises(ManifestError):
            parse_manifest(TEXT, framework_version=DISPATCH_VERSION)
        with self.assertRaises(ManifestError):
            parse_manifest(TEXT.replace(STRIDER_VERSION, "unknown"), framework_version="unknown")

    def test_air_requires_supported_release_and_no_recovery(self):
        text = (
            Path(__file__).resolve().parents[2] / "examples/catalog-crawler/strider-g2.yaml"
        ).read_text()
        air = parse_manifest(text, framework_version=COMMIT_VERSION).spiders["catalog_air"]
        self.assertEqual(air.kind, "AirSpider")
        self.assertEqual(air.connections, ("catalog_mysql",))
        with self.assertRaises(ManifestError):
            parse_manifest(text.replace(COMMIT_VERSION, STRIDER_VERSION))
        doc = yaml.safe_load(text)
        doc["spiders"][1]["recovery"]["mode"] = "resume"
        with self.assertRaises(ManifestError):
            parse_manifest(yaml.safe_dump(doc), framework_version=COMMIT_VERSION)

    def test_batch_is_single_run_and_coordinator_is_not_a_job_parameter(self):
        text = (
            Path(__file__).resolve().parents[2] / "examples/catalog-crawler/strider-g3.yaml"
        ).read_text()
        batch = parse_manifest(text, framework_version=TASK_VERSION).spiders["catalog_batch"]
        self.assertEqual(batch.kind, "BatchSpider")
        for key in ("batch_id", "batch_epoch", "batch_name", "max_batches", "keep_alive"):
            with self.subTest(key=key), self.assertRaises(ManifestError):
                batch.resolve({key: 1})
        doc = yaml.safe_load(text)
        doc["spiders"] = [s for s in doc["spiders"] if s["kind"] == "BatchSpider"]
        doc["framework"]["version"] = COMMIT_VERSION
        with self.assertRaises(ManifestError):
            parse_manifest(yaml.safe_dump(doc), framework_version=COMMIT_VERSION)
        doc["framework"]["version"] = TASK_VERSION
        doc["spiders"][0]["execution"]["mode"] = "resident"
        with self.assertRaises(ManifestError):
            parse_manifest(yaml.safe_dump(doc), framework_version=TASK_VERSION)

    def test_recovery_requires_pinned_version_factory_and_private_context(self):
        text = (Path(__file__).resolve().parents[2] /
                "examples/catalog-crawler/strider-recovery.yaml").read_text()
        entries = parse_manifest(text, framework_version=RECOVERY_VERSION).spiders
        self.assertEqual(entries["catalog_list"].recovery_modes,
                         ("checkpoint", "consume_only", "deterministic_reseed"))
        self.assertFalse(entries["catalog_air"].recovery_modes)
        with self.assertRaises(ManifestError):
            parse_manifest(text.replace(RECOVERY_VERSION, TASK_VERSION), framework_version=TASK_VERSION)
        for source in (
            text.replace("catalog.recovery", "catalog.workers"),
            text.replace("checkpoint", "unknown"),
            text.replace("threads:", "run_context:"),
            text.replace("threads:", "previous_control_run_id:"),
        ):
            with self.assertRaises(ManifestError):
                parse_manifest(source, framework_version=RECOVERY_VERSION)

    def test_cooperation_requires_the_pinned_finite_factory(self):
        text = (TEXT.replace(STRIDER_VERSION, COOPERATION_VERSION)
                .replace("catalog.workers:build_list", "catalog.cooperation:build_delivery")
                .replace("replicas: 1", "replicas: 1\n      cooperative_consumers: 2"))
        entry = parse_manifest(text, framework_version=COOPERATION_VERSION).spiders["catalog_list"]
        self.assertTrue(entry.cooperative)
        for before, after in (
            ("catalog.cooperation", "catalog.workers"),
            ("consumers: 2", "consumers: 1"),
            ("consumers: 2", "consumers: 2.0"),
            ("kind: Spider", "kind: AirSpider"),
            ("threads:", "seeder_id:"),
            ("threads:", "cooperation:"),
        ):
            with self.subTest(after=after), self.assertRaises(ManifestError):
                parse_manifest(text.replace(before, after), framework_version=COOPERATION_VERSION)
        with self.assertRaises(ManifestError):
            parse_manifest(text.replace(COOPERATION_VERSION, COMMIT_VERSION), framework_version=COMMIT_VERSION)

    def test_local_and_docker_capabilities_are_independent(self):
        self.assertTrue(uses_nodes(COOPERATION_VERSION, {}))
        self.assertTrue(uses_nodes(REMOTE_VERSION, {"backend": "local"}))
        self.assertFalse(uses_nodes(COOPERATION_VERSION, {"backend": "local"}))
        samples = Path(__file__).resolve().parents[2] / "examples/catalog-crawler"
        for manifest, old in (("strider-g3.yaml", TASK_VERSION),
                              ("strider-recovery.yaml", RECOVERY_VERSION)):
            source = (samples / manifest).read_text()
            with self.subTest(manifest=manifest):
                before = parse_manifest(source, framework_version=old)
                after = parse_manifest(
                    source.replace(old, COOPERATION_VERSION), framework_version=COOPERATION_VERSION
                )
                self.assertEqual(before.spiders, after.spiders)
                with self.assertRaises(ManifestError):
                    parse_manifest(source.replace(old, REMOTE_VERSION), framework_version=REMOTE_VERSION)

    def test_parameters(self):
        entry = parse_manifest(TEXT).spiders["catalog_list"]
        self.assertEqual(entry.resolve({}), {"threads": 4})
        for n in (1, 16):
            self.assertEqual(entry.resolve({"threads": n}), {"threads": n})
        for value in (True, False, "3", 1.0, 0, 17, None):
            with self.subTest(value=value), self.assertRaises(ManifestError):
                entry.resolve({"threads": value})
        for key in ("extra", "run_id", "runtime_run_id", "namespace", "factory", "password"):
            with self.subTest(key=key), self.assertRaises(ManifestError):
                entry.resolve({key: 1})
        with self.assertRaises(ManifestError):
            entry.resolve([])

    def test_duplicate_entry(self):
        doc = yaml.safe_load(TEXT)
        doc["spiders"] *= 2
        with self.assertRaisesRegex(ManifestError, "重复入口"):
            parse_manifest(yaml.safe_dump(doc))

    def test_deployment_must_match_before_import(self):
        entry = parse_manifest(TEXT).spiders["catalog_list"]
        with self.assertRaisesRegex(PreflightError, "registry"):
            preflight(entry, {}, registry={"catalog_list": "other:build"}, bindings={}, env={})
        with self.assertRaisesRegex(PreflightError, "connections"):
            preflight(entry, {}, registry={entry.name: entry.factory}, bindings={}, env={})

    def test_reject_unsupported_manifest(self):
        for before, after in [
            ("v1", "v2"),
            ("1.0.0a2", "1.0.0"),
            ("project:", "unknown: 7\nproject:"),
            ("default: 4", "default: 17"),
            ("default: 4", "default: true"),
            ("default: 4", "default: 4, default: 5"),
            ("minimum: 1", "minimum: false"),
            ("integer", "string"),
            ("threads:", "control_run_id:"),
            ("threads:", "redis_key:"),
            ("replicas: 1", "replicas: true"),
            ("scope: run", "scope: shared"),
            ("mode: none", "mode: resume"),
            ("additionalProperties: false", "additionalProperties: 0"),
            ("catalog.workers:build_list", "catalog.workers:_private"),
            ("catalog_mysql", "catalog_redis"),
            ("project: catalog", "project: !!python/name:sys.exit"),
            ("maximum: 16", "maximum: 16, optional: true"),
        ]:
            with self.subTest(after=after), self.assertRaises(ManifestError):
                parse_manifest(TEXT.replace(before, after))
