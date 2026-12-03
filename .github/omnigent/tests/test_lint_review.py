"""Native advisory lint collection and review-context contracts."""
from __future__ import annotations

import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

ROOT = Path(__file__).parents[3]
COLLECTOR = ROOT / ".github/omnigent/lint_review.py"


@unittest.skipUnless(os.environ.get("KERNEL_CLIPPY_NATIVE_TESTS") == "1", "requires native Clippy")
class NativeCollectionTest(unittest.TestCase):
    def test_real_candidates_preserve_native_suppression_and_profile(self):
        # GIVEN: One method-reference candidate, a suppressed twin, and nested function flow.
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            (root / "src").mkdir()
            (root / "Cargo.toml").write_text(
                '[package]\nname="review_fixture"\nversion="0.1.0"\nedition="2021"\n'
            )
            (root / "src/lib.rs").write_text(
                'pub fn candidate(xs: &[String]) -> Vec<usize> {\n'
                '    xs.iter().map(|s| s.len()).collect()\n}\n'
                '#[allow(clippy::redundant_closure_for_method_calls)]\n'
                'pub fn suppressed(xs: &[String]) -> Vec<usize> {\n'
                '    xs.iter().map(|s| s.len()).collect()\n}\n'
                '#[expect(clippy::redundant_closure_for_method_calls)]\n'
                'pub fn expected(xs: &[String]) -> Vec<usize> {\n'
                '    xs.iter().map(|s| s.len()).collect()\n}\n'
                'pub fn nested(a: bool) -> usize {\n'
                '    if a { if a { if a { if a { if a { if a { return 1; } } } } } }\n'
                '    0\n}\n'
            )
            (root / ".gitignore").write_text("/target\n/result.json\n")
            subprocess.run(["cargo", "generate-lockfile"], cwd=root, check=True)
            subprocess.run(["git", "init", "-q", str(root)], check=True)
            subprocess.run(["git", "-C", str(root), "add", "."], check=True)
            subprocess.run(
                ["git", "-C", str(root), "-c", "user.name=Fixture",
                 "-c", "user.email=fixture@example.com", "-c", "core.hooksPath=/dev/null",
                 "commit", "-qm", "fixture"], check=True
            )
            head = subprocess.check_output(
                ["git", "-C", str(root), "rev-parse", "HEAD"], text=True
            ).strip()
            output = root / "result.json"
            # WHEN: Collect actual native diagnostics using the production selection.
            result = subprocess.run(
                [sys.executable, str(COLLECTOR), "collect", "--root", str(root),
                 "--head", head, "--event-base", "a" * 40, "--output", str(output)],
                capture_output=True, text=True,
            )
            self.assertEqual(result.returncode, 0, result.stderr)
            data = json.loads(output.read_text())
            # THEN: Native IDs, spans, exact revision and actual profile are preserved.
            self.assertEqual(data["status"], "complete")
            self.assertEqual(data["head"], head)
            self.assertEqual(data["producer_event_base"], "a" * 40)
            self.assertEqual(data["profile"], ["--locked", "--workspace", "--benches",
                                               "--tests", "--all-features"])
            ids = {item["code"]["code"] for item in data["diagnostics"]}
            self.assertEqual(ids, {"clippy::excessive_nesting",
                                   "clippy::redundant_closure_for_method_calls"})
            closures = [d for d in data["diagnostics"]
                        if d["code"]["code"].endswith("redundant_closure_for_method_calls")]
            self.assertEqual(len(closures), 1)
            self.assertEqual(closures[0]["spans"][0]["line_start"], 2)
            self.assertTrue(data["toolchain"])
            self.assertEqual(len(data["configuration"]), 64)
            # WHEN: The actual compiler JSON enters the same review-data adapter.
            sys.path.insert(0, str(COLLECTOR.parent))
            self.addCleanup(sys.path.remove, str(COLLECTOR.parent))
            import lint_review
            actual_diff = subprocess.check_output(
                ["git", "-C", str(root), "show", "--format=", "--", "src/lib.rs"], text=True
            )
            context = lint_review.prepare_context(
                output.read_bytes(), root=root, head=head, review_base="a" * 40, diff=actual_diff
            )
            # THEN: Real Rustc paths, spans and native replacements survive preparation.
            self.assertIn('"status": "complete"', context)
            self.assertIn("src/lib.rs", context)
            self.assertIn("suggested_replacement", context)
            self.assertIn("String::len", context)
            # GIVEN: Suppressed native output and an actual compiler error are different outcomes.
            original = (root / "src/lib.rs").read_text()
            for source, expected in [
                ("#![allow(clippy::redundant_closure_for_method_calls, clippy::excessive_nesting)]\n"
                 + original, "complete"),
                ("pub fn broken() { missing_name(); }\n", "failed"),
            ]:
                (root / "src/lib.rs").write_text(source)
                subprocess.run(["git", "-C", str(root), "add", "src/lib.rs"], check=True)
                subprocess.run(
                    ["git", "-C", str(root), "-c", "user.name=Fixture",
                     "-c", "user.email=fixture@example.com", "-c", "core.hooksPath=/dev/null",
                     "commit", "-qm", "native result control"], check=True
                )
                current = subprocess.check_output(
                    ["git", "-C", str(root), "rev-parse", "HEAD"], text=True
                ).strip()
                # WHEN: The real CLI collects each exact committed source state.
                result = subprocess.run(
                    [sys.executable, str(COLLECTOR), "collect", "--root", str(root),
                     "--head", current, "--event-base", head, "--output", str(output)],
                    capture_output=True, text=True,
                )
                self.assertEqual(result.returncode, 0, result.stderr)
                data = json.loads(output.read_text())
                # THEN: Successful empty and failed empty remain observably distinct.
                self.assertEqual(data["status"], expected)
                self.assertEqual(data["diagnostics"], [])


class ReviewEvidenceTest(unittest.TestCase):
    def test_prepared_pr_data_scopes_native_spans_and_deduplicates_candidates(self):
        # GIVEN: Repeated profile output, an unrelated finding, and a broad nesting span.
        sys.path.insert(0, str(COLLECTOR.parent))
        self.addCleanup(sys.path.remove, str(COLLECTOR.parent))
        import lint_review
        from child_task import build_pr_data
        selection, _, identity = lint_review.configuration(ROOT)
        candidate = {
            "code": {"code": "clippy::redundant_closure_for_method_calls"},
            "message": "replace this closure with its method",
            "spans": [{"file_name": "kernel/src/example.rs", "line_start": 12,
                       "line_end": 12, "is_primary": True}],
        }
        nesting = {
            "code": {"code": "clippy::excessive_nesting"},
            "message": "this block is too deeply nested",
            "spans": [{"file_name": "kernel/src/example.rs", "line_start": 1,
                       "line_end": 30, "is_primary": True}],
        }
        unrelated = {**candidate, "spans": [{"file_name": "kernel/src/other.rs",
                     "line_start": 12, "line_end": 12, "is_primary": True}]}
        payload = json.dumps({
            "schema": 1, "engine": "clippy", "head": "a" * 40,
            "producer_event_base": "b" * 40, "configuration": identity,
            "profile": selection["profile"], "toolchain": "rustc 1.100.0",
            "clippy": "clippy 0.1.100", "status": "complete", "detail": "",
            "diagnostics": [candidate, candidate, nesting, unrelated],
        }).encode()
        diff = ("diff --git a/kernel/src/example.rs b/kernel/src/example.rs\n"
                "--- a/kernel/src/example.rs\n+++ b/kernel/src/example.rs\n"
                "@@ -11,1 +11,2 @@\n context\n+changed();\n")
        # WHEN: The trusted adapter applies the selected stack/incremental comparison.
        context = lint_review.prepare_context(
            payload, root=ROOT, head="a" * 40, review_base="c" * 40, diff=diff
        )
        prepared = build_pr_data(
            meta={"title": "Example", "head": {"sha": "a" * 40, "ref": "child"},
                  "base": {"sha": "b" * 40, "ref": "main"}},
            review_base_sha="c" * 40, body="", diff=diff,
            review_history="", lint_context=context,
        )
        # THEN: Broad-span intersection survives, unrelated/duplicate candidates do not.
        self.assertEqual(prepared.count("## Advisory native lint evidence"), 1)
        self.assertEqual(prepared.count(candidate["message"]), 1)
        self.assertEqual(prepared.count(nesting["message"]), 1)
        self.assertNotIn("kernel/src/other.rs", context)
        self.assertIn('"selected_review_base": "' + "c" * 40, context)
        self.assertIn('"producer_event_base": "' + "b" * 40, context)
        self.assertIn('"status": "complete"', context)


    def test_artifact_for_current_attempt_can_arrive_before_fork_run_finishes(self):
        # GIVEN: GitHub legitimately omits pull_requests links for some fork runs.
        sys.path.insert(0, str(COLLECTOR.parent))
        self.addCleanup(sys.path.remove, str(COLLECTOR.parent))
        import lint_review
        import io
        import zipfile
        head = "a" * 40
        meta = {"number": 7, "head": {"sha": head, "ref": "feature",
                "repo": {"full_name": "contributor/kernel"}}}
        data = {"head": head, "pr_number": 7, "head_repository": "contributor/kernel",
                "run_id": 20, "run_attempt": 2, "status": "complete"}
        zipped = io.BytesIO()
        with zipfile.ZipFile(zipped, "w") as archive:
            archive.writestr("clippy-review.json", json.dumps(data))
        calls = []
        def github(path, *, raw=False):
            calls.append(path)
            if "/workflows/" in path:
                return {"workflow_runs": [{
                    "id": 20, "run_attempt": 2, "path": ".github/workflows/lint-review.yml",
                    "event": "pull_request", "head_sha": head, "head_branch": "feature",
                    "repository": {"full_name": "owner/kernel"},
                    "head_repository": {"full_name": "contributor/kernel"},
                    "pull_requests": [], "status": "in_progress", "conclusion": None,
                }]}
            if path.endswith("/artifacts?per_page=100"):
                return {"artifacts": [
                    {"id": 9, "name": f"clippy-review-{head}-1", "expired": False,
                     "size_in_bytes": 200},
                    {"id": 10, "name": f"clippy-review-{head}-2", "expired": False,
                     "size_in_bytes": 200},
                ]}
            self.assertTrue(raw)
            self.assertTrue(path.endswith("/artifacts/10/zip"))
            return zipped.getvalue()
        # WHEN: An eligible review resolves its exact-head producer evidence.
        payload, reason = lint_review.resolve_artifact(
            repository="owner/kernel", metadata=meta, api=github, wait_seconds=0
        )
        # THEN: Current-attempt evidence is usable without waiting for unrelated completion.
        self.assertEqual(json.loads(payload), data, reason)
        self.assertEqual(len(calls), 3)


    def test_collection_failures_and_invalid_evidence_never_look_clean(self):
        # GIVEN: Valid empty output and distinct missing-tool/partial/stale/malformed states.
        sys.path.insert(0, str(COLLECTOR.parent))
        self.addCleanup(sys.path.remove, str(COLLECTOR.parent))
        import lint_review
        selection, _, identity = lint_review.configuration(ROOT)
        valid = {"schema": 1, "engine": "clippy", "head": "a" * 40,
                 "producer_event_base": "b" * 40, "configuration": identity,
                 "profile": selection["profile"], "toolchain": "rustc 1.100",
                 "clippy": "clippy 0.1.100", "status": "complete",
                 "detail": "", "diagnostics": []}
        cases = [
            (valid, "complete"),
            ({**valid, "status": "failed", "toolchain": "", "clippy": "",
              "detail": "Clippy tool is missing"}, "failed"),
            ({**valid, "status": "incomplete", "detail": "output truncated"}, "incomplete"),
            ({**valid, "head": "d" * 40}, "unavailable"),
            ({**valid, "profile": ["--lib"]}, "unavailable"),
            ({**valid, "schema": True}, "unavailable"),
            (b'{"status":', "unavailable"),
            (b"x" * (lint_review.MAX_PAYLOAD + 1), "unavailable"),
            (None, "unavailable"),
        ]
        for data, expected in cases:
            with self.subTest(expected=expected, data=str(data)[:100]):
                payload = json.dumps(data).encode() if isinstance(data, dict) else data
                # WHEN: Preparation consumes the public evidence boundary.
                context = lint_review.prepare_context(
                    payload, root=ROOT, head="a" * 40, review_base="c" * 40, diff=""
                )
                # THEN: Failure and lack of evidence stay visible rather than becoming clean.
                self.assertIn(f'"status": "{expected}"', context)


    def test_malformed_artifacts_become_explicit_gaps_in_prepared_review(self):
        sys.path.insert(0, str(COLLECTOR.parent))
        self.addCleanup(sys.path.remove, str(COLLECTOR.parent))
        import lint_review
        import io
        import struct
        import zipfile
        head = "a" * 40
        meta = {"number": 7, "head": {"sha": head, "ref": "feature",
                "repo": {"full_name": "contributor/kernel"}}}
        # GIVEN: Bounded artifacts can still contain non-objects or unsupported ZIP data.
        for body, unsupported_compression in [(b"[]", False), (b"null", False), (b"{}", True)]:
            with self.subTest(body=body, unsupported_compression=unsupported_compression):
                zipped = io.BytesIO()
                with zipfile.ZipFile(zipped, "w") as archive:
                    archive.writestr("clippy-review.json", body)
                raw = bytearray(zipped.getvalue())
                if unsupported_compression:
                    struct.pack_into("<H", raw, 8, 99)
                    central = raw.index(b"PK\x01\x02")
                    struct.pack_into("<H", raw, central + 10, 99)
                def github(path, *, raw=False):
                    if "/workflows/" in path:
                        return {"workflow_runs": [{
                            "id": 20, "run_attempt": 2, "path": lint_review.WORKFLOW,
                            "event": "pull_request", "head_sha": head, "head_branch": "feature",
                            "repository": {"full_name": "owner/kernel"},
                            "head_repository": {"full_name": "contributor/kernel"},
                            "pull_requests": [], "status": "in_progress",
                        }]}
                    if "/runs/" in path:
                        return {"artifacts": [{"id": 10, "name": f"clippy-review-{head}-2",
                                               "expired": False, "size_in_bytes": 200}]}
                    return bytes(zipped_bytes)
                zipped_bytes = raw
                # WHEN: The same resolver and preparation used by the workflow read the artifact.
                payload, reason = lint_review.resolve_artifact(
                    repository="owner/kernel", metadata=meta, api=github, wait_seconds=0
                )
                context = lint_review.prepare_context(
                    payload, root=ROOT, head=head, review_base="c" * 40, diff="",
                    unavailable=reason,
                )
                # THEN: Ordinary source review receives an unavailable result rather than crashing.
                self.assertIn('"status": "unavailable"', context)


    def test_review_budget_applies_after_scoping_without_losing_late_changed_files(self):
        sys.path.insert(0, str(COLLECTOR.parent))
        self.addCleanup(sys.path.remove, str(COLLECTOR.parent))
        import lint_review
        selection, _, identity = lint_review.configuration(ROOT)
        data = {"schema": 1, "engine": "clippy", "head": "a" * 40,
                "producer_event_base": "b" * 40, "configuration": identity,
                "profile": selection["profile"], "toolchain": "rustc 1.100",
                "clippy": "clippy 0.1.100", "status": "complete", "detail": ""}
        def message(number, path, text=""):
            return {"code": {"code": selection["lints"][0]}, "message": f"candidate {number}{text}",
                    "spans": [{"file_name": path, "line_start": 1, "line_end": 1,
                               "is_primary": True}]}
        diff = "diff --git a/changed.rs b/changed.rs\n--- a/changed.rs\n+++ b/changed.rs\n@@ -1 +1 @@\n-old\n+new\n"
        # GIVEN: A useful changed-file candidate appears after hundreds of unrelated records.
        data["diagnostics"] = [message(i, "unrelated.rs") for i in range(299)]
        data["diagnostics"].append(message(299, "changed.rs"))
        context = lint_review.prepare_context(json.dumps(data).encode(), root=ROOT,
                    head="a" * 40, review_base="b" * 40, diff=diff)
        self.assertIn("candidate 299", context)
        self.assertIn('"status": "complete"', context)
        # WHEN: The selected change itself has more evidence than the review budget can hold.
        data["diagnostics"] = [message(i, "changed.rs", "x" * 1800) for i in range(80)]
        context = lint_review.prepare_context(json.dumps(data).encode(), root=ROOT,
                    head="a" * 40, review_base="b" * 40, diff=diff)
        # THEN: Context stays bounded and explicitly reports incomplete delivery.
        self.assertLessEqual(len(context.encode()), 64 * 1024)
        self.assertIn('"status": "incomplete"', context)
