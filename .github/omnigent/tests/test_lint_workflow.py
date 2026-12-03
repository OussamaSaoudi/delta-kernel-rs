"""Workflow boundary checks for unprivileged native lint evidence."""
from pathlib import Path
import unittest

import yaml

ROOT = Path(__file__).parents[3]
PRODUCER = ROOT / ".github/workflows/lint-review.yml"


class LintProducerWorkflowTest(unittest.TestCase):
    def test_producer_analyzes_exact_pr_head_without_review_privileges(self):
        # GIVEN: Native collection is a separate PR workflow.
        text = PRODUCER.read_text()
        workflow = yaml.load(text, Loader=yaml.BaseLoader)
        # THEN: Untrusted compilation has no paid-review trigger or write credential.
        self.assertEqual(
            workflow["on"],
            {"pull_request": {"types": ["opened", "synchronize", "reopened", "ready_for_review"]}},
        )
        self.assertEqual(workflow["permissions"], {"contents": "read"})
        self.assertEqual(set(workflow["jobs"]), {"clippy-review"})
        job = workflow["jobs"]["clippy-review"]
        self.assertEqual(job["permissions"], {"contents": "read"})
        self.assertEqual(job["timeout-minutes"], "20")
        self.assertNotIn("secrets.", text)
        self.assertNotIn("GH_TOKEN", text)
        self.assertNotIn("GITHUB_TOKEN", text)
        steps = job["steps"]
        checkout = next(step for step in steps if step.get("uses", "").startswith("actions/checkout@"))
        self.assertEqual(checkout["with"]["ref"], "${{ github.event.pull_request.head.sha }}")
        self.assertEqual(checkout["with"]["persist-credentials"], "false")
        rust = next(step for step in steps if step.get("uses", "").startswith("actions-rust-lang/"))
        self.assertEqual(rust["with"]["cache"], "false")
        self.assertEqual(rust["with"]["rustflags"], "")
        self.assertEqual(rust["with"]["toolchain"], "stable")
        self.assertEqual(rust["with"]["components"], "clippy")
        collector = next(step for step in steps if step.get("name") == "Collect advisory Clippy")
        self.assertEqual(collector["env"]["PR_HEAD"], "${{ github.event.pull_request.head.sha }}")
        self.assertEqual(collector["env"]["PR_EVENT_BASE"], "${{ github.event.pull_request.base.sha }}")
        self.assertEqual(collector["env"]["PR_NUMBER"], "${{ github.event.pull_request.number }}")
        self.assertEqual(
            collector["env"]["PR_HEAD_REPOSITORY"],
            "${{ github.event.pull_request.head.repo.full_name }}",
        )
        self.assertIn('lint_review.py collect --root .', collector["run"])
        for option in ("--head", "--event-base", "--pr-number", "--head-repository", "--output"):
            self.assertIn(option, collector["run"])
        self.assertNotIn("-D warnings", collector["run"])
        self.assertNotIn("--force-warn", collector["run"])
        self.assertNotIn("redundant_closure_for_method_calls", text)
        self.assertNotIn("excessive_nesting", text)

    def test_only_current_attempt_result_is_uploaded_even_after_collection_failure(self):
        # GIVEN: A collector can preserve partial diagnostics or fail before producing output.
        workflow = yaml.load(PRODUCER.read_text(), Loader=yaml.BaseLoader)
        steps = workflow["jobs"]["clippy-review"]["steps"]
        upload = next(
            step for step in steps if step.get("uses", "").startswith("actions/upload-artifact@")
        )
        # THEN: The single result file is discoverable by exact head and current run attempt.
        self.assertEqual(upload["if"], "always()")
        self.assertEqual(
            upload["with"]["name"],
            "clippy-review-${{ github.event.pull_request.head.sha }}-${{ github.run_attempt }}",
        )
        self.assertEqual(upload["with"]["path"], "${{ runner.temp }}/clippy-review.json")
        self.assertEqual(upload["with"]["if-no-files-found"], "ignore")
        self.assertEqual(upload["with"]["retention-days"], "14")
        self.assertEqual(
            upload["uses"],
            "actions/upload-artifact@ea165f8d65b6e75b540449e92b4886f43607fa02",
        )
