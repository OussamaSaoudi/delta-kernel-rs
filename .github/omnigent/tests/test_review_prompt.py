"""Test prompt-file delivery across the review process boundary."""

from __future__ import annotations

import os
import subprocess
import sys
import tempfile
import textwrap
import unittest
from pathlib import Path

import yaml


class ReviewPromptTest(unittest.TestCase):
    def test_large_prompt_is_loaded_in_process_and_preserves_review_exit_status(self) -> None:
        # GIVEN: a large UTF-8 task with shell syntax, plus a CLI that records its input.
        repository = Path(__file__).resolve().parents[3]
        workflow = yaml.safe_load((repository / ".github/workflows/ai-review.yml").read_text())
        step = next(
            step for step in workflow["jobs"]["review"]["steps"]
            if step.get("id") == "run_review"
        )
        prompt = (
            "+value = '\u00e9'; $(touch should-not-exist); `false`\n" * 20_000
            + "\nPYEOF\n'\"; $(touch should-not-exist)\n--debug\n--no-session\n"
        )
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            package = root / "omnigent"
            package.mkdir()
            (package / "__init__.py").touch()
            (package / "cli.py").write_text(textwrap.dedent("""\
                import os
                import sys
                from pathlib import Path

                def main():
                    args = sys.argv[1:]
                    assert args[:3] == ["run", ".github/omnigent/reviewer/", "-p"]
                    assert args[4:] == ["--no-session"]
                    Path(os.environ["CAPTURED_PROMPT"]).write_text(args[3], encoding="utf-8")
                    print("review output")
                    print("review diagnostics", file=sys.stderr)
                    status = os.environ["TEST_REVIEW_STATUS"]
                    status = int(status) if status else None
                    if os.environ["TEST_EXIT_MODE"] == "return":
                        return status
                    raise SystemExit(status)
                """))
            (root / "orchestrator_task.md").write_text(prompt, encoding="utf-8")
            output = root / "github_output"

            for exit_mode, status in (
                ("return", None), ("return", 0), ("return", 17), ("raise", 0), ("raise", 17),
            ):
                with self.subTest(exit_mode=exit_mode, status=status):
                    output.write_text("")
                    # WHEN: the CLI returns a status or raises SystemExit after reading the task.
                    result = subprocess.run(
                        ["bash", "-c", step["run"].replace("/tmp/", f"{root}/")],
                        cwd=root,
                        env={
                            **os.environ,
                            "PATH": f"{Path(sys.executable).parent}:{os.environ['PATH']}",
                            "PYTHONPATH": str(root),
                            "MODEL": "test-model",
                            "LLM_API_KEY": "test-key",
                            "GATEWAY_BASE_URL": "https://example.invalid",
                            "GITHUB_OUTPUT": str(output),
                            "CAPTURED_PROMPT": str(root / "captured_prompt.txt"),
                            "TEST_REVIEW_STATUS": "" if status is None else str(status),
                            "TEST_EXIT_MODE": exit_mode,
                        },
                        capture_output=True,
                        text=True,
                    )

                    # THEN: all task bytes, output streams, and the CLI status survive unchanged.
                    self.assertEqual(result.returncode, 0, result.stderr)
                    self.assertEqual(output.read_text(), f"review_status={status or 0}\n")
                    self.assertEqual(
                        (root / "captured_prompt.txt").read_text(encoding="utf-8"), prompt
                    )
                    self.assertEqual((root / "review_raw_output.txt").read_text(), "review output\n")
                    self.assertEqual(
                        (root / "review_stderr.log").read_text(), "review diagnostics\n"
                    )
                    self.assertFalse((root / "should-not-exist").exists())


    def test_workflow_delivers_exact_selected_comparison_and_one_evidence_section(self):
        # GIVEN: The actual workflow preparation block and a bounded native result.
        import json
        import re
        from unittest import mock
        repository = Path(__file__).resolve().parents[3]
        sys.path.insert(0, str(repository / ".github/omnigent"))
        self.addCleanup(sys.path.remove, str(repository / ".github/omnigent"))
        import lint_review
        import review_incremental
        workflow = yaml.safe_load((repository / ".github/workflows/ai-review.yml").read_text())
        context = next(step for step in workflow["jobs"]["review"]["steps"]
                       if step.get("id") == "context")
        code = re.search(r"python3 -u <<'PYEOF'\n(.*?)\nPYEOF", context["run"], re.S)[1]
        selection, _, identity = lint_review.configuration(repository)
        head, stack_base = "a" * 40, "c" * 40
        metadata = {"number": 7, "title": "Small change", "body": "",
                    "head": {"sha": head, "ref": "feature",
                             "repo": {"full_name": "contributor/kernel"}},
                    "base": {"sha": "b" * 40, "ref": "main",
                             "repo": {"full_name": "owner/kernel"}}}
        payload = json.dumps({
            "schema": 1, "engine": "clippy", "head": head,
            "producer_event_base": "b" * 40, "configuration": identity,
            "profile": selection["profile"], "toolchain": "rustc 1.100",
            "clippy": "clippy 0.1.100", "status": "complete", "detail": "",
            "diagnostics": [{"code": {"code": "clippy::excessive_nesting"},
                             "message": "NATIVE_CANDIDATE", "spans": [{
                                 "file_name": "example.rs", "line_start": 1,
                                 "line_end": 20, "is_primary": True}]}],
        }).encode()
        diff = ("diff --git a/example.rs b/example.rs\n--- a/example.rs\n+++ b/example.rs\n"
                "@@ -10 +10 @@\n-old\n+new\n")
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            guidance = root / "guidance"
            guidance.mkdir()
            (guidance / "AGENTS.md").write_text("# Trusted guidance\n")
            for name, value in [("pr_meta.json", metadata), ("pr_history.json", {}),
                                ("pr_review_comments.json", [])]:
                (root / name).write_text(json.dumps(value))
            (root / "pr_diff.txt").write_text(diff)
            environment = {"REVIEW_MARKER": "f" * 32, "REVIEW_BASE_SHA": stack_base,
                           "GUIDANCE_SOURCE_ROOT": str(guidance), "GITHUB_SHA": "e" * 40,
                           "REPO": "owner/kernel"}
            for incremental, comparison, selected in [
                (False, stack_base, diff), (True, "d" * 40, diff), (True, head, "")
            ]:
                with self.subTest(incremental=incremental, comparison=comparison):
                    # WHEN: Full, incremental and unchanged-head preparation use the same seam.
                    with mock.patch.dict(os.environ, environment), \
                         mock.patch.object(lint_review, "resolve_artifact",
                                           return_value=(payload, ""), autospec=True), \
                         mock.patch.object(review_incremental, "select_review_diff",
                                           return_value=(selected, "Selected scope", incremental,
                                                         comparison), autospec=True):
                        exec(compile(code.replace("/tmp/", str(root) + "/"),
                                     "workflow-review-context", "exec"), {})
                    # THEN: Both destinations contain one section with the actual range identity.
                    for output in ("child_task_pr_data.md", "orchestrator_task.md"):
                        text = (root / output).read_text()
                        self.assertEqual(text.count("## Advisory native lint evidence"), 1)
                        self.assertIn('"selected_review_base": "' + comparison, text)
                        self.assertIn('"stack_base": "' + stack_base, text)
                        self.assertEqual(text.count("NATIVE_CANDIDATE"), int(bool(selected)))


if __name__ == "__main__":
    unittest.main()
