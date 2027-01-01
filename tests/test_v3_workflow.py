import os
import tempfile
import unittest
from pathlib import Path
from connector.adapters.workflow_v3 import (
    REQUIRED_ROLES, REQUIRED_SKILLS, WorkflowError, stage_workflow, verify_inventory,
)
class Inventory(unittest.TestCase):
 def test_valid_and_missing(self):
  with tempfile.TemporaryDirectory() as d:
   s=Path(d)/'skills';r=Path(d)/'roles';s.mkdir();r.mkdir()
   for n in REQUIRED_SKILLS:(s/n).mkdir();(s/n/'SKILL.md').touch()
   for n in REQUIRED_ROLES:(r/(n+'.toml')).touch()
   (Path(d)/'AGENTS.md').write_text('shared rules')
   self.assertEqual(len(verify_inventory(s,r)),64)
   (r/'developer.toml').unlink()
   with self.assertRaises(WorkflowError):verify_inventory(s,r)

class WorkflowStageTests(unittest.TestCase):
    def test_pinned_local_archive_installs_without_herdr(self):
        source_path = os.environ.get('CONNECTOR_TEST_WORKFLOW_SOURCE')
        if source_path is None:
            self.skipTest('pinned workflow source environment not set')
        source = Path(source_path)
        with tempfile.TemporaryDirectory() as temporary:
            digest = stage_workflow(source, 'e1720426a27e48b0df4a8aeab7303522886d29a9', Path(temporary) / 'codex')
            self.assertEqual(len(digest), 64)

    def test_beta5_explorer_derivation_preserves_the_native_profile(self):
        from connector.adapters.app_server_v3 import load_beta5_explorer_policy, load_role_policy

        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "explorer.toml"
            native = (
                'name="explorer"\nmodel="gpt-6-luna"\nmodel_reasoning_effort="high"\n'
                'sandbox_mode="read-only"\ndeveloper_instructions="""\n'
                'Gather bounded evidence with provenance.\n\n'
                'Suppress routine child commentary. Use the Herdr handoff contract.\n"""\n'
            ).encode()
            path.write_bytes(native)
            original = load_role_policy(path, "explorer")
            derived = load_beta5_explorer_policy(path)
            self.assertEqual((derived.model, derived.reasoning_effort, derived.sandbox_ceiling),
                             (original.model, original.reasoning_effort, original.sandbox_ceiling))
            self.assertNotEqual(derived.definition_digest, original.definition_digest)
            self.assertIn("V3 turn outcome contract", derived.developer_instructions)
            self.assertNotIn("Herdr handoff contract", derived.developer_instructions)
            self.assertIn("Gather bounded evidence with provenance.", derived.developer_instructions)
            self.assertEqual(path.read_bytes(), native)

    def test_refuses_nonempty_or_symlink_codex_home(self):
        with tempfile.TemporaryDirectory() as temporary:
            home = Path(temporary) / "codex"
            home.mkdir()
            (home / "auth.json").write_text("operator credential")
            with self.assertRaises(WorkflowError):
                stage_workflow(Path(temporary), "e1720426a27e48b0df4a8aeab7303522886d29a9", home)
            link = Path(temporary) / "link"
            link.symlink_to(home, target_is_directory=True)
            with self.assertRaises(WorkflowError):
                stage_workflow(Path(temporary), "e1720426a27e48b0df4a8aeab7303522886d29a9", link)
