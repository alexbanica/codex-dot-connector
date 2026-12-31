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
