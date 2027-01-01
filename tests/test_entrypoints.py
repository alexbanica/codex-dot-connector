import subprocess
import sys
import unittest


class EntryPointTests(unittest.TestCase):
    def test_domain_import_does_not_load_adapters_or_io_modules(self):
        subprocess.run(
            [sys.executable, "-c", "import connector.domain.lifecycle; import sys; "
             "assert not any(name.startswith('connector.adapters') for name in sys.modules); "
             "assert not any(name in sys.modules for name in ('sqlite3', 'socket', 'urllib.request'))"],
            check=True,
        )
