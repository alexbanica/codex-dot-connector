from pathlib import Path
import json,unittest
from connector.adapters.ipc_v3 import *
class IPC(unittest.TestCase):
 def test_binding_and_operation(self):
  x={'version':3,'assignment_id':'a1','workspace_id':'w1','operation':'thread_start','payload':{}}
  self.assertEqual(parse_request(json.dumps(x),'a1','w1'),x)
  x['operation']='raw_provider'
  with self.assertRaises(V3IPCError):parse_request(json.dumps(x),'a1','w1')

 def test_ipc_rejects_non_string_operations_and_boolean_versions(self):
  import json
  from connector.adapters.ipc_v3 import parse_request
  request={'version':True,'assignment_id':'a1','workspace_id':'w1','operation':'thread_start','payload':{}}
  with self.assertRaises(V3IPCError):parse_request(json.dumps(request),'a1','w1')
  request['version']=3;request['operation']=[]
  with self.assertRaises(V3IPCError):parse_request(json.dumps(request),'a1','w1')

class SnapshotReaderTests(unittest.TestCase):
 def setUp(self):
  import tempfile
  self.temporary=tempfile.TemporaryDirectory()
  self.root=Path(self.temporary.name)/'snapshot'
  self.root.mkdir()
  (self.root/'a.txt').write_text('needle first\nsecond\n')
  (self.root/'b.txt').write_text('needle third\n')
  (self.root/'sub').mkdir()
  (self.root/'sub'/'c.txt').write_text('needle nested\n')
  from connector.adapters.runner_v3 import SnapshotReader
  self.reader=SnapshotReader(self.root,'commit_123',cursor_key=b'k'*32)

 def tearDown(self):
  self.reader.close()
  self.temporary.cleanup()

 def test_list_cursor_is_bound_and_reads_are_bounded(self):
  first=self.reader.list_files(limit=1)
  self.assertEqual(first['entries'][0]['name'],'a.txt')
  self.assertIsNotNone(first['next_cursor'])
  second=self.reader.list_files(limit=1,cursor=first['next_cursor'])
  self.assertEqual(second['entries'][0]['name'],'b.txt')
  from connector.adapters.runner_v3 import SnapshotReadError
  with self.assertRaises(SnapshotReadError):
   self.reader.list_files(path='../')
  self.assertEqual(self.reader.read_file('a.txt',limit=6)['content'],'needle')
  from connector.adapters.runner_v3 import SnapshotReadError
  with self.assertRaises(SnapshotReadError):
   self.reader.list_files(limit=129)

 def test_read_file_paginates_without_splitting_utf8_at_byte_limit(self):
  payload='x'*4095+'é'+'tail'
  (self.root/'unicode.txt').write_text(payload,encoding='utf-8')
  first=self.reader.read_file('unicode.txt')
  self.assertEqual(first['content'],'x'*4095)
  self.assertEqual(len(first['content'].encode('utf-8')),4095)
  self.assertTrue(first['truncated'])
  self.assertEqual(first['next_offset'],4095)
  second=self.reader.read_file('unicode.txt',offset=first['next_offset'])
  self.assertEqual(second['content'],'é'+'tail')
  self.assertFalse(second['truncated'])
  self.assertEqual(second['next_offset'],len(payload.encode('utf-8')))

 def test_read_file_rejects_malformed_and_incomplete_utf8(self):
  from connector.adapters.runner_v3 import SnapshotReadError
  (self.root/'malformed.txt').write_bytes(b'ok\xff')
  (self.root/'incomplete.txt').write_bytes(b'ok\xc3')
  (self.root/'split-malformed.txt').write_bytes(b'ok\xc3\xff')
  with self.assertRaises(SnapshotReadError):
   self.reader.read_file('malformed.txt')
  with self.assertRaises(SnapshotReadError):
   self.reader.read_file('incomplete.txt')
  with self.assertRaises(SnapshotReadError):
   self.reader.read_file('split-malformed.txt',limit=3)

 def test_read_file_does_not_validate_bytes_beyond_page(self):
  (self.root/'later-malformed.txt').write_bytes(b'ok\xff')
  page=self.reader.read_file('later-malformed.txt',limit=2)
  self.assertEqual(page['content'],'ok')
  self.assertTrue(page['truncated'])
  self.assertEqual(page['next_offset'],2)

 def test_read_file_requires_room_for_one_complete_character(self):
  from connector.adapters.runner_v3 import SnapshotReadError
  (self.root/'wide.txt').write_text('é',encoding='utf-8')
  with self.assertRaises(SnapshotReadError):
   self.reader.read_file('wide.txt',limit=1)

 def test_search_is_recursive_bounded_and_rejects_symlinks(self):
  result=self.reader.search_text('needle')
  self.assertEqual(len(result['matches']),3)
  self.assertIn('sub/c.txt',{item['path'] for item in result['matches']})
  (self.root/'escape').symlink_to('/etc/passwd')
  from connector.adapters.runner_v3 import SnapshotReadError
  with self.assertRaises(SnapshotReadError):
   self.reader.list_files()
  from connector.adapters.runner_v3 import SnapshotReadError
  with self.assertRaises(SnapshotReadError):
   self.reader.search_text('needle')

 def test_snapshot_identity_cannot_be_changed_by_cursor(self):
  cursor=self.reader.list_files(limit=1)['next_cursor']
  other=type(self.reader)(self.root,'commit_other',cursor_key=b'x'*32)
  try:
   from connector.adapters.runner_v3 import SnapshotReadError
   with self.assertRaises(SnapshotReadError):
    other.list_files(limit=1,cursor=cursor)
  finally:
   other.close()
