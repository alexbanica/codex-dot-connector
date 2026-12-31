import json,unittest
from connector.adapters.ipc_v3 import *
class IPC(unittest.TestCase):
 def test_binding_and_operation(self):
  x={'version':3,'assignment_id':'a1','workspace_id':'w1','operation':'thread_start','payload':{}}
  self.assertEqual(parse_request(json.dumps(x),'a1','w1'),x)
  x['operation']='raw_provider'
  with self.assertRaises(V3IPCError):parse_request(json.dumps(x),'a1','w1')
