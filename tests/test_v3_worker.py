import tempfile,unittest
from pathlib import Path
from connector.adapters.app_server_v3 import load_role_policy
from connector.adapters.app_server import AppServerError
class Role(unittest.TestCase):
 def test_role_identity_and_sandbox(self):
  with tempfile.TemporaryDirectory() as d:
   p=Path(d)/'developer.toml';p.write_text('name="developer"\nmodel="x"\ndeveloper_instructions="ok"\nsandbox_mode="read-only"\n')
   self.assertEqual(load_role_policy(p,'developer').model,'x')
   with self.assertRaises(AppServerError):load_role_policy(p,'explorer')

 def test_role_thread_fails_closed_without_runner_proof(self):
  from unittest.mock import Mock
  from connector.adapters.app_server_v3 import start_role_thread
  with tempfile.TemporaryDirectory() as d:
   server=Mock(); server.workspace=Path(d)
   from connector.adapters.app_server_v3 import RolePolicy
   policy=RolePolicy('developer','model','high','instructions','0'*64)
   with self.assertRaises(AppServerError): start_role_thread(server,Path(d),policy,1)
   server._ensure_started.assert_not_called()

class SessionAdapterTests(unittest.TestCase):
 def test_role_thread_turn_and_structured_result(self):
  from unittest.mock import Mock
  from connector.adapters.app_server_v3 import RolePolicy,V3RoleSession
  with tempfile.TemporaryDirectory() as d:
   server=Mock(); server.workspace=Path(d)
   server.request.side_effect=[
    {'thread':{'id':'thread_1'},'model':'model','reasoningEffort':'high'},
    {'turn':{'id':'turn_1'}},
    {'thread':{'id':'thread_1','turns':[{'id':'turn_1','status':'completed','items':[{'type':'agentMessage','text':'{"status":"complete"}'}]}]}},
   ]
   policy=RolePolicy('developer','model','high','role rules','0'*64)
   session=V3RoleSession(server,Path(d),policy,isolation_verified=True)
   self.assertEqual(session.create(1),'thread_1')
   schema={'type':'object','required':['status'],'properties':{'status':{'type':'string'}},'additionalProperties':False}
   self.assertEqual(session.start_turn('do safe work',schema,1),'turn_1')
   self.assertEqual(session.read_result(1),{'status':'complete'})
   params=server.request.call_args_list[1].args[1]
   self.assertEqual(params['outputSchema'],schema)
   self.assertEqual(params['sandboxPolicy'],{'type':'readOnly','networkAccess':False})

 def test_worker_v3_is_disabled_without_service(self):
  from unittest.mock import Mock
  from connector.worker import Worker
  result=Worker(Mock()).handle({'operation':'v3_create','payload':{}})
  self.assertEqual(result,{'ok':False,'error':'operation_failed'})

 def test_assignment_bound_dispatcher_and_legacy_path_untouched(self):
  import json
  from unittest.mock import Mock
  from connector.adapters.app_server_v3 import V3Dispatcher
  from connector.adapters.ipc_v3 import V3IPCError
  session=Mock();session.create.return_value='thread_1'
  dispatcher=V3Dispatcher(session,'a1','w1')
  body={'version':3,'assignment_id':'a1','workspace_id':'w1','operation':'thread_start','payload':{}}
  self.assertEqual(dispatcher.handle(json.dumps(body),1),{'ok':True,'result':{'thread_id':'thread_1'}})
  body['workspace_id']='w2'
  self.assertEqual(dispatcher.handle(json.dumps(body),1),{'ok':False,'error':'operation_failed'})
  session.create.assert_called_once_with(1)

 def test_requires_exactly_one_final_result_and_rejects_tool_items(self):
  from unittest.mock import Mock
  from connector.adapters.app_server_v3 import RolePolicy, V3RoleSession

  cases = (
   [{"type": "agentMessage", "phase": "commentary", "text": "{}"}],
   [{"type": "agentMessage", "phase": "final_answer", "text": "{}"}] * 2,
   [{"type": "commandExecution"}, {"type": "agentMessage", "phase": "final_answer", "text": "{}"}],
  )
  for items in cases:
   with self.subTest(items=items), tempfile.TemporaryDirectory() as temporary:
    workspace = Path(temporary)
    server = Mock(workspace=workspace)
    server.request.side_effect = [
     {"thread": {"id": "thread_1"}, "model": "model", "reasoningEffort": "high"},
     {"turn": {"id": "turn_1"}},
     {"thread": {"id": "thread_1", "turns": [
      {"id": "turn_1", "status": "completed", "items": items},
     ]}},
    ]
    policy = RolePolicy("developer", "model", "high", "rules", "0" * 64)
    session = V3RoleSession(server, workspace, policy, isolation_verified=True)
    session.create(1)
    session.start_turn("work", {"type": "object", "properties": {}, "required": [],
                                "additionalProperties": False}, 1)
    with self.assertRaises(AppServerError):
     session.read_result(1)

 def test_rejects_unsupported_nested_schema(self):
  from connector.adapters.app_server_v3 import _validate_schema_definition
  with self.assertRaises(AppServerError):_validate_schema_definition({'type':'object','properties':{'nested':{'type':'object','properties':{}}},'required':[],'additionalProperties':False})
