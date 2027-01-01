import tempfile,unittest
from pathlib import Path
from connector.adapters.app_server_v3 import load_role_policy
from connector.adapters.app_server import AppServerError
class Role(unittest.TestCase):
 def test_role_identity_and_sandbox(self):
  with tempfile.TemporaryDirectory() as d:
   p=Path(d)/'developer.toml';p.write_text('name="developer"\nmodel="x"\ndeveloper_instructions="ok"\nsandbox_mode="read-only"\n')
   self.assertEqual(load_role_policy(p,'developer').model,'x')
   p.write_text('name=\"developer\"\nmodel=\"x\"\ndeveloper_instructions=\"ok\"\nsandbox_mode=\"workspace-write\"\n')
   with self.assertRaises(AppServerError):load_role_policy(p,'developer')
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
    {'config': {'features': {name: False for name in ('shell_tool','unified_exec','multi_agent','multi_agent_v2','apps','plugins','remote_plugin','browser_use','computer_use','goals','view_image','image_generation','skill_mcp_dependency_install','defer_async_user_messaging','send_message_to_user_async')}, 'mcp_servers': {}, 'web_search': 'disabled', 'plugins': {}, 'apps': None, 'tools': {'experimental_request_user_input': {'enabled': False}}}},
    {'turn':{'id':'turn_1'}},
    {'thread':{'id':'thread_1','turns':[{'id':'turn_1','status':'completed','items':[{'type':'agentMessage','text':'{"kind":"result","status":"complete","summary":"ok","evidence":[]}'}]}]}},
   ]
   policy=RolePolicy('developer','model','high','role rules','0'*64)
   session=V3RoleSession(server,Path(d),policy,isolation_verified=True)
   self.assertEqual(session.create(1),'thread_1')
   from connector.adapters.app_server_v3 import V3_OUTCOME_SCHEMA
   schema=V3_OUTCOME_SCHEMA
   self.assertEqual(session.start_turn('do safe work',schema,1),'turn_1')
   self.assertEqual(session.read_result(1),{'kind':'result','status':'complete','summary':'ok','evidence':[]})
   params=server.request.call_args_list[2].args[1]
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
     {"config": {"features": {name: False for name in ("shell_tool", "unified_exec", "multi_agent", "multi_agent_v2", "apps", "plugins", "remote_plugin", "browser_use", "computer_use", "goals", "view_image", "image_generation", "skill_mcp_dependency_install", "defer_async_user_messaging", "send_message_to_user_async")}, "mcp_servers": {}, "web_search": "disabled", "plugins": {}, "apps": None, "tools": {"experimental_request_user_input": {"enabled": False}}}},
     {"turn": {"id": "turn_1"}},
     {"thread": {"id": "thread_1", "turns": [
      {"id": "turn_1", "status": "completed", "items": items},
     ]}},
    ]
    policy = RolePolicy("developer", "model", "high", "rules", "0" * 64)
    session = V3RoleSession(server, workspace, policy, isolation_verified=True)
    session.create(1)
    from connector.adapters.app_server_v3 import V3_OUTCOME_SCHEMA
    session.start_turn("work", V3_OUTCOME_SCHEMA, 1)
    with self.assertRaises(AppServerError):
     session.read_result(1)

 def test_accepts_fixed_nested_outcome_schema(self):
  from connector.adapters.app_server_v3 import _validate_schema_definition, V3_OUTCOME_SCHEMA
  _validate_schema_definition(V3_OUTCOME_SCHEMA)

class DynamicToolTests(unittest.TestCase):
 def test_restart_requires_private_assignment_bound_tool_receipt(self):
  from unittest.mock import Mock
  from connector.adapters.app_server_v3 import RolePolicy,V3RoleSession,V3DynamicToolDispatcher,V3_OUTCOME_SCHEMA
  from connector.worker_v3 import ToolEvidenceJournal
  with tempfile.TemporaryDirectory() as temporary:
   root=Path(temporary);workspace=root/'workspace';workspace.mkdir()
   evidence=ToolEvidenceJournal(root/'private-evidence')
   policy=RolePolicy('developer','model','high','rules','0'*64)
   initial=V3RoleSession(Mock(workspace=workspace),workspace,policy,isolation_verified=True,
                         tool_evidence=evidence,evidence_binding=('assignment','workspace-id','0'*64))
   initial.thread_id='thread_1';initial.turn_id='turn_1'
   reader=Mock();reader.read_file.return_value={'snapshot_id':'commit','path':'README.md','content':'fixture','truncated':False}
   request={'threadId':'thread_1','turnId':'turn_1','callId':'call_1','namespace':None,
            'tool':'read_file','arguments':{'path':'README.md'}}
   self.assertTrue(V3DynamicToolDispatcher(initial,reader).handle(request)['success'])
   items=[{'type':'dynamicToolCall','id':'call_1','tool':'read_file','status':'completed','success':True},
          {'type':'agentMessage','phase':'final_answer',
           'text':'{"kind":"result","status":"complete","summary":"ok","evidence":[]}'}]
   initial.turn_id='turn_2'
   initial.output_schema=V3_OUTCOME_SCHEMA
   initial.server.request.return_value={
    'thread':{'id':'thread_1','turns':[{'id':'turn_2','status':'completed','items':items}]},
   }
   with self.assertRaises(AppServerError):
    initial.read_result(1)
   for binding,accepted in ((('assignment','workspace-id','0'*64),True),
                            (('other-assignment','workspace-id','0'*64),False)):
    with self.subTest(binding=binding):
     server=Mock(workspace=workspace)
     server.request.side_effect=[
      {'thread':{'id':'thread_1','turns':[{'id':'turn_1','status':'completed','items':items}]}},
      {'thread':{'id':'thread_1'}},
      {'thread':{'id':'thread_1','turns':[{'id':'turn_1','status':'completed','items':items}]}},
     ]
     session=V3RoleSession(server,workspace,policy,isolation_verified=True,
                           tool_evidence=ToolEvidenceJournal(root/'private-evidence'),evidence_binding=binding)
     session.resume('thread_1','turn_1','0'*64,1,output_schema=V3_OUTCOME_SCHEMA)
     if accepted:
      self.assertEqual(session.read_result(1)['status'],'complete')
     else:
      with self.assertRaises(AppServerError):session.read_result(1)

 def test_catalog_dispatch_binds_call_to_current_thread_and_turn(self):
  from unittest.mock import Mock
  from connector.adapters.app_server_v3 import RolePolicy, V3RoleSession, V3DynamicToolDispatcher, V3_DYNAMIC_TOOLS
  with tempfile.TemporaryDirectory() as temporary:
   workspace=Path(temporary)
   server=Mock(workspace=workspace)
   server.request.side_effect=[
    {'thread':{'id':'thread_1'},'model':'model','reasoningEffort':'high'},
    {'config':{'features':{name:False for name in ('shell_tool','unified_exec','multi_agent','multi_agent_v2','apps','plugins','remote_plugin','browser_use','computer_use','goals','view_image','image_generation','skill_mcp_dependency_install','defer_async_user_messaging','send_message_to_user_async')},'mcp_servers':{},'web_search':'disabled','plugins':{},'apps':None,'tools':{'experimental_request_user_input':{'enabled':False}}}},
    {'turn':{'id':'turn_1'}},
   ]
   policy=RolePolicy('developer','model','high','rules','0'*64)
   session=V3RoleSession(server,workspace,policy,isolation_verified=True)
   from connector.worker_v3 import ToolEvidenceJournal
   session.tool_evidence=ToolEvidenceJournal(Path(temporary)/'evidence')
   session.evidence_binding=('assignment','workspace-id',policy.definition_digest)
   session.create(1)
   from connector.adapters.app_server_v3 import V3_OUTCOME_SCHEMA
   session.start_turn('read files',V3_OUTCOME_SCHEMA,1)
   params=server.request.call_args_list[0].args[1]
   self.assertEqual([tool['name'] for tool in params['dynamicTools']],['list_files','read_file','search_text'])
   reader=Mock()
   reader.read_file.return_value={'snapshot_id':'commit_1','path':'README.md','content':'hello','truncated':False}
   dispatcher=V3DynamicToolDispatcher(session,reader)
   request={'threadId':'thread_1','turnId':'turn_1','callId':'call_1','namespace':None,'tool':'read_file','arguments':{'path':'README.md'}}
   result=dispatcher.handle(request)
   self.assertTrue(result['success'])
   reader.read_file.assert_called_once_with(path='README.md')
   with self.assertRaises(AppServerError):
    dispatcher.handle({**request,'turnId':'other_turn'})

 def test_resume_requires_exact_saved_role_thread_and_turn(self):
  from unittest.mock import Mock
  from connector.adapters.app_server_v3 import RolePolicy,V3RoleSession
  with tempfile.TemporaryDirectory() as temporary:
   workspace=Path(temporary)
   server=Mock(workspace=workspace)
   server.request.side_effect=[
    {'thread':{'id':'thread_1','turns':[{'id':'turn_1','items':[]}]}},
    {'thread':{'id':'thread_1'}},
   ]
   session=V3RoleSession(server,workspace,RolePolicy('developer','model','high','rules','0'*64),isolation_verified=True)
   self.assertEqual(session.resume('thread_1','turn_1','0'*64,1),'thread_1')
   params=server.request.call_args_list[1].args[1]
   self.assertEqual(params['threadId'],'thread_1')
   self.assertEqual(params['threadId'],'thread_1')


class ProjectWorkerTests(unittest.TestCase):
 def test_assignment_and_followup_reuse_one_thread_and_snapshot_binding(self):
  import hashlib
  import uuid
  from unittest.mock import Mock, patch
  from connector.worker_v3 import ProjectWorker
  with tempfile.TemporaryDirectory() as temporary:
   root=Path(temporary)
   workflow=root/'workflow'
   (workflow/'skills').mkdir(parents=True)
   (workflow/'agents').mkdir()
   role_path=workflow/'agents'/'developer.toml'
   role_path.write_text('name="developer"\nmodel="model"\ndeveloper_instructions="Read only"\n')
   snapshots=root/'snapshots';snapshots.mkdir()
   assignment=str(uuid.uuid4());repo='example-app';commit='a'*40
   workspace_id=hashlib.sha256(f'{assignment}\0{repo}\0{commit}'.encode()).hexdigest()
   workspace=snapshots/workspace_id
   workspace.mkdir();(workspace/'README.md').write_text('fixture')
   workspace.chmod(0o500);(workspace/'README.md').chmod(0o400)
   marker=workspace.with_name(workspace.name+'.commit')
   marker.write_text(commit);marker.chmod(0o400)
   worker=ProjectWorker(workflow_home=workflow,snapshot_root=snapshots,evidence_root=root/'evidence',
                        profile_digest='b'*64,allowed_roles={'developer':hashlib.sha256(role_path.read_bytes()).hexdigest()},
                        grants={assignment:(repo,commit)})
   worker.readiness=Mock(return_value={'ready':True})
   with patch('connector.worker_v3.V3AppServer') as app_class, \
        patch('connector.worker_v3.V3RoleSession') as session_class, \
        patch('connector.worker_v3.SnapshotReader'):
    app=app_class.return_value
    session=session_class.return_value
    session.create.return_value='thread_1'
    session.start_turn.side_effect=['turn_1','turn_2']
    started=worker.request({'version':3,'assignment_id':assignment,'workspace_id':workspace_id,
                            'operation':'thread_start','payload':{'role':'developer'}})
    first=worker.request({'version':3,'assignment_id':assignment,'workspace_id':workspace_id,
                          'operation':'turn_start','payload':{'role':'developer','thread_id':'thread_1',
                          'instruction':'Inspect README','dispatch_id':str(uuid.uuid4())}})
    second=worker.request({'version':3,'assignment_id':assignment,'workspace_id':workspace_id,
                           'operation':'turn_start','payload':{'role':'developer','thread_id':'thread_1',
                           'instruction':'Now inspect the license','dispatch_id':str(uuid.uuid4())}})
   self.assertEqual(started['thread_id'],'thread_1')
   self.assertEqual(first['turn_id'],'turn_1')
   self.assertEqual(second['turn_id'],'turn_2')
   self.assertEqual(session.create.call_count,1)
   self.assertEqual(session.start_turn.call_count,2)
   self.assertEqual(app.register_v3_dispatcher.call_count,1)


class WorkerToolForwardingTests(unittest.TestCase):
    def test_gateway_requires_correlated_receipt_without_fallback(self):
        from unittest.mock import Mock
        from connector.adapters.app_server_v3 import V3WorkerToolDispatcher
        from connector.adapters.app_server import AppServerError

        session = Mock(thread_id="thread", turn_id="turn", evidence_binding=("assignment", "snapshot", "profile"))
        args = {
            "threadId": "thread", "turnId": "turn", "callId": "call", "namespace": "",
            "tool": "read_file", "arguments": {"path": "README.md"},
        }
        forward = Mock(return_value={
            "assignment_id": "assignment", "workspace_id": "snapshot", "thread_id": "thread",
            "turn_id": "turn", "call_id": "call", "tool": "read_file",
            "result": {"snapshot_id": "snapshot", "content": "fixture"},
        })
        dispatcher = V3WorkerToolDispatcher(session, forward, authorize=lambda: True)
        self.assertTrue(dispatcher.handle(args)["success"])
        session.tool_evidence.record.assert_called_once()
        forward.side_effect = OSError("worker disconnected")
        with self.assertRaises(OSError):
            dispatcher.handle(args)
        session.tool_evidence.record.assert_called_once()
        forward.side_effect = None
        forward.return_value["turn_id"] = "stale"
        with self.assertRaises(AppServerError):
            dispatcher.handle(args)
        session.tool_evidence.record.assert_called_once()
