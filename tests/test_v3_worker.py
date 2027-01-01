import tempfile,unittest
from pathlib import Path
from connector.adapters.app_server_v3 import load_role_policy
from connector.adapters.app_server import AppServerError
from connector.adapters.inference_v3 import _DISABLED_FEATURES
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
      {'config': {'features': dict.fromkeys(_DISABLED_FEATURES, False), 'mcp_servers': {},
                  'plugins': {}, 'web_search': 'disabled', 'apps': None,
                  'tools': {'experimental_request_user_input': {'enabled': False}}}},
      {'thread':{'id':'thread_1'}, 'model':'model', 'reasoningEffort':'high'},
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
   from connector.adapters.inference_v3 import _DISABLED_FEATURES
   server.request.side_effect=[
    {'thread':{'id':'thread_1','turns':[{'id':'turn_1','items':[]}]}},
    {'config': {'features': dict.fromkeys(_DISABLED_FEATURES, False), 'mcp_servers': {},
                'plugins': {}, 'web_search': 'disabled', 'apps': None,
                'tools': {'experimental_request_user_input': {'enabled': False}}}},
    {'thread':{'id':'thread_1'}, 'model':'model', 'reasoningEffort':'high'},
   ]
   session=V3RoleSession(server,workspace,RolePolicy('developer','model','high','rules','0'*64),isolation_verified=True)
   self.assertEqual(session.resume('thread_1','turn_1','0'*64,1),'thread_1')
   params=server.request.call_args_list[2].args[1]
   self.assertEqual(params['threadId'],'thread_1')
   self.assertEqual(params['threadId'],'thread_1')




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

    def test_paginated_citation_survives_a_shorter_reread(self):
        from connector.worker_v3 import ControllerProjectRuntime

        def page(offset, content, truncated):
            return {"tool": "read_file", "result": {
                "path": "README.md", "offset": offset, "content": content, "truncated": truncated,
            }}

        receipt = {"path": "README.md", "start_line": 3, "end_line": 3}
        first = "line 1\nline 2\n"
        self.assertTrue(ControllerProjectRuntime._citation_supported(receipt, [
            page(0, first, True), page(len(first), "line 3\n", False), page(0, "line 1\n", True),
        ]))


class RegisteredRuntimeTests(unittest.TestCase):
    def test_replacement_requires_exact_snapshot_and_new_acknowledgement(self):
        import hashlib
        from unittest.mock import Mock
        from connector.application.worker_transport import WorkerRegistration, WorkerTransport
        from connector.worker_v3 import ControllerProjectRuntime

        transport = Mock(spec=WorkerTransport)
        assignment, revision = "assignment", "a" * 40
        workspace = hashlib.sha256(f"{assignment}\0fixture\0{revision}".encode()).hexdigest()
        first = WorkerRegistration("custom-worker", "b" * 64, "first")
        replacement = WorkerRegistration(first.worker_id, first.store_id, "second")
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            path = root / workspace
            path.mkdir(mode=0o550)
            (root / f"{workspace}.commit").write_text(revision)
            runtime = ControllerProjectRuntime(
                app=Mock(), transport=transport, ledger=Mock(), fetcher=Mock(),
                workflow_home=root, snapshot_root=root, allowed_roles={"explorer": "c" * 64},
                grants={assignment: ("fixture", revision)}, authorize=lambda *_: True,
                output_limit_bytes=32768, evidence_root=root / "evidence",
            )
            def prepare():
                runtime.prepare_execution(assignment, workspace, "explorer")

            transport.ready_worker.return_value = None
            with self.assertRaises(AppServerError):
                prepare()
            transport.transfer_snapshot.assert_not_called()
            transport.ready_worker.return_value = first
            prepare()
            prepare()
            transport.transfer_snapshot.assert_called_once()
            snapshot = transport.transfer_snapshot.call_args.args[1]
            transport.transfer_snapshot.assert_called_with(first, snapshot, role="explorer")
            transport.ready_worker.return_value = replacement
            transport.transfer_snapshot.side_effect = OSError("connection lost")
            with self.assertRaises(OSError):
                prepare()
            transport.transfer_snapshot.side_effect = None
            prepare()
            transport.transfer_snapshot.assert_called_with(replacement, snapshot, role="explorer")
            self.assertEqual(transport.transfer_snapshot.call_count, 3)
            runtime.fetcher.prepare.assert_not_called()


    def test_replacement_during_provider_preflight_dispatches_once(self):
        import hashlib
        from unittest.mock import Mock
        from connector.application.worker_transport import WorkerRegistration, WorkerTransport
        from connector.worker_v3 import ControllerProjectRuntime

        transport = Mock(spec=WorkerTransport)
        assignment, revision = "assignment", "a" * 40
        workspace = hashlib.sha256(f"{assignment}\0fixture\0{revision}".encode()).hexdigest()
        first = WorkerRegistration("worker", "b" * 64, "first")
        replacement = WorkerRegistration(first.worker_id, first.store_id, "second")
        transport.ready_worker.return_value = first

        def replace_worker(_timeout):
            transport.ready_worker.return_value = replacement
            return True

        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / workspace).mkdir(mode=0o550)
            (root / f"{workspace}.commit").write_text(revision)
            runtime = ControllerProjectRuntime(
                app=Mock(), transport=transport, ledger=Mock(), fetcher=Mock(),
                workflow_home=root, snapshot_root=root, allowed_roles={"explorer": "c" * 64},
                grants={assignment: ("fixture", revision)}, authorize=lambda *_: True,
                output_limit_bytes=32768, evidence_root=root / "evidence",
            )
            runtime.ledger.assignment_record.return_value = {
                "workspace_id": workspace, "repository_id": "fixture", "starting_commit": revision,
            }
            session = Mock()
            session.start_turn.return_value = "turn"
            runtime._sessions[(assignment, workspace, "explorer")] = (session, Mock(), "thread", "c" * 64)
            runtime.prepare_execution(assignment, workspace, "explorer")
            runtime.app.ready.side_effect = replace_worker
            result = runtime.request(assignment, workspace, "turn_start", {
                "role": "explorer", "thread_id": "thread", "instruction": "inspect", "dispatch_id": "dispatch",
            })
            self.assertEqual(result["turn_id"], "turn")
            session.start_turn.assert_called_once()
            transfers = transport.transfer_snapshot.call_args_list
            self.assertEqual([call.args[0] for call in transfers], [first, replacement])
            self.assertEqual(transfers[0].args[1], transfers[1].args[1])
