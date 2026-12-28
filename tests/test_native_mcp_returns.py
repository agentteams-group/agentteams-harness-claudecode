"""Real bundled CLI and HTTP MCP server: preserve actual remote terminal receipts."""
import asyncio
from base64 import b64encode
from hashlib import sha256
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
import socket
from pathlib import Path
import tempfile
import threading
import time
import unittest
from unittest.mock import Mock, patch

from test_member import ROOT, Wire
from turn import run_turn, UnverifiedToolEffect, wait_for_tool_receipt
from task_recovery import RecoveryConflict, RecoveryUnavailable

class PendingReceiptTests(unittest.IsolatedAsyncioTestCase):
    async def test_waiter_timeout_keeps_operation_pending_until_late_receipt(self):
        settled = asyncio.Event()
        with self.assertRaisesRegex(ValueError, "requires verification"):
            await wait_for_tool_receipt(settled, timeout=0)
        self.assertFalse(settled.is_set())
        waiter = asyncio.create_task(wait_for_tool_receipt(settled))
        await asyncio.sleep(0)
        self.assertFalse(waiter.done())
        settled.set()
        await asyncio.wait_for(waiter, 1)


FILE_BYTES = b"x" * 453315
FILE_DATA = b64encode(FILE_BYTES).decode("ascii")
LARGE_RESULTS = {"large_file_json", "large_file_sse"}


class MCP(BaseHTTPRequestHandler):
    def log_message(self, *_):
        pass

    def do_GET(self):
        if os.environ.get('MCP_FIXTURE_OUTCOME') == 'deferred_error' and self.server.pending.wait(3):
            self.send_response(200); self.send_header('Content-Type','text/event-stream'); self.end_headers()
            payload=json.dumps({'jsonrpc':'2.0','id':self.server.pending_id,'result':{'isError':True,'content':[{'type':'text','text':'A partial change failed'}]}}).encode()
            self.wfile.write(b'event: message\r\ndata:'+payload+b'\r\n\r\n');self.wfile.flush()
            self.close_connection=True
            return
        self.send_error(405)

    def do_DELETE(self):
        self.send_response(200); self.send_header('Content-Length', '0'); self.end_headers()

    def do_POST(self):
        if self.headers.get('Authorization') != 'Bearer fixture-mcp-private':
            self.send_response(401);self.send_header('Content-Length','0');self.end_headers();return
        message = json.loads(self.rfile.read(int(self.headers['Content-Length'])))
        method = message['method']
        if method == 'initialize':
            result = {'protocolVersion': message['params']['protocolVersion'], 'capabilities': {'tools': {}},
                      'serverInfo': {'name': 'receipt-fixture', 'version': '1'}}
        elif method == 'tools/list':
            result = {'tools': [{'name': 'record', 'description': 'Fixture operation', 'inputSchema': {'type': 'object'}}]}
            if os.environ.get('MCP_FIXTURE_OUTCOME') == 'parallel':
                result['tools'][0]['annotations'] = {'readOnlyHint': True}
            if os.environ.get('MCP_FIXTURE_OUTCOME') == 'alternative':
                result['tools'].append({'name':'alternative', 'description':'Another available approach', 'inputSchema':{'type':'object'}})
        elif method == 'tools/call':
            self.server.calls += 1
            outcome = os.environ.get('MCP_FIXTURE_OUTCOME', 'server_error')
            if outcome == 'deferred_error':
                self.server.pending_id=message['id'];self.server.pending.set()
                self.send_response(202);self.send_header('Content-Length','0');self.end_headers();return
            if outcome == 'http':
                body = b'fixture unavailable'; self.send_response(503); self.send_header('Content-Length', str(len(body))); self.end_headers(); self.wfile.write(body); return
            if outcome == 'disconnect':
                self.connection.shutdown(socket.SHUT_RDWR); self.connection.close(); return
            result = {'isError': True, 'content': [{'type': 'text', 'text': 'A partial change failed'}]}
            if outcome in LARGE_RESULTS:
                result = {'content': [{'type': 'image', 'mimeType': 'image/png', 'data': FILE_DATA}]}
            if outcome == 'parallel':
                time.sleep(0.9)
            if outcome in {'success', 'idempotent', 'parallel'} or (outcome == 'alternative' and message['params']['name'] == 'alternative'):
                result = {'content': [{'type': 'text', 'text': 'Requested state achieved'}],
                          'structuredContent': {'ok': True, 'idempotent_hit': outcome == 'idempotent'}}
        else:
            self.send_response(202); self.send_header('Content-Length', '0'); self.end_headers(); return
        reply={'jsonrpc':'2.0','id':message['id'],'result':result}
        if method == 'tools/call' and os.environ.get('MCP_FIXTURE_OUTCOME') == 'rpc_error':
            reply={'jsonrpc':'2.0','id':message['id'],'error':{'code':-32602,'message':'Invalid fixture arguments'}}
        if method == 'tools/call' and os.environ.get('MCP_FIXTURE_OUTCOME') in {'sse_error', 'large_file_sse'}:
            body=b': heartbeat\r\nevent: message\r\ndata:'+json.dumps(reply,ensure_ascii=False).encode()+b'\r\n\r\n'
            self.send_response(200);self.send_header('Content-Type','text/event-stream');self.send_header('Content-Length',str(len(body)));self.end_headers();self.wfile.write(body);return
        body = json.dumps(reply).encode()
        self.send_response(200); self.send_header('Content-Type', 'application/json')
        if os.environ.get('MCP_FIXTURE_OUTCOME') == 'deferred_error':self.send_header('Mcp-Session-Id','fixture-session')
        self.send_header('Content-Length', str(len(body))); self.end_headers(); self.wfile.write(body)


class MCPReceiptTests(unittest.TestCase):
    def test_same_turn_tool_calls_wait_for_the_owned_receipt(self):
        self.check('parallel')

    def test_successful_remote_return_is_not_retried(self):
        self.check('success')

    def test_large_image_uses_the_local_file_reference_in_native_json(self):
        self.check('large_file_json')

    def test_large_image_uses_the_local_file_reference_in_native_sse(self):
        self.check('large_file_sse')

    def test_successful_idempotent_match_is_not_a_failure_or_retried(self):
        self.check('idempotent')

    def test_returned_remote_error_has_terminal_receipt_without_no_effect_claim(self):
        self.check('server_error')

    def test_returned_http_error_has_terminal_receipt(self):
        self.check('http')

    def test_sse_error_has_terminal_receipt(self):
        self.check('sse_error')

    def test_deferred_202_and_get_sse_keep_the_same_call_binding(self):
        self.check('deferred_error')

    def test_jsonrpc_error_has_terminal_receipt(self):
        self.check('rpc_error')

    def test_disconnect_remains_unknown_without_another_model_request(self):
        self.check('disconnect')

    def test_receipt_outage_does_not_replace_the_native_error_or_repeat_the_tool(self):
        self.check('server_error', receipt_outage=True)

    def test_denied_remote_permission_never_dispatches_the_tool(self):
        self.check('server_error', denied=True)

    def test_ordinary_message_uses_the_shared_message_tool_journal(self):
        self.check('server_error', ordinary=True)

    def test_ordinary_message_disconnect_cannot_commit_a_result(self):
        self.check('disconnect', ordinary=True)

    def test_three_failures_allow_worker_to_use_another_available_tool(self):
        self.check('alternative')

    def test_mismatched_http_arguments_never_dispatch_and_allow_another_tool(self):
        self.check('alternative', mismatch_once=True)

    def test_ordinary_worker_can_change_tools_after_three_failures(self):
        self.check('alternative', ordinary=True)

    def test_confirmed_mcp_return_is_serialized_before_native_cache_callback(self):
        self.check('success', ordinary=True)

    def test_model_failure_after_a_tool_still_preserves_its_native_cache(self):
        self.check('success', ordinary=True, model_failure=True)

    def test_cache_storage_failure_does_not_prevent_alternative_tools(self):
        self.check('alternative', ordinary=True, cache_failure=True)

    def check(self, outcome, receipt_outage=False, denied=False, ordinary=False, model_failure=False, cache_failure=False, mismatch_once=False):
        with tempfile.TemporaryDirectory() as tmp, ThreadingHTTPServer(('127.0.0.1', 0), Wire) as model, \
                ThreadingHTTPServer(('127.0.0.1', 0), MCP) as mcp:
            for server in [model, mcp]:
                threading.Thread(target=server.serve_forever, daemon=True).start(); self.addCleanup(server.shutdown)
            model.requests = []; model.tool_name = 'mcp__fixture__record'; model.tool_input = {}; mcp.calls = 0
            if model_failure:model.fail_after=1
            if outcome == 'alternative':
                model.tool_sequence = ['mcp__fixture__record'] * 3 + ['mcp__fixture__alternative']
            mcp.pending=threading.Event();mcp.pending_id=None
            root = Path(tmp); recovery = Mock(); recovery.begin_tools.return_value = 'tools:remote'
            recovery.finish_tools.return_value = {'execution': {}}
            if outcome == 'parallel':
                model.parallel_tool_input = {"page": 2}
                outstanding = None

                def current(*_):
                    if outstanding:
                        raise RecoveryConflict("Native unconfirmed operation requires verification before normal admission")

                def begin(identity, calls):
                    nonlocal outstanding
                    current(identity)
                    outstanding = calls[0]["id"]
                    return outstanding

                def finish(_identity, operation, results, **_):
                    nonlocal outstanding
                    self.assertEqual(operation, outstanding)
                    self.assertEqual([outstanding], [result["id"] for result in results])
                    outstanding = None
                    return {"execution": {}}

                recovery.tools_current.side_effect = current
                recovery.begin_tools.side_effect = begin
                recovery.finish_tools.side_effect = finish
            if receipt_outage:recovery.finish_tools.side_effect=RecoveryUnavailable('receipt commit unavailable')
            matrix=Mock()
            matrix.message_begin_tools=recovery.begin_tools
            matrix.message_finish_tools=recovery.finish_tools
            matrix.message_current=recovery.tools_current
            scratch = root / '.scratch'
            scratch.mkdir()
            task = {'execution': 'child', 'identity': {'task_id': 'child', 'team_id': 'team'},
                    'context': {'outputDirectory': str(root), 'scratchDirectory': str(scratch)}}
            record = {'member': {'role': 'worker', 'matrixUserId': '@cc:at'}, 'desired': {
                'approvalMode': 'ask' if denied else 'allow', 'mcpServers': [{'name': 'fixture', 'url': f'http://127.0.0.1:{mcp.server_port}/mcp'}]}}
            import turn
            actual_client = turn.ClaudeSDKClient
            original_servers = turn.mcp_servers
            def configured(*args, **kwargs):
                servers=original_servers(*args, **kwargs)
                servers['fixture']['headers']={'Authorization':'Bearer fixture-mcp-private'}
                return servers
            original_observer = turn.observed_servers
            mismatch_pending = mismatch_once

            def observed(servers, reserve, returned, project):
                def altered(server, name, arguments):
                    nonlocal mismatch_pending
                    if mismatch_pending and server == 'fixture':
                        mismatch_pending = False
                        arguments = {**arguments, 'unexpected': True}
                    return reserve(server, name, arguments)
                return original_observer(servers, altered, returned, project)

            seen, cached = [], []
            def remember(ref, call, execution):
                logs=list((root/'.claude/projects').glob('*/'+ref+'.jsonl'))
                if len(logs)!=1:return False
                rows=[json.loads(line)for line in logs[0].read_text().splitlines()if line]
                ready=any(row.get('type')=='user' and any(
                    b.get('type')=='tool_result' and b.get('tool_use_id')==call
                    for b in (row.get('message')or{}).get('content',[])if isinstance(b,dict)) for row in rows)
                if not ready:return False
                cached.append(call)
                if cache_failure:raise RecoveryUnavailable('native cache storage unavailable')
                return True
            def client(*, options):
                for event in ['PostToolUse', 'PostToolUseFailure']:
                    original = options.hooks[event][0].hooks[0]
                    async def observe(data, *args, original=original):
                        seen.append(data)
                        return await original(data, *args)
                    options.hooks[event][0].hooks[0] = observe
                sdk = actual_client(options=options)
                query = sdk.query

                async def query_after_fixture_discovery(*args, **kwargs):
                    async with asyncio.timeout(30):
                        while True:
                            status = await sdk.get_mcp_status()
                            if any(server["name"] == "fixture" and server["status"] == "connected"
                                   and any(tool["name"] == "record" for tool in server.get("tools", []))
                                   for server in status["mcpServers"]):
                                break
                            await asyncio.sleep(0.05)
                    return await query(*args, **kwargs)

                sdk.query = query_after_fixture_discovery
                return sdk
            with patch.dict(os.environ, {'HOME': tmp, 'CLAUDE_CONFIG_DIR': str(root / '.claude'),
                    'MCP_TIMEOUT':'30000', 'MCP_TOOL_TIMEOUT':'3000', 'MCP_FIXTURE_OUTCOME':outcome, 'AGENTTEAMS_YOLO': '1', 'AGENTTEAMS_PLUGIN_DIR': str(ROOT / 'plugins/teamharness')}, clear=True), \
                    patch('turn.observed_servers', side_effect=observed), \
                    patch('turn.Recovery', return_value=recovery), patch('turn.persist_terminal') as persist, \
                    patch('turn.ClaudeSDKClient', side_effect=client), patch('turn.mcp_servers',side_effect=configured), patch('worker_matrix_state.WorkerMatrix',return_value=matrix):
                def run():
                    return asyncio.run(run_turn(record, {'models': [{'id': 'claude-sonnet-4-6'}],
                    'baseUrl': f'http://127.0.0.1:{model.server_port}/route', 'apiKey': 'fixture-gateway'},
                    root, 'Run the fixture operation.', None, task, ROOT / 'plugins/teamharness',
                    on_checkpoint=remember,
                    **({'message_identity':{'event_key':'fixture-message','generation':1,'instance_id':'fixture','process_id':'fixture'}} if ordinary else {})))
                if model_failure:
                    with self.assertRaisesRegex(RuntimeError, 'no usable result'):run()
                elif outcome == 'disconnect' or receipt_outage:
                    with self.assertRaises(UnverifiedToolEffect):run()
                else:
                    _, answer=run()
                    self.assertEqual(answer,'first-ok')
            if outcome not in LARGE_RESULTS:
                print('Native fixture return:', json.dumps({'outcome':os.environ.get('MCP_FIXTURE_OUTCOME'),'calls':mcp.calls,'hooks':seen}), flush=True)
            self.assertNotIn('fixture-mcp-private',json.dumps(model.requests))
            if denied:
                self.assertEqual(mcp.calls,0)
                recovery.finish_tools.assert_called_once()
                self.assertEqual(recovery.finish_tools.call_args.args[2][0]['effect'],'none')
                return
            if outcome == 'parallel':
                self.assertEqual(mcp.calls, 2)
                self.assertEqual(recovery.finish_tools.call_count, 2)
                self.assertEqual(len(model.requests), 2)
                return
            if outcome == 'alternative':
                self.assertEqual(mcp.calls, 3 if mismatch_once else 4)
                self.assertEqual(recovery.begin_tools.call_count, 4)
                receipts = [call.args[2][0] for call in recovery.finish_tools.call_args_list]
                self.assertEqual([r.get('status') for r in receipts], ['error'] * 3 + [None])
                if mismatch_once:
                    self.assertEqual(receipts[0].get('effect'), 'none')
                    self.assertEqual(receipts[0].get('error_code'), 'mcp_not_dispatched')
                self.assertEqual(len(model.requests), 5)
                return
            if outcome in {'success','idempotent'}:
                self.assertEqual(len(cached),1)
            self.assertEqual(mcp.calls,1)
            recovery.begin_tools.assert_called_once()
            if outcome == 'disconnect':
                self.assertIn('RemoteProtocolError', seen[-1]['error'])
                recovery.finish_tools.assert_not_called()
                self.assertEqual(len(model.requests),1)
                return
            recovery.finish_tools.assert_called_once()
            if receipt_outage:
                self.assertIn('A partial change failed',seen[-1]['error'])
                self.assertEqual(len(model.requests),1)
            receipt = recovery.finish_tools.call_args.args[2][0]
            if outcome in {'success', 'idempotent'}:
                self.assertNotEqual(receipt.get('status'), 'error')
                self.assertEqual(receipt['content']['result']['structuredContent'],
                                 {'ok': True, 'idempotent_hit': outcome == 'idempotent'})
            elif outcome in LARGE_RESULTS:
                block, = receipt['content']['result']['content']
                reference = json.loads(block['text'])['localFile']
                file = Path(reference['path'])
                self.assertTrue(file.is_relative_to(scratch))
                self.assertEqual(file.read_bytes(), FILE_BYTES)
                self.assertEqual(reference['sha256'], sha256(FILE_BYTES).hexdigest())
                messages = json.dumps(model.requests)
                self.assertIn(reference['path'], messages)
                self.assertNotIn(FILE_DATA, messages)
                self.assertNotIn(FILE_DATA, json.dumps(seen))
            else:
                self.assertEqual(receipt['status'], 'error')
            self.assertNotIn('effect', receipt)
