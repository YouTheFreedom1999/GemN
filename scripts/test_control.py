#!/usr/bin/env python3
"""End-to-end stdio tests. Build the control example with trace,rpc first."""
import json
from pathlib import Path
import subprocess
import sys
import unittest

ROOT = Path(__file__).resolve().parent.parent


def request(ident, method, **params):
    msg = {"jsonrpc": "2.0", "method": method, "params": params}
    if ident is not None:
        msg["id"] = ident
    return json.dumps(msg)


INIT = [
    request("init", "initialize", protocolVersion="2025-06-18", capabilities={},
            clientInfo={"name": "gemn-test", "version": "1"}),
    request(None, "notifications/initialized"),
]


def tool(ident, name, **args):
    return request(ident, "tools/call", name=name, arguments=args)


class Control(unittest.TestCase):
    def exchange(self, lines, *, cli=False, code=0):
        args = [sys.executable, "scripts/gemn_control.py"]
        if cli:
            args.append("--cli")
        p = subprocess.run(args + ["--", "target/debug/examples/control"], cwd=ROOT,
                           input="\n".join(lines) + "\n", encoding="utf-8",
                           capture_output=True, timeout=10)
        self.assertEqual(p.returncode, code, p.stderr)
        replies = [json.loads(line) for line in p.stdout.splitlines()]
        self.assertTrue(all(r["jsonrpc"] == "2.0" for r in replies))
        return replies

    def test_cli(self):
        replies = self.exchange([
            "status", "models", "inspect node=0", "trace_ring capacity=64", "step",
            "resize workers=1", "run_for delta=2", "run_until end=4",
            "run_until_hit node=0 field=count value=2 end=8",
            "trace_query node=0 start=0 end=8", "trace_off",
        ], cli=True)
        r = [reply["result"] for reply in replies]
        self.assertEqual((r[0]["now"], r[0]["workers"]), (0, 2))
        self.assertEqual(len(r[1]), 2)
        self.assertEqual(r[2]["count"]["value"], 0)
        self.assertEqual((r[4]["now"], r[5]["workers"], r[6]["now"], r[7]["now"]), (1, 1, 3, 4))
        self.assertEqual(r[8], {"tick": 4, "now": 5})
        self.assertEqual([row["now"] for row in r[9]["rows"] if row["kind"] == "Counted"], [0, 4])
        self.assertEqual(r[10]["now"], 5)

    def test_cli_rejects_extra_or_duplicate_arguments(self):
        r = self.exchange(["step end=5", "resize workers=1 workers=1", "status"], cli=True, code=1)
        self.assertEqual([x["error"]["code"] for x in r[:2]], [-32602, -32602])
        self.assertEqual((r[2]["result"]["now"], r[2]["result"]["workers"]), (0, 2))

    def test_mcp(self):
        r = self.exchange([*INIT, request(0, "ping"), request(1, "tools/list"),
                           tool("go", "step"), tool(3, "inspect", node=0)])
        self.assertEqual([x["id"] for x in r], ["init", 0, 1, "go", 3])
        self.assertEqual(r[0]["result"]["protocolVersion"], "2025-06-18")
        self.assertEqual(r[1]["result"], {})
        schemas = {t["name"]: t["inputSchema"] for t in r[2]["result"]["tools"]}
        self.assertEqual(len(schemas), 11)
        self.assertNotIn("modify", schemas)
        self.assertEqual(schemas["inspect"]["required"], ["node"])
        self.assertEqual(schemas["run_until_hit"]["properties"]["field"]["type"], "string")
        self.assertEqual(r[3]["result"]["structuredContent"]["now"], 1)
        data = json.loads(r[4]["result"]["content"][0]["text"])
        self.assertEqual(data["count"]["value"], 1)

    def test_mcp_rejects_invalid_calls_and_preserves_session(self):
        r = self.exchange(["{", *INIT, tool(None, "step"), request(1, "unknown"),
                           tool(2, "modify", node=0, field="count", value=9),
                           tool(3, "run_for", delta=True), tool(4, "run_for", delta=2**64),
                           tool(5, "inspect", node=99), tool(6, "status")])
        self.assertEqual([x["id"] for x in r], [None, "init", 1, 2, 3, 4, 5, 6])
        self.assertEqual(r[0]["error"]["code"], -32700)
        self.assertEqual([x["error"]["code"] for x in r[2:6]], [-32601] + [-32602] * 3)
        self.assertTrue(r[6]["result"]["isError"])
        self.assertEqual(r[7]["result"]["structuredContent"]["now"], 0)

    def test_mcp_rejects_ambiguous_commands_before_dispatch(self):
        duplicate = tool(1, "run_for", delta=1).replace('"delta": 1', '"delta": 1, "delta": 9')
        misplaced = json.dumps({**json.loads(tool(4, "step")), "end": 123})
        replies = self.exchange([
            *INIT, duplicate, request(2, "tools/call", name="step", end=123),
            request(3, "tools/call", name="step", _meta={"x": float("nan")}),
            misplaced, request(5, "tools/call", name="status", _meta={"progressToken": 5}),
        ])
        self.assertEqual([x["error"]["code"] for x in replies[1:5]],
                         [-32700, -32602, -32700, -32600])
        self.assertEqual(replies[5]["result"]["structuredContent"]["now"], 0)

    def test_mcp_invalid_unicode_field_does_not_disconnect_simulator(self):
        replies = self.exchange([
            *INIT, tool(1, "step"),
            tool(2, "run_until_hit", node=0, field=chr(0xD800), value=2, end=10),
            tool(3, "status"), tool(4, "inspect", node=0),
        ])
        self.assertEqual(replies[2]["error"]["code"], -32602)
        self.assertEqual(replies[3]["result"]["structuredContent"]["now"], 1)
        self.assertEqual(replies[4]["result"]["structuredContent"]["count"]["value"], 1)


if __name__ == "__main__":
    unittest.main()
