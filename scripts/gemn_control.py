#!/usr/bin/env python3
"""Local GemN control over MCP stdio or a line-oriented CLI. Standard library only."""
import argparse
import json
import shlex
import subprocess
import sys

VERSION = "2025-06-18"
U64 = {"type": "integer", "minimum": 0, "maximum": 2**64 - 1}
# Shared allowlist, parameter schema and help for both front ends.
TOOLS = {
    "status": ("Read the current pause boundary and worker count.", ""),
    "models": ("List registered models and their node IDs.", ""),
    "inspect": ("Read exposed fields at the current pause.", "node"),
    "step": ("Advance by one global tick.", ""),
    "run_until": ("Run up to but excluding end.", "end"),
    "run_for": ("Advance by delta global ticks.", "delta"),
    "resize": ("Remap domains to the requested worker count.", "workers"),
    "run_until_hit": ("Stop on exact field equality or at end.", "node field value end"),
    "trace_ring": ("Enable bounded in-memory tracing.", "capacity"),
    "trace_query": ("Read up to 256 trace records for one node.", "node start end"),
    "trace_off": ("Stop recording traces.", ""),
}


def schema(name, description, fields):
    props = {k: {"type": "string"} if k == "field" else U64 for k in fields.split()}
    return {"name": name, "description": description, "inputSchema": {
        "type": "object", "properties": props, "required": list(props),
        "additionalProperties": False,
    }}


def rpc(ident, **data):
    return {"jsonrpc": "2.0", "id": ident, **data}


def error(ident, code, message):
    return rpc(ident, error={"code": code, "message": message})


def unique_object(pairs):
    obj = dict(pairs)
    if len(obj) != len(pairs):
        raise ValueError("duplicate JSON key")
    return obj


def reject_constant(value):
    raise ValueError(f"invalid JSON number {value}")


def invoke(child, seq, name, args):
    if not isinstance(name, str) or name not in TOOLS:
        raise ValueError("unknown GemN tool")
    fields = TOOLS[name][1]
    if not isinstance(args, dict) or args.keys() != set(fields.split()):
        raise ValueError(f"{name} expects exactly [{fields}]")
    for key, value in args.items():
        if key == "field":
            if not isinstance(value, str):
                raise ValueError("field must be a string")
            # Reject lone JSON surrogate escapes before the Rust side loses the request ID.
            value.encode("utf-8")
        elif type(value) is not int or not 0 <= value <= U64["maximum"]:
            raise ValueError(f"{key} must be a u64")
    body = json.dumps(rpc(seq, method=name, params=args))
    # ASCII encoding makes this the Rust byte limit including the final LF.
    if len(body) >= 65536:
        raise ValueError("simulator request exceeds 64 KiB")
    print(body, file=child.stdin, flush=True)
    try:
        reply = json.loads(child.stdout.readline())
    except ValueError as exc:
        raise OSError("missing or malformed simulator response") from exc
    if (not isinstance(reply, dict) or reply.get("jsonrpc") != "2.0"
            or type(reply.get("id")) is not int or reply["id"] != seq
            or ("error" in reply) == ("result" in reply)
            or ("error" in reply and not isinstance(reply["error"], dict))):
        raise OSError("invalid or mismatched simulator response")
    return reply


def cli(child, seq, line):
    name, *parts = shlex.split(line)
    args = {}
    for part in parts:
        key, sep, value = part.partition("=")
        if not sep or key in args:
            raise ValueError("expected unique key=value arguments")
        args[key] = value if key == "field" else int(value)
    return invoke(child, seq, name, args)


class MCP:
    phase = "new"

    def request(self, child, seq, line):
        try:
            req = json.loads(line, object_pairs_hook=unique_object, parse_constant=reject_constant)
        except (ValueError, RecursionError):
            return error(None, -32700, "Parse error")
        if (not isinstance(req, dict) or req.get("jsonrpc") != "2.0"
                or not isinstance(req.get("method"), str)):
            return error(None, -32600, "Invalid Request")
        method = req["method"]
        if "id" not in req:
            if method == "notifications/initialized" and self.phase == "starting":
                self.phase = "ready"
            return None  # Never execute tool calls sent as notifications.
        ident = req["id"]
        if type(ident) not in (int, str):
            return error(None, -32600, "Invalid request ID")
        params = req.get("params", {})
        if not isinstance(params, dict):
            return error(ident, -32602, "Expected object params")
        if method == "ping":
            return rpc(ident, result={})
        if method == "initialize" and self.phase == "new":
            self.phase = "starting"
            return rpc(ident, result={
                "protocolVersion": VERSION, "capabilities": {"tools": {}},
                "serverInfo": {"name": "gemn-control", "version": "0.1.0"},
            })
        if self.phase != "ready":
            return error(ident, -32600, "Complete MCP initialization first")
        if method == "tools/list":
            tools = [schema(k, *v) for k, v in TOOLS.items()]
            return rpc(ident, result={"tools": tools})
        if method != "tools/call":
            return error(ident, -32601, "Method not found")
        if req.keys() - {"jsonrpc", "id", "method", "params"}:
            return error(ident, -32600, "Unexpected top-level member")
        if params.keys() - {"name", "arguments", "_meta"}:
            return error(ident, -32602, "Expected tool parameters under arguments")
        try:
            reply = invoke(child, seq, params.get("name"), params.get("arguments", {}))
        except ValueError as exc:
            return error(ident, -32602, str(exc))
        except OSError as exc:
            return error(ident, -32603, str(exc))
        failed = "error" in reply
        data = reply["error" if failed else "result"]
        result = {"isError": failed, "content": [{"type": "text", "text": json.dumps(data)}]}
        if not failed and isinstance(data, dict):
            result["structuredContent"] = data
        return rpc(ident, result=result)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cli", action="store_true", help="read method key=value lines")
    parser.add_argument("command", nargs="+", help="-- <trusted simulator> [arguments]")
    args = parser.parse_args()
    dispatch = cli if args.cli else MCP().request
    failed = False
    with subprocess.Popen(args.command, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                          encoding="utf-8") as child:
        for seq, raw in enumerate(sys.stdin.buffer, 1):
            try:
                line = raw.decode("utf-8")
            except UnicodeDecodeError:
                print(json.dumps(error(None, -32700, "Expected UTF-8")), flush=True)
                failed |= args.cli
                continue
            if args.cli and not line.strip():
                continue
            try:
                response = dispatch(child, seq, line)
            except ValueError as exc:
                response = error(seq, -32602, str(exc))
            except OSError as exc:
                response = error(seq, -32603, str(exc))
            if response is not None:
                print(json.dumps(response), flush=True)
                code = response.get("error", {}).get("code")
                if code == -32603:
                    return 1  # Never retry an operation with an uncertain outcome.
                failed |= args.cli and code is not None
    return child.returncode or int(failed)


if __name__ == "__main__":
    try:
        sys.exit(main())
    except OSError as exc:
        sys.exit(str(exc))
