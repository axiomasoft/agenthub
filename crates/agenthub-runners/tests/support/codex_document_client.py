#!/usr/bin/python3
"""Stand in for Codex, running the actual stdio server from the CLI config."""
import json
import pathlib
import subprocess
import sys
import tomllib

workspace = pathlib.Path.cwd()
config = next(a for a in sys.argv if a.startswith("mcp_servers="))
server = tomllib.loads(config)["mcp_servers"]["agenthub"]
assert server["required"]
reader = subprocess.Popen([server["command"], *server["args"]], stdin=-1, stdout=-1, text=True)


def rpc(method, **params):
    print(json.dumps(dict(jsonrpc="2.0", id=1, method=method, params=params)),
          file=reader.stdin, flush=True)
    return json.loads(reader.stdout.readline())["result"]


def call(path, name="view_file", **args):
    return rpc("tools/call", name=name, arguments=dict(path=str(path), **args))


def read_documents():
    assert "audit totals" in call("/workspace/task_instructions.md")["content"][0]["text"]
    assert "raw/doc.txt" in call("manifest.json")["content"][0]["text"]
    for path in ["/etc/passwd", "../private", "/workspace/../private", "/workspaceX/private",
                 "raw/link", "raw/dir/private", "raw/hard", "raw", ".", ""]:
        assert call(path)["isError"], path
    assert call("raw/doc.txt", "run_command")["isError"]
    assert call("raw/doc.txt", offset=-1)["isError"]
    page = call("normalized/large.txt")["content"][0]["text"]
    assert page == "x" * 16383 + "\n[continue with offset=16383]"
    assert call("normalized/large.txt", offset=16383)["content"][0]["text"] == "я"
    raw = call(workspace / "raw/doc.txt")["content"][0]["text"]
    cells = call("/workspace/normalized/cells.json", "grep_search", query="строка")["content"][0]["text"]
    return json.dumps([raw, cells])


rpc("initialize", protocolVersion="2025-03-26")
assert {tool["name"] for tool in rpc("tools/list")["tools"]} == {"view_file", "grep_search"}
if "exec" in sys.argv:
    pathlib.Path(sys.argv[sys.argv.index("-o") + 1]).write_text(read_documents())
    for _ in range(2):
        print(json.dumps(dict(type="item.completed", item=dict(type="mcp_tool_call"))))
    print(json.dumps(dict(type="turn.completed", usage=dict(input_tokens=1, output_tokens=1))))
else:
    first = True
    for line in sys.stdin:
        msg = json.loads(line)
        if "id" not in msg:
            continue
        if msg["method"] == "initialize":
            result = dict(codexHome="home", userAgent="codex")
        elif msg["method"] == "thread/start":
            assert msg["params"]["config"]["features.shell_tool"] is False
            result = dict(approvalPolicy="never", cwd=str(workspace),
                          sandbox=dict(type="readOnly"), thread=dict(id="t"))
        else:
            result = dict(turn=dict(id="turn"))
        print(json.dumps(dict(id=msg["id"], result=result)), flush=True)
        if msg["method"] == "turn/start":
            items = [dict(type="mcpToolCall")] * 2 if first else []
            items.append(dict(type="agentMessage", text=read_documents() if first else "{}"))
            first = False
            turn = dict(id="turn", status="completed", items=items)
            print(json.dumps(dict(method="turn/completed", params=dict(threadId="t", turn=turn))), flush=True)
