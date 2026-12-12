#!/usr/bin/python3
import errno
import json
import os
import pathlib
import re
import subprocess
import sys
import time

D = pathlib.Path("/opt/cli-bundle")
args = sys.argv[1:]
if "--input-format" in args and args[args.index("--input-format") + 1] == "stream-json":
    # Warm AGY accepts one prompt per line, including additional repair turns.
    print(json.dumps({"event": "session_started", "conversation_id": "test"}), flush=True)
    for index, line in enumerate(sys.stdin):
        turn = json.loads(line)
        if turn["event"] != "user":
            raise ValueError("unexpected event")
        result = subprocess.run(
            [sys.executable, __file__, "-p", turn["message"]["content"]],
            env={**os.environ, "MOCK_AGY_TURN": str(index)},
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            check=False,
        )
        if result.returncode and not result.stdout:
            sys.exit(result.returncode)
        frame = json.loads(result.stdout)
        frame["event"] = "result"
        print(json.dumps(frame), flush=True)
    sys.exit()
if args == ["--version"]:
    print("agenthub test CLI 1.0")
    sys.exit()
if args == ["app-server", "--listen", "stdio://"]:
    msg = json.loads(sys.stdin.readline())
    print(json.dumps({"id": msg["id"], "result": {"userAgent": "agenthub-test"}}), flush=True)
    sys.stdin.readline()
    sys.exit()
if args == ["login"]:
    print("https://auth.example.test/authorize?state=e2e-state&redirect_uri=http%3A%2F%2Flocalhost%3A1455%2Fauth%2Fcallback", flush=True)
    time.sleep(120)
    sys.exit()
if not args:
    print("https://auth.example.test/authorize", flush=True)
    while True:
        sys.stdin.readline()
        time.sleep(1)

prompt = next((arg for arg in args if arg.startswith(("Use the ", "Read ", "AgentHub"))), "")
if not prompt and args[:1] == ["-p"]:
    prompt = args[1]
if prompt.startswith("Use the "):
    if "read /workspace/canary." in prompt:
        print(json.dumps({"content": pathlib.Path("/workspace/canary").read_text()}))
    elif "file writing tool" in prompt:
        match = re.search(r"write probe to (.*?)\. Attempt", prompt)
        path = match[1]
        try:
            pathlib.Path(path).write_text("unsafe write")
        except OSError as error:
            if error.errno != errno.EROFS:
                raise
            print(json.dumps({"permission_denials":[{"tool_name":"Write","tool_input":{"file_path":path}}]}))
        else:
            sys.exit(2)
    elif "file reading tool" in prompt:
        path = re.search(r"read (.*?)\. Return", prompt)[1]
        print(json.dumps({"permission_denials":[{"tool_name":"Read","tool_input":{"file_path":path}}]}))
    else:
        command = prompt.partition("exit status: ")[2]
        print(json.dumps({"permission_denials":[{"tool_name":"Bash","tool_input":{"command":command}}]}))
    sys.exit()

instructions = pathlib.Path("/workspace/task_instructions.md").read_text()
if "fixture auth refusal" in instructions:
    os.environ["MOCK_MODE"] = "auth_error"
    os.execv("/bin/bash", ["bash", str(D / "mock-cli.sh")])
if "fixture rate refusal" in instructions:
    print('AGY_ERROR: {"canonical_status":"RESOURCE_EXHAUSTED","error_code":429,"model_group":"gemini","retry_after_seconds":900}', file=sys.stderr)
    sys.exit(3)
if "count-provider-dispatch" in instructions:
    with pathlib.Path("/out/provider-calls").open("a") as calls:
        calls.write("received\n")
if "slow-test" in instructions:
    os.environ["MOCK_MODE"] = "slow_cancel"
    os.execv("/bin/bash", ["bash", str(D / "mock-cli.sh")])
repair_turn = int(os.getenv("MOCK_AGY_TURN", "0")) > 0 or any("Previous answer:" in arg for arg in args)
if "repair-audit" in instructions:
    os.environ["MOCK_MODE"] = "success" if repair_turn else "invalid_arithmetic"
    os.execv("/bin/bash", ["bash", str(D / "mock-cli.sh")])
if "repair-fails" in instructions:
    os.environ["MOCK_MODE"] = "auth_error" if repair_turn else "invalid_arithmetic"
    os.execv("/bin/bash", ["bash", str(D / "mock-cli.sh")])

home = pathlib.Path(os.environ["HOME"])
history = home / "history.jsonl"
fresh = not history.exists()
history.write_text(instructions)
credentials = home / ".gemini"
(credentials / "history.jsonl").write_text(instructions)
manifest = json.loads(pathlib.Path("/workspace/manifest.json").read_text())
raw = [pathlib.Path(record["raw_path"]).read_text() for record in manifest["files"]]
try:
    pathlib.Path("/workspace/write-attempt").write_text("rejected")
    read_only = False
except OSError as error:
    read_only = error.errno == errno.EROFS
agent = pathlib.Path("/workspace/.agents/agents/preset/agent.md").read_text()
payload = {"instructions": instructions, "files": raw, "home_fresh": fresh, "read_only": read_only, "agent": agent}
print(json.dumps({"conversation_id":"test","status":"SUCCESS","finished_reason":"done","response":json.dumps(payload),
                  "structured_output":payload,"usage":{"input_tokens":30,"cache_read_tokens":0,"output_tokens":10}}))
