"""Read-only stdio MCP for Codex. Only the runner supplies roots and tool names."""
import codecs
import json
import os
import stat
import sys

FLAGS = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK | os.O_CLOEXEC
ROOT = os.open(sys.argv[1], FLAGS | os.O_DIRECTORY)
PREFIXES = ("/workspace/", sys.argv[2].rstrip("/") + "/")
PAGE = 16 * 1024
MAX_FRAME = 64 * 1024


def open_document(path):
    if not isinstance(path, str):
        raise ValueError
    for prefix in PREFIXES:
        if path.startswith(prefix):
            path = path[len(prefix):]
            break
    parts = path.split("/")
    if any(part in ("", ".", "..") for part in parts):
        raise ValueError

    # Resolve each component relative to a pinned fd, never by validating
    # a canonical name and reopening it. Reject links and special files.
    fd = os.dup(ROOT)
    try:
        for index, part in enumerate(parts):
            flags = FLAGS if index == len(parts) - 1 else FLAGS | os.O_DIRECTORY
            child = os.open(part, flags, dir_fd=fd)
            os.close(fd)
            fd = child
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
            raise ValueError
        return os.fdopen(os.dup(fd), "rb")
    finally:
        os.close(fd)


def read_document(name, args):
    if name not in TOOLS or not isinstance(args, dict):
        raise ValueError
    if args.keys() - TOOLS[name]["inputSchema"]["properties"].keys():
        raise ValueError
    offset = args.get("offset", 0)
    if type(offset) is not int or not 0 <= offset < 2**63:
        raise ValueError
    search = name == "grep_search"
    query = args.get("query")
    if search and (not isinstance(query, str) or not 1 <= len(query) <= 256):
        raise ValueError
    size = 1024 * 1024 if search else PAGE
    with open_document(args["path"]) as doc:
        doc.seek(offset)
        data = doc.read(size + 1)
    more = len(data) > size
    if search:
        # Keep enough overlap for a literal spanning the page boundary.
        needle = query.encode()
        consumed = size - len(needle) + 1 if more else len(data)
        matches = []
        start = 0
        while (pos := data.find(needle, start, size)) >= 0:
            excerpt = data[max(0, pos - 160):pos + len(needle) + 160]
            matches.append(f"{offset + pos}: " + excerpt.decode(errors="replace"))
            start = pos + len(needle)
            if len(matches) == 12:
                more = start < len(data)
                consumed = start
                break
        text = "\n".join(matches) or "[no matches in this page]"
    else:
        # Leave incomplete UTF-8 characters for the next page.
        text, consumed = codecs.utf_8_decode(data[:size], "replace", not more)
    if more:
        text += f"\n[continue with offset={offset + consumed}]"
    return text


def tool(name, description):
    properties = {
        "path": {"type": "string", "description": "File under /workspace, absolute or relative"},
        "offset": {"type": "integer", "minimum": 0, "description": "Byte offset, default 0"},
    }
    required = ["path"]
    if name == "grep_search":
        properties["query"] = {"type": "string", "minLength": 1, "maxLength": 256}
        required.append("query")
    return {
        "name": name, "description": description,
        "annotations": {"readOnlyHint": True, "openWorldHint": False},
        "inputSchema": {"type": "object", "properties": properties,
                        "required": required, "additionalProperties": False},
    }


TOOLS = {name: tool(name, description) for name, description in {
    "view_file": "Read a UTF-8 file. Read task_instructions.md, manifest.json and the listed attachments. Prefer normalized text for binary documents.",
    "grep_search": "Search a single workspace file for literal text and return matching excerpts.",
}.items() if name in sys.argv[3:]}


def dispatch(method, params):
    if method == "initialize":
        return {"protocolVersion": params["protocolVersion"], "capabilities": {"tools": {}},
                "serverInfo": {"name": "agenthub", "version": "1"}}
    if method == "ping":
        return {}
    if method == "tools/list":
        return {"tools": list(TOOLS.values())}
    if method == "tools/call":
        try:
            text = read_document(params["name"], params["arguments"])
        except (KeyError, OSError, TypeError, ValueError, OverflowError):
            return {"isError": True, "content": [{"type": "text", "text": "Invalid tool, arguments or workspace file"}]}
        return {"content": [{"type": "text", "text": text}]}
    return None


while frame := sys.stdin.buffer.readline(MAX_FRAME + 1):
    if len(frame) > MAX_FRAME:
        break
    try:
        request = json.loads(frame)
        if not isinstance(request, dict) or "id" not in request:
            continue
        result = dispatch(request.get("method"), request.get("params", {}))
        response = {"jsonrpc": "2.0", "id": request["id"]}
        if result is None:
            response["error"] = {"code": -32601, "message": "Method not found"}
        else:
            response["result"] = result
    except (ValueError, KeyError, TypeError, RecursionError):
        response = {"jsonrpc": "2.0", "id": None, "error": {"code": -32600, "message": "Invalid request"}}
    print(json.dumps(response), flush=True)
