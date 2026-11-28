#!/usr/bin/env bash
# Детерминированный сценарный mock CLI harness для контрактных и E2E-тестов agenthub.
# Поддерживает все 4 провайдера: MOCK_PROVIDER=agy|codex|claude|gemini
# Режимы (MOCK_MODE):
#   success | rate_limit | auth_error | print_timeout | turn_failed | permission_denial
#   | eof_after_send | slow_cancel | invalid_arithmetic | repair_once
#   | warm_agy_stream | warm_codex_app_server
# Для warm_codex_app_server:
#   - динамически возвращает тот же JSON-RPC `id`, что пришёл в запросе;
#   - при MOCK_WARM_WAIT_INTERRUPT=1 держит turn в состоянии inProgress до получения `turn/interrupt`,
#     отвечает на RPC `turn/interrupt` и шлёт `turn/completed` со `status: "interrupted"` и точным `turn.id`!

set -euo pipefail

PROVIDER="${MOCK_PROVIDER:-agy}"
MODE="${MOCK_MODE:-success}"
OUT_FILE="${MOCK_OUT_FILE:-/out/result.json}"
STATE_FILE="${MOCK_STATE_FILE:-/tmp/mock_cli_turn_counter}"

VALID_SMETA_JSON='{"methodology_version":"421pr-2024","sections":[{"section_id":"1","title":"Земляные работы","source_ref":"ЛСР!A10","limited_charges_total":"0.00","document_reported_section_total":"12000.00","recalculated_section_total":"12000.00","source_discrepancy":false,"lines":[{"position_no":"1","code":"ФЕР01-01-001-01","name":"Разработка грунта","unit":"1000 м3","source_ref":"ЛСР!H15","qty":"10","unit_price":"1200.00","combined_coeff":"1","price_index":"1","document_reported_total":"12000.00","recalculated_total":"12000.00","source_discrepancy":false,"discrepancy_delta":"0.00"}]}],"summary":{"recalculated_subtotal":"12000.00","recalculated_vat":"2400.00","recalculated_grand_total":"14400.00","document_reported_grand_total":"14400.00","source_discrepancy":false},"findings":[]}'
BROKEN_SMETA_JSON='{"methodology_version":"421pr-2024","sections":[{"section_id":"1","title":"Земляные работы","source_ref":"ЛСР!A10","limited_charges_total":"0.00","document_reported_section_total":"12000.00","recalculated_section_total":"99999.00","source_discrepancy":false,"lines":[{"position_no":"1","code":"ФЕР01-01-001-01","name":"Разработка грунта","unit":"1000 м3","source_ref":"ЛСР!H15","qty":"10","unit_price":"1200.00","combined_coeff":"1","price_index":"1","document_reported_total":"12000.00","recalculated_total":"99999.00","source_discrepancy":false,"discrepancy_delta":"0.00"}]}],"summary":{"recalculated_subtotal":"99999.00","recalculated_vat":"19999.80","recalculated_grand_total":"119998.80","document_reported_grand_total":"14400.00","source_discrepancy":false},"findings":[]}'

emit_success_payload() {
  local payload="$1"
  case "$PROVIDER" in
    codex)
      mkdir -p "$(dirname "$OUT_FILE")"
      printf '%s\n' "$payload" > "$OUT_FILE"
      printf '{"type":"thread.started","thread_id":"thr_mock"}\n{"type":"turn.started","turn_id":"t1"}\n{"type":"turn.completed","turn_id":"t1","usage":{"input_tokens":500,"cached_input_tokens":200,"output_tokens":80}}\n'
      ;;
    claude)
      printf '{"type":"result","subtype":"success","is_error":false,"result":%s,"permission_denials":[],"usage":{"input_tokens":400,"cache_read_input_tokens":100,"output_tokens":60}}\n' "$(printf '%s' "$payload" | python3 -c 'import json,sys; print(json.dumps(sys.stdin.read()))')"
      ;;
    gemini)
      printf '{"session_id":"gem_mock_1","response":%s,"stats":{"models":{"gemini-2.5-pro":{"tokens":{"prompt":450,"cached":150,"candidates":75}}}}}\n' "$(printf '%s' "$payload" | python3 -c 'import json,sys; print(json.dumps(sys.stdin.read()))')"
      ;;
    grok)
      printf '{"text":%s,"structuredOutput":%s,"stopReason":"end_turn","usage":{"input_tokens":510,"cache_read_input_tokens":120,"output_tokens":65,"reasoning_tokens":15},"modelUsage":{"grok-4.7":{"inputTokens":510,"outputTokens":65}}}\n' \
        "$(printf '%s' "$payload" | python3 -c 'import json,sys; print(json.dumps(sys.stdin.read()))')" \
        "$payload"
      ;;
    agy|*)
      printf '{"conversation_id":"conv_mock","status":"SUCCESS","model":"gemini-4-hydrogen","response":%s,"structured_output":%s,"usage":{"input_tokens":600,"cache_read_tokens":300,"output_tokens":90,"thinking_tokens":40}}\n' \
        "$(printf '%s' "$payload" | python3 -c 'import json,sys; print(json.dumps(sys.stdin.read()))')" \
        "$payload"
      ;;
  esac
}

case "$MODE" in
  success)
    emit_success_payload "$VALID_SMETA_JSON"
    exit 0
    ;;
  invalid_arithmetic)
    emit_success_payload "$BROKEN_SMETA_JSON"
    exit 0
    ;;
  repair_once)
    turn=0
    if [[ -f "$STATE_FILE" ]]; then
      turn="$(cat "$STATE_FILE")"
    fi
    turn=$((turn + 1))
    printf '%s' "$turn" > "$STATE_FILE"
    if [[ "$turn" -eq 1 ]]; then
      emit_success_payload "$BROKEN_SMETA_JSON"
    else
      emit_success_payload "$VALID_SMETA_JSON"
    fi
    exit 0
    ;;
  warm_agy_stream)
    printf '{"event":"session_started","conversation_id":"conv-warm-mock","model":"gemini-4-hydrogen"}\n'
    turn=0
    while IFS= read -r line; do
      [[ -z "$line" ]] && continue
      turn=$((turn + 1))
      if [[ "$turn" -eq 1 && "${MOCK_WARM_REPAIR:-0}" == "1" ]]; then
        printf '{"event":"result","status":"SUCCESS","conversation_id":"conv-warm-mock","structured_output":%s,"usage":{"input_tokens":600,"cache_read_tokens":0,"output_tokens":90,"thinking_tokens":20}}\n' "$BROKEN_SMETA_JSON"
      else
        printf '{"event":"result","status":"SUCCESS","conversation_id":"conv-warm-mock","structured_output":%s,"usage":{"input_tokens":150,"cache_read_tokens":600,"output_tokens":80,"thinking_tokens":15}}\n' "$VALID_SMETA_JSON"
      fi
    done
    exit 0
    ;;
  warm_codex_app_server)
    python3 -c '
import json, os, sys

valid_json, broken_json = sys.argv[1], sys.argv[2]
warm_repair = os.environ.get("MOCK_WARM_REPAIR", "0") == "1"
wait_interrupt = os.environ.get("MOCK_WARM_WAIT_INTERRUPT", "0") == "1"
thread_id = "0196f8e2-77aa-7111-8a01-200000000001"
turn_counter = 0
active_turn_id = None

def emit(obj):
    sys.stdout.write(json.dumps(obj, ensure_ascii=False) + "\n")
    sys.stdout.flush()

for raw in sys.stdin:
    raw = raw.strip()
    if not raw:
        continue
    msg = json.loads(raw)
    req_id = msg.get("id")
    method = msg.get("method", "")
    params = msg.get("params") or {}

    if method == "initialize":
        emit({"jsonrpc": "2.0", "id": req_id, "result": {
            "codexHome": "/home/runner/.codex",
            "platformFamily": "unix",
            "platformOs": "linux",
            "userAgent": "codex-cli/0.172.0",
        }})
    elif method == "initialized":
        continue
    elif method == "thread/start":
        sb_in = params.get("sandbox", "read-only")
        sb_obj = {"type": "workspaceWrite", "networkAccess": False} if sb_in == "workspace-write" else {"type": "readOnly"}
        emit({"jsonrpc": "2.0", "id": req_id, "result": {
            "approvalPolicy": "never",
            "approvalsReviewer": "user",
            "cwd": params.get("cwd", "/workspace"),
            "model": params.get("model", "gpt-6.1-sol"),
            "modelProvider": "openai",
            "sandbox": sb_obj,
            "thread": {
                "cliVersion": "0.172.0",
                "createdAt": 1795780800,
                "cwd": params.get("cwd", "/workspace"),
                "ephemeral": True,
                "id": thread_id,
                "model": params.get("model", "gpt-6.1-sol"),
                "modelProvider": "openai",
                "preview": "",
                "projectId": None,
                "sessionId": "0196f8e2-77aa-7111-8a01-200000000099",
                "source": "appServer",
                "status": {"type": "idle"},
                "turns": [],
                "updatedAt": 1795780800,
            },
        }})
    elif method == "turn/start":
        turn_counter += 1
        active_turn_id = f"0196f8e2-77aa-7111-8a01-2000000000{turn_counter:02d}"
        emit({"jsonrpc": "2.0", "id": req_id, "result": {
            "turn": {"id": active_turn_id, "status": "inProgress", "items": []}
        }})
        if not wait_interrupt:
            payload = broken_json if (turn_counter == 1 and warm_repair) else valid_json
            emit({"jsonrpc": "2.0", "method": "turn/completed", "params": {
                "threadId": thread_id,
                "turn": {
                    "id": active_turn_id,
                    "status": "completed",
                    "items": [{"id": f"item_{turn_counter}", "type": "agentMessage", "text": payload}],
                    "startedAt": 1795780800,
                    "completedAt": 1795780802,
                    "durationMs": 2000,
                    "error": None,
                },
            }})
            active_turn_id = None
    elif method == "turn/interrupt":
        target_tid = params.get("turnId") or active_turn_id or "unknown"
        emit({"jsonrpc": "2.0", "id": req_id, "result": {"interrupted": True, "turnId": target_tid}})
        emit({"jsonrpc": "2.0", "method": "turn/completed", "params": {
            "threadId": params.get("threadId", thread_id),
            "turn": {
                "id": target_tid,
                "status": "interrupted",
                "items": [],
                "startedAt": 1795780800,
                "completedAt": 1795780801,
                "durationMs": 1000,
                "error": None,
            },
        }})
        active_turn_id = None
    elif method == "account/rateLimits/read":
        emit({"jsonrpc": "2.0", "id": req_id, "result": {
            "accountId": "acct_mock_01",
            "ordinaryUsageAllowed": True,
            "rateLimits": {
                "limitId": "codex",
                "planType": "plus",
                "primary": {"usedPercent": 42, "windowDurationMins": 300, "resetsAt": 1795798800},
                "secondary": {"usedPercent": 18, "windowDurationMins": 10080, "resetsAt": 1796385600},
            },
            "rateLimitsByLimitId": {
                "codex": {
                    "limitId": "codex",
                    "planType": "plus",
                    "primary": {"usedPercent": 42, "windowDurationMins": 300, "resetsAt": 1795798800},
                    "secondary": {"usedPercent": 18, "windowDurationMins": 10080, "resetsAt": 1796385600},
                }
            },
        }})
' "$VALID_SMETA_JSON" "$BROKEN_SMETA_JSON"
    exit 0
    ;;
  rate_limit)
    if [[ "$PROVIDER" == "agy" ]]; then
      printf 'AGY_ERROR: {"canonical_status":"RESOURCE_EXHAUSTED","error_code":429,"model_group":"gemini","retry_after_seconds":900}\n' >&2
      exit 3
    elif [[ "$PROVIDER" == "codex" ]]; then
      printf '{"type":"turn.failed","turn_id":"t1","error":{"code":"rate_limit_exceeded","message":"5h limit reached"}}\n'
      exit 0
    else
      printf '{"error":{"type":"rate_limit_error","message":"429 Too Many Requests"}}\n' >&2
      exit 1
    fi
    ;;
  auth_error)
    printf 'Authentication expired: please re-login\n' >&2
    exit 2
    ;;
  print_timeout)
    printf '{"conversation_id":"conv_to","status":"SUCCESS","finished_reason":"print_timeout","response":"{\\"partial\\":true","structured_output":null,"usage":{"input_tokens":500,"cache_read_tokens":0,"output_tokens":10}}\n'
    exit 0
    ;;
  turn_failed)
    printf '{"type":"thread.started","thread_id":"thr_fail"}\n{"type":"turn.failed","turn_id":"t1","error":{"code":"upstream_error","message":"boom"}}\n'
    exit 0
    ;;
  permission_denial)
    printf '{"type":"result","subtype":"success","is_error":false,"result":"denied","permission_denials":[{"tool_name":"Bash","reason":"blocked"}],"usage":{"input_tokens":100,"output_tokens":20}}\n'
    exit 0
    ;;
  eof_after_send)
    printf '{"type":"thread.started","thread_id":"thr_cut"}\n{"type":"turn.started","turn_id":"t1"}\n'
    exit 137
    ;;
  slow_cancel)
    trap 'exit 143' TERM INT
    sleep 30 &
    wait $!
    ;;
  *)
    printf 'Unknown MOCK_MODE: %s\n' "$MODE" >&2
    exit 64
    ;;
esac
