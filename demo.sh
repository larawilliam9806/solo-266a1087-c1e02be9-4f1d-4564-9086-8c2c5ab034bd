#!/usr/bin/env bash
# 演示请求: 上传 -> 取缓存 -> 撤回(级联失效) -> 撤回后迟到的上传被拒
# 用法: ./demo.sh [BASE_URL]   默认 http://127.0.0.1:8000
set -euo pipefail

BASE="${1:-${BASE_URL:-http://127.0.0.1:8000}}"
b64() { printf '%s' "$1" | base64 -w0; }

step() { printf '\n\033[1m== %s ==\033[0m\n' "$*"; }

step "1. 上传共享 SDK 制品 (无依赖)"
SDK=$(curl -sS -X POST "$BASE/artifacts" -H 'Content-Type: application/json' \
  -d "{\"cache_key\": \"sdk-linux-x64\", \"content_b64\": \"$(b64 'sdk-v1-binary')\", \"dependencies\": []}")
echo "$SDK"
SDK_ID=$(python3 -c 'import json,sys; print(json.load(sys.stdin)["id"])' <<<"$SDK")

step "2. 上传应用制品, 依赖 SDK ($SDK_ID)"
APP=$(curl -sS -X POST "$BASE/artifacts" -H 'Content-Type: application/json' \
  -d "{\"cache_key\": \"app-linux-x64\", \"content_b64\": \"$(b64 'app-built-with-sdk-v1')\", \"dependencies\": [$SDK_ID]}")
echo "$APP"
APP_ID=$(python3 -c 'import json,sys; print(json.load(sys.stdin)["id"])' <<<"$APP")

step "3. 上传测试制品, 依赖应用 ($APP_ID) —— 间接依赖 SDK"
TEST=$(curl -sS -X POST "$BASE/artifacts" -H 'Content-Type: application/json' \
  -d "{\"cache_key\": \"app-tests\", \"content_b64\": \"$(b64 'test-results')\", \"dependencies\": [$APP_ID]}")
echo "$TEST"

step "4. 按键取缓存 sdk-linux-x64 / app-linux-x64 (命中)"
curl -sS "$BASE/cache/sdk-linux-x64"; echo
curl -sS "$BASE/cache/app-linux-x64"; echo

step "5. 值班员撤回编错的 SDK ($SDK_ID): 直接与间接依赖一并失效"
curl -sS -X POST "$BASE/artifacts/$SDK_ID/revoke"; echo

step "6. 再取缓存: 三个键全部未命中, 流水线重建"
curl -sS "$BASE/cache/sdk-linux-x64"; echo
curl -sS "$BASE/cache/app-linux-x64"; echo
curl -sS "$BASE/cache/app-tests"; echo

step "7. 撤回后迟到的上传: 仍引用失效的 SDK ($SDK_ID), 被拒 409 并指出失效编号"
curl -sS -X POST "$BASE/artifacts" -H 'Content-Type: application/json' \
  -d "{\"cache_key\": \"late-upload\", \"content_b64\": \"$(b64 'stale')\", \"dependencies\": [$SDK_ID]}" \
  -w '\nHTTP %{http_code}\n'

step "8. 重新上传修复后的 SDK, 再上传依赖它的应用, 缓存恢复命中"
SDK2=$(curl -sS -X POST "$BASE/artifacts" -H 'Content-Type: application/json' \
  -d "{\"cache_key\": \"sdk-linux-x64\", \"content_b64\": \"$(b64 'sdk-v2-binary')\", \"dependencies\": []}")
echo "$SDK2"
SDK2_ID=$(python3 -c 'import json,sys; print(json.load(sys.stdin)["id"])' <<<"$SDK2")
curl -sS -X POST "$BASE/artifacts" -H 'Content-Type: application/json' \
  -d "{\"cache_key\": \"app-linux-x64\", \"content_b64\": \"$(b64 'app-built-with-sdk-v2')\", \"dependencies\": [$SDK2_ID]}"; echo
curl -sS "$BASE/cache/sdk-linux-x64"; echo
curl -sS "$BASE/cache/app-linux-x64"; echo

# ---------------------------------------------------------------------------
# 双流水线独立构建核验
# ---------------------------------------------------------------------------
VID="demo-verify-$(date +%s)"
VERIFY_CONTENT='release-binary-v1'
VERIFY_SHA=$(printf '%s' "$VERIFY_CONTENT" | sha256sum | cut -d' ' -f1)

step "9. 核验 $VID: 流水线 A 先交制品内容 (只到一份 -> 202 pending)"
curl -sS -X PUT "$BASE/verifications/$VID" -H 'Content-Type: application/json' \
  -d "{\"cache_key\": \"release/linux-x64\", \"dependencies\": [$SDK2_ID], \
\"content_b64\": \"$(b64 "$VERIFY_CONTENT")\", \"party\": \"pipeline-a\"}" \
  -w '\nHTTP %{http_code}\n'

step "10. 流水线 A 重报原数据 (幂等, 仍 202 pending); 改报不同内容会被 409 拒收"
curl -sS -X PUT "$BASE/verifications/$VID" -H 'Content-Type: application/json' \
  -d "{\"cache_key\": \"release/linux-x64\", \"dependencies\": [$SDK2_ID], \
\"content_b64\": \"$(b64 "$VERIFY_CONTENT")\", \"party\": \"pipeline-a\"}" \
  -w '\nHTTP %{http_code}\n'
curl -sS -X PUT "$BASE/verifications/$VID" -H 'Content-Type: application/json' \
  -d "{\"cache_key\": \"release/linux-x64\", \"dependencies\": [$SDK2_ID], \
\"content_b64\": \"$(b64 'tampered-binary')\"}" \
  -w '\nHTTP %{http_code}\n'

step "11. 流水线 B 报独立重建所得 SHA-256 ($VERIFY_SHA), 摘要一致 -> 200 published"
PUBLISHED=$(curl -sS -X PUT "$BASE/verifications/$VID" -H 'Content-Type: application/json' \
  -d "{\"cache_key\": \"release/linux-x64\", \"dependencies\": [$SDK2_ID], \
\"sha256\": \"$VERIFY_SHA\", \"party\": \"pipeline-b\"}" -w '\n%{http_code}')
echo "$PUBLISHED"
ARTIFACT_ID=$(printf '%s' "$PUBLISHED" | head -n1 \
  | python3 -c 'import json,sys; print(json.load(sys.stdin)["artifact_id"])')

step "12. 发布后任一方重报都返回原制品编号 $ARTIFACT_ID, 且共享缓存已写入"
curl -sS -X PUT "$BASE/verifications/$VID" -H 'Content-Type: application/json' \
  -d "{\"cache_key\": \"release/linux-x64\", \"dependencies\": [$SDK2_ID], \
\"sha256\": \"$VERIFY_SHA\"}"; echo
curl -sS "$BASE/cache/release/linux-x64"; echo

step "13. 反例一: 两方缓存键对不上 -> 409 拒收后到的报送, 轮次保留可继续"
curl -sS -X PUT "$BASE/verifications/${VID}-badkey" -H 'Content-Type: application/json' \
  -d "{\"cache_key\": \"key-from-a\", \"dependencies\": [], \
\"content_b64\": \"$(b64 "$VERIFY_CONTENT")\"}" >/dev/null
curl -sS -X PUT "$BASE/verifications/${VID}-badkey" -H 'Content-Type: application/json' \
  -d "{\"cache_key\": \"key-from-b\", \"dependencies\": [], \"sha256\": \"$VERIFY_SHA\"}" \
  -w '\nHTTP %{http_code}\n'

step "14. 反例二: 重建摘要与实际内容不符 -> failed(digest_mismatch), 本轮不写缓存"
curl -sS -X PUT "$BASE/verifications/${VID}-badsum" -H 'Content-Type: application/json' \
  -d "{\"cache_key\": \"never-published\", \"dependencies\": [], \
\"content_b64\": \"$(b64 "$VERIFY_CONTENT")\"}" >/dev/null
curl -sS -X PUT "$BASE/verifications/${VID}-badsum" -H 'Content-Type: application/json' \
  -d "{\"cache_key\": \"never-published\", \"dependencies\": [], \
\"sha256\": \"0000000000000000000000000000000000000000000000000000000000000000\"}" \
  -w '\nHTTP %{http_code}\n'
curl -sS "$BASE/cache/never-published"; echo

step "15. 反例三: 核验等待期间依赖 $SDK2_ID 被撤回 -> 发布时依赖已失效, 拒绝写缓存"
REVOKE_VID="${VID}-revoked"
curl -sS -X PUT "$BASE/verifications/$REVOKE_VID" -H 'Content-Type: application/json' \
  -d "{\"cache_key\": \"blocked-by-revoke\", \"dependencies\": [$SDK2_ID], \
\"content_b64\": \"$(b64 "$VERIFY_CONTENT")\"}" >/dev/null
curl -sS -X POST "$BASE/artifacts/$SDK2_ID/revoke"; echo
curl -sS -X PUT "$BASE/verifications/$REVOKE_VID" -H 'Content-Type: application/json' \
  -d "{\"cache_key\": \"blocked-by-revoke\", \"dependencies\": [$SDK2_ID], \
\"sha256\": \"$VERIFY_SHA\"}" -w '\nHTTP %{http_code}\n'
curl -sS "$BASE/cache/blocked-by-revoke"; echo

