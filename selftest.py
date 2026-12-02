#!/usr/bin/env python3
"""自测: 正常取用、撤回级联失效、撤回后迟到的上传被拒、并发下无关键查询不受阻。

用法: python3 selftest.py [BASE_URL]   默认 http://127.0.0.1:8000
只依赖标准库。注意: 针对全新空库运行(编号断言基于单调递增)。
"""
import base64
import hashlib
import json
import os
import socket
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request

BASE = sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:8000"
FAILED = []


def call(method, path, body=None):
    return raw(method, BASE, path, body)


def raw(method, base, path, body=None):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(base + path, data=data, method=method)
    if data:
        req.add_header("Content-Type", "application/json")
    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            return resp.status, json.loads(resp.read() or b"{}")
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read() or b"{}")


def b64(s):
    return base64.b64encode(s.encode()).decode()


def check(name, cond, extra=""):
    print(("PASS" if cond else "FAIL"), "-", name, extra)
    if not cond:
        FAILED.append(name)


def upload(key, content, deps):
    return call("POST", "/artifacts",
                {"cache_key": key, "content_b64": b64(content), "dependencies": deps})


def get(key):
    return call("GET", "/cache/" + key)


def sha256_hex(s):
    return hashlib.sha256(s.encode()).hexdigest()


def verify_put(vid, key, deps, content=None, digest=None, party=None):
    body = {"cache_key": key, "dependencies": deps}
    if content is not None:
        body["content_b64"] = b64(content)
    if digest is not None:
        body["sha256"] = digest
    if party is not None:
        body["party"] = party
    return call("PUT", "/verifications/" + vid, body)


def verify_get(vid):
    return call("GET", "/verifications/" + vid)


def verification_suite():
    """双流水线核验: 待核验、发布、重报、拒收、撤回导致发布失败、并发与重启."""
    print("\n----- 双流水线核验 -----")

    # 1. 只到内容方一份 -> pending
    st, r = verify_put("v-001", "verified-lib", [], content="lib-bin", party="pipeline-a")
    check("核验 v-001 首份(内容) -> 202 pending",
          st == 202 and r["status"] == "pending"
          and r["content_received"] is True and r["digest_received"] is False,
          f"-> {st} {r}")

    # 状态可查
    st, r = verify_get("v-001")
    check("GET 核验状态 pending", st == 200 and r["status"] == "pending", f"-> {r}")

    # 同一方重报原数据 -> 仍是 pending (202), 不报错
    st, r = verify_put("v-001", "verified-lib", [], content="lib-bin", party="pipeline-a")
    check("内容方重报原数据 -> 202 仍 pending",
          st == 202 and r["status"] == "pending", f"-> {st} {r}")

    # 同一方改报不同内容 -> 409
    st, r = verify_put("v-001", "verified-lib", [], content="tampered-bin")
    check("内容方改报不同内容 -> 409 拒收",
          st == 409 and r["detail"]["error"] == "submission_payload_changed",
          f"-> {st} {r}")

    # 2. 摘要方补齐, 摘要一致 -> 发布
    good_digest = sha256_hex("lib-bin")
    st, r = verify_put("v-001", "verified-lib", [], digest=good_digest, party="pipeline-b")
    check("摘要一致 -> 200 published 并返回编号",
          st == 200 and r["status"] == "published"
          and isinstance(r.get("artifact_id"), int), f"-> {st} {r}")
    art_id = r["artifact_id"]

    # 共享缓存确实写入且内容正确
    st, c = get("verified-lib")
    check("发布后共享缓存命中且编号一致",
          c.get("hit") and c.get("artifact_id") == art_id
          and base64.b64decode(c["content_b64"]).decode() == "lib-bin", f"-> {c}")

    # 发布后两方各自重报原数据 -> 始终返回原编号, 不二次发布
    st, r1 = verify_put("v-001", "verified-lib", [], content="lib-bin")
    st2, r2 = verify_put("v-001", "verified-lib", [], digest=good_digest)
    check("发布后两方重报均返回原制品编号",
          r1["status"] == "published" and r2["status"] == "published"
          and r1["artifact_id"] == art_id and r2["artifact_id"] == art_id,
          f"-> {r1} {r2}")
    st, c = get("verified-lib")
    check("重报未产生重复缓存记录", c.get("artifact_id") == art_id, f"-> {c}")

    # 3. 摘要方先报, 内容方后补 (顺序无关)
    st, r = verify_put("v-002", "digest-first", [], digest=sha256_hex("order-x"))
    check("核验 v-002 摘要方先报 -> pending",
          st == 202 and r["digest_received"] is True and r["content_received"] is False,
          f"-> {st} {r}")
    st, r = verify_put("v-002", "digest-first", [], content="order-x")
    check("内容方补齐且摘要一致 -> published",
          st == 200 and r["status"] == "published", f"-> {st} {r}")
    art2 = r["artifact_id"]
    st, r = verify_put("v-002", "digest-first", [], digest=sha256_hex("order-x"))
    check("摘要方发布后重报原摘要 -> 原编号",
          r["artifact_id"] == art2, f"-> {r}")
    st, r = verify_put("v-002", "digest-first", [], digest=sha256_hex("order-y"))
    check("摘要方改报不同摘要 -> 409",
          st == 409 and r["detail"]["error"] == "submission_payload_changed",
          f"-> {st} {r}")

    # 4. 摘要不符 -> failed, 不写缓存
    st, r = verify_put("v-003", "mismatch-lib", [], content="actual-bin")
    check("v-003 首份 pending", st == 202 and r["status"] == "pending", f"-> {st} {r}")
    st, r = verify_put("v-003", "mismatch-lib", [], digest=sha256_hex("different-bin"))
    check("摘要不符 -> failed(digest_mismatch)",
          st == 200 and r["status"] == "failed"
          and r["reason"] == "digest_mismatch"
          and r["fail_detail"]["content_sha256"] == sha256_hex("actual-bin"),
          f"-> {st} {r}")
    st, c = get("mismatch-lib")
    check("摘要不符未写缓存(未命中)", c.get("hit") is False, f"-> {c}")
    # 失败轮次的重报: 原数据返回失败状态, 新数据 409
    st, r = verify_put("v-003", "mismatch-lib", [], digest=sha256_hex("different-bin"))
    check("失败轮次重报原摘要 -> 仍返回 failed",
          r["status"] == "failed" and r["reason"] == "digest_mismatch", f"-> {r}")
    st, r = verify_put("v-003", "mismatch-lib", [], digest=sha256_hex("actual-bin"))
    check("失败轮次改报新摘要 -> 409 (本轮不可翻案)",
          st == 409 and r["detail"]["error"] == "submission_payload_changed",
          f"-> {st} {r}")

    # 5. 核验进行中依赖被撤回 -> 两份齐时发布失败, 不写缓存
    st, base = upload("verify-base", "base-bin", [])
    base_id = base["id"]
    st, r = verify_put("v-004", "dependent-lib", [base_id], content="dep-bin")
    check("v-004 内容方报送 -> pending", st == 202, f"-> {st} {r}")
    st, _ = call("POST", f"/artifacts/{base_id}/revoke")
    check("等待第二份期间依赖被撤回", st == 200, f"-> {st}")
    st, r = verify_put("v-004", "dependent-lib", [base_id],
                       digest=sha256_hex("dep-bin"))
    check("依赖已失效 -> failed(dependencies_invalid), 摘要虽一致也不发布",
          st == 200 and r["status"] == "failed"
          and r["reason"] == "dependencies_invalid"
          and r["fail_detail"]["invalid_dependencies"] == [base_id],
          f"-> {st} {r}")
    st, c = get("dependent-lib")
    check("依赖失效轮次未写缓存", c.get("hit") is False, f"-> {c}")

    # 6. 两份报送的缓存键 / 依赖集合对不上 -> 拒收后到的
    st, r = verify_put("v-005", "key-a", [], content="same-bin")
    st, r = verify_put("v-005", "key-b", [], digest=sha256_hex("same-bin"))
    check("缓存键不一致 -> 409 context mismatch 且保留原轮次",
          st == 409 and r["detail"]["error"] == "verification_context_mismatch"
          and r["detail"]["expected"]["cache_key"] == "key-a", f"-> {st} {r}")
    st, g = verify_get("v-005")
    check("被拒收后轮次仍 pending, 可按原键继续报送",
          g["status"] == "pending" and g["cache_key"] == "key-a", f"-> {g}")

    st, okdep = upload("verify-okdep", "d", [])
    st, baddep = upload("verify-baddep", "d", [])
    st, _ = call("POST", f"/artifacts/{baddep['id']}/revoke")
    st, r = verify_put("v-006", "dep-set", [okdep["id"]], content="set-bin")
    st, r = verify_put("v-006", "dep-set", [baddep["id"]],
                       digest=sha256_hex("set-bin"))
    check("依赖集合不一致 -> 409 context mismatch",
          st == 409 and r["detail"]["error"] == "verification_context_mismatch"
          and r["detail"]["expected"]["dependencies"] == [okdep["id"]],
          f"-> {st} {r}")
    # 顺序不同但集合相同应视为一致并发布
    st, r = verify_put("v-007", "dep-order", [okdep["id"]], content="o-bin")
    st, r = verify_put("v-007", "dep-order", [okdep["id"], okdep["id"]],
                       digest=sha256_hex("o-bin"))
    check("依赖顺序/重复经规范化一致 -> 发布成功",
          st == 200 and r["status"] == "published"
          and r["dependencies"] == [okdep["id"]], f"-> {st} {r}")

    # 7. 发布当时依赖不存在 -> failed(unknown)
    st, r = verify_put("v-008", "ghost-dep", [10 ** 9], content="g-bin")
    st, r = verify_put("v-008", "ghost-dep", [10 ** 9],
                       digest=sha256_hex("g-bin"))
    check("依赖编号不存在 -> failed(dependencies_invalid) 并列出 unknown",
          r["status"] == "failed" and r["reason"] == "dependencies_invalid"
          and r["fail_detail"]["unknown_dependencies"] == [10 ** 9], f"-> {r}")
    st, c = get("ghost-dep")
    check("unknown 依赖轮次未写缓存", c.get("hit") is False, f"-> {c}")

    # 8. 参数校验
    st, r = call("PUT", "/verifications/v-009",
                 {"cache_key": "x", "dependencies": [],
                  "content_b64": b64("a"), "sha256": sha256_hex("a")})
    check("同时给内容和摘要 -> 422", st == 422, f"-> {st} {r}")
    st, r = call("PUT", "/verifications/v-009",
                 {"cache_key": "x", "dependencies": []})
    check("两者都不给 -> 422", st == 422, f"-> {st} {r}")
    st, r = call("PUT", "/verifications/v-009",
                 {"cache_key": "x", "dependencies": [], "sha256": "nope"})
    check("非法摘要格式 -> 422", st == 422, f"-> {st} {r}")
    st, r = call("PUT", "/verifications/v-009",
                 {"cache_key": "x", "dependencies": [], "content_b64": "@@@"})
    check("非法 base64 -> 422", st == 422, f"-> {st} {r}")
    st, r = verify_get("never-existed")
    check("查询未知核验编号 -> 404", st == 404, f"-> {st}")

    # 9. 并发重报: 同一轮次两方原始报送同时打进来, 只发布一次且编号一致
    vid = "v-conc"
    payload = "concurrent-bin"
    results_conc, errors_conc = [], []

    def replay_content():
        try:
            st, r = verify_put(vid, "conc-key", [], content=payload)
            results_conc.append((st, r))
        except Exception as e:  # noqa: BLE001
            errors_conc.append(repr(e))

    def replay_digest():
        try:
            st, r = verify_put(vid, "conc-key", [], digest=sha256_hex(payload))
            results_conc.append((st, r))
        except Exception as e:  # noqa: BLE001
            errors_conc.append(repr(e))

    threads = [threading.Thread(target=replay_content) for _ in range(6)]
    threads += [threading.Thread(target=replay_digest) for _ in range(6)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    ids = {r.get("artifact_id") for _, r in results_conc
           if r.get("status") == "published"}
    check("并发 12 份重报无异常且全部拿到同一制品编号",
          not errors_conc and len(ids) == 1 and all(
              r.get("status") in ("pending", "published") for _, r in results_conc),
          f"-> ids={ids} errs={errors_conc}")
    st, g = verify_get(vid)
    check("并发后轮次 published 且编号稳定",
          g["status"] == "published" and g["artifact_id"] in ids, f"-> {g}")
    st, c = get("conc-key")
    check("并发核验只写入一条缓存", c.get("hit") and c.get("artifact_id") in ids,
          f"-> {c}")


def restart_roundtrip():
    """独立临时库: pending 轮次与已发布编号在服务重启后保持不变."""
    print("\n----- 重启持久化 -----")
    repo_root = os.path.dirname(os.path.abspath(__file__))
    tmpdir = tempfile.mkdtemp(prefix="verify-restart-")
    db_path = os.path.join(tmpdir, "restart.db")
    port = None
    for candidate in (8123, 8124, 8125):
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
            if s.connect_ex(("127.0.0.1", candidate)) != 0:
                port = candidate
                break
    if port is None:
        check("重启测试可取得空闲端口", False)
        return
    base = f"http://127.0.0.1:{port}"
    env = dict(os.environ, CACHE_DB_PATH=db_path)
    # 依赖装在自定义目录(如本沙箱)时用 SELFTEST_PYTHONPATH 透传; 正常安装则继承环境
    extra_path = os.environ.get("SELFTEST_PYTHONPATH")
    if extra_path:
        env["PYTHONPATH"] = extra_path
    proc = subprocess.Popen(
        [sys.executable, "-m", "uvicorn", "app.main:app",
         "--host", "127.0.0.1", "--port", str(port)],
        cwd=repo_root, env=env,
        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
    )
    try:
        deadline = time.time() + 30
        while time.time() < deadline:
            try:
                st, _ = raw("GET", base, "/healthz")
                if st == 200:
                    break
            except Exception:  # noqa: BLE001
                pass
            time.sleep(0.3)
        else:
            check("重启测试服务启动", False, "-> 健康检查超时")
            return
        check("重启测试服务启动", True)

        # 重启前: 一轮 pending, 一轮已发布
        st, r = _put(base, "r-pending", "restart-pending", [],
                     content="wip-bin", party="a")
        check("重启前 r-pending 为 pending",
              st == 202 and r["status"] == "pending", f"-> {st} {r}")
        st, r = _put(base, "r-done", "restart-done", [],
                     content="done-bin", party="a")
        st, r = _put(base, "r-done", "restart-done", [],
                     digest=sha256_hex("done-bin"), party="b")
        check("重启前 r-done 已发布",
              r["status"] == "published" and isinstance(r.get("artifact_id"), int),
              f"-> {r}")
        done_id = r["artifact_id"]
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=15)
        except subprocess.TimeoutExpired:
            proc.kill()

    # 重启: 同一 DB 文件再拉起来
    proc = subprocess.Popen(
        [sys.executable, "-m", "uvicorn", "app.main:app",
         "--host", "127.0.0.1", "--port", str(port)],
        cwd=repo_root, env=env,
        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
    )
    try:
        deadline = time.time() + 30
        while time.time() < deadline:
            try:
                st, _ = raw("GET", base, "/healthz")
                if st == 200:
                    break
            except Exception:  # noqa: BLE001
                pass
            time.sleep(0.3)
        else:
            check("服务重启", False, "-> 健康检查超时")
            return
        check("服务重启", True)

        st, r = _get(base, "r-pending")
        check("pending 轮次重启后仍在, 可继续报送",
              st == 200 and r["status"] == "pending"
              and r["content_received"] is True, f"-> {r}")
        # 重报原内容 -> 原 pending; 再由摘要方完成 -> 发布
        st, r = _put(base, "r-pending", "restart-pending", [], content="wip-bin")
        check("重启后内容方重报原数据 -> pending 原样返回",
              st == 202 and r["status"] == "pending", f"-> {st} {r}")
        st, r = _put(base, "r-pending", "restart-pending", [],
                     digest=sha256_hex("wip-bin"))
        check("重启后补齐摘要 -> 发布",
              st == 200 and r["status"] == "published", f"-> {st} {r}")

        st, r = _get(base, "r-done")
        check("已发布轮次重启后编号不变",
              r["status"] == "published" and r["artifact_id"] == done_id, f"-> {r}")
        st, r = _put(base, "r-done", "restart-done", [], content="done-bin")
        check("重启后重报已发布轮次 -> 始终返回原编号",
              r["status"] == "published" and r["artifact_id"] == done_id, f"-> {r}")
        st, c = _cache_get(base, "restart-done")
        check("重启后共享缓存仍命中原制品",
              c.get("hit") and c.get("artifact_id") == done_id, f"-> {c}")
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=15)
        except subprocess.TimeoutExpired:
            proc.kill()


def _put(base, vid, key, deps, content=None, digest=None, party=None):
    body = {"cache_key": key, "dependencies": deps}
    if content is not None:
        body["content_b64"] = b64(content)
    if digest is not None:
        body["sha256"] = digest
    if party is not None:
        body["party"] = party
    return raw("PUT", base, f"/verifications/{vid}", body)


def _get(base, vid):
    return raw("GET", base, f"/verifications/{vid}")


def _cache_get(base, key):
    return raw("GET", base, f"/cache/{key}")


def main():
    # ---- 正常取用 ----
    st, sdk = upload("sdk", "sdk-v1", [])
    check("上传 sdk", st == 201 and sdk["id"] > 0, f"-> {st} {sdk}")
    sdk_id = sdk["id"]

    st, app = upload("app", "app-v1", [sdk_id])
    check("上传 app 依赖 sdk", st == 201, f"-> {st} {app}")
    app_id = app["id"]

    st, tests = upload("tests", "tests-v1", [app_id])
    check("上传 tests 间接依赖 sdk", st == 201, f"-> {st} {tests}")
    tests_id = tests["id"]

    st, r = get("sdk")
    got = base64.b64decode(r.get("content_b64", "")).decode() if r.get("hit") else ""
    check("取 sdk 命中且内容一致", st == 200 and r.get("hit") and got == "sdk-v1",
          f"-> {r}")

    st, r = get("no-such-key")
    check("取不存在的键未命中", st == 200 and r.get("hit") is False, f"-> {r}")

    # 同键更新: 返回最新可用制品
    st, sdk2 = upload("sdk", "sdk-v2", [])
    sdk2_id = sdk2["id"]
    st, r = get("sdk")
    check("同键再传后取到最新", r.get("artifact_id") == sdk2_id, f"-> {r}")

    # ---- 撤回: 级联失效 ----
    st, r = call("POST", f"/artifacts/{sdk_id}/revoke")
    check("撤回 sdk-v1", st == 200 and r.get("invalidated") >= 3, f"-> {r}")

    st, r = get("sdk")
    check("撤回后 sdk 键仍命中 sdk-v2(未受影响)", r.get("artifact_id") == sdk2_id, f"-> {r}")
    st, r = get("app")
    check("直接依赖被撤制品的 app 未命中", r.get("hit") is False, f"-> {r}")
    st, r = get("tests")
    check("间接依赖的 tests 未命中", r.get("hit") is False, f"-> {r}")

    # ---- 撤回后迟到的上传 ----
    st, r = upload("late", "stale", [sdk_id])
    inv = r.get("detail", {}).get("invalid_dependencies", [])
    check("迟到上传引用已撤制品被拒 409 并指出失效编号",
          st == 409 and inv == [sdk_id], f"-> {st} {r}")

    st, r = upload("late2", "stale", [app_id])
    inv = r.get("detail", {}).get("invalid_dependencies", [])
    check("引用被级联失效的制品同样被拒", st == 409 and inv == [app_id], f"-> {st} {r}")

    st, r = upload("late3", "stale", [10**9])
    unk = r.get("detail", {}).get("unknown_dependencies", [])
    check("引用不存在的编号被拒并指出", st == 409 and unk == [10**9], f"-> {st} {r}")

    # 合法上传在撤回后仍可进行
    st, app2 = upload("app", "app-v2", [sdk2_id])
    check("撤回后用有效依赖重新上传成功", st == 201, f"-> {st} {app2}")
    st, r = get("app")
    check("app 键恢复命中", r.get("artifact_id") == app2["id"], f"-> {r}")

    # ---- 并发: 撤回期间无关键查询照常完成, 上传与撤回并发不出错 ----
    st, base_art = upload("conc-base", "b", [])
    base_id = base_art["id"]
    dep_ids = []
    for i in range(10):
        st, a = upload(f"conc-{i}", f"c{i}", [base_id])
        dep_ids.append(a["id"])
    st, keep = upload("keep", "k", [])
    keep_id = keep["id"]
    upload("keep-user", "ku", [keep_id])

    errors, results = [], {"get_ok": 0, "upload_ok": 0, "revoke_ok": 0}

    def reader():
        try:
            for _ in range(30):
                st, r = get("keep")
                if st != 200 or not r.get("hit"):
                    errors.append(f"reader got {st} {r}")
                    return
                results["get_ok"] += 1
        except Exception as e:  # noqa: BLE001
            errors.append(f"reader exc {e!r}")

    def uploader():
        try:
            for i in range(10):
                st, _ = upload("keep-user", f"ku-{i}", [keep_id])
                if st != 201:
                    errors.append(f"uploader got {st}")
                    return
                results["upload_ok"] += 1
        except Exception as e:  # noqa: BLE001
            errors.append(f"uploader exc {e!r}")

    def revoker():
        try:
            st, r = call("POST", f"/artifacts/{base_id}/revoke")
            if st != 200:
                errors.append(f"revoker got {st}")
                return
            results["revoke_ok"] += 1
        except Exception as e:  # noqa: BLE001
            errors.append(f"revoker exc {e!r}")

    threads = ([threading.Thread(target=reader) for _ in range(4)]
               + [threading.Thread(target=uploader) for _ in range(2)]
               + [threading.Thread(target=revoker)])
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    check("并发期间无 5xx/异常", not errors, f"-> {errors[:3]}")
    check("撤回期间无关键查询全部完成", results["get_ok"] == 120, f"-> {results}")
    check("并发上传全部成功", results["upload_ok"] == 20, f"-> {results}")
    check("并发撤回成功", results["revoke_ok"] == 1, f"-> {results}")

    st, r = get("conc-3")
    check("并发撤回后依赖制品未命中", r.get("hit") is False, f"-> {r}")
    st, r = get("keep")
    check("无关键仍命中", r.get("hit") is True, f"-> {r}")

    verification_suite()
    restart_roundtrip()

    print()
    if FAILED:
        print(f"{len(FAILED)} 项失败: {FAILED}")
        sys.exit(1)
    print("全部自测通过")


if __name__ == "__main__":
    main()
