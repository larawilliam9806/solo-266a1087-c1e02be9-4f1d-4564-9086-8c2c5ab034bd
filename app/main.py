"""CI 构建缓存 API + 双流水线构建核验 API.

数据模型:
  artifacts      一件制品: 编号、缓存键、内容、是否有效
  artifact_deps  制品实际用到的依赖制品编号 (artifact_id 依赖 dep_id)
  verifications  一轮核验: 核验编号、缓存键、依赖集合、两方报送与轮次状态

普通缓存:
  撤回制品 X 时, 用递归 CTE 找出所有直接或间接依赖 X 的制品, 同事务一并置为无效.
  上传时若引用的依赖已失效(或不存在), 拒绝入库并返回 409 与失效编号.

双流水线核验 (PUT /verifications/{id}):
  核验编号由报送方指定, 一份带 content_b64 (交制品内容), 另一份带 sha256
  (报重建所得摘要), 两份都必须带相同的 cache_key 与 dependencies.
  只到一份 -> 202 pending, 状态落库, 服务重启后可继续报送或重报.
  两方缓存键或依赖集合不一致 -> 409 拒收后到的报送, 轮次原样保留.
  同一方重报原数据 -> 原样返回本轮状态; 改报不同数据 -> 409 拒收.
  两份齐了在同一写事务里: 先查发布时依赖是否仍有效, 再比对 SHA-256:
    依赖失效 -> failed(dependencies_invalid); 摘要不符 -> failed(digest_mismatch);
    都通过才向 artifacts 写入共享缓存并返回制品编号 (published).
  发布后任何重报(并发亦然)都返回同一个制品编号, 不会二次发布.

并发:
  SQLite WAL 模式: 读不阻塞写, 写不阻塞读, 撤回期间无关缓存键的查询照常完成.
  上传/撤回/核验写入都用 BEGIN IMMEDIATE 包住"检查 + 写入", 同一时刻只有一个
  写事务, 不存在"检查时依赖有效、入库后依赖已被撤回"的窗口.
  SHA-256 在开启事务之前算好, 哈希期间普通上传和撤回照常提交, 不被长计算阻塞.
"""

import base64
import binascii
import hashlib
import json
import os
import re
import sqlite3
from contextlib import asynccontextmanager
from typing import List, Optional

from fastapi import FastAPI, HTTPException, Response
from pydantic import BaseModel, Field

DB_PATH = os.environ.get("CACHE_DB_PATH", "/data/cache.db")

VID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")
HEX64_RE = re.compile(r"^[0-9a-f]{64}$")

SCHEMA = """
CREATE TABLE IF NOT EXISTS artifacts (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    cache_key  TEXT    NOT NULL,
    content    BLOB    NOT NULL,
    valid      INTEGER NOT NULL DEFAULT 1,
    created_at TEXT    NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now'))
);
-- 按键取缓存只走该索引, 无需扫描无关制品
CREATE INDEX IF NOT EXISTS idx_artifacts_key_valid_id
    ON artifacts (cache_key, valid, id DESC);

CREATE TABLE IF NOT EXISTS artifact_deps (
    artifact_id INTEGER NOT NULL REFERENCES artifacts (id),
    dep_id      INTEGER NOT NULL,
    PRIMARY KEY (artifact_id, dep_id)
);
-- 撤回时按"谁依赖了我"反查
CREATE INDEX IF NOT EXISTS idx_deps_dep_id ON artifact_deps (dep_id);

CREATE TABLE IF NOT EXISTS verifications (
    verification_id TEXT    PRIMARY KEY,
    cache_key       TEXT    NOT NULL,
    dependencies    TEXT    NOT NULL,              -- 规范化后的 JSON 整数数组
    content         BLOB,                          -- 内容方报送的制品内容
    content_sha256  TEXT,                          -- 服务端对 content 算的摘要
    rebuilt_sha256  TEXT,                          -- 摘要方报送的重建摘要
    content_party   TEXT,
    digest_party    TEXT,
    status          TEXT    NOT NULL,              -- pending | published | failed
    fail_reason     TEXT,
    fail_detail     TEXT,                          -- JSON
    artifact_id     INTEGER,
    created_at      TEXT    NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')),
    updated_at      TEXT    NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now'))
);
"""


def connect() -> sqlite3.Connection:
    conn = sqlite3.connect(DB_PATH, timeout=30, isolation_level=None)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA busy_timeout=30000")
    conn.execute("PRAGMA foreign_keys=ON")
    return conn


@asynccontextmanager
async def lifespan(_: FastAPI):
    os.makedirs(os.path.dirname(DB_PATH) or ".", exist_ok=True)
    conn = connect()
    try:
        conn.executescript(SCHEMA)
    finally:
        conn.close()
    yield


app = FastAPI(title="CI Build Cache + Verification API", lifespan=lifespan)


# --------------------------------------------------------------------------- #
# 普通缓存
# --------------------------------------------------------------------------- #
class UploadRequest(BaseModel):
    cache_key: str = Field(min_length=1)
    content_b64: str  # 制品内容, base64 编码
    dependencies: List[int] = []  # 实际用到的依赖制品编号


class UploadResponse(BaseModel):
    id: int
    cache_key: str
    dependencies: List[int]


def normalize_deps(deps: List[int]) -> List[int]:
    return sorted(set(int(d) for d in deps))


def check_dependencies(conn: sqlite3.Connection, deps: List[int]):
    """返回 (unknown, invalid): 不存在的编号与已失效的编号."""
    unknown, invalid = [], []
    for dep in deps:
        row = conn.execute(
            "SELECT valid FROM artifacts WHERE id = ?", (dep,)
        ).fetchone()
        if row is None:
            unknown.append(dep)
        elif row["valid"] == 0:
            invalid.append(dep)
    return unknown, invalid


@app.post("/artifacts", response_model=UploadResponse, status_code=201)
def upload_artifact(req: UploadRequest):
    """流水线上传缓存: 键 + 内容 + 实际用到的依赖制品编号, 返回新编号."""
    try:
        content = base64.b64decode(req.content_b64, validate=True)
    except (binascii.Error, ValueError):
        raise HTTPException(422, "content_b64 is not valid base64")

    deps = normalize_deps(req.dependencies)
    conn = connect()
    try:
        conn.execute("BEGIN IMMEDIATE")
        unknown, invalid = check_dependencies(conn, deps)
        if unknown or invalid:
            conn.execute("ROLLBACK")
            raise HTTPException(
                status_code=409,
                detail={
                    "error": "dependencies_unusable",
                    "invalid_dependencies": invalid,
                    "unknown_dependencies": unknown,
                },
            )
        cur = conn.execute(
            "INSERT INTO artifacts (cache_key, content, valid) VALUES (?, ?, 1)",
            (req.cache_key, content),
        )
        artifact_id = cur.lastrowid
        conn.executemany(
            "INSERT INTO artifact_deps (artifact_id, dep_id) VALUES (?, ?)",
            [(artifact_id, d) for d in deps],
        )
        conn.execute("COMMIT")
        return UploadResponse(id=artifact_id, cache_key=req.cache_key, dependencies=deps)
    except HTTPException:
        raise
    except Exception:
        if conn.in_transaction:
            conn.execute("ROLLBACK")
        raise
    finally:
        conn.close()


@app.post("/artifacts/{artifact_id}/revoke")
def revoke_artifact(artifact_id: int):
    """按编号撤回制品: 它和直接或间接依赖它的制品一并失效."""
    conn = connect()
    try:
        conn.execute("BEGIN IMMEDIATE")
        row = conn.execute(
            "SELECT valid FROM artifacts WHERE id = ?", (artifact_id,)
        ).fetchone()
        if row is None:
            conn.execute("ROLLBACK")
            raise HTTPException(404, f"artifact {artifact_id} not found")
        conn.execute(
            """
            WITH RECURSIVE doomed(id) AS (
                SELECT ?
                UNION
                SELECT d.artifact_id
                FROM artifact_deps d
                JOIN doomed x ON d.dep_id = x.id
            )
            UPDATE artifacts SET valid = 0
            WHERE valid = 1 AND id IN (SELECT id FROM doomed)
            """,
            (artifact_id,),
        )
        # CTE 前缀的 UPDATE 在 sqlite3 里 rowcount 不可靠, 用 changes() 取实际失效数
        invalidated = conn.execute("SELECT changes()").fetchone()[0]
        conn.execute("COMMIT")
        return {"revoked": artifact_id, "invalidated": invalidated}
    except HTTPException:
        raise
    except Exception:
        if conn.in_transaction:
            conn.execute("ROLLBACK")
        raise
    finally:
        conn.close()


@app.get("/cache/{cache_key:path}")
def get_cache(cache_key: str):
    """按键取缓存: 返回最新可用制品的编号和内容; 没有则未命中, 供流水线重建."""
    conn = connect()
    try:
        row = conn.execute(
            "SELECT id, content FROM artifacts "
            "WHERE cache_key = ? AND valid = 1 ORDER BY id DESC LIMIT 1",
            (cache_key,),
        ).fetchone()
    finally:
        conn.close()
    if row is None:
        return {"hit": False, "cache_key": cache_key}
    return {
        "hit": True,
        "cache_key": cache_key,
        "artifact_id": row["id"],
        "content_b64": base64.b64encode(row["content"]).decode("ascii"),
    }


# --------------------------------------------------------------------------- #
# 双流水线构建核验
# --------------------------------------------------------------------------- #
class VerificationSubmission(BaseModel):
    cache_key: str = Field(min_length=1)
    dependencies: List[int] = []  # 发布时实际用到的依赖制品编号
    # 两方报送二选一: 内容方给 content_b64, 摘要方给 sha256
    content_b64: Optional[str] = None
    sha256: Optional[str] = None
    party: Optional[str] = None  # 报送方标签, 仅用于可观测, 角色由载荷决定


class VerificationResult(BaseModel):
    verification_id: str
    status: str  # pending | published | failed
    cache_key: str
    dependencies: List[int]
    content_received: bool
    digest_received: bool
    artifact_id: Optional[int] = None
    reason: Optional[str] = None
    fail_detail: Optional[dict] = None


def row_to_result(row: sqlite3.Row) -> VerificationResult:
    return VerificationResult(
        verification_id=row["verification_id"],
        status=row["status"],
        cache_key=row["cache_key"],
        dependencies=json.loads(row["dependencies"]),
        content_received=row["content"] is not None,
        digest_received=row["rebuilt_sha256"] is not None,
        artifact_id=row["artifact_id"],
        reason=row["fail_reason"],
        fail_detail=json.loads(row["fail_detail"]) if row["fail_detail"] else None,
    )


def fail_round(conn, verification_id: str, reason: str, detail: dict) -> None:
    """把轮次置为 failed 并记录原因, 不写 artifacts 缓存."""
    conn.execute(
        "UPDATE verifications SET status = 'failed', fail_reason = ?, fail_detail = ?, "
        "updated_at = strftime('%Y-%m-%dT%H:%M:%fZ', 'now') "
        "WHERE verification_id = ?",
        (reason, json.dumps(detail), verification_id),
    )


def publish_artifact(conn, verification_id: str, cache_key: str,
                     content: bytes, deps: List[int]) -> int:
    """核验通过: 写入共享缓存并把轮次标记为 published, 返回制品编号."""
    cur = conn.execute(
        "INSERT INTO artifacts (cache_key, content, valid) VALUES (?, ?, 1)",
        (cache_key, content),
    )
    artifact_id = cur.lastrowid
    conn.executemany(
        "INSERT INTO artifact_deps (artifact_id, dep_id) VALUES (?, ?)",
        [(artifact_id, d) for d in deps],
    )
    conn.execute(
        "UPDATE verifications SET status = 'published', artifact_id = ?, "
        "updated_at = strftime('%Y-%m-%dT%H:%M:%fZ', 'now') "
        "WHERE verification_id = ?",
        (artifact_id, verification_id),
    )
    return artifact_id


@app.put("/verifications/{verification_id}", response_model=VerificationResult)
def submit_verification(verification_id: str, req: VerificationSubmission,
                        response: Response):
    """按核验编号接收两方报送, 完成双流水线独立构建的核验."""
    if not VID_RE.fullmatch(verification_id):
        raise HTTPException(
            400, "verification_id must be 1-128 chars of [A-Za-z0-9._-], "
                 "starting with a letter or digit"
        )
    has_content = req.content_b64 is not None
    has_digest = req.sha256 is not None
    if has_content == has_digest:
        raise HTTPException(
            422, "exactly one of content_b64 (content side) or "
                 "sha256 (digest side) is required"
        )

    deps = normalize_deps(req.dependencies)
    deps_json = json.dumps(deps)

    # 摘要在事务外计算: 哈希期间普通上传/撤回不受阻塞
    if has_content:
        try:
            content = base64.b64decode(req.content_b64, validate=True)
        except (binascii.Error, ValueError):
            raise HTTPException(422, "content_b64 is not valid base64")
        content_hash = hashlib.sha256(content).hexdigest()
    else:
        rebuilt_hash = req.sha256.strip().lower()
        if not HEX64_RE.fullmatch(rebuilt_hash):
            raise HTTPException(422, "sha256 must be 64 lowercase/uppercase hex chars")

    conn = connect()
    try:
        conn.execute("BEGIN IMMEDIATE")
        row = conn.execute(
            "SELECT * FROM verifications WHERE verification_id = ?",
            (verification_id,),
        ).fetchone()

        # ---- 第一份报送: 建轮次, 待核验 ----
        if row is None:
            if has_content:
                conn.execute(
                    "INSERT INTO verifications (verification_id, cache_key, dependencies, "
                    "content, content_sha256, rebuilt_sha256, content_party, digest_party, "
                    "status) VALUES (?, ?, ?, ?, ?, NULL, ?, NULL, 'pending')",
                    (verification_id, req.cache_key, deps_json, content,
                     content_hash, req.party),
                )
            else:
                conn.execute(
                    "INSERT INTO verifications (verification_id, cache_key, dependencies, "
                    "content, content_sha256, rebuilt_sha256, content_party, digest_party, "
                    "status) VALUES (?, ?, ?, NULL, NULL, ?, NULL, ?, 'pending')",
                    (verification_id, req.cache_key, deps_json,
                     rebuilt_hash, req.party),
                )
            conn.execute("COMMIT")
            response.status_code = 202
            row = conn.execute(
                "SELECT * FROM verifications WHERE verification_id = ?",
                (verification_id,),
            ).fetchone()
            return row_to_result(row)

        # ---- 轮次已存在: 缓存键与依赖集合必须与首轮一致 ----
        if row["cache_key"] != req.cache_key or row["dependencies"] != deps_json:
            conn.execute("ROLLBACK")
            raise HTTPException(
                status_code=409,
                detail={
                    "error": "verification_context_mismatch",
                    "message": "cache_key or dependencies differ from the original "
                               "submission under this verification_id; late report rejected",
                    "expected": {
                        "cache_key": row["cache_key"],
                        "dependencies": json.loads(row["dependencies"]),
                    },
                    "received": {"cache_key": req.cache_key, "dependencies": deps},
                },
            )

        if has_content:
            # ---- 内容方报送 ----
            if row["content"] is not None:
                # 同一方重报: 数据必须原样, 然后返回本轮既有状态
                if row["content_sha256"] != content_hash:
                    conn.execute("ROLLBACK")
                    raise HTTPException(
                        status_code=409,
                        detail={
                            "error": "submission_payload_changed",
                            "role": "content",
                            "message": "content side already submitted under this "
                                       "verification_id; re-submission must be identical",
                        },
                    )
                conn.execute("ROLLBACK")
                response.status_code = 202 if row["status"] == "pending" else 200
                return row_to_result(row)

            # 摘要方已报, 本份补齐: 落库内容后完成核验
            conn.execute(
                "UPDATE verifications SET content = ?, content_sha256 = ?, "
                "content_party = COALESCE(content_party, ?), "
                "updated_at = strftime('%Y-%m-%dT%H:%M:%fZ', 'now') "
                "WHERE verification_id = ?",
                (content, content_hash, req.party, verification_id),
            )
            unknown, invalid = check_dependencies(conn, deps)
            if unknown or invalid:
                fail_round(conn, verification_id, "dependencies_invalid", {
                    "invalid_dependencies": invalid,
                    "unknown_dependencies": unknown,
                })
                conn.execute("COMMIT")
                response.status_code = 200
                row = conn.execute(
                    "SELECT * FROM verifications WHERE verification_id = ?",
                    (verification_id,),
                ).fetchone()
                return row_to_result(row)
            if content_hash != row["rebuilt_sha256"]:
                fail_round(conn, verification_id, "digest_mismatch", {
                    "content_sha256": content_hash,
                    "rebuilt_sha256": row["rebuilt_sha256"],
                })
                conn.execute("COMMIT")
                response.status_code = 200
                row = conn.execute(
                    "SELECT * FROM verifications WHERE verification_id = ?",
                    (verification_id,),
                ).fetchone()
                return row_to_result(row)

            publish_artifact(conn, verification_id, req.cache_key, content, deps)
            conn.execute("COMMIT")
            response.status_code = 200
            row = conn.execute(
                "SELECT * FROM verifications WHERE verification_id = ?",
                (verification_id,),
            ).fetchone()
            return row_to_result(row)

        # ---- 摘要方报送 ----
        if row["rebuilt_sha256"] is not None:
            # 同一方重报: 摘要必须原样
            if row["rebuilt_sha256"] != rebuilt_hash:
                conn.execute("ROLLBACK")
                raise HTTPException(
                    status_code=409,
                    detail={
                        "error": "submission_payload_changed",
                        "role": "digest",
                        "message": "digest side already submitted under this "
                                   "verification_id; re-submission must be identical",
                    },
                )
            conn.execute("ROLLBACK")
            response.status_code = 202 if row["status"] == "pending" else 200
            return row_to_result(row)

        # 内容方已报, 本份补齐: 落库重建摘要后完成核验
        conn.execute(
            "UPDATE verifications SET rebuilt_sha256 = ?, "
            "digest_party = COALESCE(digest_party, ?), "
            "updated_at = strftime('%Y-%m-%dT%H:%M:%fZ', 'now') "
            "WHERE verification_id = ?",
            (rebuilt_hash, req.party, verification_id),
        )
        unknown, invalid = check_dependencies(conn, deps)
        if unknown or invalid:
            fail_round(conn, verification_id, "dependencies_invalid", {
                "invalid_dependencies": invalid,
                "unknown_dependencies": unknown,
            })
            conn.execute("COMMIT")
            response.status_code = 200
            row = conn.execute(
                "SELECT * FROM verifications WHERE verification_id = ?",
                (verification_id,),
            ).fetchone()
            return row_to_result(row)
        if row["content_sha256"] != rebuilt_hash:
            fail_round(conn, verification_id, "digest_mismatch", {
                "content_sha256": row["content_sha256"],
                "rebuilt_sha256": rebuilt_hash,
            })
            conn.execute("COMMIT")
            response.status_code = 200
            row = conn.execute(
                "SELECT * FROM verifications WHERE verification_id = ?",
                (verification_id,),
            ).fetchone()
            return row_to_result(row)

        content = row["content"]
        publish_artifact(conn, verification_id, req.cache_key, content, deps)
        conn.execute("COMMIT")
        response.status_code = 200
        row = conn.execute(
            "SELECT * FROM verifications WHERE verification_id = ?",
            (verification_id,),
        ).fetchone()
        return row_to_result(row)
    except HTTPException:
        raise
    except Exception:
        if conn.in_transaction:
            conn.execute("ROLLBACK")
        raise
    finally:
        conn.close()


@app.get("/verifications/{verification_id}", response_model=VerificationResult)
def get_verification(verification_id: str):
    """查核验轮次状态; 重启后报送方据此决定继续报送还是重报."""
    if not VID_RE.fullmatch(verification_id):
        raise HTTPException(400, "invalid verification_id")
    conn = connect()
    try:
        row = conn.execute(
            "SELECT * FROM verifications WHERE verification_id = ?",
            (verification_id,),
        ).fetchone()
    finally:
        conn.close()
    if row is None:
        raise HTTPException(404, f"verification {verification_id} not found")
    return row_to_result(row)


@app.get("/healthz")
def healthz():
    return {"status": "ok"}
