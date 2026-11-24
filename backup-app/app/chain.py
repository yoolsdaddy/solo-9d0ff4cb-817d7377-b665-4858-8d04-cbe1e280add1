"""备份链的领域逻辑：继承还原、流式出镜像、中间恢复点清退。

设计要点
--------
1. 每个槽位的“当前值”沿链向后继承：恢复点没有显式记录的槽位，取前一个
   恢复点的值（一直回溯到全备）。
2. 显式清零用 is_zero=1 的标记块表示，与“未写入（继承）”严格区分。
3. 清退 = 把待清退恢复点独有、其后继尚未覆盖的槽位指针，并入后继；
   全程只动指针和暂存表，块内容不复制，不生成临时整盘。
4. 合并分“准备 / 发布”两步。准备只写暂存区，原链可继续还原；发布用
   chain_version 做乐观并发（CAS），同一旧链上只有先发布的一笔生效。
   准备阶段先在 WAL 只读快照里“读版本 + 读链”算方案，再用 IMMEDIATE
   写事务做版本 CAS 登记；若读链后、登记前另一笔已发布，方案不会被贴到
   新链上，而是整笔拒绝（409 请重试）且不留下待发布任务。
5. 恢复点 UUID 与显示编号 seq 终身不变，清退后 seq 出现缺口但不重排。
6. 还原出图也在只读快照里折叠指针，并发发布不会把镜像读成“半新半旧”。
"""
from __future__ import annotations

import hashlib
import sqlite3
from contextlib import contextmanager
from datetime import datetime, timezone
from uuid import uuid4

VERSION_KEY = "chain_version"


class DomainError(Exception):
    """业务错误基类。"""


class NotFoundError(DomainError):
    """资源不存在（404）。"""


class ConflictError(DomainError):
    """状态冲突 / 乐观锁失败（409）。"""


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


# ---------------------------------------------------------------- meta ----
def get_meta(conn: sqlite3.Connection, key: str, default: str | None = None) -> str | None:
    row = conn.execute("SELECT value FROM meta WHERE key = ?", (key,)).fetchone()
    return row["value"] if row else default


def set_meta(conn: sqlite3.Connection, key: str, value: str) -> None:
    conn.execute(
        "INSERT INTO meta(key, value) VALUES(?, ?) "
        "ON CONFLICT(key) DO UPDATE SET value = excluded.value",
        (key, value),
    )


def chain_version(conn: sqlite3.Connection) -> int:
    return int(get_meta(conn, VERSION_KEY, "0"))


def disk_spec(conn: sqlite3.Connection) -> tuple[int, int]:
    """返回 (块大小, 块数量)。"""
    return (
        int(get_meta(conn, "block_size")),
        int(get_meta(conn, "block_count")),
    )


@contextmanager
def read_snapshot(conn: sqlite3.Connection):
    """在 WAL 只读事务里跑一组读，得到同一时刻的一致快照。

    准备清退时要“读链 + 读版本”属于同一份依据：若两者落在不同时刻，
    就会把旧链算出的方案误贴到新版本上（本次要修的竞态）。显式开
    BEGIN 后，SQLite 到第一次读才取快照，之后整个事务读到同一版本。
    还原出图同理：指针折叠与块内容必须来自同一快照，避免并发发布
    把镜像读成“半新半旧”。
    """
    owns = not conn.in_transaction
    if owns:
        conn.execute("BEGIN")
    try:
        yield conn
    finally:
        if owns and conn.in_transaction:
            conn.rollback()


# ------------------------------------------------------------- backups ----
def list_backups(conn: sqlite3.Connection) -> list[sqlite3.Row]:
    return list(conn.execute("SELECT * FROM backups ORDER BY seq"))


def get_backup(conn: sqlite3.Connection, backup_id: str) -> sqlite3.Row:
    row = conn.execute("SELECT * FROM backups WHERE id = ?", (backup_id,)).fetchone()
    if row is None:
        raise NotFoundError(f"恢复点不存在: {backup_id}")
    return row


def list_pointers(conn: sqlite3.Connection, backup_id: str) -> list[sqlite3.Row]:
    return list(
        conn.execute(
            "SELECT block_index, block_hash, is_zero FROM backup_blocks "
            "WHERE backup_id = ? ORDER BY block_index",
            (backup_id,),
        )
    )


def chain_snapshot(conn: sqlite3.Connection) -> dict:
    block_size, block_count = disk_spec(conn)
    backups = []
    for b in list_backups(conn):
        rows = list_pointers(conn, b["id"])
        backups.append(
            {
                "id": b["id"],
                "seq": b["seq"],
                "kind": b["kind"],
                "label": b["label"],
                "created_at": b["created_at"],
                "explicit_blocks": len(rows),
                "zero_blocks": sum(1 for r in rows if r["is_zero"]),
            }
        )
    return {
        "chain_version": chain_version(conn),
        "block_size": block_size,
        "block_count": block_count,
        "backups": backups,
    }


# -------------------------------------------------------------- restore ---
ZERO_HASH = hashlib.sha256(b"ZERO-MARKER-v1").hexdigest()


def _block_content(conn: sqlite3.Connection, block_hash: str) -> bytes:
    row = conn.execute(
        "SELECT content FROM blocks WHERE hash = ?", (block_hash,)
    ).fetchone()
    if row is None:  # pragma: no cover - 数据完整性兜底
        raise DomainError(f"块内容缺失: {block_hash}")
    return row["content"]


def materialize_blocks(conn: sqlite3.Connection, backup_id: str):
    """按块生成还原镜像的生成器（流式响应，不落临时整盘）。

    缺省块沿链向前继承；显式清零块产出全零字节。

    折叠指针与读取块内容都发生在同一个只读快照里：即使生成器通过慢速
    网络边下边算、期间另一笔清退完成发布，本次下载仍完整反映开始下载
    时的那条链，不会出现“前几个块来自旧链、后几个块来自新链”的半新半旧。
    """
    # 由本生成器打开的快照，迭代结束（含异常/客户端断开）时自行释放；
    # 若调用方已处于事务中，则沿用其快照，不抢占事务控制权。
    owns_snapshot = not conn.in_transaction
    if owns_snapshot:
        conn.execute("BEGIN")
    try:
        target = get_backup(conn, backup_id)
        block_size, block_count = disk_spec(conn)
        ordered = [b for b in list_backups(conn) if b["seq"] <= target["seq"]]
        if not ordered:  # pragma: no cover - 目标本身存在时不可能为空
            raise NotFoundError("链为空")

        # 沿链折叠出目标恢复点每个槽位的最终指针
        state: dict[int, tuple[str, int]] = {}
        for b in ordered:
            for r in list_pointers(conn, b["id"]):
                state[r["block_index"]] = (r["block_hash"], r["is_zero"])

        full = ordered[0]
        if full["kind"] != "full":  # pragma: no cover - 种子数据保证
            raise DomainError("链首不是全备")
        full_indices = {r["block_index"] for r in list_pointers(conn, full["id"])}
        missing = [
            i for i in range(block_count) if i not in state and i not in full_indices
        ]
        if missing:
            raise DomainError(f"槽位 {missing[:5]} 无法沿链解析，数据不完整")

        for i in range(block_count):
            pointer = state.get(i)
            if pointer is None:
                # 理论上不会到这里：全备应覆盖全部槽位
                yield b"\x00" * block_size
                continue
            block_hash, is_zero = pointer
            if is_zero:
                yield b"\x00" * block_size
            else:
                yield _block_content(conn, block_hash)
    finally:
        if owns_snapshot and conn.in_transaction:
            conn.rollback()


# -------------------------------------------------------------- eviction --
def list_jobs(conn: sqlite3.Connection) -> list[sqlite3.Row]:
    return list(conn.execute("SELECT * FROM merge_jobs ORDER BY created_at DESC"))


def get_job(conn: sqlite3.Connection, job_id: str) -> sqlite3.Row:
    row = conn.execute("SELECT * FROM merge_jobs WHERE id = ?", (job_id,)).fetchone()
    if row is None:
        raise NotFoundError(f"合并任务不存在: {job_id}")
    return row


def prepare_eviction(conn: sqlite3.Connection, evict_id: str) -> dict:
    """第一步：在暂存区准备合并，原链一行都不改。

    分两段，专门消除“读链 / 登记方案”之间的竞态：

    1. 只读快照段：在同一个 WAL 只读事务里读链、读版本、算方案，
       得到的方案死钉在 ``base_version`` 上。这一阶段不拿写锁，另一笔
       清退照常发布，下载也照常进行。
    2. 登记段：``BEGIN IMMEDIATE`` 拿写锁后先做版本 CAS。若在“开始读链
       之后、登记方案之前”另一笔已发布，版本已变，则整笔拒绝并提示
       重试，**不写入任何 merge_jobs/staged_blocks 行**——不会把旧链方案
       误贴到新链，也不会留下本次的待发布任务。
    """
    # ---- 段 1：一致快照里算方案（不阻塞并发发布/下载）
    with read_snapshot(conn):
        ordered = list_backups(conn)
        by_id = {b["id"]: b for b in ordered}
        if evict_id not in by_id:
            raise NotFoundError(f"恢复点不存在: {evict_id}")

        position = next(i for i, b in enumerate(ordered) if b["id"] == evict_id)
        if position == 0:
            raise ConflictError("全备（链首）不能清退")
        if position == len(ordered) - 1:
            raise ConflictError("最后一个恢复点不能清退，没有后继可以承接块")

        # 版本与链在同一快照内读取：方案到底基于哪条链，由此唯一确定
        base_version = chain_version(conn)

        succ = ordered[position + 1]
        target_rows = list_pointers(conn, evict_id)
        succ_indices = {r["block_index"] for r in list_pointers(conn, succ["id"])}

        # 后继尚未覆盖的槽位才需要并入；后继自己写过的（含再次清零）保持后继语义
        to_merge = [r for r in target_rows if r["block_index"] not in succ_indices]
        plan = [
            (r["block_index"], r["block_hash"], r["is_zero"]) for r in to_merge
        ]
        evict_seq = by_id[evict_id]["seq"]
        succ_id, succ_seq = succ["id"], succ["seq"]

    # ---- 段 2：写锁内版本 CAS 后登记；版本已变则整笔作废且不落任何行
    job_id = uuid4().hex
    conn.execute("BEGIN IMMEDIATE")
    try:
        current_version = chain_version(conn)
        if current_version != base_version:
            conn.rollback()
            raise ConflictError(
                f"链版本已从 {base_version} 变为 {current_version}，"
                "本笔清退在读取旧链期间已有其他清退发布，旧链方案已失效，请重试"
            )

        conn.execute(
            "INSERT INTO merge_jobs(id, evict_id, based_on_version, state, created_at) "
            "VALUES(?, ?, ?, 'ready', ?)",
            (job_id, evict_id, base_version, _now()),
        )
        conn.executemany(
            "INSERT INTO staged_blocks(job_id, block_index, block_hash, is_zero) "
            "VALUES(?, ?, ?, ?)",
            [(job_id, idx, h, z) for idx, h, z in plan],
        )
        conn.commit()
    except ConflictError:
        if conn.in_transaction:
            conn.rollback()
        raise
    except Exception:
        conn.rollback()
        raise

    return {
        "job_id": job_id,
        "evict_id": evict_id,
        "evict_seq": evict_seq,
        "successor_id": succ_id,
        "successor_seq": succ_seq,
        "based_on_version": base_version,
        "merged_blocks": len(plan),
        "state": "ready",
    }


def publish_eviction(conn: sqlite3.Connection, job_id: str) -> dict:
    """第二步：CAS 原子发布。基线版本一变，本笔立即作废并提示重试。"""
    # IMMEDIATE 立刻拿写锁，把两笔并发发布在 SQLite 层串行化
    conn.execute("BEGIN IMMEDIATE")
    try:
        job = get_job(conn, job_id)
        if job["state"] == "published":
            raise ConflictError("该清退任务已发布，请勿重复提交")
        if job["state"] == "stale":
            raise ConflictError("该清退任务所依据的旧链已被其他清退改变，请重试")

        current_version = chain_version(conn)
        if current_version != job["based_on_version"]:
            conn.execute(
                "UPDATE merge_jobs SET state = 'stale' WHERE id = ?", (job_id,)
            )
            conn.commit()
            raise ConflictError(
                f"链版本已从 {job['based_on_version']} 变为 {current_version}，"
                "本笔清退依据的旧链已失效，请重试"
            )

        evict_id = job["evict_id"]
        ordered = list_backups(conn)
        position = next(
            (i for i, b in enumerate(ordered) if b["id"] == evict_id), None
        )
        if position is None or position == 0 or position == len(ordered) - 1:
            conn.execute(
                "UPDATE merge_jobs SET state = 'stale' WHERE id = ?", (job_id,)
            )
            conn.commit()
            raise ConflictError("恢复点位置已变化，无法按原计划清退，请重试")
        succ = ordered[position + 1]

        # 后继原有指针（在删除前读出来）与暂存区槽位合并。
        # 语义上后继更靠后、覆盖力更强：同一槽位若后继自己写过（含再次
        # 清零），一律保留后继的值；只有后继完全没写的槽位才继承被清退点。
        # 正常路径下（版本 CAS 保证链未变）两者槽位本就互斥，这里显式
        # 让后继优先是防御性加固，避免任何陈旧方案覆盖后继语义。
        old_succ = list_pointers(conn, succ["id"])
        staged = list(
            conn.execute(
                "SELECT block_index, block_hash, is_zero FROM staged_blocks "
                "WHERE job_id = ? ORDER BY block_index",
                (job_id,),
            )
        )
        merged = {r["block_index"]: (r["block_hash"], r["is_zero"]) for r in staged}
        for r in old_succ:
            merged[r["block_index"]] = (r["block_hash"], r["is_zero"])

        # 以下改动在同一事务内一次原子提交，外部要么看到旧链、要么看到新链：
        # 1) 后继指针整体替换为“原后继 + 并入槽位”
        conn.execute("DELETE FROM backup_blocks WHERE backup_id = ?", (succ["id"],))
        conn.executemany(
            "INSERT INTO backup_blocks(backup_id, block_index, block_hash, is_zero) "
            "VALUES(?, ?, ?, ?)",
            [
                (succ["id"], idx, h, z)
                for idx, (h, z) in sorted(merged.items())
            ],
        )
        # 2) 删除待清退恢复点的指针与恢复点本身（块内容因哈希共享而保留）
        conn.execute("DELETE FROM backup_blocks WHERE backup_id = ?", (evict_id,))
        conn.execute("DELETE FROM backups WHERE id = ?", (evict_id,))
        # 3) 任务落账、链版本 +1
        conn.execute(
            "UPDATE merge_jobs SET state = 'published', published_at = ? WHERE id = ?",
            (_now(), job_id),
        )
        set_meta(conn, VERSION_KEY, str(current_version + 1))
        conn.commit()
        return {
            "job_id": job_id,
            "evicted_id": evict_id,
            "evicted_seq": ordered[position]["seq"],
            "successor_id": succ["id"],
            "successor_seq": succ["seq"],
            "new_version": current_version + 1,
            "merged_blocks": len(staged),
            "state": "published",
        }
    except ConflictError:
        # 上面已经 commit 的分支会走到这里；未 commit 的分支确保回滚
        if conn.in_transaction:
            conn.rollback()
        raise
    except Exception:
        conn.rollback()
        raise


def recover_pending_jobs(conn: sqlite3.Connection) -> int:
    """进程重启后调用：未发布的准备任务一律标记 stale。

    重启后系统只服务“最后发布的备份链”；半成品合并不自动续作，
    需要用户重新发起清退。
    """
    cur = conn.execute(
        "UPDATE merge_jobs SET state = 'stale' WHERE state = 'ready'"
    )
    conn.commit()
    return cur.rowcount


def abandon_job(conn: sqlite3.Connection, job_id: str) -> dict:
    """放弃一笔待发布的清退任务，清理暂存区，原链不受影响。"""
    job = get_job(conn, job_id)
    if job["state"] != "ready":
        raise ConflictError(f"任务状态为 {job['state']}，不能放弃")
    conn.execute("DELETE FROM staged_blocks WHERE job_id = ?", (job_id,))
    conn.execute("DELETE FROM merge_jobs WHERE id = ?", (job_id,))
    conn.commit()
    return {"job_id": job_id, "state": "abandoned"}
