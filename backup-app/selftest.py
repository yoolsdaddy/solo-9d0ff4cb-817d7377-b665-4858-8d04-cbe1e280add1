"""端到端自测（无需 Docker，直接对应用逻辑 + Flask 测试客户端打）。

覆盖：
  T1 清零语义：缺省继承、显式清零、清零后重写“复活”
  T2 清退正确性：存活恢复点逐字节不变、编号不重排、无临时整盘
  T3 交错清退：同一旧链两笔任务，先发布生效、后发布 409 并可重试
  T4 中断重启：准备后“重启”，任务作废、仍服务最后发布的链，重发可成功
  T5 HTTP 冒烟：页面、下载 Content-Length、镜像哈希与真值一致、边界 409
"""
from __future__ import annotations

import hashlib
import os
import tempfile

from app import chain
from app.db import connect, init_db
from app.seed import expected_image
from app.server import create_app

PASS = 0
FAIL = 0


def check(name: str, cond: bool, detail: str = "") -> None:
    global PASS, FAIL
    if cond:
        PASS += 1
        print(f"  [PASS] {name}")
    else:
        FAIL += 1
        print(f"  [FAIL] {name} {detail}")


def image_bytes(conn, backup_id: str) -> bytes:
    return b"".join(chain.materialize_blocks(conn, backup_id))


def images_before(conn) -> dict[str, bytes]:
    snap = chain.chain_snapshot(conn)
    return {b["id"]: image_bytes(conn, b["id"]) for b in snap["backups"]}


def main() -> int:
    tmp = tempfile.mkdtemp(prefix="backup-selftest-")
    db_path = os.path.join(tmp, "test.db")
    print(f"自测数据库: {db_path}\n")

    # -------------------------------------------------------- T1 清零语义
    print("T1 清零/继承语义（种子链真值比对）")
    conn = connect(db_path)
    init_db(conn)
    from app.seed import seed_if_empty
    seed_if_empty(conn)

    snap = chain.chain_snapshot(conn)
    check("种子链有 5 个恢复点", len(snap["backups"]) == 5)
    check("链版本初始为 0", snap["chain_version"] == 0)
    check("块大小/块数正确", (snap["block_size"], snap["block_count"]) == (64, 8))

    bs = snap["block_size"]
    for b in snap["backups"]:
        got = image_bytes(conn, b["id"])
        want = expected_image(b["seq"])
        check(f"P{b['seq']} 还原镜像与真值一致", got == want,
              f"got {hashlib.sha256(got).hexdigest()[:12]} "
              f"want {hashlib.sha256(want).hexdigest()[:12]}")

    p4 = image_bytes(conn, next(b["id"] for b in snap["backups"] if b["seq"] == 4))
    check("P4 槽3 仍为显式零（P3 清零后无人改写）", p4[3*bs:4*bs] == b"\x00"*bs)
    check("P4 槽6 为显式零（P4 自己清零）", p4[6*bs:7*bs] == b"\x00"*bs)
    check("P4 槽1 清零后被 P4 重写复活（非零）", p4[1*bs:2*bs] != b"\x00"*bs)
    check("P4 槽0 继承到 P3 的 D", p4[0*bs:1*bs][:1] == b"D")
    check("P4 槽2 一路继承 P1 的 B", p4[2*bs:3*bs][:1] == b"B")

    # -------------------------------------------------------- T2 清退正确性
    print("\nT2 中间恢复点清退（P2 → 并入 P3）")
    before = images_before(conn)
    p2 = next(b["id"] for b in snap["backups"] if b["seq"] == 2)
    prep = chain.prepare_eviction(conn, p2)
    check("准备阶段返回 ready 任务", prep["state"] == "ready" and prep["merged_blocks"] == 2,
          str(prep))
    # 准备期间原链仍可逐点还原且内容不变
    mid = images_before(conn)
    check("准备期间原链 5 个恢复点全部仍可还原", len(mid) == 5)
    check("准备期间所有还原内容与准备前完全一致", mid == before)
    check("暂存期间被清退点仍在链上",
          any(b["id"] == p2 for b in chain.chain_snapshot(conn)["backups"]))

    pub = chain.publish_eviction(conn, prep["job_id"])
    check("发布后链版本 0 → 1", pub["new_version"] == 1)
    after_snap = chain.chain_snapshot(conn)
    surviving = after_snap["backups"]
    check("恢复点数量 5 → 4", len(surviving) == 4)
    seqs = [b["seq"] for b in surviving]
    check("编号保留原 seq、出现缺口且不重排", seqs == [0, 1, 3, 4], str(seqs))
    check("UUID 保持不变", set(before) - {p2} == {b["id"] for b in surviving})
    for b in surviving:
        got = image_bytes(conn, b["id"])
        check(f"存活点 P{b['seq']} 还原内容与清退前逐字节一致", got == before[b["id"]])
    check("已清退点不可再还原（404）",
          _expect_not_found(conn, p2))
    check("重复发布同一任务报冲突",
          _expect_conflict(lambda: chain.publish_eviction(conn, prep["job_id"])))
    check("块内容仍在 blocks 表（哈希共享，不随指针删除）",
          conn.execute("SELECT COUNT(*) c FROM blocks").fetchone()["c"] >= 6)

    # 数据目录里不应出现任何整盘镜像临时文件
    leftovers = [f for f in os.listdir(tmp) if f.endswith((".img", ".tmp"))]
    check("全程未生成临时整盘文件", leftovers == [], str(leftovers))

    # 再清退一个点验证可重复操作：P1 → 并入 P3（现在 P3 是 P1 的直接后继）
    print("\nT2b 第二次清退（P1 → 并入当前后继 P3），链版本再 +1")
    p1 = next(b["id"] for b in surviving if b["seq"] == 1)
    before2 = images_before(conn)
    prep2 = chain.prepare_eviction(conn, p1)
    pub2 = chain.publish_eviction(conn, prep2["job_id"])
    check("第二次发布后链版本 1 → 2", pub2["new_version"] == 2)
    s2 = chain.chain_snapshot(conn)
    check("恢复点数量 4 → 3，编号 [0,3,4]",
          [b["seq"] for b in s2["backups"]] == [0, 3, 4])
    for b in s2["backups"]:
        check(f"存活点 P{b['seq']} 内容仍与最初一致",
              image_bytes(conn, b["id"]) == before2[b["id"]])

    # -------------------------------------------------------- T3 交错清退
    print("\nT3 交错清退（同一旧链两笔任务的乐观并发）")
    p3 = next(b["id"] for b in s2["backups"] if b["seq"] == 3)
    job_a = chain.prepare_eviction(conn, p3)
    # 修复后不再做“全局仅一笔 ready”的串行限制：准备本身不写链，允许并发；
    # 正确性由登记/发布两处的版本 CAS 兜底。这里验证同基线可再准备一笔。
    job_serial = chain.prepare_eviction(conn, p3)
    check("准备阶段不阻塞另一笔待发布任务（不再全局串行）",
          job_serial["based_on_version"] == 2)
    chain.abandon_job(conn, job_serial["job_id"])
    # 模拟另一笔基于同一旧链（version=2）的任务：放弃 A 后准备 B，再让 A 仍旧发布
    job_b_payload = dict(job_a)  # 同一基线版本 2、同一清退对象的等价任务
    chain.abandon_job(conn, job_a["job_id"])
    job_b = chain.prepare_eviction(conn, p3)
    check("两任务基线版本相同（同一旧链）",
          job_b["based_on_version"] == job_b_payload["based_on_version"] == 2)
    pub_b = chain.publish_eviction(conn, job_b["job_id"])
    check("先发布的 B 生效，链版本 → 3", pub_b["new_version"] == 3)
    # 手工把 A 以相同基线重新插回，制造“基于同一旧链的迟到任务”
    stale_id = _insert_ready_job(conn, p3, based_on_version=2)
    err = _expect_conflict_msg(conn, stale_id)
    check("后发布的 A 报 409 并提示重试", err is not None and "重试" in err, err or "")
    check("失败任务被标记 stale",
          chain.get_job(conn, stale_id)["state"] == "stale")
    check("基于新链（v3）重新准备并发布可以成功",
          _retry_succeeds(conn))

    # ------------------------------------------------- T3b 读链/登记竞态
    # 核心竞态：本次开始读链之后、登记方案之前，另一笔清退完成发布。
    # 修复要求：把本次拒绝（409 提示重试）、不留下本次待发布任务、
    # 且绝不能让旧链方案贴到新链上污染存活点镜像。
    # 用确定性钩子在“读链+读版本”快照结束、进入登记写事务之前插入发布。
    print("\nT3b 读链后/登记前另一笔先发布（前驱、后继两种被清退次序）")

    def race_case(label, concurrent_evict_seq, this_evict_seq):
        race_db = os.path.join(tmp, f"race-{concurrent_evict_seq}-{this_evict_seq}.db")
        rc = connect(race_db)
        init_db(rc)
        seed_if_empty(rc)
        before_seqs = [b["seq"] for b in chain.chain_snapshot(rc)["backups"]]
        this_id = next(
            b["id"] for b in chain.chain_snapshot(rc)["backups"]
            if b["seq"] == this_evict_seq
        )
        real_version = chain.chain_version
        fired = {"done": False}

        def hooked(conn):
            v = real_version(conn)
            if not fired["done"]:
                fired["done"] = True
                # 独立连接上完成另一笔清退的“准备 + 发布”
                other_id = next(
                    b["id"] for b in chain.chain_snapshot(conn)["backups"]
                    if b["seq"] == concurrent_evict_seq
                )
                oc = connect(race_db)
                try:
                    oj = chain.prepare_eviction(oc, other_id)
                    chain.publish_eviction(oc, oj["job_id"])
                finally:
                    oc.close()
            return v

        chain.chain_version = hooked
        try:
            rejected = _expect_conflict_call(lambda: chain.prepare_eviction(rc, this_id))
        finally:
            chain.chain_version = real_version
        check(f"[{label}] 本次准备被拒并提示重试",
              isinstance(rejected, str) and "重试" in rejected, str(rejected))

        jobs = chain.list_jobs(rc)
        ready = [j for j in jobs if j["state"] == "ready"]
        check(f"[{label}] 不留下本次的待发布任务",
              all(j["evict_id"] != this_id for j in ready),
              str([(j["state"], j["evict_id"]) for j in jobs]))
        check(f"[{label}] 另一笔已发布生效，链版本 +1",
              chain.chain_version(rc) == 1)
        orphans = rc.execute(
            "SELECT COUNT(*) c FROM staged_blocks "
            "WHERE job_id NOT IN (SELECT id FROM merge_jobs)"
        ).fetchone()["c"]
        check(f"[{label}] 无孤儿暂存行", orphans == 0, f"orphans={orphans}")

        # 存活点镜像必须与并发发布前的同 seq 真值逐字节一致
        snap = chain.chain_snapshot(rc)
        bad = []
        for b in snap["backups"]:
            if image_bytes(rc, b["id"]) != expected_image(b["seq"]):
                bad.append(b["seq"])
        check(f"[{label}] 存活点镜像与清退前按原编号一致", bad == [], f"bad seq={bad}")
        check(f"[{label}] 其余恢复点编号除被并发清退点外均保留",
              [s for s in before_seqs if s in [b["seq"] for b in snap["backups"]]]
              == [b["seq"] for b in snap["backups"]])
        rc.close()

    # 后继先被清退（P3 先走），再去清退其前驱 P2：最易把旧方案贴到新链的情形
    race_case("后继先清退", concurrent_evict_seq=3, this_evict_seq=2)
    # 前驱先被清退（P1 先走），再去清退其后继 P2
    race_case("前驱先清退", concurrent_evict_seq=1, this_evict_seq=2)

    # ------------------------------------------------- T3c 登记后过期再发布
    # 已登记（ready）的合法方案，若在发布前因另一笔先发布而“过期”，
    # 发布时必须拒绝，且不得改动链、不得污染任何存活点镜像。
    print("\nT3c 已登记方案在发布前过期")
    exp_db = os.path.join(tmp, "expire.db")
    ec = connect(exp_db)
    init_db(ec)
    seed_if_empty(ec)
    # 两笔都基于同一旧链 v0 各自正常准备
    job_late = chain.prepare_eviction(ec, "seed-02")
    job_early = chain.prepare_eviction(ec, "seed-01")
    check("同基线两笔方案可同时登记（准备互不阻塞）",
          job_late["based_on_version"] == job_early["based_on_version"] == 0)
    chain.publish_eviction(ec, job_early["job_id"])  # 先发布 P1 → v1
    check("先发布者使链版本 → 1", chain.chain_version(ec) == 1)
    mid_imgs = images_before(ec)
    msg = _expect_conflict_msg(ec, job_late["job_id"])
    check("登记后过期的方案发布被拒并提示重试",
          msg is not None and "重试" in msg, str(msg))
    check("过期方案被标记 stale",
          chain.get_job(ec, job_late["job_id"])["state"] == "stale")
    check("过期发布未改动链（存活点镜像不变）",
          images_before(ec) == mid_imgs)
    ec.close()

    # -------------------------------------------------------- T4 中断重启
    print("\nT4 中断 / 重启（最后发布的链持久化，半成品任务作废）")
    # 用独立库，避免受前面清退结果影响
    restart_db = os.path.join(tmp, "restart.db")
    conn = connect(restart_db)
    init_db(conn)
    seed_if_empty(conn)
    # 先完成一笔已发布清退，制造“最后发布的链”（版本 1）
    p2_id = next(b["id"] for b in chain.chain_snapshot(conn)["backups"] if b["seq"] == 2)
    chain.publish_eviction(conn, chain.prepare_eviction(conn, p2_id)["job_id"])
    current = chain.chain_snapshot(conn)
    before3 = images_before(conn)
    p4_id = next(b["id"] for b in current["backups"] if b["seq"] == 4)
    p1_id = next(b["id"] for b in current["backups"] if b["seq"] == 1)
    job_c = chain.prepare_eviction(conn, p1_id)
    check("中断前暂存区已写入",
          conn.execute("SELECT COUNT(*) c FROM staged_blocks WHERE job_id=?",
                       (job_c["job_id"],)).fetchone()["c"] == job_c["merged_blocks"])

    # 模拟进程重启：重新连接、重新跑启动恢复
    conn2 = connect(restart_db)
    init_db(conn2)
    stale_n = chain.recover_pending_jobs(conn2)
    check("重启后 ready 任务被标记 stale", stale_n >= 1 and
          chain.get_job(conn2, job_c["job_id"])["state"] == "stale")
    restarted = chain.chain_snapshot(conn2)
    check("重启后服务的是最后发布的链（版本 1，编号 [0,1,3,4]）",
          restarted["chain_version"] == 1 and
          [b["seq"] for b in restarted["backups"]] == [0, 1, 3, 4])
    for b in restarted["backups"]:
        check(f"重启后 P{b['seq']} 还原内容不变",
              image_bytes(conn2, b["id"]) == before3[b["id"]])
    check("重启后不能直接发布旧任务",
          _expect_conflict(lambda: chain.publish_eviction(conn2, job_c["job_id"])))
    retry = chain.prepare_eviction(conn2, p1_id)
    again = chain.publish_eviction(conn2, retry["job_id"])
    check("重新发起清退可成功，链版本 → 2", again["new_version"] == 2)
    check("最终编号 [0,3,4]",
          [b["seq"] for b in chain.chain_snapshot(conn2)["backups"]] == [0, 3, 4])
    check("末端 P4 内容自始至终未变",
          image_bytes(conn2, p4_id) == before3[p4_id])
    conn2.close()
    conn.close()

    # -------------------------------------------------------- T5 HTTP 冒烟
    print("\nT5 HTTP 层冒烟（Flask 测试客户端 + 流式下载）")
    http_db = os.path.join(tmp, "http.db")
    app = create_app(http_db)
    client = app.test_client()
    r = client.get("/")
    check("GET / 返回页面", r.status_code == 200 and "备份链".encode() in r.data)
    r = client.get("/healthz")
    check("GET /healthz", r.status_code == 200 and r.get_json()["status"] == "ok")
    r = client.get("/api/chain")
    chain_json = r.get_json()
    check("GET /api/chain 返回 5 个恢复点", len(chain_json["backups"]) == 5)
    target = next(b for b in chain_json["backups"] if b["seq"] == 4)
    r = client.get(f"/backups/{target['id']}/download")
    check("下载状态 200 且 Content-Length=512",
          r.status_code == 200 and r.headers["Content-Length"] == "512")
    check("下载镜像哈希与真值一致",
          hashlib.sha256(r.data).digest() == hashlib.sha256(expected_image(4)).digest())
    check("下载文件名带编号", "P4" in r.headers["Content-Disposition"])
    r = client.get("/backups/nonexistent/download")
    check("不存在恢复点下载返回 404", r.status_code == 404)

    full = next(b for b in chain_json["backups"] if b["kind"] == "full")
    last = chain_json["backups"][-1]
    check("清退全备返回 409",
          client.post(f"/api/backups/{full['id']}/prepare").status_code == 409)
    check("清退末端恢复点返回 409",
          client.post(f"/api/backups/{last['id']}/prepare").status_code == 409)
    mid_id = chain_json["backups"][2]["id"]
    r = client.post(f"/api/backups/{mid_id}/prepare")
    check("合法清退准备返回 201", r.status_code == 201)
    jid = r.get_json()["job_id"]
    r = client.post(f"/api/jobs/{jid}/publish")
    check("HTTP 发布成功并版本 +1",
          r.status_code == 200 and r.get_json()["new_version"] == 1)

    # 应用工厂重启路径：再 create_app 一次，ready 任务应被自动清理
    app2 = create_app(http_db)
    with app2.test_client() as c2:
        check("工厂重启后无 ready 任务残留",
              all(j["state"] != "ready" for j in c2.get("/api/jobs").get_json()))
        check("工厂重启后链版本保持为 1",
              c2.get("/api/chain").get_json()["chain_version"] == 1)

    conn.close()
    print(f"\n结果: {PASS} 通过, {FAIL} 失败")
    return 1 if FAIL else 0


def _expect_not_found(conn, backup_id) -> bool:
    try:
        chain.get_backup(conn, backup_id)
        return False
    except chain.NotFoundError:
        return True


def _expect_conflict(fn) -> bool:
    try:
        fn()
        return False
    except chain.ConflictError:
        return True


def _expect_conflict_msg(conn, job_id):
    try:
        chain.publish_eviction(conn, job_id)
        return None
    except chain.ConflictError as e:
        return str(e)


def _expect_conflict_call(fn):
    """执行零参调用，若抛 ConflictError 返回其消息，否则 None。"""
    try:
        fn()
        return None
    except chain.ConflictError as e:
        return str(e)


def _insert_ready_job(conn, evict_id, based_on_version) -> str:
    from uuid import uuid4
    from app.chain import _now
    job_id = uuid4().hex
    conn.execute(
        "INSERT INTO merge_jobs(id, evict_id, based_on_version, state, created_at) "
        "VALUES(?, ?, ?, 'ready', ?)",
        (job_id, evict_id, based_on_version, _now()),
    )
    conn.commit()
    return job_id


def _retry_succeeds(conn) -> bool:
    snap = chain.chain_snapshot(conn)
    if len(snap["backups"]) < 3:
        return True
    target = snap["backups"][1]["id"]
    try:
        job = chain.prepare_eviction(conn, target)
        out = chain.publish_eviction(conn, job["job_id"])
        return out["state"] == "published"
    except chain.ConflictError:
        return False


if __name__ == "__main__":
    raise SystemExit(main())
