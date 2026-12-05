"""端到端 API 测试：乱序补交、跨批缺行、去重、更正、改组、增量重算、快照。"""

import concurrent.futures

from conftest import traceback_lines


def _post_batch(client, batch_id, mapping):
    return client.post(
        "/logs/batches",
        json={
            "batch_id": batch_id,
            "lines": [
                {"run_id": run, "line_no": no, "content": text}
                for (run, no), text in mapping.items()
            ],
        },
    )


def _group_index(snap):
    return {
        (g["exception_type"], g["last_file"], g["last_line"]): g
        for g in snap["groups"]
    }


def test_full_stack_grouping_and_dedup(client):
    """同组堆栈计数累加；同次启动同一起始行重复提交只记一次。"""
    lines_a = traceback_lines(1, "ValueError", "boom-a", "/srv/a.py", 42)
    lines_b = traceback_lines(1, "ValueError", "boom-b", "/srv/b.py", 42)
    # run-2 起始行也是 1，与 run-1 是不同启动，应各自保留
    lines_c = traceback_lines(1, "ValueError", "boom-a", "/srv/a.py", 42)

    mapping = {}
    for no, text in lines_a.items():
        mapping[("run-1", no)] = text
    for no, text in lines_b.items():
        mapping[("run-2", no)] = text
    for no, text in lines_c.items():
        mapping[("run-3", no)] = text

    resp = _post_batch(client, "b1", mapping)
    assert resp.status_code == 200
    assert resp.json()["inserted"] == 12

    # 同次启动同一起始行原样补交：unchanged，不产生第二条堆栈
    resp = _post_batch(
        client,
        "b1-dup",
        {("run-1", no): text for no, text in lines_a.items()},
    )
    body = resp.json()
    assert body["unchanged"] == 4 and body["inserted"] == 0

    snap = client.get("/snapshot").json()
    assert snap["snapshot"]["recalculated_runs"] == ["run-1", "run-2", "run-3"]
    groups = _group_index(snap)
    key = ("ValueError", "/srv/a.py", 42)
    assert groups[key]["stack_count"] == 2
    assert {s["run_id"] for s in groups[key]["stacks"]} == {"run-1", "run-3"}
    assert groups[("ValueError", "/srv/b.py", 42)]["stack_count"] == 1
    assert snap["snapshot"]["total_stacks"] == 3
    assert snap["snapshot"]["total_pending"] == 0

    # 再次查询：没有任何变动，不重算
    snap2 = client.get("/snapshot").json()
    assert snap2["snapshot"]["recalculated_runs"] == []
    assert snap2["snapshot"]["snapshot_seq"] == snap["snapshot"]["snapshot_seq"]


def test_out_of_order_and_cross_batch_gap(client):
    """乱序 + 跨批缺行：先待补，补齐后自动成组。"""
    lines = traceback_lines(1, "KeyError", "'x'", "/srv/c.py", 7)

    # 第一批只给头(1)、帧(2)、末行(4)，缺第 3 行
    first = {
        ("run-9", 1): lines[1],
        ("run-9", 2): lines[2],
        ("run-9", 4): lines[4],
    }
    assert _post_batch(client, "batch-1", first).json()["inserted"] == 3

    snap = client.get("/snapshot").json()
    assert snap["snapshot"]["total_stacks"] == 0
    assert len(snap["pending"]) == 1
    item = snap["pending"][0]
    assert item["run_id"] == "run-9"
    assert item["missing_lines"] == [3]
    assert item["awaiting_terminal"] is False
    assert item["reason"] == "missing_lines"
    assert item["frames"][0]["file"] == "/srv/c.py"

    # 第二批补齐缺行（跨批补交）
    resp = _post_batch(client, "batch-2", {("run-9", 3): lines[3]})
    assert resp.json()["inserted"] == 1
    snap = client.get("/snapshot").json()
    assert snap["snapshot"]["recalculated_runs"] == ["run-9"]
    assert snap["snapshot"]["total_pending"] == 0
    groups = _group_index(snap)
    assert groups[("KeyError", "/srv/c.py", 7)]["stack_count"] == 1


def test_awaiting_terminal_then_complete(client):
    """只有头和帧、缺异常末行时列为等末行待补。"""
    lines = traceback_lines(5, "RuntimeError", "stop", "/srv/d.py", 9)
    _post_batch(
        client,
        "b",
        {
            ("run-x", 5): lines[5],
            ("run-x", 6): lines[6],
            ("run-x", 7): lines[7],
        },
    )
    snap = client.get("/snapshot").json()
    assert len(snap["pending"]) == 1
    assert snap["pending"][0]["awaiting_terminal"] is True
    assert snap["pending"][0]["reason"] == "awaiting_terminal"
    assert snap["pending"][0]["start_line"] == 5

    _post_batch(client, "b2", {("run-x", 8): lines[8]})
    snap = client.get("/snapshot").json()
    assert snap["snapshot"]["total_pending"] == 0
    assert _group_index(snap)[("RuntimeError", "/srv/d.py", 9)]["stack_count"] == 1


def test_correction_breaks_stack_then_fixes(client):
    """更正让堆栈不完整：原组计数下降、待补出现；再更正恢复。"""
    lines = traceback_lines(1, "TypeError", "bad", "/srv/e.py", 11)
    _post_batch(
        client, "b", {("run-k", no): text for no, text in lines.items()}
    )
    snap = client.get("/snapshot").json()
    key = ("TypeError", "/srv/e.py", 11)
    assert _group_index(snap)[key]["stack_count"] == 1

    # 把帧行（第 2 行）更正成普通日志行：结构不再合法 → 堆栈变不完整
    resp = client.put(
        "/runs/run-k/lines/2", json={"content": "INFO request handled"}
    )
    assert resp.status_code == 200
    assert resp.json()["changed"] is True

    snap = client.get("/snapshot").json()
    assert snap["snapshot"]["recalculated_runs"] == ["run-k"]
    assert snap["snapshot"]["total_stacks"] == 0
    assert snap["groups"] == []  # 空组被清理
    assert len(snap["pending"]) == 1
    assert snap["pending"][0]["start_line"] == 1
    assert snap["pending"][0]["reason"] == "malformed_frames"

    # 更正回来，组计数恢复
    client.put("/runs/run-k/lines/2", json={"content": lines[2]})
    snap = client.get("/snapshot").json()
    assert _group_index(snap)[key]["stack_count"] == 1
    assert snap["snapshot"]["total_pending"] == 0


def test_correction_moves_group_and_updates_counts(client):
    """更正异常类型/末帧导致换组：旧组计数减、新组计数增。"""
    lines = traceback_lines(1, "ValueError", "v", "/srv/f.py", 20)
    _post_batch(
        client, "b", {("run-m", no): text for no, text in lines.items()}
    )
    client.get("/snapshot")

    # 末行异常类型更正为 RuntimeError，且消息更新
    new_terminal = "RuntimeError: v"
    resp = client.put("/runs/run-m/lines/4", json={"content": new_terminal})
    assert resp.json()["old_content"] == "ValueError: v"

    snap = client.get("/snapshot").json()
    groups = _group_index(snap)
    assert ("ValueError", "/srv/f.py", 20) not in groups
    assert groups[("RuntimeError", "/srv/f.py", 20)]["stack_count"] == 1
    assert groups[("RuntimeError", "/srv/f.py", 20)]["stacks"][0][
        "exception_message"
    ] == "v"

    # 再更正末帧行号（文件不变，行号 20 -> 21），组键再次变化
    client.put(
        "/runs/run-m/lines/2",
        json={"content": '  File "/srv/f.py", line 21, in boom'},
    )
    snap = client.get("/snapshot").json()
    groups = _group_index(snap)
    assert ("RuntimeError", "/srv/f.py", 20) not in groups
    assert groups[("RuntimeError", "/srv/f.py", 21)]["stack_count"] == 1
    assert snap["snapshot"]["recalculated_runs"] == ["run-m"]


def test_correction_unknown_line_404_and_noop(client):
    lines = traceback_lines(1, "ValueError", "v", "/srv/g.py", 1)
    _post_batch(
        client, "b", {("run-n", no): text for no, text in lines.items()}
    )
    resp = client.put("/runs/run-n/lines/99", json={"content": "x"})
    assert resp.status_code == 404

    resp = client.put("/runs/run-n/lines/1",
                      json={"content": "Traceback (most recent call last):"})
    assert resp.status_code == 200
    assert resp.json()["changed"] is False

    # 无效更正不标记 dirty
    snap = client.get("/snapshot").json()
    assert snap["snapshot"]["recalculated_runs"] == ["run-n"]
    assert client.get("/snapshot").json()["snapshot"]["recalculated_runs"] == []


def test_conflict_and_batch_duplicate(client):
    _post_batch(client, "b", {("run-p", 1): "Traceback (most recent call last):"})
    # 同 (run,line) 不同内容：冲突，不写入
    resp = _post_batch(client, "b2", {("run-p", 1): "something else"})
    body = resp.json()
    assert body["inserted"] == 0
    assert body["conflicts"][0]["line_no"] == 1

    # 同批内重复：只计一次，另一条返回 duplicate_in_batch
    resp = client.post(
        "/logs/batches",
        json={
            "batch_id": "b3",
            "lines": [
                {"run_id": "run-p", "line_no": 2, "content": "a"},
                {"run_id": "run-p", "line_no": 2, "content": "b"},
            ],
        },
    )
    body = resp.json()
    assert body["inserted"] == 1
    assert body["duplicates"][0]["reason"] == "duplicate_in_batch"

    lines = client.get("/runs/run-p/lines").json()["lines"]
    assert {l["line_no"]: l["content"] for l in lines}[2] == "a"


def test_non_traceback_logs_ignored(client):
    """普通日志行不应被当作堆栈；同批日志级别行不能充当异常末行。"""
    _post_batch(
        client,
        "b",
        {
            ("run-q", 1): "INFO starting up",
            ("run-q", 2): "WARNING disk almost full",
            ("run-q", 3): "Traceback (most recent call last):",
            ("run-q", 4): '  File "/srv/h.py", line 3, in main',
            ("run-q", 5): "    do()",
            ("run-q", 6): "ERROR failed",  # 全大写，不是合法异常名
        },
    )
    snap = client.get("/snapshot").json()
    assert snap["snapshot"]["total_stacks"] == 0
    assert len(snap["pending"]) == 1
    assert snap["pending"][0]["awaiting_terminal"] is True

    # 合法异常末行到达后成组
    _post_batch(client, "b2", {("run-q", 7): "OSError: failed"})
    snap = client.get("/snapshot").json()
    assert snap["snapshot"]["total_pending"] == 0
    assert _group_index(snap)[("OSError", "/srv/h.py", 3)]["stack_count"] == 1


def test_snapshot_filter_by_run(client):
    la = traceback_lines(1, "ValueError", "a", "/srv/i.py", 1)
    lb = traceback_lines(1, "KeyError", "b", "/srv/j.py", 2)
    _post_batch(client, "b", {("run-a", no): t for no, t in la.items()})
    _post_batch(client, "b", {("run-b", no): t for no, t in lb.items()})
    client.get("/snapshot")  # 清空 dirty

    snap = client.get("/snapshot", params={"run_id": "run-a"}).json()
    assert snap["snapshot"]["total_groups"] == 1
    assert snap["groups"][0]["stacks"][0]["run_id"] == "run-a"
    assert all(p["run_id"] == "run-a" for p in snap["pending"])


def test_concurrent_writes_and_reads_are_consistent(client):
    """写入期间照常查询：每个快照内部计数自洽，不出现 500/脏读。"""
    base = traceback_lines(1, "ValueError", "x", "/srv/k.py", 5)

    def writer(n):
        run = f"run-w{n}"
        mapping = {(run, no): text for no, text in base.items()}
        r = _post_batch(client, f"batch-w{n}", mapping)
        return r.status_code

    # 每个读者线程连查 5 次：同一线程看到的快照版本必须单调不减，
    # 且每个快照内部计数自洽（并发完成顺序不要求全局有序）
    def reader(reader_id):
        seen = []
        for _ in range(5):
            snap = client.get("/snapshot").json()
            # 不变量：组计数之和等于堆栈总数；组内堆栈数与计数一致
            total = sum(g["stack_count"] for g in snap["groups"])
            assert total == snap["snapshot"]["total_stacks"]
            for g in snap["groups"]:
                assert len(g["stacks"]) == g["stack_count"]
            # 待补与完整堆栈互斥：同一 (run, start_line) 不能两边都有
            stack_keys = {
                (s["run_id"], s["start_line"])
                for g in snap["groups"] for s in g["stacks"]
            }
            pending_keys = {(p["run_id"], p["start_line"]) for p in snap["pending"]}
            assert not (stack_keys & pending_keys)
            seen.append(snap["snapshot"]["snapshot_seq"])
        assert seen == sorted(seen)
        return seen

    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
        wf = [pool.submit(writer, i) for i in range(12)]
        rf = [pool.submit(reader, i) for i in range(8)]
        codes = [f.result() for f in wf]
        per_reader = [f.result() for f in rf]
    assert codes == [200] * 12

    # 所有写线程结束后，最后一批 dirty 启动由本次快照重算
    final = client.get("/snapshot").json()
    assert final["snapshot"]["total_stacks"] == 12
    assert set(final["snapshot"]["recalculated_runs"]) <= {f"run-w{i}" for i in range(12)}
    # 再查一次：没有新变动，重算列表必须为空
    again = client.get("/snapshot").json()
    assert again["snapshot"]["recalculated_runs"] == []
    assert again["snapshot"]["total_stacks"] == 12
    # 全部观察到的快照序号都不超过最终版本
    assert max(seq for seen in per_reader for seq in seen) <= again["snapshot"]["snapshot_seq"]
