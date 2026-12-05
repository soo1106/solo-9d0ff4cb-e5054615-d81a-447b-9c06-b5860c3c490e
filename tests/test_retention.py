"""取证保全清单端到端测试。

覆盖：
* 最小集合覆盖选取（含覆盖不全、未知候选、平局确定性）
* 确认成功并给出可重启副本与当前可查堆栈
* 日志变化（补交/更正）导致原清单失效 -> 409 要求重选
* 覆盖关系变化但原清单仍最少且全覆盖 -> 允许确认
* 同一时点一致性、重复确认、404、请求校验
"""

import pytest

from conftest import traceback_lines
from app.cover import minimum_cover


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


def _stack_map(run, exc, file_, line, start=1, message="m"):
    lines = traceback_lines(start, exc, message, file_, line)
    return {(run, no): text for no, text in lines.items()}


def _group(exc, file_, line):
    return {"exception_type": exc, "last_file": file_, "last_line": line}


def _ingest_runs(client, spec):
    """spec: {run_id: (exc, file, line)}；每个 run 一条 4 行完整堆栈。"""
    mapping = {}
    for run, (exc, file_, line) in spec.items():
        mapping.update(_stack_map(run, exc, file_, line))
    resp = _post_batch(client, "b", mapping)
    assert resp.status_code == 200
    client.get("/snapshot")  # 清空 dirty，让后续清单事务聚焦于清单逻辑


def _select(client, candidates, targets):
    return client.post(
        "/retention/select",
        json={
            "candidate_run_ids": candidates,
            "target_groups": targets,
        },
    )


# ---------------------------------------------------------------------------
# 纯算法
# ---------------------------------------------------------------------------


def test_minimum_cover_algorithm():
    # 位 0/1/2 三个目标组
    coverage = {"a": 0b001, "b": 0b010, "c": 0b100, "d": 0b111, "e": 0b011}
    assert minimum_cover(coverage, 0b111) == ["d"]
    assert minimum_cover(coverage, 0b011) == ["e"]
    # 无法全覆盖
    assert minimum_cover({"a": 0b001, "b": 0b010}, 0b111) is None
    # 平局：同规模按字典序
    assert minimum_cover({"x": 0b001, "a": 0b001, "b": 0b110}, 0b111) == ["a", "b"]
    assert minimum_cover({}, 0) == []


# ---------------------------------------------------------------------------
# 选取
# ---------------------------------------------------------------------------


def test_select_minimum_cover_and_stack_detail(client):
    # r1:G1, r2:G2, r3:G3, r4:G1+G2, r5:G2+G3, r6:G1
    spec = {
        "r1": ("ValueError", "/srv/a.py", 10),
        "r2": ("KeyError", "/srv/b.py", 20),
        "r3": ("TimeoutError", "/srv/c.py", 30),
        "r4": ("ValueError", "/srv/a.py", 10),
        "r5": ("KeyError", "/srv/b.py", 20),
        "r6": ("ValueError", "/srv/a.py", 10),
    }
    # r4 再补一条 G2 堆栈（同次启动第二个起始行），使其同时覆盖 G1、G2
    _ingest_runs(client, spec)
    g2_lines = traceback_lines(20, "KeyError", "m", "/srv/b.py", 20)
    _post_batch(client, "b-r4-g2",
                {("r4", no): text for no, text in g2_lines.items()})
    client.get("/snapshot")
    # r5 再补 G3 堆栈，使其同时覆盖 G2、G3
    g3_lines = traceback_lines(20, "TimeoutError", "m", "/srv/c.py", 30)
    _post_batch(client, "b-r5-g3",
                {("r5", no): text for no, text in g3_lines.items()})
    client.get("/snapshot")

    targets = [
        _group("ValueError", "/srv/a.py", 10),
        _group("KeyError", "/srv/b.py", 20),
        _group("TimeoutError", "/srv/c.py", 30),
    ]
    resp = _select(client, ["r1", "r2", "r3", "r4", "r5", "r6"], targets)
    assert resp.status_code == 200
    body = resp.json()
    assert body["status"] == "ready"
    # 最小规模为 2，存在 {r1,r5} 与 {r4,r5} 两个等价解，按字典序取 {r1,r5}
    assert body["retain_run_ids"] == ["r1", "r5"]
    assert body["minimum_size"] == 2
    assert body["retention_id"].startswith("rt-")
    # 每组都指出可查堆栈，且只来自选中副本
    for tg in body["target_groups"]:
        assert tg["covered"] is True
        assert tg["investigable_stacks"]
        assert all(s["run_id"] in {"r1", "r5"} for s in tg["investigable_stacks"])
    # 全部候选里 G2 可由 r2/r4/r5 覆盖；选中副本内只有 r5 的一条可查堆栈
    g2_out = next(t for t in body["target_groups"]
                  if t["exception_type"] == "KeyError")
    assert g2_out["covered_by"] == ["r2", "r4", "r5"]
    assert {s["run_id"] for s in g2_out["investigable_stacks"]} == {"r5"}


def test_select_incomplete_lists_missing_groups_and_no_list(client):
    _ingest_runs(client, {
        "r1": ("ValueError", "/srv/a.py", 10),
        "r2": ("KeyError", "/srv/b.py", 20),
    })
    targets = [
        _group("ValueError", "/srv/a.py", 10),
        _group("TimeoutError", "/srv/c.py", 30),  # 无人覆盖
    ]
    resp = _select(client, ["r1", "r2"], targets)
    assert resp.status_code == 200
    body = resp.json()
    assert body["status"] == "incomplete"
    assert body["retention_id"] is None
    assert body["retain_run_ids"] == []
    assert body["missing_groups"] == [_group("TimeoutError", "/srv/c.py", 30)]
    # 没有任何清单落库
    assert client.get("/retention").json() == []


def test_select_unknown_candidates_reported(client):
    _ingest_runs(client, {"r1": ("ValueError", "/srv/a.py", 10)})
    resp = _select(
        client,
        ["r1", "ghost-1", "ghost-2"],
        [_group("ValueError", "/srv/a.py", 10)],
    )
    body = resp.json()
    assert body["status"] == "ready"
    assert body["unknown_candidate_run_ids"] == ["ghost-1", "ghost-2"]
    assert body["retain_run_ids"] == ["r1"]


def test_select_tie_is_lexicographic(client):
    # r1、r2 都能独立覆盖唯一目标组 -> 取字典序 r1
    _ingest_runs(client, {
        "r2": ("ValueError", "/srv/a.py", 10),
        "r1": ("ValueError", "/srv/a.py", 10),
    })
    resp = _select(client, ["r2", "r1"],
                   [_group("ValueError", "/srv/a.py", 10)])
    assert resp.json()["retain_run_ids"] == ["r1"]


# ---------------------------------------------------------------------------
# 确认
# ---------------------------------------------------------------------------


def _two_group_setup(client):
    """r1:G1, r2:G2, r3:G1+G2（两条堆栈）。最少解是 r3 一个副本。"""
    _ingest_runs(client, {
        "r1": ("ValueError", "/srv/a.py", 10),
        "r2": ("KeyError", "/srv/b.py", 20),
        "r3": ("ValueError", "/srv/a.py", 10),
    })
    g2 = traceback_lines(20, "KeyError", "m", "/srv/b.py", 20)
    _post_batch(client, "b-r3-g2",
                {("r3", no): text for no, text in g2.items()})
    client.get("/snapshot")
    targets = [
        _group("ValueError", "/srv/a.py", 10),
        _group("KeyError", "/srv/b.py", 20),
    ]
    body = _select(client, ["r1", "r2", "r3"], targets).json()
    assert body["retain_run_ids"] == ["r3"]
    return body["retention_id"], targets


def test_confirm_success_returns_restartable_and_stacks(client):
    retention_id, _ = _two_group_setup(client)
    resp = client.post(
        f"/retention/{retention_id}/confirm",
        json={"retain_run_ids": ["r3"]},
    )
    assert resp.status_code == 200
    body = resp.json()
    assert body["status"] == "confirmed"
    assert body["coverage_changed"] is False
    assert body["retain_run_ids"] == ["r3"]
    assert body["restartable_run_ids"] == ["r1", "r2"]
    assert {r["run_id"]: r["has_complete_stack"] for r in body["restartable"]} == {
        "r1": True,
        "r2": True,
    }
    for tg in body["target_groups"]:
        assert tg["covered"]
        assert {s["run_id"] for s in tg["investigable_stacks"]} == {"r3"}
    # 清单状态已落库
    listed = {x["retention_id"]: x for x in client.get("/retention").json()}
    assert listed[retention_id]["status"] == "confirmed"
    assert listed[retention_id]["confirmed_snapshot_seq"] is not None


def test_confirm_invalidated_by_correction_losing_coverage(client):
    """更正使保留副本丢掉一个目标组 -> 409，要求重选并列出缺失组。"""
    retention_id, _ = _two_group_setup(client)
    # 把 r3 的 G2 堆栈头行（第二条堆栈起始行 20）更正成普通日志，G2 堆栈不完整
    resp = client.put("/runs/r3/lines/20",
                      json={"content": "INFO heartbeat ok"})
    assert resp.status_code == 200

    resp = client.post(
        f"/retention/{retention_id}/confirm",
        json={"retain_run_ids": ["r3"]},
    )
    assert resp.status_code == 409
    detail = resp.json()["detail"]
    assert detail["status"] == "reselect_required"
    assert detail["coverage_changed"] is True
    assert detail["missing_groups"] == [_group("KeyError", "/srv/b.py", 20)]

    # 清单未被确认，仍可在补恢复后重新确认
    client.put("/runs/r3/lines/20",
               json={"content": "Traceback (most recent call last):"})
    resp = client.post(
        f"/retention/{retention_id}/confirm",
        json={"retain_run_ids": ["r3"]},
    )
    assert resp.status_code == 200
    assert resp.json()["status"] == "confirmed"


def test_confirm_invalidated_when_smaller_cover_appears(client):
    """补交产生更优解：原清单仍覆盖但不再数量最少 -> 409 要求重选。"""
    # r1 覆盖 G1、r2 覆盖 G2；最少解为 2 个副本
    _ingest_runs(client, {
        "r1": ("ValueError", "/srv/a.py", 10),
        "r2": ("KeyError", "/srv/b.py", 20),
    })
    targets = [
        _group("ValueError", "/srv/a.py", 10),
        _group("KeyError", "/srv/b.py", 20),
    ]
    body = _select(client, ["r1", "r2"], targets).json()
    assert body["retain_run_ids"] == ["r1", "r2"]
    retention_id = body["retention_id"]

    # 新副本 r9 同时覆盖 G1、G2，最少解变成 1 个
    _post_batch(client, "b-r9-g1", _stack_map("r9", "ValueError", "/srv/a.py", 10))
    _post_batch(
        client,
        "b-r9-g2",
        {("r9", no): text for no, text in
         traceback_lines(20, "KeyError", "m", "/srv/b.py", 20).items()},
    )
    resp = client.post(
        f"/retention/{retention_id}/confirm",
        json={"retain_run_ids": ["r1", "r2"]},
    )
    assert resp.status_code == 409
    detail = resp.json()["detail"]
    assert detail["status"] == "reselect_required"
    assert detail["current_minimum_size"] == 1
    assert detail["missing_groups"] == []

    # 重选（r9 进入候选）后拿到单副本清单并可确认
    body = _select(client, ["r1", "r2", "r9"], targets).json()
    assert body["retain_run_ids"] == ["r9"]
    resp = client.post(
        f"/retention/{body['retention_id']}/confirm",
        json={"retain_run_ids": ["r9"]},
    )
    assert resp.status_code == 200
    assert resp.json()["restartable_run_ids"] == ["r1", "r2"]


def test_confirm_allowed_when_coverage_changes_but_list_still_minimal(client):
    """覆盖关系变化（某候选新增覆盖）但原清单仍全覆盖且数量最少 -> 允许确认。"""
    retention_id, _ = _two_group_setup(client)
    # r1 补交 G2 堆栈：候选覆盖关系变化，但单副本 r3 仍是最优解
    _post_batch(
        client,
        "b-r1-g2",
        {("r1", no): text for no, text in
         traceback_lines(20, "KeyError", "m", "/srv/b.py", 20).items()},
    )
    resp = client.post(
        f"/retention/{retention_id}/confirm",
        json={"retain_run_ids": ["r3"]},
    )
    assert resp.status_code == 200
    body = resp.json()
    assert body["status"] == "confirmed"
    assert body["coverage_changed"] is True
    assert body["current_minimum_size"] == 1


def test_confirm_rejects_mismatched_retain_set(client):
    retention_id, _ = _two_group_setup(client)
    resp = client.post(
        f"/retention/{retention_id}/confirm",
        json={"retain_run_ids": ["r1", "r2"]},
    )
    assert resp.status_code == 409
    assert resp.json()["detail"]["code"] == "retain_mismatch"
    # 原清单仍可正确确认
    ok = client.post(
        f"/retention/{retention_id}/confirm",
        json={"retain_run_ids": ["r3"]},
    )
    assert ok.status_code == 200


def test_confirm_duplicate_and_unknown_list(client):
    retention_id, _ = _two_group_setup(client)
    payload = {"retain_run_ids": ["r3"]}
    first = client.post(f"/retention/{retention_id}/confirm", json=payload)
    assert first.status_code == 200
    again = client.post(f"/retention/{retention_id}/confirm", json=payload)
    assert again.status_code == 409
    assert again.json()["detail"]["code"] == "already_confirmed"

    missing = client.post("/retention/rt-nope/confirm", json=payload)
    assert missing.status_code == 404
    assert client.get("/retention/rt-nope").status_code == 404


def test_confirm_uses_current_point_in_time(client):
    """确认前的更正/恢复在同一事务内重算，确认看到的是当前已入账日志。"""
    retention_id, targets = _two_group_setup(client)
    # 把 r3 的 G1 帧行（第 2 行）更正成普通日志：堆栈结构损坏、覆盖丢失
    client.put("/runs/r3/lines/2", json={"content": "INFO noise"})
    resp = client.post(
        f"/retention/{retention_id}/confirm",
        json={"retain_run_ids": ["r3"]},
    )
    # G1 堆栈损坏 -> 缺失 G1，要求重选
    assert resp.status_code == 409
    detail = resp.json()["detail"]
    assert detail["missing_groups"] == [_group("ValueError", "/srv/a.py", 10)]

    # 恢复帧行后，确认事务内重算 -> 确认成功
    g1 = traceback_lines(1, "ValueError", "m", "/srv/a.py", 10)
    client.put("/runs/r3/lines/2", json={"content": g1[2]})
    resp = client.post(
        f"/retention/{retention_id}/confirm",
        json={"retain_run_ids": ["r3"]},
    )
    assert resp.status_code == 200


# ---------------------------------------------------------------------------
# 请求校验
# ---------------------------------------------------------------------------


def test_request_validation_limits(client):
    # 候选超过 16 个
    too_many = [f"r{i}" for i in range(17)]
    resp = _select(client, too_many, [_group("ValueError", "/a.py", 1)])
    assert resp.status_code == 422

    # 候选重复
    resp = _select(
        client,
        ["r1", "r1"],
        [_group("ValueError", "/a.py", 1)],
    )
    assert resp.status_code == 422

    # 目标组重复
    resp = _select(
        client,
        ["r1"],
        [_group("ValueError", "/a.py", 1), _group("ValueError", "/a.py", 1)],
    )
    assert resp.status_code == 422

    # 末帧行号非法
    resp = _select(
        client,
        ["r1"],
        [{"exception_type": "ValueError", "last_file": "/a.py", "last_line": 0}],
    )
    assert resp.status_code == 422

    # 空候选 / 空目标组
    resp = client.post(
        "/retention/select",
        json={"candidate_run_ids": [], "target_groups": [_group("E", "/a", 1)]},
    )
    assert resp.status_code == 422
    resp = client.post(
        "/retention/select",
        json={"candidate_run_ids": ["r1"], "target_groups": []},
    )
    assert resp.status_code == 422

    # 确认体重复/为空
    resp = client.post(
        "/retention/rt-x/confirm", json={"retain_run_ids": ["r1", "r1"]}
    )
    assert resp.status_code == 422


def test_pending_stacks_do_not_cover(client):
    """不完整堆栈（待补）不能充当覆盖证据。"""
    lines = traceback_lines(1, "ValueError", "m", "/srv/a.py", 10)
    # 缺第 3 行 -> 待补，不成完整堆栈
    _post_batch(client, "b", {
        ("r1", no): text for no, text in lines.items() if no != 3
    })
    resp = _select(client, ["r1"], [_group("ValueError", "/srv/a.py", 10)])
    body = resp.json()
    assert body["status"] == "incomplete"
    assert body["missing_groups"] == [_group("ValueError", "/srv/a.py", 10)]


def test_selection_is_repeatable_and_persisted(client):
    """同一时点重复选取结果一致；可通过 GET 取回清单原始记录。"""
    _ingest_runs(client, {
        "r1": ("ValueError", "/srv/a.py", 10),
        "r2": ("ValueError", "/srv/a.py", 10),
    })
    targets = [_group("ValueError", "/srv/a.py", 10)]
    first = _select(client, ["r1", "r2"], targets).json()
    second = _select(client, ["r1", "r2"], targets).json()
    assert first["retain_run_ids"] == second["retain_run_ids"] == ["r1"]
    assert first["retention_id"] != second["retention_id"]

    detail = client.get(f"/retention/{first['retention_id']}").json()
    assert detail["retain_run_ids"] == ["r1"]
    assert detail["candidate_run_ids"] == ["r1", "r2"]
    assert detail["status"] == "selected"
    assert detail["target_groups"] == targets


@pytest.mark.parametrize("n", [1, 8, 16])
def test_candidate_bounds_accepted(client, n):
    spec = {f"r{i}": ("ValueError", "/srv/a.py", 10) for i in range(n)}
    _ingest_runs(client, spec)
    resp = _select(
        client,
        [f"r{i}" for i in range(n)],
        [_group("ValueError", "/srv/a.py", 10)],
    )
    assert resp.status_code == 200
    assert resp.json()["minimum_size"] == 1
