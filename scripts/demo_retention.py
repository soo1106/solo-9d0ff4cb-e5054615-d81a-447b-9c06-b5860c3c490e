"""取证保全清单手工演示脚本（不依赖 pytest，走真实 HTTP）。

场景（5 个待重启副本、3 类待查故障）：
  1. 选取：副本 r3 同时覆盖 G1/G2、r5 覆盖 G3，期望最少留 2 个
  2. 确认：无日志变化，确认成功，给出可先重启副本与每组可查堆栈
  3. 失效演练（更正）：重出清单后更正保留副本，确认应 409 要求重选
  4. 失效演练（补交更优解）：新副本 r9 同时覆盖三组，原 2 副本清单不再最少
  5. 覆盖不全：目标组无人能覆盖时暂不出清单、列缺失组
  6. 补交后仍最少：覆盖关系变化但原清单仍最优时允许确认

用法：python scripts/demo_retention.py [base_url]
"""

import json
import sys
import urllib.error
import urllib.request

BASE = sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:8000"


def call(method: str, path: str, payload=None):
    data = json.dumps(payload).encode() if payload is not None else None
    req = urllib.request.Request(
        BASE + path, data=data, method=method,
        headers={"Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            return resp.status, json.loads(resp.read())
    except urllib.error.HTTPError as exc:
        return exc.code, json.loads(exc.read())


def stack_lines(start, exc, file_, line, message="boom"):
    return [
        {"line_no": start, "content": "Traceback (most recent call last):"},
        {"line_no": start + 1,
         "content": f'  File "{file_}", line {line}, in handle'},
        {"line_no": start + 2, "content": "    raise " + exc},
        {"line_no": start + 3, "content": f"{exc}: {message}"},
    ]


def ingest(run_id, exc, file_, line, start=1):
    return call("POST", "/logs/batches", {
        "batch_id": f"b-{run_id}-{start}",
        "lines": [
            {"run_id": run_id, "line_no": item["line_no"],
             "content": item["content"]}
            for item in stack_lines(start, exc, file_, line)
        ],
    })


G1 = {"exception_type": "ValueError", "last_file": "/app/a.py", "last_line": 10}
G2 = {"exception_type": "KeyError", "last_file": "/app/b.py", "last_line": 20}
G3 = {"exception_type": "TimeoutError", "last_file": "/app/c.py", "last_line": 30}


def show(title, status, body):
    print(f"\n--- {title} [HTTP {status}] ---")
    print(json.dumps(body, ensure_ascii=False, indent=2))


def main():
    # r1:G2  r2:G2  r3:G1+G2  r4:G2  r5:G3
    # G1 仅 r3、G3 仅 r5 -> r3+r5 是唯一的 2 副本解
    ingest("r1", "KeyError", "/app/b.py", 20)
    ingest("r2", "KeyError", "/app/b.py", 20)
    ingest("r3", "ValueError", "/app/a.py", 10)
    ingest("r3", "KeyError", "/app/b.py", 20, start=20)
    ingest("r4", "KeyError", "/app/b.py", 20)
    ingest("r5", "TimeoutError", "/app/c.py", 30)
    call("GET", "/snapshot")  # 推动重算，清 dirty

    candidates = ["r1", "r2", "r3", "r4", "r5"]
    targets = [G1, G2, G3]

    print("=" * 70)
    print("1) 选取最少取证副本")
    status, body = call("POST", "/retention/select",
                        {"candidate_run_ids": candidates, "target_groups": targets})
    show("选取结果", status, body)
    assert status == 200 and body["status"] == "ready"
    assert body["retain_run_ids"] == ["r3", "r5"], body["retain_run_ids"]
    retention_id = body["retention_id"]

    print("=" * 70)
    print("2) 无变化确认 -> 给出可重启副本与每组可查堆栈")
    status, body = call("POST", f"/retention/{retention_id}/confirm",
                        {"retain_run_ids": ["r3", "r5"]})
    show("确认结果", status, body)
    assert status == 200 and body["status"] == "confirmed"
    assert body["restartable_run_ids"] == ["r1", "r2", "r4"]
    assert body["coverage_changed"] is False

    print("=" * 70)
    print("3) 更正导致保留副本丢覆盖 -> 确认 409 要求重选")
    _, sel = call("POST", "/retention/select",
                  {"candidate_run_ids": candidates, "target_groups": targets})
    rid2 = sel["retention_id"]
    # 更正 r3 的 G2 堆栈头行（start=20），G2 堆栈损坏
    call("PUT", "/runs/r3/lines/20", {"content": "INFO heartbeat ok"})
    status, body = call("POST", f"/retention/{rid2}/confirm",
                        {"retain_run_ids": ["r3", "r5"]})
    show("更正后确认（应失效）", status, body)
    assert status == 409 and body["detail"]["code"] == "reselect_required"
    assert body["detail"]["missing_groups"] == [G2]
    # 恢复后可确认
    call("PUT", "/runs/r3/lines/20",
         {"content": "Traceback (most recent call last):"})
    status, body = call("POST", f"/retention/{rid2}/confirm",
                        {"retain_run_ids": ["r3", "r5"]})
    show("恢复后确认（应成功）", status, body)
    assert status == 200

    print("=" * 70)
    print("4) 补交更优解 -> 原清单不再最少，确认 409")
    # r6 只覆盖 G1、r2 覆盖 G2 -> 最少需 2 副本；r9 补交后 1 个即可
    ingest("r6", "ValueError", "/app/a.py", 10)
    _, sel = call("POST", "/retention/select",
                  {"candidate_run_ids": ["r6", "r2"],
                   "target_groups": [G1, G2]})
    rid3 = sel["retention_id"]
    print(f"   原清单保留: {sel['retain_run_ids']} (size={sel['minimum_size']})")
    ingest("r9", "ValueError", "/app/a.py", 10)
    ingest("r9", "KeyError", "/app/b.py", 20, start=20)
    status, body = call("POST", f"/retention/{rid3}/confirm",
                        {"retain_run_ids": sel["retain_run_ids"]})
    show("补交 r9 后确认（应失效）", status, body)
    assert status == 409 and body["detail"]["current_minimum_size"] == 1

    print("=" * 70)
    print("5) 覆盖不全 -> 不出清单、列缺失组")
    status, body = call("POST", "/retention/select", {
        "candidate_run_ids": ["r1"],
        "target_groups": [G1, G3],
    })
    show("覆盖不全", status, body)
    assert status == 200 and body["status"] == "incomplete"
    assert body["retention_id"] is None
    assert body["missing_groups"] == [G1, G3]

    print("=" * 70)
    print("6) 覆盖关系变化但原清单仍最少 -> 允许确认")
    _, sel = call("POST", "/retention/select",
                  {"candidate_run_ids": candidates, "target_groups": targets})
    rid4 = sel["retention_id"]
    ingest("r4", "ValueError", "/app/a.py", 10, start=20)  # r4 新增 G1 覆盖
    status, body = call("POST", f"/retention/{rid4}/confirm",
                        {"retain_run_ids": sel["retain_run_ids"]})
    show("变化但仍最少（应成功）", status, body)
    assert status == 200 and body["coverage_changed"] is True

    print("=" * 70)
    status, body = call("GET", "/retention")
    show("清单总览", status, body)
    print("\n全部演示断言通过 ✔")


if __name__ == "__main__":
    main()
