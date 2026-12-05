"""端到端手工演示脚本（不依赖 pytest）。

场景：
  副本 A/B 先后报错，值班员怀疑崩在同一处。
  1. A 的堆栈分两批、乱序、跨批缺行补交 -> 先待补后成组
  2. B 的堆栈一次性提交，与 A 归到同一组（计数=2）
  3. C 提交另一种异常 -> 另一组
  4. 更正 B 的末行异常类型 -> 换组，旧组计数回落、新组计数上升
  5. 更正 A 的帧行使堆栈变不完整 -> 回到待补、组计数再更新
  6. 再更正恢复 -> 重新成组
  7. 无变动查询 -> recalculated_runs 为空

用法：python scripts/demo.py [base_url]
"""

import json
import sys
import urllib.request

BASE = sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:8000"


def call(method: str, path: str, payload=None) -> dict:
    data = json.dumps(payload).encode() if payload is not None else None
    req = urllib.request.Request(
        BASE + path, data=data, method=method,
        headers={"Content-Type": "application/json"},
    )
    with urllib.request.urlopen(req, timeout=10) as resp:
        return json.loads(resp.read())


def post_lines(batch_id: str, run_id: str, lines: dict[int, str]) -> dict:
    return call("POST", "/logs/batches", {
        "batch_id": batch_id,
        "lines": [
            {"run_id": run_id, "line_no": no, "content": text}
            for no, text in sorted(lines.items())
        ],
    })


def show(title: str, snap: dict) -> None:
    meta = snap["snapshot"]
    print(f"\n=== {title} ===")
    print(f"快照 seq={meta['snapshot_seq']} 本次重算={meta['recalculated_runs']} "
          f"组数={meta['total_groups']} 完整堆栈={meta['total_stacks']} "
          f"待补={meta['total_pending']}")
    for g in snap["groups"]:
        members = ", ".join(f"{s['run_id']}@L{s['start_line']}" for s in g["stacks"])
        print(f"  [组{g['group_id']}] {g['exception_type']} "
              f"{g['last_file']}:{g['last_line']} 计数={g['stack_count']} -> {members}")
    for p in snap["pending"]:
        flag = {"awaiting_terminal": "等末行",
                "missing_lines": "缺行",
                "malformed_frames": "结构损坏"}.get(p["reason"], p["reason"])
        print(f"  [待补] {p['run_id']} 起始L{p['start_line']} {flag} "
              f"缺号={p['missing_lines']}")


def main() -> None:
    # 副本 A：与 B 同组的堆栈（行 1-4）
    stack_a = {
        1: "Traceback (most recent call last):",
        2: '  File "/app/worker.py", line 88, in handle_job',
        3: "    parse(payload)",
        4: "ValueError: invalid payload",
    }
    stack_b = dict(stack_a)  # 同异常类型、同末帧文件/行号 -> 同组
    stack_c = {
        1: "Traceback (most recent call last):",
        2: '  File "/app/scheduler.py", line 15, in tick',
        3: "    conn.acquire()",
        4: "TimeoutError: lock wait timeout",
    }

    # 1) A 第一批：乱序提交 4、1、2，缺第 3 行
    r = post_lines("batch-A-1", "replica-A",
                   {4: stack_a[4], 1: stack_a[1], 2: stack_a[2]})
    print("批次 A-1:", {k: r[k] for k in ("inserted", "touched_runs")})
    show("A 缺第 3 行 -> 待补", call("GET", "/snapshot"))

    # 1b) 跨批补交缺行
    post_lines("batch-A-2", "replica-A", {3: stack_a[3]})
    show("A 补齐 -> 成组", call("GET", "/snapshot"))

    # 2) B 一次提交，与 A 同组；3) C 另一组，放同一批
    post_lines("batch-BC-1", "replica-B", stack_b)
    post_lines("batch-BC-2", "replica-C", stack_c)
    show("B 并入同组(计数2)，C 独立成组", call("GET", "/snapshot"))

    # 4) 更正 B 的末行：ValueError -> RuntimeError，换组
    call("PUT", "/runs/replica-B/lines/4",
         {"content": "RuntimeError: invalid payload"})
    show("更正 B 异常类型 -> 换组，旧组计数回落", call("GET", "/snapshot"))

    # 5) 更正 A 的帧行为普通日志 -> 堆栈不完整，回待补
    call("PUT", "/runs/replica-A/lines/2",
         {"content": "INFO heartbeat ok"})
    show("更正 A 帧行 -> 堆栈不完整、回待补", call("GET", "/snapshot"))

    # 6) 更正恢复 -> 重新成组
    call("PUT", "/runs/replica-A/lines/2", {"content": stack_a[2]})
    show("更正恢复 -> 重新成组", call("GET", "/snapshot"))

    # 7) 无变动再查：不重算任何启动
    show("无变动查询 -> 重算列表为空", call("GET", "/snapshot"))

    # 8) 原文查看（含更正标记）
    lines = call("GET", "/runs/replica-A/lines")
    print("\nreplica-A 当前原文:")
    for line in lines["lines"]:
        tag = " [已更正]" if line["corrected"] else ""
        print(f"  L{line['line_no']}{tag}: {line['content']}")


if __name__ == "__main__":
    main()
