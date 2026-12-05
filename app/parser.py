"""普通 Python 堆栈解析。

只处理形态固定的普通堆栈：

* 第 1 行固定为列 0 的 ``Traceback (most recent call last):``
* 中间是若干帧（``  File "...", line N, in func``）与可选的代码上下文行
* 末行为列 0 的单行异常名和消息，如 ``ValueError: boom``

日志按 (启动编号, 行号) 收集后可乱序到达，解析器只面对某个启动编号下
"当前已收到的行号集合"，输出完整堆栈与待补项。

边界约定：

* 候选只被下一条 Traceback 头或合法异常末行闭合；列 0 的普通日志行
  （如 ``INFO ...``、全大写的 ``ERROR ...``）视为堆栈外噪声并跳过，
  这样异常末行跨批补交后仍能闭合同一候选。
* 完整堆栈要求头行到末行之间每个整数行号都已收到（行号连续），
  缺号一律列入待补。
"""

from __future__ import annotations

import re
from typing import Any

TRACEBACK_HEADER = "Traceback (most recent call last):"

# 帧行：两空格缩进，文件路径 + 行号（函数名可缺省）
_FRAME_RE = re.compile(
    r'^  File "(?P<file>.*?)", line (?P<line>\d+)(?:, in (?P<func>.+))?$'
)
# 末行异常：点分标识符开头，冒号后为消息（消息可缺省）
_EXC_RE = re.compile(
    r"^(?P<name>[A-Za-z_][A-Za-z0-9_]*(?:\.[A-Za-z_][A-Za-z0-9_]*)*)"
    r"(?:: ?(?P<message>.*))?$"
)


def _is_exception_name(name: str) -> bool:
    """排除 INFO/WARNING 之类全大写日志级别，异常名至少含一个小写字母。"""
    return any(ch.islower() for ch in name)


def parse_lines(lines: dict[int, str]) -> dict[str, list[dict[str, Any]]]:
    """解析单个启动编号下已收到的全部行。

    :param lines: 行号 -> 原文（不含行尾换行）
    :return: ``{"stacks": [...], "pending": [...]}``

    完整堆栈判定：有头、至少一帧、有合法异常末行，且头行到末行之间每个
    整数行号都已收到（行号连续）。其余候选一律进待补，并列出缺号。
    """
    ordered = sorted(lines)
    present = set(ordered)
    stacks: list[dict[str, Any]] = []
    pending: list[dict[str, Any]] = []

    i = 0
    n = len(ordered)
    while i < n:
        start = ordered[i]
        if lines[start] != TRACEBACK_HEADER:
            i += 1
            continue

        frames: list[dict[str, Any]] = []
        terminal: tuple[int, str, str] | None = None
        scan_end = ordered[-1]
        j = i + 1
        next_i = n  # 候选结束后从哪里继续扫描
        while j < n:
            cur = ordered[j]
            text = lines[cur]
            if text == TRACEBACK_HEADER:
                # 下一条堆栈头：本候选终止，头行留给下一轮处理
                scan_end = cur - 1
                next_i = j
                break
            if not text.startswith(" "):
                # 列 0 的合法异常末行闭合堆栈；其他列 0 行（INFO/ERROR
                # 日志等）视为堆栈外噪声，不终止候选——乱序补交来的异常末行
                # 仍可在之后闭合它。连续性仍按行号是否齐全严格校验。
                match = _EXC_RE.match(text)
                if match and _is_exception_name(match.group("name")):
                    terminal = (cur, match.group("name"), match.group("message") or "")
                    scan_end = cur - 1
                    next_i = j + 1
                    break
            else:
                frame_match = _FRAME_RE.match(text)
                if frame_match:
                    frames.append(
                        {
                            "file": frame_match.group("file"),
                            "line": int(frame_match.group("line")),
                            "function": frame_match.group("func") or "",
                            "frame_line": cur,
                        }
                    )
            j += 1

        if terminal is not None:
            terminal_line, exc_name, exc_message = terminal
            missing = [
                no for no in range(start + 1, terminal_line) if no not in present
            ]
            if frames and not missing:
                last_frame = frames[-1]
                stacks.append(
                    {
                        "start_line": start,
                        "terminal_line": terminal_line,
                        "exception_type": exc_name,
                        "exception_message": exc_message,
                        "frames": frames,
                        "last_file": last_frame["file"],
                        "last_line": last_frame["line"],
                    }
                )
            else:
                pending.append(
                    {
                        "start_line": start,
                        "through_line": terminal_line,
                        "missing_lines": missing,
                        "awaiting_terminal": False,
                        "reason": "missing_lines" if missing else "malformed_frames",
                        "frames": frames,
                    }
                )
        else:
            missing = [
                no for no in range(start + 1, scan_end + 1) if no not in present
            ]
            pending.append(
                {
                    "start_line": start,
                    "through_line": scan_end,
                    "missing_lines": missing,
                    "awaiting_terminal": True,
                    "reason": "awaiting_terminal",
                    "frames": frames,
                }
            )
        i = next_i

    return {"stacks": stacks, "pending": pending}
