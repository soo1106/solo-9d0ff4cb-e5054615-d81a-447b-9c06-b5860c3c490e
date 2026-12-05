"""parser 纯函数测试：多堆栈、无消息异常、噪声行、帧行缺函数名。"""

from app.parser import parse_lines


def test_two_stacks_in_one_run():
    lines = {
        1: "Traceback (most recent call last):",
        2: '  File "/a.py", line 1, in f',
        3: "    x()",
        4: "ValueError: first",
        6: "Traceback (most recent call last):",
        7: '  File "/b.py", line 9, in g',
        8: "    y()",
        9: "KeyError: 'k'",
    }
    result = parse_lines(lines)
    assert len(result["stacks"]) == 2
    first, second = result["stacks"]
    assert (first["start_line"], first["terminal_line"]) == (1, 4)
    assert (second["start_line"], second["terminal_line"]) == (6, 9)
    assert first["last_file"] == "/a.py" and first["last_line"] == 1
    assert second["exception_type"] == "KeyError"
    assert result["pending"] == []


def test_exception_without_message_and_frame_without_function():
    lines = {
        1: "Traceback (most recent call last):",
        2: '  File "/c.py", line 3',  # 无函数名
        3: "KeyboardInterrupt",        # 无消息
    }
    result = parse_lines(lines)
    assert len(result["stacks"]) == 1
    stack = result["stacks"][0]
    assert stack["exception_type"] == "KeyboardInterrupt"
    assert stack["exception_message"] == ""
    assert stack["frames"][0]["function"] == ""
    assert stack["last_line"] == 3


def test_gap_between_header_and_first_frame():
    lines = {
        1: "Traceback (most recent call last):",
        3: '  File "/d.py", line 5, in h',
        4: "RuntimeError: r",
    }
    result = parse_lines(lines)
    assert result["stacks"] == []
    assert result["pending"][0]["missing_lines"] == [2]
    assert result["pending"][0]["reason"] == "missing_lines"


def test_column_zero_noise_does_not_close_candidate():
    lines = {
        1: "Traceback (most recent call last):",
        2: "INFO something happened",
        3: '  File "/e.py", line 7, in i',
        4: "ERROR nope",  # 全大写，不是异常名
        5: "OSError: real",
    }
    result = parse_lines(lines)
    assert len(result["stacks"]) == 1
    assert result["stacks"][0]["exception_type"] == "OSError"
