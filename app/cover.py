"""最小集合覆盖求解（候选规模 <= 16，位掩码暴力枚举）。

每个候选副本对应一个位掩码，表示它当前能以完整堆栈覆盖的目标组；
本模块返回覆盖全部目标组所需的最少副本。副本数最多 16，最坏只需枚举
2^16 = 65535 个子集，直接按规模从小到大枚举即可保证最优；
同规模的平局按 run_id 字典序取第一个，结果确定、可复测。
"""

from __future__ import annotations

from itertools import combinations


def minimum_cover(
    coverage: dict[str, int], universe_mask: int
) -> list[str] | None:
    """求覆盖 ``universe_mask`` 全部位的最少 run_id 列表。

    :param coverage: run_id -> 该副本覆盖的目标组位掩码
    :param universe_mask: 全部目标组的位掩码（位 i 对应第 i 个目标组）
    :return: 最少副本（按字典序），无法全覆盖时返回 ``None``
    """
    if universe_mask == 0:
        return []
    runs = sorted(coverage)
    for size in range(1, len(runs) + 1):
        for combo in combinations(runs, size):
            mask = 0
            for run_id in combo:
                mask |= coverage[run_id]
            if mask == universe_mask:
                return list(combo)
    return None
