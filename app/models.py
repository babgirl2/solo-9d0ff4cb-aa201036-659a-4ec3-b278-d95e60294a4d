"""状态常量与中文展示映射。"""
from __future__ import annotations

# 部署状态
DEP_PENDING = "PENDING"        # 调度中
DEP_AVAILABLE = "AVAILABLE"    # 全部副本确认加载，可用
DEP_FAILED = "FAILED"          # 失败（可重试）
DEP_UNVERIFIED = "UNVERIFIED"  # 待核：超时/失联/对账不一致，保留占用

DEP_STATUS_CN = {
    DEP_PENDING: "调度中",
    DEP_AVAILABLE: "可用",
    DEP_FAILED: "失败",
    DEP_UNVERIFIED: "待核",
}

# 副本状态
REP_PENDING = "PENDING"        # 已预留显存，待下发加载
REP_LOADING = "LOADING"        # 已下发，等待节点确认
REP_LOADED = "LOADED"          # 节点确认加载完成
REP_LOAD_FAILED = "LOAD_FAILED"      # 节点明确返回加载失败（不保留占用）
REP_TIMEOUT = "TIMEOUT"              # 加载超时/调用失联，保留占用待核
REP_UNVERIFIED = "UNVERIFIED"        # 对账不一致，保留占用待核
REP_RELEASING = "RELEASING"          # 已请求卸载/撤销旧加载，等待确认释放
REP_RELEASED = "RELEASED"            # 对账确认已释放，显存可重新分配

REP_STATUS_CN = {
    REP_PENDING: "待加载",
    REP_LOADING: "加载中",
    REP_LOADED: "已加载",
    REP_LOAD_FAILED: "加载失败",
    REP_TIMEOUT: "超时待核",
    REP_UNVERIFIED: "待核",
    REP_RELEASING: "释放中",
    REP_RELEASED: "已释放",
}

REP_BADGE = {
    REP_PENDING: "secondary",
    REP_LOADING: "info",
    REP_LOADED: "success",
    REP_LOAD_FAILED: "danger",
    REP_TIMEOUT: "warning",
    REP_UNVERIFIED: "warning",
    REP_RELEASING: "info",
    REP_RELEASED: "secondary",
}
DEP_BADGE = {
    DEP_PENDING: "info",
    DEP_AVAILABLE: "success",
    DEP_FAILED: "danger",
    DEP_UNVERIFIED: "warning",
}

# 一致性核查状态
CHECK_RUNNING = "RUNNING"            # 核查进行中，等待两份结果
CHECK_CONSISTENT = "CONSISTENT"      # 两份结果都到达且一致
CHECK_DIFFERENT = "DIFFERENT"        # 两份结果都到达但存在差异
CHECK_UNDECIDABLE = "UNDECIDABLE"    # 失联/撤副本/轮次变化，无法判定

CHECK_STATUS_CN = {
    CHECK_RUNNING: "核查中",
    CHECK_CONSISTENT: "结果一致",
    CHECK_DIFFERENT: "结果差异",
    CHECK_UNDECIDABLE: "无法判定",
}

CHECK_BADGE = {
    CHECK_RUNNING: "info",
    CHECK_CONSISTENT: "success",
    CHECK_DIFFERENT: "danger",
    CHECK_UNDECIDABLE: "warning",
}

# 核查中单节点结果状态
CHK_PENDING = "PENDING"              # 已发起，等待响应
CHK_RECEIVED = "RECEIVED"            # 已收到推理结果
CHK_NODE_LOST = "NODE_LOST"          # 传输层失联（节点真实状态不可知）
CHK_NODE_ERROR = "NODE_ERROR"        # 显式 HTTP 失败（含副本已撤销/旧轮次 409）
CHK_SUPERSEDED = "SUPERSEDED"        # 被更新的核查取代
CHK_TIMED_OUT = "TIMED_OUT"          # 等待超过核查超时

CHK_RESULT_CN = {
    CHK_PENDING: "等待中",
    CHK_RECEIVED: "已收到",
    CHK_NODE_LOST: "节点失联",
    CHK_NODE_ERROR: "节点错误",
    CHK_SUPERSEDED: "已被取代",
    CHK_TIMED_OUT: "超时未达",
}
