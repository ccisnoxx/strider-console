"""集成验收的跨仓固定版本；历史入口保持原候选。"""
import os

FINAL_COMMIT = "6f96104d0bd863a8d477f34138f6746d617b8b1f"
FINAL_VERSION = "1.0.0a2+st402.1"
FINAL = os.environ.get("C1_STRIDER_COMMIT") == FINAL_COMMIT


def expected_commit(commit):
    return FINAL_COMMIT if FINAL else commit


def expected(version):
    return FINAL_VERSION if FINAL else version
