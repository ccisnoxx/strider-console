# P2 故障注入覆盖

P2 故障测试按故障边界保留在后端测试中。测试使用真实的控制面协议、文件锁、
HTTP 适配器和受控替身，不把超时或进程退出当成成功。

| 故障 | 覆盖位置 |
| --- | --- |
| MySQL 重启和事务恢复 | `backend/tests/test_stage5_acceptance.py`、`backend/tests/test_redis_identity_restart.py` |
| Redis 重启和身份恢复 | `backend/tests/test_redis_identity_restart.py` |
| NodeAgent 重启和心跳失效 | `backend/tests/test_node_agent.py`、`backend/tests/test_review_5b9b192_regressions.py` |
| 网络分区和未知控制状态 | `backend/tests/test_final_acceptance_boundaries.py`、`backend/tests/test_scheduler_isolation.py` |
| 重复 trigger、START UNKNOWN、STOP 超时 | `backend/tests/test_p2_overlap_policies.py`、`backend/tests/test_p4_auto_recovery.py` |
| 浏览器恢复崩溃和 context 清理 | `backend/tests/test_p2_fault_injection_matrix.py` |
| Artifact 写入中断 | `backend/tests/test_review_5b9b192_regressions.py`、`backend/tests/test_artifact_gc_and_metrics.py` |
| Session lease 过期和 CAS 冲突 | `backend/tests/test_node_helper_and_session_client.py`、`backend/tests/test_redis_session_and_browser_bridge.py` |
| Webhook 永久 4xx 和 dead letter | `backend/tests/test_observability_pipeline.py` |
| Loki 不可达和可恢复游标 | `backend/tests/test_p2_fault_injection_matrix.py`、`backend/tests/test_review_5b9b192_regressions.py` |

运行完整后端验证时使用：

```bash
PYTHONPATH=backend/src:backend .venv/bin/pytest backend/tests -q
```

这些测试只修改临时目录和进程内替身，不会提交、推送或部署。
