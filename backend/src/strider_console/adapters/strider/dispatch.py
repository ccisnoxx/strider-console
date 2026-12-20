"""固定部署的 START / STOP 控制入口。Web 和迁移进程不导入此模块。"""

import json
from importlib.metadata import version

from redis import Redis, RedisError
from redis.backoff import NoBackoff
from redis.retry import Retry
from strider_console import control_compat as control

from strider_console.adapters.strider.evidence import execution_observation, settlement
from strider_console.io_deadline import IoDeadlineExceeded, remaining_io_timeout
from strider_console.manifest import uses_nodes
from strider_console.profiles import BUILTIN_PROFILES, DEFAULT_PROFILE_NAME, profile_redis_key
from strider_console.release_manifest import IncompatibleStriderError, probe_installed_strider
from strider_console.services.publications import live, node_namespace
from strider_console.services.run_directives import (
    DIRECTIVE_TTL_SECONDS,
    assert_required_directives,
    build_run_directives,
    canonical_json_bytes,
    run_directive_redis_key,
)
from strider_console.services.snapshots import request_digest


class Unavailable(Exception):
    """没有匹配的可信路由；未调用控制端。"""


class Unconfirmed(Exception):
    """调用可能已生效，只能查询。"""


class Conflict(Exception):
    """身份不一致，需人工核对。"""


class RejectedRecovery(Exception):
    """框架原子交接明确拒绝；不重试。"""


class AtCapacity(Exception):
    """框架明确拒绝，未创建。"""


class Control:
    def __init__(self, routes: dict):
        self.version = version("strider")
        try:
            self.capabilities = probe_installed_strider()["capabilities"]
        except IncompatibleStriderError as exc:
            raise RuntimeError(str(exc)) from exc
        for route in routes.values():
            if isinstance(route, dict) and "terminal_retention_seconds" in route:
                seconds = route["terminal_retention_seconds"]
                if type(seconds) is not int or seconds <= 0:
                    raise ValueError("终态保留窗口必须为正整数秒")
        self.routes = routes

    def retention(self, snapshot):
        route = self.routes.get(snapshot["deployment"]["id"])
        return route.get("terminal_retention_seconds") if isinstance(route, dict) else None

    def bind(self, snapshot: dict, *, sending: bool) -> control.RunService:
        """只构造客户端，调用方在提交 SENDING 后才能发出创建请求。"""
        dep, release = snapshot["deployment"], snapshot["release"]
        route = self.routes.get(dep["id"])
        node = dep.get("node")
        if uses_nodes(dep) != bool(node):
            raise Unavailable
        base = dep["namespace"]
        if node:
            base = dep["base_namespace"]
            if dep["namespace"] != node_namespace(base, node["id"]):
                raise Conflict
        if not isinstance(route, dict) or (
            route.get("backend", "local") != dep.get("backend", "local")
            or route.get("control_ref") != dep["control_ref"]
            or route.get("namespace") != base
            or route.get("release_id") != release["id"]
            or release["framework_version"] != self.version
            or not isinstance(route.get("registry"), dict)
            or request_digest(route["registry"]) != release["registry_digest"]
            or snapshot["entry"] not in route["registry"]
            or (sending and route.get("ready") is not True)
        ):
            raise Unavailable
        if (
            sending
            and "identity" in dep
            and (
                route.get("image_digest") != release["image_digest"]
                or route.get("config_revision") != dep["config_revision"]
                or route.get("binding_revision") != dep["binding_revision"]
                or not live(dep["id"], dep["identity"])
            )
        ):
            raise Unavailable
        # 客户端重试也会越过平台的发送边界。连接设置只能来自受信任的部署配置。
        endpoint = route.get("redis")
        if (
            not isinstance(endpoint, dict)
            or not endpoint.get("host")
            or endpoint.keys() - {"host", "port", "db", "username", "password", "ssl"}
        ):
            raise Unavailable
        timeout = remaining_io_timeout(2.0)
        client = Redis(
            **endpoint,
            retry=Retry(NoBackoff(), 0),
            socket_timeout=timeout,
            socket_connect_timeout=timeout,
        )
        return control.RunService(
            control.RedisRunStore(client, dep["namespace"]),
            control.RedisCommandQueue(client, dep["namespace"]),
            allowed_spiders=route["registry"],
            max_active_runs=node["capacity"] if node else route.get("max_active_runs"),
        )

    def group(self, snapshot, client):
        from strider_console.adapters.strider.redis_identity import (
            RedisIdentityError,
            matches_redis_binding,
            read_redis_identity,
        )

        plan = control.CooperationPlan.from_dict(snapshot["cooperation"])
        group = control.RedisCooperation(client, snapshot["entry"], plan, snapshot["parameters"])
        try:
            ident = read_redis_identity(client)
        except RedisIdentityError as exc:
            raise Conflict from exc
        db = self.routes[snapshot["deployment"]["id"]]["business"]["redis"].get("db", 0)
        if not matches_redis_binding(snapshot["resource_keys"], ident, db, group.namespace):
            raise Conflict
        return group

    def business_client(self, snapshot):
        endpoint = self.routes[snapshot["deployment"]["id"]]["business"]["redis"]
        timeout = remaining_io_timeout(2.0)
        return Redis(
            **endpoint,
            decode_responses=True,
            socket_timeout=timeout,
            socket_connect_timeout=timeout,
        )

    def prepare_group(self, snapshot):
        try:
            with self.business_client(snapshot) as client:
                self.group(snapshot, client).prepare()
        except RedisError as exc:
            raise Unavailable from exc
        except ValueError as exc:
            raise Conflict from exc

    @staticmethod
    def observe(
        service: control.RunService,
        snapshot: dict,
        digest: str,
        *,
        sending: bool,
        checkpoint_in: dict | None = None,
    ) -> dict:
        run_id = snapshot["control_run_id"]
        try:
            if sending:
                options = {}
                if "cooperation" in snapshot:
                    options["cooperation"] = control.CooperationPlan.from_dict(
                        snapshot["cooperation"]
                    )
                if "recovery_plan" in snapshot:
                    options["recovery_plan"] = control.RecoveryPlan(**snapshot["recovery_plan"])
                    options["previous_control_run_id"] = snapshot.get("recovery", {}).get(
                        "previous_control_run_id"
                    )
                dep = snapshot.get("deployment") or {}
                prof_snap = snapshot.get("resource_profile")
                members = snapshot.get("members") or []
                is_seeder = bool(
                    members and snapshot.get("execution_id") == members[0].get("execution_id")
                )
                effective_prof_name = (
                    DEFAULT_PROFILE_NAME
                    if is_seeder
                    else (prof_snap.get("name") if isinstance(prof_snap, dict) else None)
                )
                if dep.get("node") and effective_prof_name in BUILTIN_PROFILES:
                    # 仅向节点控制命名空间写入白名单模板名与摘要指针，严禁透传原始 Docker CLI 参数；
                    # 协作组 seeder 仅占 1 槽且可落普通节点，容器资源固定采用默认轻量模板防止超卖。
                    service.store.redis_client.set(
                        profile_redis_key(dep["namespace"], run_id),
                        json.dumps({"profile": effective_prof_name, "digest": digest}, separators=(",", ":")),
                        ex=7 * 86400,
                    )
                directives = build_run_directives(
                    snapshot, digest=digest, checkpoint_in=checkpoint_in
                )
                assert_required_directives(run_id, directives)
                if directives is not None:
                    service.store.redis_client.set(
                        run_directive_redis_key(dep["namespace"], run_id),
                        canonical_json_bytes(directives),
                        ex=DIRECTIVE_TTL_SECONDS,
                    )
                result = service.create_run_once(
                    run_id, snapshot["entry"], snapshot["parameters"], digest, **options
                )
                record = result.record
                source = "created" if result.created else "existing"
            else:
                record = service.get_run(run_id)
                source = "lookup"
        except control.QuotaExceededError as exc:
            raise AtCapacity from exc
        except control.RunIdentityConflictError as exc:
            raise Conflict from exc
        except control.RunCreationUnconfirmedError as exc:
            raise Unconfirmed("creation_unconfirmed") from exc
        except RedisError as exc:
            raise Unconfirmed("control_unavailable") from exc
        except (KeyError, TypeError, ValueError) as exc:
            if (
                sending
                and "recovery_plan" in snapshot
                and isinstance(exc, control.RecoveryRejectedError)
            ):
                raise RejectedRecovery from exc
            # 旧记录或损坏的 Redis 内容可能在反序列化时失败。
            raise Unconfirmed("invalid_record") from exc
        finally:
            service.store.redis_client.close()

        return Control._checked(record, snapshot, digest, source)

    @staticmethod
    def stop(service: control.RunService, snapshot: dict, digest: str) -> dict:
        run_id = snapshot["control_run_id"]
        try:
            # 即使上一调用是成功的创建，响应也可能迟到。写入前重读原身份。
            record = service.get_run(run_id)
            current = Control._checked(record, snapshot, digest, "lookup")
            if record.status.is_terminal or record.status == control.RunStatus.STOPPING:
                return current
            # 框架以 CAS 处理与自然结束的竞争，返回值可能已经是成功终态。
            return Control._checked(service.stop_run(run_id), snapshot, digest, "stop")
        except control.RunIdentityConflictError as exc:
            raise Conflict from exc
        except RedisError as exc:
            raise Unconfirmed("control_unavailable") from exc
        except (KeyError, TypeError, ValueError) as exc:
            raise Unconfirmed("invalid_record") from exc
        except RuntimeError as exc:
            # transition 在 Redis CAS 竞争耗尽时抛 RuntimeError。
            if not str(exc).startswith("Redis CAS transition failed after retries"):
                raise
            raise Unconfirmed("transition_contended") from exc
        finally:
            service.store.redis_client.close()

    @staticmethod
    def _checked(record, snapshot, digest, source):
        run_id = snapshot["control_run_id"]
        if record is None:
            raise Unconfirmed("not_found")
        if not record.request_digest:
            raise Unconfirmed("missing_digest")
        if (
            record.run_id != run_id
            or record.request_digest != digest
            or record.spider_name != snapshot["entry"]
            or request_digest(record.parameters) != request_digest(snapshot["parameters"])
        ):
            raise Conflict
        node = snapshot["deployment"].get("node")
        if node and record.owner_epoch and (
            record.execution_backend != "docker" or record.host_id != node["id"]
        ):
            raise Conflict
        plan = snapshot.get("cooperation")
        if hasattr(record, "cooperation") or plan is not None:
            expected_coop = control.CooperationPlan.from_dict(plan) if plan else None
            if getattr(record, "cooperation", None) != expected_coop:
                raise Conflict
        expected_context = None
        if "recovery_plan" in snapshot:
            previous = snapshot.get("recovery", {})
            expected_context = control.RunContext(
                run_id,
                snapshot["runtime_run_id"],
                control.RecoveryPlan(**snapshot["recovery_plan"]),
                previous.get("previous_control_run_id"),
                previous.get("resume_from", 0),
            )
        if hasattr(record, "run_context") or expected_context is not None:
            if getattr(record, "run_context", None) != expected_context:
                raise Conflict
        return {
            "source": source,
            "control_run_id": run_id,
            "request_digest": digest,
            "status": record.status.value,
            "owner_epoch": record.owner_epoch,
            "observation": execution_observation(record),
        }

    def inspect_settlement(
        self,
        snapshot,
        result,
        *,
        watermarks=None,
        batch_limit: int | None = None,
        time_budget_sec: float | None = None,
    ):
        if "cooperation" in snapshot:
            return None  # 必须由全组对账读取一次共享库存，不能按单个回执裁决。
        try:
            remaining_io_timeout(2.0)
        except IoDeadlineExceeded:
            return None
        observation = result.get("observation")
        if (
            observation
            and observation["exit_proof"]
            and control.RunStatus(result["status"]).is_terminal
        ):
            return settlement(
                self.routes[snapshot["deployment"]["id"]],
                snapshot,
                watermarks=watermarks,
                batch_limit=batch_limit,
                time_budget_sec=time_budget_sec,
                owner_epoch=result.get("owner_epoch"),
                exit_code=observation["exit_proof"].get("exit_code"),
                control_status=result.get("status"),
            )
        if (
            observation
            and snapshot.get("spider_kind") in ("TaskSpider", "BatchSpider")
            and result["status"] in ("running", "stopping")
        ):
            return settlement(self.routes[snapshot["deployment"]["id"]], snapshot, tasks_only=True)
        return None
