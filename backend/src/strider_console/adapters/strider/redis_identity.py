"""业务 Redis 持久数据集身份。将跨重启稳定身份、数据世代与进程 run_id 分离。"""

import re
from dataclasses import dataclass
from uuid import uuid4

from strider_console.services.resources import redis_key

REDIS_IDENTITY_KEY = "strider:console:dataset_identity"
REDIS_IDENTITY_SCHEMA = "1"
DATASET_ID_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,63}")
_GEN_RE = re.compile(r"[1-9][0-9]{0,17}")

_ENSURE_LUA = """
local key, schema, dataset_id, generation = KEYS[1], ARGV[1], ARGV[2], ARGV[3]
if redis.call('EXISTS', key) == 0 then
    redis.call('HSET', key, 'schema_version', schema, 'dataset_id', dataset_id, 'generation', generation)
    return {1, schema, dataset_id, generation}
end
return {
    0,
    redis.call('HGET', key, 'schema_version') or '',
    redis.call('HGET', key, 'dataset_id') or '',
    redis.call('HGET', key, 'generation') or '',
}
"""

_ROTATE_LUA = """
local key, schema, expected_id = KEYS[1], ARGV[1], ARGV[2]
if redis.call('EXISTS', key) == 0 then
    return {'missing'}
end
local cur_schema = redis.call('HGET', key, 'schema_version') or ''
local cur_id = redis.call('HGET', key, 'dataset_id') or ''
local cur_gen = redis.call('HGET', key, 'generation') or ''
if cur_schema ~= schema or cur_id == '' or tonumber(cur_gen) == nil or tonumber(cur_gen) < 1 then
    return {'invalid'}
end
if expected_id ~= '' and cur_id ~= expected_id then
    return {'mismatch'}
end
local next_gen = redis.call('HINCRBY', key, 'generation', 1)
return {'ok', cur_id, tostring(next_gen)}
"""


class RedisIdentityError(ValueError):
    """业务 Redis 持久数据集身份缺失或无效。"""


class RedisIdentityMissing(RedisIdentityError):
    """业务 Redis 尚未初始化持久数据集身份。"""


class RedisIdentityInvalid(RedisIdentityError):
    """业务 Redis 持久数据集身份格式非法或与期望冲突。"""


@dataclass(frozen=True)
class RedisIdentity:
    dataset_id: str
    generation: int
    process_run_id: str


def _text(value) -> str | None:
    if isinstance(value, bytes):
        try:
            return value.decode("utf-8")
        except UnicodeDecodeError:
            return None
    return value if isinstance(value, str) else None


def _process_run_id(client) -> str:
    info = client.info("server")
    run_id = _text(info.get("run_id")) if isinstance(info, dict) else None
    if not run_id:
        raise RedisIdentityInvalid("redis_process_run_id_missing")
    return run_id


def _parse_fields(schema_raw, dataset_raw, generation_raw, process_run_id: str) -> RedisIdentity:
    schema = _text(schema_raw)
    dataset_id = _text(dataset_raw)
    generation_text = _text(generation_raw)
    if (
        schema != REDIS_IDENTITY_SCHEMA
        or not dataset_id
        or not DATASET_ID_RE.fullmatch(dataset_id)
        or not generation_text
        or not _GEN_RE.fullmatch(generation_text)
    ):
        raise RedisIdentityInvalid("redis_identity_invalid")
    return RedisIdentity(
        dataset_id=dataset_id,
        generation=int(generation_text),
        process_run_id=process_run_id,
    )


def read_redis_identity(client) -> RedisIdentity:
    """严格只读地读取持久数据集身份与当前进程 run_id；绝不在只读路径自动创建。"""
    raw = client.hgetall(REDIS_IDENTITY_KEY)
    if not raw:
        raise RedisIdentityMissing("queue_identity_missing")
    decoded = {}
    for k, v in raw.items():
        tk = _text(k)
        if tk is not None:
            decoded[tk] = v
    return _parse_fields(
        decoded.get("schema_version"),
        decoded.get("dataset_id"),
        decoded.get("generation"),
        _process_run_id(client),
    )


def ensure_redis_identity(
    client, dataset_id: str | None = None, *, generation: int = 1
) -> RedisIdentity:
    """显式初始化业务 Redis 持久数据集身份。已存在且冲突时拒绝覆盖。"""
    if type(generation) is not int or generation < 1:
        raise RedisIdentityInvalid("invalid_generation")
    target_id = f"ds_{uuid4().hex}" if dataset_id is None else dataset_id
    if not isinstance(target_id, str) or not DATASET_ID_RE.fullmatch(target_id):
        raise RedisIdentityInvalid("invalid_dataset_id")
    script = client.register_script(_ENSURE_LUA)
    created, schema_raw, cur_id_raw, cur_gen_raw = script(
        keys=[REDIS_IDENTITY_KEY],
        args=[REDIS_IDENTITY_SCHEMA, target_id, str(generation)],
    )
    identity = _parse_fields(schema_raw, cur_id_raw, cur_gen_raw, _process_run_id(client))
    if not created:
        if dataset_id is not None and identity.dataset_id != dataset_id:
            raise RedisIdentityInvalid("dataset_id_conflict")
        if identity.generation != generation:
            raise RedisIdentityInvalid("dataset_generation_conflict")
    return identity


def rotate_redis_generation(client, *, expected_dataset_id: str | None = None) -> RedisIdentity:
    """在克隆、回档切换或迁移后递增数据集世代，使旧世代运行无法静默继续结算。"""
    if expected_dataset_id is not None and (
        not isinstance(expected_dataset_id, str) or not DATASET_ID_RE.fullmatch(expected_dataset_id)
    ):
        raise RedisIdentityInvalid("invalid_dataset_id")
    script = client.register_script(_ROTATE_LUA)
    result = script(
        keys=[REDIS_IDENTITY_KEY],
        args=[REDIS_IDENTITY_SCHEMA, expected_dataset_id or ""],
    )
    status = _text(result[0]) if result else None
    if status == "missing":
        raise RedisIdentityMissing("queue_identity_missing")
    if status != "ok":
        raise RedisIdentityInvalid("dataset_rotation_rejected")
    return _parse_fields(REDIS_IDENTITY_SCHEMA, result[1], result[2], _process_run_id(client))


def matches_redis_binding(
    resource_keys,
    identity: RedisIdentity,
    db: int,
    namespace: str,
    *,
    kinds: tuple[str, ...] = ("queue", "outbox"),
) -> bool:
    """按持久数据集 ID 与世代核对冻结资源键，不依赖易变的进程 run_id。"""
    return all(
        redis_key(identity.dataset_id, db, kind, namespace, generation=identity.generation)
        in resource_keys
        for kind in kinds
    )


def _cli(argv: list[str] | None = None) -> int:
    import argparse
    import json
    import sys

    from redis import Redis

    parser = argparse.ArgumentParser(
        prog="python -m strider_console.adapters.strider.redis_identity",
        description="初始化、查看或轮换业务 Redis 的持久数据集身份",
    )
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=6379)
    parser.add_argument("--db", type=int, default=0)
    parser.add_argument("--username", default=None)
    parser.add_argument("--password", default=None)
    parser.add_argument("--ssl", action="store_true")
    sub = parser.add_subparsers(dest="command", required=True)
    init_cmd = sub.add_parser("init", help="初始化业务 Redis 持久数据集身份（已存在且冲突时不覆盖）")
    init_cmd.add_argument("--dataset-id", default=None)
    init_cmd.add_argument("--generation", type=int, default=1)
    sub.add_parser("show", help="只读查看当前业务 Redis 持久数据集身份")
    rot_cmd = sub.add_parser("rotate", help="在克隆、旧备份恢复或迁移切换后递增数据集世代")
    rot_cmd.add_argument("--expected-dataset-id", default=None)

    args = parser.parse_args(argv)
    endpoint = {"host": args.host, "port": args.port, "db": args.db, "ssl": args.ssl}
    if args.username is not None:
        endpoint["username"] = args.username
    if args.password is not None:
        endpoint["password"] = args.password
    try:
        with Redis(
            **endpoint, decode_responses=True, socket_connect_timeout=2, socket_timeout=2
        ) as client:
            if args.command == "show":
                ident = read_redis_identity(client)
            elif args.command == "init":
                ident = ensure_redis_identity(
                    client, args.dataset_id, generation=args.generation
                )
            else:
                ident = rotate_redis_generation(
                    client, expected_dataset_id=args.expected_dataset_id
                )
    except RedisIdentityError as exc:
        print(json.dumps({"error": str(exc)}, ensure_ascii=False), file=sys.stderr)
        return 1
    print(
        json.dumps(
            {
                "dataset_id": ident.dataset_id,
                "generation": ident.generation,
                "process_run_id": ident.process_run_id,
            },
            ensure_ascii=False,
        )
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(_cli())
