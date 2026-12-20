"""P2 / WP1 回归测试：清单多类型参数（integer/boolean/enum/string）、安全护栏、partition_mutex 约束与 Strider 派发兼容。"""

from __future__ import annotations

import pytest
from strider import control

from strider_console.manifest import (
    Boolean,
    BoundedString,
    Enum,
    Integer,
    ManifestError,
    parse_manifest,
)
from strider_console.services.snapshots import request_digest


def _manifest_with_params(props_yaml: str, resources_yaml: str = "") -> str:
    return (
        "apiVersion: strider.console/v1\n"
        "project: p2_params\n"
        "framework:\n"
        "  name: strider\n"
        "  version: 1.0.0a2+st402.1\n"
        "spiders:\n"
        "  - name: books\n"
        "    kind: Spider\n"
        "    factory: p2_params.workers:build_books\n"
        "    execution:\n"
        "      mode: oneshot\n"
        "      replicas: 1\n"
        "    queue:\n"
        "      scope: run\n"
        "    recovery:\n"
        "      mode: none\n"
        "    connections:\n"
        "      - app_redis\n"
        "      - app_mysql\n"
        f"{resources_yaml}"
        "    parameters:\n"
        "      type: object\n"
        "      additionalProperties: false\n"
        "      properties:\n"
        f"{props_yaml}"
    )


def test_parse_and_resolve_all_four_parameter_types():
    doc = _manifest_with_params(
        """        threads:
          type: integer
          minimum: 1
          maximum: 8
          default: 2
        full_sync:
          type: boolean
          default: false
        region:
          type: enum
          values: [cn, us, eu]
          default: cn
        target_date:
          type: string
          minLength: 10
          maxLength: 10
          pattern: "[0-9]{4}-[0-9]{2}-[0-9]{2}"
          default: "2026-12-16"
"""
    )
    manifest = parse_manifest(doc)
    spider = manifest.spiders["books"]
    assert isinstance(spider.properties["threads"], Integer)
    assert isinstance(spider.properties["full_sync"], Boolean)
    assert isinstance(spider.properties["region"], Enum)
    assert isinstance(spider.properties["target_date"], BoundedString)

    # 默认值与合法覆盖解析
    assert spider.resolve({}) == {
        "threads": 2,
        "full_sync": False,
        "region": "cn",
        "target_date": "2026-12-16",
    }
    resolved = spider.resolve(
        {"threads": 4, "full_sync": True, "region": "eu", "target_date": "2026-12-20"}
    )
    assert resolved == {
        "threads": 4,
        "full_sync": True,
        "region": "eu",
        "target_date": "2026-12-20",
    }

    # 导出给前端的 schema 均带显式 type 且保留 integer 既有字段
    assert spider.properties["threads"].to_schema() == {
        "type": "integer",
        "minimum": 1,
        "maximum": 8,
        "default": 2,
    }
    assert spider.properties["full_sync"].to_schema() == {"type": "boolean", "default": False}
    assert spider.properties["region"].to_schema() == {
        "type": "enum",
        "values": ["cn", "us", "eu"],
        "default": "cn",
    }
    assert spider.properties["target_date"].to_schema() == {
        "type": "string",
        "minLength": 10,
        "maxLength": 10,
        "pattern": "[0-9]{4}-[0-9]{2}-[0-9]{2}",
        "default": "2026-12-16",
    }

    # 类型严格隔离：bool 不能冒充 integer，int 不能冒充 boolean，非法 enum/pattern 拒绝
    with pytest.raises(ManifestError):
        spider.resolve({"threads": True})
    with pytest.raises(ManifestError):
        spider.resolve({"full_sync": 1})
    with pytest.raises(ManifestError):
        spider.resolve({"region": "jp"})
    with pytest.raises(ManifestError):
        spider.resolve({"target_date": "2026/12/20"})
    with pytest.raises(ManifestError):
        spider.resolve({"target_date": "2026-12-20\n"})


def test_sensitive_keys_credential_values_and_unsafe_regex_rejected():
    # 敏感键名拒绝
    for bad_key in ("api_token", "proxy_secret", "db_dsn", "session_cookie", "user_pass"):
        doc = _manifest_with_params(
            f"""        {bad_key}:
          type: string
          maxLength: 32
          default: "ok"
"""
        )
        with pytest.raises(ManifestError):
            parse_manifest(doc)

    # 凭据样式值拒绝（默认值与运行时覆盖）
    doc = _manifest_with_params(
        """        note:
          type: string
          maxLength: 64
          default: "normal"
"""
    )
    spider = parse_manifest(doc)
    for secret_val in (
        "https://user:pass@proxy.internal:8080",
        "Bearer abcdef123456",
        "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9",
    ):
        with pytest.raises(ManifestError):
            spider.spiders["books"].resolve({"note": secret_val})

    # 超长 maxLength (>128) 与危险嵌套量词正则拒绝
    with pytest.raises(ManifestError):
        parse_manifest(
            _manifest_with_params(
                """        note:
          type: string
          maxLength: 256
          default: ""
"""
            )
        )
    with pytest.raises(ManifestError):
        parse_manifest(
            _manifest_with_params(
                """        note:
          type: string
          maxLength: 32
          pattern: "(a+)+"
          default: "a"
"""
            )
        )


def test_partition_mutex_parameter_type_restrictions():
    # 安全 enum 允许作为 partition_param
    ok_doc = _manifest_with_params(
        """        region:
          type: enum
          values: [cn_east, us_west]
          default: cn_east
""",
        resources_yaml=(
            "    resources:\n"
            "      sink_lock: partition_mutex\n"
            "      partition_param: region\n"
            "      partition_column: region_code\n"
        ),
    )
    m = parse_manifest(ok_doc)
    assert m.spiders["books"].resource_policy.as_frozen({"region": "cn_east"}) == {
        "sink_lock": "partition_mutex",
        "partition_param": "region",
        "partition_column": "region_code",
        "partition_value": "cn_east",
    }

    # boolean / string / 含不安全字符的 enum 均禁止作为 partition_param
    for props, param in [
        (
            "        flag:\n          type: boolean\n          default: false\n",
            "flag",
        ),
        (
            "        tag:\n          type: string\n          maxLength: 16\n          default: a\n",
            "tag",
        ),
        (
            '        site:\n          type: enum\n          values: ["ok", "has space"]\n          default: "ok"\n',
            "site",
        ),
    ]:
        bad_doc = _manifest_with_params(
            props,
            resources_yaml=(
                "    resources:\n"
                "      sink_lock: partition_mutex\n"
                f"      partition_param: {param}\n"
                "      partition_column: part_col\n"
            ),
        )
        with pytest.raises(ManifestError):
            parse_manifest(bad_doc)


def test_strider_control_accepts_extended_parameter_types_end_to_end(redis_factory):
    doc = _manifest_with_params(
        """        threads:
          type: integer
          minimum: 1
          maximum: 8
          default: 2
        full_sync:
          type: boolean
          default: true
        region:
          type: enum
          values: [cn, us]
          default: us
        batch_tag:
          type: string
          maxLength: 32
          pattern: "[a-z0-9_-]+"
          default: "daily_1"
"""
    )
    spider = parse_manifest(doc).spiders["books"]
    params = spider.resolve({"threads": 4, "full_sync": False, "region": "cn", "batch_tag": "run-9"})
    digest = request_digest(params)
    redis_instance = redis_factory("p2_params_ctrl")

    with redis_instance.client(decode_responses=False) as client:
        ns = "p2_params:test:rel1:local:dep1"
        svc = control.RunService(
            control.RedisRunStore(client, ns),
            control.RedisCommandQueue(client, ns),
            allowed_spiders={"books": spider.factory},
        )
        res = svc.create_run_once("run_" + "a" * 32, "books", params, digest)
        assert res.created is True
        assert res.record.parameters == params
        assert res.record.request_digest == digest


def test_review_regressions_redos_ast_safe_int_bounds_and_sensitive_keys():
    # 1. ReDoS AST 防护：拦截非紧邻嵌套量词、循环内分支、过多无界量词与超大重复次数
    for bad_pat in ("((a+))+", "(a+a)+", "(a|aa)+", "a*b*c*d*", "a{500}"):
        doc = _manifest_with_params(
            f"""        tag:
          type: string
          maxLength: 32
          pattern: "{bad_pat}"
          default: "a"
"""
        )
        with pytest.raises(ManifestError):
            parse_manifest(doc)

    # 安全正则（顶层枚举分支、单次可选分组）应正常通过
    ok_doc = _manifest_with_params(
        """        locale:
          type: string
          maxLength: 16
          pattern: "^(zh|en)-[A-Z]{2}$"
          default: "zh-CN"
        author_id:
          type: string
          maxLength: 32
          pattern: '^[a-z]+(\\.[a-z]+)?$'
          default: "alice.wu"
"""
    )
    sp = parse_manifest(ok_doc).spiders["books"]
    assert sp.resolve({}) == {"locale": "zh-CN", "author_id": "alice.wu"}

    # 2. 整数参数边界不得超过 JS 安全整数 ±(2^53 - 1)
    big_int_doc = _manifest_with_params(
        """        shard:
          type: integer
          minimum: 0
          maximum: 9007199254740992
          default: 1
"""
    )
    with pytest.raises(ManifestError):
        parse_manifest(big_int_doc)

    # 3. 凭据键名扩展覆盖 api_key / apikey / access_key / authorization / auth_header
    for bad_key in ("api_key", "apikey", "access_key", "authorization", "auth_header"):
        doc = _manifest_with_params(
            f"""        {bad_key}:
          type: string
          maxLength: 32
          default: "v"
"""
        )
        with pytest.raises(ManifestError):
            parse_manifest(doc)
