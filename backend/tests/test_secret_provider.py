"""SecretProvider metadata-only 预检和运行期 resolve 合同测试。"""

from __future__ import annotations

import json

import pytest

from strider_console.runners.secret_provider import (
    ExternalSecretProviderAdapter,
    SecretProviderAdapter,
    SecretProviderError,
    FileSecretProviderAdapter,
)


def test_secret_provider_preflight_never_resolves_secret():
    resolve_calls: list[str] = []
    provider = ExternalSecretProviderAdapter(
        lambda ref: {
            "version": 4,
            "expires_at": 1_900_000_000.0,
            "capabilities": ["read_once"],
        },
        lambda ref: resolve_calls.append(ref) or "TOP_SECRET_VALUE",
        provider_name="vault",
    )

    probe = provider.preflight("api_key")

    assert probe == {
        "provider": "vault",
        "reachable": True,
        "secret_ref_exists": True,
        "version": 4,
        "expires_at": 1_900_000_000.0,
        "capabilities": ["read_once"],
    }
    assert resolve_calls == []
    assert "TOP_SECRET_VALUE" not in repr(probe)
    assert provider.resolve("api_key") == "TOP_SECRET_VALUE"
    assert resolve_calls == ["api_key"]


def test_secret_provider_missing_metadata_is_reachable_but_absent():
    provider = ExternalSecretProviderAdapter(lambda _ref: None, lambda _ref: b"secret")

    assert provider.preflight("missing") == {
        "provider": "external",
        "reachable": True,
        "secret_ref_exists": False,
        "version": None,
        "expires_at": None,
        "capabilities": ["read_once"],
    }


def test_secret_provider_empty_metadata_mapping_still_means_reference_exists():
    provider = ExternalSecretProviderAdapter(lambda _ref: {}, lambda _ref: "secret")

    probe = provider.preflight("empty_metadata")

    assert probe["secret_ref_exists"] is True
    assert probe["capabilities"] == ["read_once"]


def test_file_secret_provider_adapter_keeps_metadata_and_value_paths_separate(tmp_path):
    metadata = tmp_path / "metadata.json"
    values = tmp_path / "values"
    values.mkdir()
    metadata.write_text(json.dumps({"api_key": {"version": 2, "capabilities": ["read_once"]}}), encoding="utf-8")
    (values / "api_key").write_bytes(b"TOP_SECRET")

    provider = FileSecretProviderAdapter(metadata, values, provider_name="vault-file")

    assert provider.preflight("api_key")["provider"] == "vault-file"
    assert provider.resolve("api_key") == b"TOP_SECRET"


def test_secret_provider_rejects_invalid_metadata_and_values():
    invalid_metadata = ExternalSecretProviderAdapter(lambda _ref: {"capabilities": ["", 3]}, lambda _ref: "x")
    with pytest.raises(SecretProviderError) as invalid:
        invalid_metadata.preflight("secret_a")
    assert invalid.value.error_code == "secret_provider_probe_invalid"

    invalid_value = ExternalSecretProviderAdapter(lambda _ref: {}, lambda _ref: {"secret": "x"})
    with pytest.raises(SecretProviderError) as value_error:
        invalid_value.resolve("secret_a")
    assert value_error.value.error_code == "secret_provider_invalid_value"


def test_secret_provider_resolver_exception_maps_to_unavailable_reason():
    provider = ExternalSecretProviderAdapter(
        lambda _ref: {"version": 1},
        lambda _ref: (_ for _ in ()).throw(RuntimeError("upstream timeout")),
    )

    with pytest.raises(SecretProviderError) as error:
        provider.resolve("secret_a")

    assert error.value.error_code == "secret_provider_unavailable"
    assert "upstream timeout" not in str(error.value)


def test_secret_provider_adapter_requires_metadata_and_resolve_contract():
    class IncompleteProvider(SecretProviderAdapter):
        def fetch_metadata(self, ref):
            return None

        def resolve(self, ref):
            return b"secret"

    assert IncompleteProvider().preflight("secret_a")["secret_ref_exists"] is False

    provider = ExternalSecretProviderAdapter(lambda _ref: None, lambda _ref: "x")
    with pytest.raises(ValueError):
        provider.preflight("../escape")
    with pytest.raises(ValueError):
        provider.resolve("../escape")
