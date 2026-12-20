"""平台维护的执行运行器集合（普通 Python 脚本等非框架入口适配层）。"""

from strider_console.runners.node_helper import (
    NodeHelperCallError,
    NodeHelperClient,
    NodeHelperError,
    NodeHelperProtocolError,
    NodeHelperTimeoutError,
)
from strider_console.runners.python_script import (
    PythonScriptRunner,
    ScriptRuntimeConfig,
    make_script_factory,
    resolve_script_paths,
)

from strider_console.runners.browser_session import (
    RedactedBrowserSessionSummary,
    capture_browser_session_state,
    open_restored_browser_context,
    summarize_browser_session,
)
from strider_console.runners.session_client import (
    FileCasSessionStore,
    RedisCasSessionStore,
    SessionCoordinator,
    SessionError,
    SessionManualInterventionRequired,
    SessionRecord,
    SessionStoreAdapter,
)
from strider_console.runners.secret_provider import (
    ExternalSecretProviderAdapter,
    FileSecretProviderAdapter,
    SecretProviderAdapter,
    SecretProviderError,
    secret_provider_from_environment,
)

__all__ = [
    "FileCasSessionStore",
    "NodeHelperCallError",
    "NodeHelperClient",
    "NodeHelperError",
    "NodeHelperProtocolError",
    "NodeHelperTimeoutError",
    "PythonScriptRunner",
    "RedactedBrowserSessionSummary",
    "RedisCasSessionStore",
    "ScriptRuntimeConfig",
    "SessionCoordinator",
    "SessionError",
    "SessionManualInterventionRequired",
    "SessionRecord",
    "SessionStoreAdapter",
    "ExternalSecretProviderAdapter",
    "FileSecretProviderAdapter",
    "SecretProviderAdapter",
    "SecretProviderError",
    "secret_provider_from_environment",
    "capture_browser_session_state",
    "make_script_factory",
    "open_restored_browser_context",
    "resolve_script_paths",
    "summarize_browser_session",
]
