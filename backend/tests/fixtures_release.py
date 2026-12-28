"""当前部署样本跟随联合清单。历史版本和不兼容样本保留显式版本。"""

from strider_console.release_manifest import load_release_manifest

CURRENT_STRIDER_VERSION = load_release_manifest()["strider"]["version"]
