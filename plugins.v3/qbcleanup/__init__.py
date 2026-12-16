from typing import Any

from app.sdk.plugin import _PluginBase


class QbCleanup(_PluginBase):
    """自用 qBittorrent 清理插件的 MoviePilot V3 入口。"""

    plugin_name = "自用qb删种"
    plugin_desc = "管理 qBittorrent 种子清理任务。"
    plugin_icon = "Moviepilot_A.png"
    plugin_version = "0.1.0"
    plugin_author = "HalfStepTatian"
    author_url = "https://github.com/HalfStepTatian"
    plugin_config_prefix = "qbcleanup_"
    plugin_order = 50
    auth_level = 1

    _enabled = False

    def init_plugin(self, config: dict[str, Any] | None = None) -> None:
        self.stop_service()
        self._enabled = (config or {}).get("enabled") is True

    def get_state(self) -> bool:
        return self._enabled

    def get_api(self) -> list[dict[str, Any]]:
        return []

    def get_form(self) -> tuple[list[dict[str, Any]], dict[str, bool]]:
        return [
            {
                "component": "VForm",
                "content": [
                    {
                        "component": "VSwitch",
                        "props": {"model": "enabled", "label": "启用插件"},
                    },
                    self._status_notice(),
                ],
            }
        ], {"enabled": False}

    def get_page(self) -> list[dict[str, Any]]:
        return [self._status_notice()]

    def _status_notice(self) -> dict[str, Any]:
        return {
            "component": "VAlert",
            "props": {
                "type": "info",
                "variant": "tonal",
                "title": "插件已启用" if self._enabled else "插件已停用",
                "text": "等待接入清理逻辑。当前版本不会删除种子或下载文件。",
            },
        }

    def stop_service(self) -> None:
        self._enabled = False
