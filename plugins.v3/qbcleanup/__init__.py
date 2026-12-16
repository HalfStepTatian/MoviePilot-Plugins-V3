"""按添加时间清理 MoviePilot 中指定的 qBittorrent 下载器。"""

import re
import time
from datetime import datetime
from threading import Lock
from typing import Literal

from app.schemas.types import MessageType, NotificationChannel
from app.sdk.logging import logger
from app.sdk.plugin import _PluginBase
from app.sdk.services import DownloaderHelper
from pydantic import BaseModel, Field, ValidationError

MODES = {"preview": "仅预览", "task": "仅删除任务", "files": "删除任务和下载文件"}
COMPLETE = {"uploading", "stalledUP", "forcedUP", "queuedUP", "pausedUP", "stoppedUP"}
HASH = re.compile(r"[0-9a-fA-F]{40}(?:[0-9a-fA-F]{24})?")


class Settings(BaseModel, frozen=True):
    enabled: bool = Field(False, strict=True)
    downloader: str = ""
    minutes: int = Field(60, ge=1, le=525600)
    interval: int = Field(15, ge=1, le=10080)
    mode: Literal["preview", "task", "files"] = "preview"
    telegram: bool = Field(False, strict=True)


class Report(BaseModel):
    when: str
    downloader: str
    mode: str
    minutes: int
    total: int = 0
    matched: int = 0
    submitted: int = 0
    removed: int = 0
    error: str = ""
    details: list[str] = Field(default_factory=list)

    def summary(self):
        counts = f"扫描 {self.total} · 命中 {self.matched}"
        if self.mode != "preview":
            counts += (
                f" · 已提交 {self.submitted} · 已移除 {self.removed} · 待确认 {self.submitted - self.removed}"
            )
        return counts


def candidates(rows, minutes, now):
    result = {}
    for row in rows:
        key = row.get("hash")
        added = row.get("added_on")
        if not isinstance(key, str) or not HASH.fullmatch(key):
            continue
        if type(added) is not int or not 0 < added <= now - minutes * 60:
            continue
        if row.get("state") not in COMPLETE or row.get("progress") != 1 or row.get("amount_left") != 0:
            continue
        result[key] = row
    return result


def describe(row, now):
    hours, minutes = divmod((now - row["added_on"]) // 60, 60)
    name = " ".join(str(row.get("name") or "未命名").split())[:100]
    return f"{name} · {row['state']} · 已添加 {hours}时{minutes}分 · 分享率 {row.get('ratio', '—')}"


class CleanupError(Exception):
    """只向用户展示已脱敏的错误说明。"""


def read_tasks(client, ids=None):
    rows, failed = client.get_torrents(ids=ids)
    if failed or rows is None:
        raise CleanupError("读取任务失败，请检查下载器连接。")
    return rows


def scan(settings, report, active):
    service = DownloaderHelper().get_service(name=settings.downloader, type_filter="qbittorrent")
    if not service or not service.instance:
        raise CleanupError("找不到已启用的 qBittorrent 下载器，请重新选择。")
    client = service.instance
    rows = read_tasks(client)
    now = int(time.time())
    targets = candidates(rows, settings.minutes, now)
    report.total = len(rows)
    report.matched = len(targets)
    if report.mode == "preview":
        report.details = [describe(row, now) for row in list(targets.values())[:20]]
        return

    # 小批量复查，避免 URL 过长或误删同哈希重新添加的任务。
    hashes = list(targets)
    for offset in range(0, len(hashes), 40):
        if not active():
            raise CleanupError("配置已变更，已停止后续批次。")
        batch = hashes[offset : offset + 40]
        fresh = client.get_completed_torrents(ids=batch)
        if fresh is None:
            raise CleanupError("复查完成状态失败，已停止后续批次。")
        latest = candidates(fresh, settings.minutes, int(time.time()))
        ids = [key for key in batch if key in latest and latest[key]["added_on"] == targets[key]["added_on"]]
        if not ids:
            continue
        if not active():
            raise CleanupError("配置已变更，已取消本批删除。")
        if not client.delete_torrents(delete_file=report.mode == "files", ids=ids):
            raise CleanupError("删除请求失败，请在下载器中核对任务。")
        report.submitted += len(ids)
        remaining = {row["hash"] for row in read_tasks(client, ids)}
        for key in ids:
            removed = key not in remaining
            report.removed += int(removed)
            if len(report.details) < 20:
                status = "已移除" if removed else "待确认"
                report.details.append(f"{status} · {describe(latest[key], now)}")


class QbCleanup(_PluginBase):
    plugin_name = "自用qb删种"
    plugin_desc = "按添加时长清理已完成的 qBittorrent 任务，支持预览和 Telegram 通知。"
    plugin_icon = "Qbittorrent_A.png"
    plugin_version = "1.0.0"
    plugin_author = "HalfStepTatian"
    author_url = "https://github.com/HalfStepTatian"
    plugin_config_prefix = "qbcleanup_"
    plugin_order = 50
    auth_level = 1

    def __init__(self):
        super().__init__()
        self._lock = Lock()
        self._settings = Settings()
        self._warning = ""

    def init_plugin(self, config=None):
        self.stop_service()
        self._warning = ""
        try:
            self._settings = Settings.model_validate(config or {})
        except ValidationError:
            self._warning = "配置无效，请检查分钟数和清理方式后重新保存。"
            return
        if not self._settings.downloader and self._settings.enabled:
            self._warning = "请先在设置中选择一个 qBittorrent 下载器。"

    def stop_service(self):
        self._settings = Settings()

    def get_state(self):
        return self._settings.enabled and bool(self._settings.downloader)

    def get_service(self):
        if not self.get_state():
            return []
        return [
            {
                "id": f"{self.__class__.__name__}.cleanup",
                "name": f"{self.plugin_name} · {MODES[self._settings.mode]}",
                "trigger": "interval",
                "kwargs": {"minutes": self._settings.interval},
                "func": self.run,
            }
        ]

    def get_api(self):
        return [
            {
                "path": "/preview",
                "methods": ["GET"],
                "auth": "bear",
                "summary": "只读预览候选任务",
                "endpoint": self.preview,
                "response_model": Report,
            },
            {
                "path": "/preview",
                "methods": ["POST"],
                "auth": "bear",
                "summary": "预览并保存运行记录",
                "endpoint": self.record_preview,
                "response_model": Report,
            },
        ]

    def preview(self) -> Report:
        return self._execute(preview=True, record=False)

    def record_preview(self) -> Report:
        return self._execute(preview=True, record=True)

    def run(self):
        if self.get_state():
            self._execute(preview=False, record=True)

    def _execute(self, *, preview, record):
        settings = self._settings
        report = Report(
            when=datetime.now().astimezone().strftime("%Y-%m-%d %H:%M:%S"),
            downloader=settings.downloader,
            minutes=settings.minutes,
            mode="preview" if preview else settings.mode,
        )
        if not self._lock.acquire(blocking=False):
            report.error = "已有任务正在执行，请稍后再试。"
            logger.warning(report.error)
            return report
        try:
            try:
                if not settings.downloader or (not preview and not settings.enabled):
                    raise CleanupError(self._warning or "请先选择下载器。")
                scan(settings, report, lambda: settings is self._settings)
            except CleanupError as error:
                report.error = str(error)
            except Exception as error:
                report.error = f"下载器处理异常（{type(error).__name__}），请核对任务状态。"
            if record:
                self._record(report, notify=not preview and settings.telegram and settings is self._settings)
            return report
        finally:
            self._lock.release()

    def _record(self, report, *, notify):
        title = f"{self.plugin_name} · {MODES[report.mode]}"
        if report.error:
            logger.error(f"{title} {report.error}")
        else:
            logger.info(f"{title} {report.summary()}")
        try:
            history = self.get_data("runs") or []
            self.save_data("runs", [report.model_dump(), *history[:9]])
        except Exception:
            logger.error("自用qb删种：保存运行记录失败。")
        if notify:
            lines = [f"{report.downloader} · 满 {report.minutes} 分钟", report.summary(), report.error]
            lines.extend(report.details)
            try:
                self.post_message(
                    channel=NotificationChannel.Telegram,
                    mtype=MessageType.Plugin,
                    title=title,
                    text="\n".join(filter(None, lines))[:3500],
                )
            except Exception:
                logger.warning("自用qb删种：请检查 MoviePilot 的 Telegram 通知配置。")

    def get_form(self):
        names = [name for name, cfg in DownloaderHelper().get_configs().items() if cfg.type == "qbittorrent"]
        defaults = Settings().model_dump()

        def field(kind, model, label, **props):
            return {"component": kind, "props": {"model": model, "label": label, **props}}

        def row(*fields):
            return {
                "component": "VRow",
                "props": {"dense": True},
                "content": [
                    {"component": "VCol", "props": {"cols": 12, "md": 12 // len(fields)}, "content": [item]}
                    for item in fields
                ],
            }

        controls = [
            row(
                field("VSwitch", "enabled", "启用定时清理", color="primary"),
                field("VSwitch", "telegram", "Telegram 通知", color="primary"),
            ),
            row(
                field("VSelect", "downloader", "qBittorrent 下载器", items=names),
                field(
                    "VSelect",
                    "mode",
                    "定时清理方式",
                    items=[{"title": title, "value": key} for key, title in MODES.items()],
                ),
            ),
            row(
                field("VTextField", "minutes", "添加满多少分钟", type="number", min=1, max=525600),
                field("VTextField", "interval", "每隔多少分钟检查", type="number", min=1, max=10080),
            ),
            {
                "component": "VAlert",
                "props": {
                    "variant": "tonal",
                    "type": "warning",
                    "show": "model.mode === 'files'",
                    "text": "删除下载文件会影响共用这些文件的其他任务。请先预览清单。",
                },
            },
            {
                "component": "VAlert",
                "props": {
                    "variant": "tonal",
                    "type": "info",
                    "text": "只处理已完成的任务，从添加时间起算。保存后，在详情页点击「立即预览」查看候选任务。定时运行可通过 MP 的 Telegram 渠道发送报告。",
                },
            },
        ]
        if not names:
            controls.insert(
                0,
                {
                    "component": "VAlert",
                    "props": {"type": "info", "text": "请先在 MoviePilot 的下载器设置中启用 qBittorrent。"},
                },
            )
        return [{"component": "VForm", "content": controls}], defaults

    def get_page(self):
        cfg = self._settings
        status = f"每 {cfg.interval} 分钟检查 · {MODES[cfg.mode]}" if self.get_state() else "定时清理已关闭"
        page = [
            {
                "component": "VAlert",
                "props": {
                    "type": "warning" if self._warning or (self.get_state() and cfg.mode == "files") else "info",
                    "variant": "tonal",
                    "title": status,
                    "text": self._warning
                    or f"{cfg.downloader or '未选择下载器'} · 添加满 {cfg.minutes} 分钟且已完成",
                },
            }
        ]
        if cfg.downloader:
            page.append(
                {
                    "component": "VBtn",
                    "text": "立即预览",
                    "props": {
                        "color": "primary",
                        "variant": "tonal",
                        "class": "my-3",
                        "prepend-icon": "mdi-eye-outline",
                    },
                    "events": {"click": {"api": f"plugin/{self.__class__.__name__}/preview", "method": "post"}},
                }
            )
        history = self.get_data("runs") or []
        if not history:
            page.append(
                {"component": "VCardText", "text": "暂无记录。预览只读取任务，即使定时清理已关闭也可以使用。"}
            )
            return page
        for index, item in enumerate(history):
            try:
                report = Report.model_validate(item)
            except ValidationError:
                continue
            mode = MODES.get(report.mode, report.mode)
            title = f"{report.when} · {mode} · {report.downloader} · 满 {report.minutes} 分钟"
            if index == 0:
                metrics = [("扫描任务", report.total), ("符合条件", report.matched)]
                if report.mode != "preview":
                    metrics.extend([("确认移除", report.removed), ("待确认", report.submitted - report.removed)])
                page.append(
                    {
                        "component": "VRow",
                        "props": {"dense": True},
                        "content": [
                            {
                                "component": "VCol",
                                "props": {"cols": 6, "md": 12 // len(metrics)},
                                "content": [
                                    {
                                        "component": "VCard",
                                        "props": {"variant": "tonal", "class": "pa-3"},
                                        "content": [
                                            {
                                                "component": "div",
                                                "props": {"class": "text-caption"},
                                                "text": label,
                                            },
                                            {
                                                "component": "div",
                                                "props": {"class": "text-h5"},
                                                "text": str(count),
                                            },
                                        ],
                                    }
                                ],
                            }
                            for label, count in metrics
                        ],
                    }
                )
            page.append(
                {
                    "component": "VListItem",
                    "props": {
                        "title": title,
                        "subtitle": report.summary() if index else "最近一次运行",
                        "class": "mt-3",
                    },
                }
            )
            if report.error:
                page.append(
                    {
                        "component": "VAlert",
                        "props": {
                            "type": "error",
                            "variant": "tonal",
                            "text": report.error,
                        },
                    }
                )
            if index == 0 and report.details:
                page.append({"component": "VCardText", "text": "最近一次任务明细（最多显示 20 条）"})
                page.extend(
                    {
                        "component": "VListItem",
                        "props": {"density": "compact"},
                        "content": [
                            {"component": "div", "props": {"class": "text-body-2 text-break"}, "text": line}
                        ],
                    }
                    for line in report.details
                )
        return page
