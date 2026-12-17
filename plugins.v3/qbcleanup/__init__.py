"""按添加时间清理 MoviePilot 中指定的 qBittorrent 下载器。"""

import re
import time
from collections import Counter, deque
from datetime import datetime
from pathlib import Path
from threading import Lock
from typing import Literal

from app.db.oper.transferhistory import TransferHistoryOper
from app.db.oper.transferpending import TransferPendingOper
from app.schemas.transfer import TransferInfo
from app.schemas.types import EventType, MessageType
from app.sdk import scheduler
from app.sdk.events import eventmanager
from app.sdk.logging import logger
from app.sdk.plugin import _PluginBase
from app.sdk.services import DownloaderHelper
from pydantic import BaseModel, Field, ValidationError

MODES = {"preview": "仅预览", "task": "仅删除任务", "files": "删除任务和下载文件", "transfer": "整理后删种及文件"}
# qB 的活动上限会让已完成任务进入 queuedUP。整理联动允许排队做种，状态统计单列。
SEEDING = {"uploading", "stalledUP", "forcedUP"}
TRANSFER_STATES = SEEDING | {"queuedUP"}
COMPLETE = TRANSFER_STATES | {"pausedUP", "stoppedUP"}
STATE_LABELS = ("做种", "下载", "暂停/停止", "排队做种", "排队下载", "其他")
HASH = re.compile(r"[0-9a-fA-F]{40}(?:[0-9a-fA-F]{24})?")


class Settings(BaseModel, frozen=True):
    after_transfer: bool = Field(False, strict=True)
    enabled: bool = Field(False, strict=True)
    downloader: str = ""
    minutes: int = Field(60, ge=1, le=525600)
    interval: int = Field(15, ge=1, le=10080)
    mode: Literal["preview", "task", "files"] = "preview"
    telegram: bool = Field(False, strict=True)


class RunRequest(BaseModel):
    downloader: str
    mode: str
    minutes: int

    @classmethod
    def from_settings(cls, cfg):
        return cls(
            downloader=cfg.downloader,
            mode="transfer_history_queued_up" if cfg.after_transfer else cfg.mode,
            minutes=0 if cfg.after_transfer else cfg.minutes,
        )


class Report(BaseModel):
    manual: bool = False
    linked: bool = False
    when: str
    downloader: str
    mode: str
    minutes: int
    total: int = 0
    matched: int = 0
    submitted: int = 0
    removed: int = 0
    skipped: str = ""
    space_id: str = ""
    free_before: int | None = None
    free_after: int | None = None
    disks: list[str] = Field(default_factory=list)
    error: str = ""
    details: list[str] = Field(default_factory=list)

    def timing(self):
        return "整理后 60 秒" if self.linked or self.mode == "transfer" else f"当时保留 {self.minutes} 分钟"

    def summary(self):
        counts = f"扫描 {self.total} · 命中 {self.matched}"
        if self.mode != "preview":
            counts += f" · 已提交 {self.submitted} · 任务移除 {self.removed} · 任务待确认 {self.submitted - self.removed}"
        if self.mode == "task":
            counts += " · 保留文件"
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
    state = "排队做种 (queuedUP)" if row["state"] == "queuedUP" else row["state"]
    return f"{name} · {state} · 已添加 {hours}时{minutes}分 · 分享率 {row.get('ratio', '—')}"


class ActionResult(BaseModel):
    success: bool
    message: str
    data: Report | None

    @classmethod
    def wrap(cls, report):
        return cls(success=not report.error, message=report.error or report.summary(), data=report)


class CleanupError(Exception):
    """只向用户展示已脱敏的错误说明。"""


class CleanupSkip(CleanupError):
    """常规跳过仅记入自动联动日志和运行记录。"""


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
        logger.info(
            f"第 {offset // 40 + 1} 批复查：候选 {len(batch)}，通过 {len(ids)}，跳过 {len(batch) - len(ids)}。"
        )
        if not ids:
            continue
        if not active():
            raise CleanupError("配置已变更，已取消本批删除。")
        delete_batch(service, report, [latest[k] for k in ids], active)


def seeding_task(rows, key):
    row = next((r for r in rows if r.get("hash") == key), None)
    if row is None:
        raise CleanupSkip("当前下载器未找到该哈希，未发起删除。")
    state = row.get("state")
    if row.get("progress") != 1 or row.get("amount_left") != 0:
        raise CleanupSkip(
            f"尚未完成 · {state} · 进度 {row.get('progress')} · 剩余 {row.get('amount_left')} 字节。"
        )
    if state not in TRANSFER_STATES:
        raise CleanupSkip(f"当前未做种 · qB 状态 {state}，跳过。")
    if row.get("added_on", 0) <= 0:
        raise CleanupSkip("缺少有效添加时间。")
    return row


SPACE_DELAYS = (5, 10, 15)


def qb_free(client):
    try:
        value = client.qbc.sync_maindata(rid=0)["server_state"]["free_space_on_disk"]
        if type(value) is int and value >= 0:
            return value
    except Exception as exc:
        logger.debug(f"qB 空间查询失败（{type(exc).__name__}）")
    return None


def disk_size(n):
    return "未知" if n is None else f"{n / 2**30:.2f} GiB"


def disk_change(before, after):
    if before is None or after is None:
        return "净变化未知"
    change = after - before
    delta = f"{change / 2**30:+.2f} GiB" if change == 0 or abs(change) >= 2**30 else f"{change / 2**20:+.3f} MiB"
    return f"净变化 {delta}"


def space_report(before, after):
    return f"qB 默认下载盘可用空间 · 删除前 {disk_size(before)} → 删除后 {disk_size(after)} · {disk_change(before, after)}"


def notification(plugin_name, report):
    source = "手动运行" if report.manual else "整理联动" if report.mode == "transfer" else "定时检查"
    pending = report.submitted - report.removed
    if report.error or pending:
        status = "⚠️ 需核对" if report.submitted or "请求失败" in report.error else "未执行"
    elif report.mode == "preview":
        status = "仅预览"
    elif report.removed:
        status = "✅ 任务已移除"
    else:
        status = "无符合任务" if not report.matched else "未执行"
    title = f"{plugin_name} · {status}"
    action = {"preview": "仅预览", "task": "保留文件"}.get(report.mode, "含下载文件")
    result = f"本次删种  {report.removed} 个"
    if pending:
        result += f"  ·  待确认 {pending} 个"
    elif report.mode == "preview":
        result += f"  ·  命中 {report.matched} 个"
    lines = [f"{report.downloader} · {source} · {action}", result]
    free = report.free_after
    try:
        service = DownloaderHelper().get_service(name=report.downloader, type_filter="qbittorrent")
        client = service.instance
        if not report.disks:
            free = qb_free(client)
        rows = read_tasks(client)
        counts = state_counts(rows)
        lines.append(f"当前任务  {len(rows)} 个")
        lines.append(
            " · ".join(f"{label} {n}" for i, (label, n) in enumerate(zip(STATE_LABELS, counts)) if i < 2 or n)
        )
    except Exception as exc:
        logger.debug(f"通知读取 qB 任务失败（{type(exc).__name__}）")
        lines.append("当前任务  未知")
    lines.append(f"默认盘剩余  {disk_size(free)}")
    if report.disks:
        change = disk_change(report.free_before, free)
        lines.append(f"删除前 {disk_size(report.free_before)} · {change}")
    if report.error:
        reason = " ".join(report.error.split())
        lines.append("提示  " + (reason if len(reason) <= 72 else reason[:71] + "…"))
    lines.append(report.when)
    return title, "\n".join(lines)


def delete_batch(service, report, targets, active):
    client = service.instance
    with_files = report.mode != "task"
    ids = []

    def issue(message):
        logger.warning(message)
        report.error = report.error or message
        if len(report.details) < 20:
            report.details.append(message)

    fresh = read_tasks(client)
    current = {r.get("hash"): r for r in fresh}
    for row in targets:
        key = row["hash"]
        try:
            new = current.get(key, {})
            if any(
                new.get(k) != row.get(k)
                for k in ("added_on", "content_path", "save_path", "progress", "amount_left", "name")
            ) or new.get("state") not in (TRANSFER_STATES if report.mode == "transfer" else COMPLETE):
                raise CleanupError("任务或状态已变化。")
            if with_files:
                check_shared_path(new, fresh)
            if report.mode == "transfer" and TransferPendingOper().has_torrent_tasks(
                download_hash=key, downloader=report.downloader
            ):
                raise CleanupError("仍有未完成或失败的整理任务。")
        except CleanupError as exc:
            issue(f"【跳过】{key[:8]} · {exc}")
        else:
            ids.append(key)
    if not ids:
        return
    before = qb_free(client) if with_files and not report.disks else report.free_before
    if not active():
        raise CleanupSkip("配置或整理事件已变更，取消本批删除。")
    try:
        if not client.delete_torrents(delete_file=with_files, ids=ids):
            raise CleanupError("删除请求失败，请核对 qB 任务及下载文件。")
        report.submitted += len(ids)
        logger.info(f"【qB 已受理】{len(ids)} 项 · deleteFiles={str(with_files).lower()}")
        for delay in (0.5, 0.5, 1, 1, 2):
            time.sleep(delay)
            remaining = {r["hash"] for r in read_tasks(client, ids)}
            if not remaining.intersection(ids):
                break
        for key in ids:
            name = f"{key[:8]} · {describe(current[key], int(time.time()))}"
            if key in remaining:
                issue(f"【需核对】任务仍在 qB 中 · {name}")
                continue
            report.removed += 1
            state = "任务已移除，已请求同时删除下载文件" if with_files else "仅移除任务，保留文件"
            line = f"{state} · {name}"
            logger.info(f"【删除回查】{line}")
            if len(report.details) < 20:
                report.details.append(line)
    finally:
        if with_files:
            report.free_before = before
            if report.removed:
                report.disks = [f"qB 默认下载盘 · 删除前 {disk_size(before)} · 正在刷新剩余空间"]
            else:
                report.free_after = qb_free(client)
                report.disks = [space_report(before, report.free_after)]
                logger.info(report.disks[0])


def check_shared_path(row, rows):
    key = row["hash"]
    root = row.get("content_path")
    if not root or not row.get("save_path"):
        raise CleanupError("下载路径不完整。")
    for other in rows:
        if other.get("hash") == key:
            continue
        path = other.get("content_path")
        if path and (Path(path).is_relative_to(root) or Path(root).is_relative_to(path)):
            raise CleanupSkip("其他任务共用下载内容，跳过。")


def history_ready(history, row, downloader):
    """仅使用本次添加后的 MP 记录，不能用上一次下载的成功记录授权删除。"""
    latest = {}
    for item in history.list_by_hash(row["hash"]):
        if item.downloader != downloader:
            continue
        try:
            stamp = datetime.fromisoformat(item.date).timestamp()
        except (ValueError, TypeError, OverflowError, OSError):
            return False
        if stamp < row["added_on"]:
            continue
        if not item.src:
            return False
        previous = latest.get(item.src)
        if not previous or (stamp, item.id) > previous[:2]:
            latest[item.src] = (stamp, item.id, item)
    now = time.time()
    return bool(latest) and all(
        item.status is True and item.mode in {"copy", "link", "reflink"} and now - stamp >= 60
        for stamp, _, item in latest.values()
    )


class QbCleanup(_PluginBase):
    plugin_name = "自用qb删种"
    plugin_desc = "整理成功后延迟清理 qB 任务和下载文件，通过 qB API 读取磁盘空间并通过 MP 通知。"
    plugin_icon = "Qbittorrent_A.png"
    plugin_version = "1.4.5"
    plugin_author = "HalfStepTatian"
    author_url = "https://github.com/HalfStepTatian"
    plugin_config_prefix = "qbcleanup_"
    plugin_order = 50
    auth_level = 1

    def __init__(self):
        super().__init__()
        self._lock = Lock()
        self._queue_lock = Lock()
        self._manual_lock = Lock()
        self._pending = {}
        self._blocked = set()
        self._space_jobs = {}
        self._notified_runs = deque(maxlen=256)
        self._settings = Settings()
        self._warning = ""

    def init_plugin(self, config=None):
        self.stop_service()
        self._warning = ""
        try:
            values = dict(config or {})
            if values.get("after_transfer") is True:
                values["enabled"] = False
            self._settings = Settings.model_validate(values)
        except ValidationError:
            self._warning = "配置无效，请检查分钟数和清理方式后重新保存。"
        if not self._settings.downloader and (self._settings.enabled or self._settings.after_transfer):
            self._warning = "请先在设置中选择一个 qBittorrent 下载器。"
        cfg = self._settings
        if cfg.after_transfer and config.get("enabled") is True:
            try:
                self.update_config(values)
            except Exception:
                logger.warning("定时清理已在本次运行中关闭，请重新保存配置。")
        status = "已启用" if cfg.enabled and not cfg.after_transfer else "已关闭"
        policy = (
            "整理联动已开启 · 成功后 60 秒 · 按时长清理已关闭"
            if cfg.after_transfer
            else f"定时清理{status} · {MODES[cfg.mode]} · 检查间隔 {cfg.interval} 分钟 · 保留 {cfg.minutes} 分钟"
        )
        logger.info(
            f"{self.plugin_name} v{self.plugin_version} 加载完成 · {policy} · "
            f"下载器{'已选择' if cfg.downloader else '未选择'} · MP 通知 {'开启' if cfg.telegram else '关闭'}"
        )
        if self._warning:
            logger.warning(self._warning)

    def stop_service(self):
        if self.get_state():
            logger.info(f"{self.plugin_name} v{self.plugin_version} 停止定时清理。")
        with self._queue_lock:
            self._settings = Settings()
            pending, self._pending = self._pending, {}
            self._blocked.clear()
            jobs, self._space_jobs = self._space_jobs, {}
        for uid, (step, _, _, _) in jobs.items():
            self._cancel_space(uid, step)
        for key, (token, _) in pending.items():
            self._cancel_transfer(key, token)

    def _cancel_transfer(self, key, token):
        # 已被派发的回调无法中断，由 finish_transfer 再核对 token。
        try:
            scheduler.remove_plugin_once_job(self.__class__.__name__, f"transfer_{key}_{token}")
        except Exception:
            logger.warning(f"整理联动 {key[:8]}：撤销调度失败，旧回调已失效。")

    def get_state(self):
        return (self._settings.enabled or self._settings.after_transfer) and bool(self._settings.downloader)

    def get_service(self):
        if not self.get_state() or self._settings.after_transfer:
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

    @eventmanager.register([EventType.TransferComplete, EventType.TransferFailed])
    def transfer_event(self, event):
        cfg = self._settings
        data = event.event_data or {}
        key = data.get("download_hash")
        if not cfg.after_transfer or not cfg.downloader or data.get("downloader") != cfg.downloader:
            return
        if not isinstance(key, str) or not HASH.fullmatch(key):
            return
        item = data.get("fileitem")
        source = item.get("path") if isinstance(item, dict) else getattr(item, "path", None)
        name = Path(str(source)).name if source else ""
        tag = f"{key[:8]} · {' '.join(name.split())[:100]}" if name else key[:8]
        info = data.get("transferinfo")
        if isinstance(info, dict):
            try:
                info = TransferInfo.model_validate(info) if info.get("success") is True else None
            except ValidationError:
                info = None
        with self._queue_lock:
            if cfg is not self._settings:
                return
            previous = self._pending.pop(key, None)
            valid = (
                event.event_type == EventType.TransferComplete
                and isinstance(info, TransferInfo)
                and info.success
                and not info.overwrite_skipped
                and not info.fail_list
                and info.transfer_type not in {"softlink", "symlink"}
            )
            if valid:
                self._blocked.discard(key)
                token = time.monotonic_ns()
                self._pending[key] = (token, int(time.time()))
            else:
                self._blocked.add(key)

        # 不在队列锁内调用宿主，避免与调度器锁交叉。失败事件同样撤销旧任务。
        if previous:
            self._cancel_transfer(key, previous[0])
        if not valid:
            reason = "整理失败" if event.event_type == EventType.TransferFailed else "整理未完整成功或为软链接"
            logger.warning(f"【取消删种】{tag} · {reason}，保留任务和文件。")
            return
        with self._queue_lock:
            if self._pending.get(key, (None,))[0] != token:
                return
        try:
            scheduled = scheduler.add_plugin_once_job(
                self.__class__.__name__,
                f"transfer_{key}_{token}",
                self.finish_transfer,
                "自用qb删种 · 整理后复查",
                delay_seconds=60,
                func_kwargs={"key": key, "token": token},
            )
        except Exception:
            scheduled = False
        # 注册期间可能发生新事件或停用，补撤销迟到的注册，不能碰新任务。
        with self._queue_lock:
            stale = self._pending.get(key, (None,))[0] != token
            if not stale and not scheduled:
                self._pending.pop(key)
        if stale or not scheduled:
            self._cancel_transfer(key, token)
            if not scheduled:
                logger.warning(f"整理联动 {key[:8]}：调度失败，本次跳过。")
            return
        due = datetime.fromtimestamp(time.time() + 60).strftime("%H:%M:%S")
        action = "重新计时" if previous else "监听到新事件"
        logger.info(
            f"【{action}】{tag} · MP 整理成功，将在 60 秒后（{due}）复查，下载完成、做种中或排队做种且整理无失败时删除任务及文件。"
        )

    def finish_transfer(self, key, token, manual=False):
        with self._lock:
            with self._queue_lock:
                pending = self._pending.get(key)
                cfg = self._settings
                if not cfg.after_transfer or not pending or pending[0] != token:
                    logger.debug(f"整理联动 {key[:8]}：跳过已失效的回调。")
                    return
            report = Report(
                when=datetime.now().astimezone().strftime("%Y-%m-%d %H:%M:%S"),
                downloader=cfg.downloader,
                mode="transfer",
                manual=manual,
                minutes=0,
            )
            skipped = False
            try:
                service = DownloaderHelper().get_service(name=cfg.downloader, type_filter="qbittorrent")
                if not service or not service.instance:
                    raise CleanupError("下载器未连接。")
                client = service.instance
                rows = read_tasks(client)
                report.total = 1
                logger.info(f"【到期复查】{key[:8]} · 检查下载完成度、做种或排队做种状态和 MP 整理结果。")
                report.details = [f"整理事件 · {key[:8]}"]
                row = seeding_task(rows, key)
                report.details = [describe(row, int(time.time()))]
                if row["added_on"] >= pending[1]:
                    raise CleanupSkip("任务添加时间过晚，可能已重新添加。")
                check_shared_path(row, rows)
                # MP 按文件发送事件。同一种子尚有未完成或失败的整理任务时不删除。
                if TransferPendingOper().has_torrent_tasks(download_hash=key, downloader=cfg.downloader):
                    raise CleanupSkip("MP 仍有整理中或失败的任务，取消删除。")
                current = seeding_task(read_tasks(client, [key]), key)
                if any(
                    current.get(field) != row.get(field) for field in ("added_on", "content_path", "save_path")
                ):
                    raise CleanupSkip("任务信息发生变化。")
                with self._queue_lock:
                    if self._settings is not cfg or self._pending.get(key) != pending:
                        return
                    self._pending.pop(key)
                report.matched = 1

                def active():
                    with self._queue_lock:
                        return cfg is self._settings and key not in self._blocked and key not in self._pending

                report.details.clear()
                delete_batch(service, report, [current], active)
                skipped = not report.submitted
            except CleanupSkip as error:
                skipped = True
                report.error = str(error)
            except CleanupError as error:
                report.error = str(error)
            except Exception as error:
                report.error = f"整理联动核查异常（{type(error).__name__}），请核对任务。"
            finally:
                with self._queue_lock:
                    if self._pending.get(key) == pending:
                        self._pending.pop(key)
            if report.error:
                logger.warning(f"【{'需核对' if report.submitted else '未执行删除'}】{key[:8]} · {report.error}")
            else:
                logger.info(f"【回查完成】{key[:8]} · {report.summary()}")
            self._record(report, notify=cfg.telegram and cfg is self._settings and (manual or not skipped))

            return report

    def refresh_status(self):
        # MP PageRender 请求成功后会重新加载数据页，无需再次读取下载器。
        return {"success": True, "message": "刷新状态", "data": None}

    def get_api(self):
        return [
            {
                "path": "/refresh",
                "methods": ["GET"],
                "auth": "bear",
                "summary": "刷新状态面板",
                "endpoint": self.refresh_status,
            },
            {
                "path": "/run_once",
                "methods": ["POST"],
                "auth": "bear",
                "summary": "按已保存的规则立即运行一次",
                "endpoint": self.api_run_once,
                "response_model": ActionResult,
            },
            {
                "path": "/preview",
                "methods": ["GET"],
                "auth": "bear",
                "summary": "只读预览候选任务",
                "endpoint": self.api_preview,
                "response_model": ActionResult,
            },
            {
                "path": "/preview",
                "methods": ["POST"],
                "auth": "bear",
                "summary": "预览并保存运行记录",
                "endpoint": self.api_record_preview,
                "response_model": ActionResult,
            },
        ]

    def api_run_once(self, request: RunRequest) -> ActionResult:
        return ActionResult.wrap(self.run_once(request))

    def api_preview(self) -> ActionResult:
        return ActionResult.wrap(self.preview())

    def api_record_preview(self) -> ActionResult:
        return ActionResult.wrap(self.record_preview())

    def preview(self) -> Report:
        return self._execute(preview=True, record=False)

    def record_preview(self) -> Report:
        return self._execute(preview=True, record=True)

    def run_once(self, request: RunRequest) -> Report:
        cfg = self._settings
        report = Report(
            when=datetime.now().astimezone().strftime("%Y-%m-%d %H:%M:%S"),
            manual=True,
            downloader=cfg.downloader,
            mode="transfer" if cfg.after_transfer else cfg.mode,
            minutes=cfg.minutes,
        )
        if not self._manual_lock.acquire(blocking=False):
            report.error = "手动任务正在运行，请勿重复提交。"
            logger.warning(report.error)
            return report
        try:
            if not cfg.downloader or request != RunRequest.from_settings(cfg):
                report.error = "下载器或清理规则已变更，请重新打开数据页确认。"
            else:
                return self._execute(preview=False, record=True, manual_cfg=cfg)
            logger.warning(report.error)
            with self._lock:
                self._record(report, notify=False)
            return report
        finally:
            self._manual_lock.release()

    def _scan_linked(self, cfg, report, preview):
        service = DownloaderHelper().get_service(name=cfg.downloader, type_filter="qbittorrent")
        if not service or not service.instance:
            raise CleanupError("下载器未连接。")
        client = service.instance
        history = TransferHistoryOper()
        pending_db = TransferPendingOper()
        rows = read_tasks(client)
        report.total = len(rows)
        reasons = Counter()
        candidates_by_hash = {}
        for row in rows:
            key = row.get("hash")
            if not isinstance(key, str) or not HASH.fullmatch(key):
                reasons["哈希异常"] += 1
                continue
            try:
                seeding_task([row], key)
                check_shared_path(row, rows)
            except CleanupError:
                reasons["未做种、未完成或共用路径"] += 1
                continue
            with self._queue_lock:
                pending = self._pending.get(key)
                if key in self._blocked:
                    reasons["整理失败"] += 1
                    continue
            if pending:
                if time.monotonic_ns() - pending[0] < 60_000_000_000 or row["added_on"] >= pending[1]:
                    reasons["未满延迟或重新添加"] += 1
                    continue
            elif not history_ready(history, row, cfg.downloader):
                reasons["无符合条件的整理记录"] += 1
                continue
            if pending_db.has_torrent_tasks(download_hash=key, downloader=cfg.downloader):
                reasons["整理未完成或失败"] += 1
                continue
            candidates_by_hash[key] = (row, pending)
        if reasons:
            report.skipped = "跳过 · " + " · ".join(f"{label} {count}" for label, count in reasons.items())
            logger.info(report.skipped)
        report.matched = len(candidates_by_hash)
        keys = list(candidates_by_hash)
        if preview:
            report.details = [describe(candidates_by_hash[k][0], int(time.time())) for k in keys[:20]]
            return
        for start in range(0, len(keys), 40):
            fresh = read_tasks(client)
            ids = []
            for key in keys[start : start + 40]:
                row, pending = candidates_by_hash[key]
                try:
                    current = seeding_task(fresh, key)
                    check_shared_path(current, fresh)
                except CleanupError:
                    continue
                if any(current.get(f) != row.get(f) for f in ("added_on", "content_path", "save_path")):
                    continue
                if not pending and not history_ready(history, current, cfg.downloader):
                    continue
                if not pending_db.has_torrent_tasks(download_hash=key, downloader=cfg.downloader):
                    ids.append(key)
            for k in ids:
                old = candidates_by_hash[k][1]
                if old:
                    self._cancel_transfer(k, old[0])
            with self._queue_lock:
                if self._settings is not cfg:
                    raise CleanupError("配置已变更，已停止清理。")
                ids = [
                    k for k in ids if k not in self._blocked and self._pending.get(k) == candidates_by_hash[k][1]
                ]
                for k in ids:
                    self._pending.pop(k, None)
            if not ids:
                continue

            def active(keys=tuple(ids)):
                with self._queue_lock:
                    return cfg is self._settings and all(
                        k not in self._blocked and k not in self._pending for k in keys
                    )

            delete_batch(service, report, [candidates_by_hash[k][0] for k in ids], active)

    def run(self):
        if self.get_state() and not self._settings.after_transfer:
            self._execute(preview=False, record=True)

    def _execute(self, *, preview, record, manual_cfg=None):
        settings = manual_cfg or self._settings
        report = Report(
            when=datetime.now().astimezone().strftime("%Y-%m-%d %H:%M:%S"),
            downloader=settings.downloader,
            minutes=settings.minutes,
            manual=manual_cfg is not None,
            linked=settings.after_transfer,
            mode="preview" if preview else "transfer" if settings.after_transfer else settings.mode,
        )
        if not self._lock.acquire(blocking=False):
            report.error = "已有任务正在执行，请稍后再试。"
            logger.warning(report.error)
            return report
        try:
            try:
                if not settings.downloader or (not preview and manual_cfg is None and not settings.enabled):
                    raise CleanupError(self._warning or "请先选择下载器。")
                if settings.after_transfer and not preview and manual_cfg is None:
                    raise CleanupError("整理联动已接管，跳过定时清理。")
                source = "手动预览" if preview else "立即运行一次" if manual_cfg else "定时服务"
                if settings.after_transfer:
                    logger.info(f"{source}开始 · MP 整理事件和历史 · 延迟 60 秒")
                    self._scan_linked(settings, report, preview)
                else:
                    logger.info(f"{source}开始 · {MODES[report.mode]} · 保留 {settings.minutes} 分钟")
                    scan(settings, report, lambda: settings is self._settings)
            except CleanupError as error:
                report.error = str(error)
            except Exception as error:
                report.error = f"下载器处理异常（{type(error).__name__}），请核对任务状态。"
            title = f"{self.plugin_name} · {MODES[report.mode]}"
            if report.error:
                logger.error(f"{title} {report.error} · {report.summary()}")
            else:
                logger.info(f"{title} {report.summary()}")
            if record:
                self._record(report, notify=not preview and settings.telegram and settings is self._settings)
            return report
        finally:
            self._lock.release()

    def _record(self, report, *, notify):
        if report.removed and report.mode != "preview":
            try:
                totals = self.get_data("removed_totals") or {}
                totals[report.downloader] = int(totals.get(report.downloader, 0)) + report.removed
                self.save_data("removed_totals", totals)
            except Exception:
                logger.warning("本次已移除任务数未能计入累计统计。")
        queued = False
        if report.removed and report.mode in {"files", "transfer"}:
            report.space_id = str(time.monotonic_ns())
            queued = self._schedule_space(report.model_copy(deep=True), notify, 0, self._settings)
            if not queued:
                report.free_after = self._read_space(report.downloader)
                report.disks = [space_report(report.free_before, report.free_after) + " · 即时读数"]
                logger.warning("延迟刷新未启动，使用即时读数。")
        try:
            history = self.get_data("runs") or []
            self.save_data("runs", [report.model_dump(), *history[:9]])
        except Exception:
            logger.error("自用qb删种：保存运行记录失败。")
        if notify and not queued:
            self._notify(report)

    def _cancel_space(self, uid, step):
        try:
            scheduler.remove_plugin_once_job(self.__class__.__name__, f"space_{uid}_{step}")
        except Exception:
            logger.debug("空间刷新任务已失效。")

    @staticmethod
    def _read_space(downloader):
        try:
            service = DownloaderHelper().get_service(name=downloader, type_filter="qbittorrent")
            return qb_free(service.instance)
        except Exception:
            return None

    def _schedule_space(self, report, notify, step, cfg):
        uid = report.space_id
        with self._queue_lock:
            if cfg is not self._settings or cfg.downloader != report.downloader:
                return False
            self._space_jobs[uid] = (step, report, notify, cfg)
        try:
            ok = scheduler.add_plugin_once_job(
                self.__class__.__name__,
                f"space_{uid}_{step}",
                self.refresh_space,
                name="自用qb删种 · 刷新剩余空间",
                delay_seconds=SPACE_DELAYS[step],
                func_kwargs={"uid": uid, "step": step},
            )
        except Exception:
            ok = False
        with self._queue_lock:
            if cfg is self._settings and ok:
                if step == 0:
                    logger.info(
                        f"【空间刷新】删除前 {disk_size(report.free_before)} · 预计在删除后 5、15、30 秒查询 qB。"
                    )
                return True
            self._space_jobs.pop(uid, None)
        if ok:
            self._cancel_space(uid, step)
        return False

    def refresh_space(self, uid, step):
        with self._queue_lock:
            job = self._space_jobs.get(uid)
            if not job or job[0] != step:
                return
            _, report, notify, cfg = self._space_jobs.pop(uid)
        latest = self._read_space(report.downloader)
        stable = (
            latest is not None
            and report.free_before is not None
            and latest > report.free_before
            and report.free_after == latest
        )
        report.free_after = latest
        logger.info(f"【空间刷新】第 {step + 1} 次 · qB 默认盘剩余 {disk_size(latest)}")
        if not stable and step + 1 < len(SPACE_DELAYS) and self._schedule_space(report, notify, step + 1, cfg):
            return
        report.disks = [space_report(report.free_before, latest)]
        logger.info(report.disks[0])
        with self._lock:
            if cfg is not self._settings:
                return
            try:
                history = self.get_data("runs") or []
                for entry in history:
                    if entry.get("space_id") == uid:
                        entry.update(free_after=latest, disks=report.disks)
                        self.save_data("runs", history)
                        break
            except Exception:
                logger.warning("无法更新运行记录中的空间读数。")
        if notify and cfg is self._settings:
            self._notify(report)

    def _notify(self, report):
        # 空间刷新与即时回退共用一次执行的 ID，不能按通知正文去重，否则会吞掉不同种子的通知。
        if report.space_id:
            with self._queue_lock:
                if report.space_id in self._notified_runs:
                    logger.debug(f"已忽略重复通知 · {report.space_id}")
                    return
                self._notified_runs.append(report.space_id)
        try:
            title, text = notification(self.plugin_name, report)
            self.post_message(mtype=MessageType.Plugin, title=title, text=text)
            logger.info(f"【已提交通知】{report.space_id or report.when} · {title} · 移除 {report.removed} 项")
        except Exception as exc:
            logger.warning(f"自用qb删种：MP 通知失败（{type(exc).__name__}）。")

    def _history(self):
        reports = []
        with self._queue_lock:
            pending_space = set(self._space_jobs)
        for entry in self.get_data("runs") or []:
            try:
                item = Report.model_validate(entry)
                if (
                    item.space_id
                    and item.space_id not in pending_space
                    and any("正在刷新" in line for line in item.disks)
                ):
                    item.disks = [space_report(item.free_before, None)]
                reports.append(item)
            except ValidationError:
                continue
        return reports

    def get_form(self):
        names = [name for name, cfg in DownloaderHelper().get_configs().items() if cfg.type == "qbittorrent"]
        reports = self._history()
        defaults = {**self._settings.model_dump(), "section": "general"}
        return settings_view(names, reports[0] if reports else None, self.plugin_version), defaults

    def get_page(self):
        cfg = self._settings
        rows = None
        warning = self._warning
        if cfg.downloader:
            try:
                service = DownloaderHelper().get_service(name=cfg.downloader, type_filter="qbittorrent")
                if service and service.instance:
                    rows = list(read_tasks(service.instance))
            except Exception:
                logger.debug("读取 qB 状态失败。")
            if rows is None:
                warning = "无法读取 qB 状态，请检查下载器连接后刷新。"
        with self._queue_lock:
            pending = dict(self._pending) if cfg is self._settings else {}
        try:
            removed = (self.get_data("removed_totals") or {}).get(cfg.downloader, 0) if cfg.downloader else "—"
        except Exception:
            removed = "—"
        return history_view(cfg, warning, self._history(), self.__class__.__name__, rows, pending, removed)


# Keep styles local to the two host dialogs, including when both are mounted.
STYLE = """
.qbc {
  --line: rgba(var(--v-theme-on-surface), .12);
  --muted: rgba(var(--v-theme-on-surface), .66);
  --accent: #8251e9;
  --tint: rgba(143, 94, 245, .12);
  container: qbpanel / inline-size;
  color: rgb(var(--v-theme-on-surface));
  font-size: 14px;
  line-height: 1.5;
  font-variant-numeric: tabular-nums;
}
.v-theme--dark .qbc { --accent: #bc9aff; --tint: rgba(165, 121, 255, .17); }
.qbc .layout {display:grid; grid-template-columns:148px minmax(0,1fr) 208px; gap:18px}
.qbc .rail {border-inline-end:1px solid var(--line); padding-inline-end:14px; display:flex; flex-direction:column; gap:7px}
.qbc .caption {color:var(--muted); font-size:12px; font-weight:600; margin:5px 9px 9px}
.qbc .navbtn,.qbc .choice {
  display:flex; align-items:center; gap:10px; text-align:start; color:inherit;
  border:1px solid transparent; border-radius:12px; font-size:14px; font-weight:600;
  position:relative; padding:13px 12px; cursor:pointer; transition:background .15s;
}
.qbc .navbtn:hover,.qbc .choice:hover {background:var(--tint)}
.qbc button[aria-pressed="true"] {background:var(--tint); border-color:rgba(142,93,246,.36); color:var(--accent)}
.qbc .navbtn[aria-pressed="true"]::before {
  content:''; position:absolute; inset-inline-start:0; height:55%; width:3px; border-radius:4px; background:var(--accent)
}
.qbc .intro,.qbc .pair,.qbc .heading,.qbc .metric,.qbc .titlebar {display:flex; align-items:center; gap:9px}
.qbc .intro {align-items:flex-start; margin:0 0 15px}
.qbc .heading,.qbc .intro b,.qbc .metric b {font-size:16px; font-weight:650}
.qbc .heading .v-icon,.qbc .intro .v-icon,.qbc .metric .v-icon {color:var(--accent)}
.qbc .hint {color:var(--muted); font-size:12px; font-weight:400; line-height:1.6; margin-top:3px; overflow-wrap:anywhere}
.qbc .box {border:1px solid var(--line); border-radius:17px; padding:0 16px; min-width:0}
.qbc .layout .box+.box {margin-top:14px}
.qbc .heading {padding:15px 0 11px; font-size:15px}
.qbc .pair {justify-content:space-between; padding:13px 0; border-top:1px solid var(--line)}
.qbc .pair>div:first-child {min-width:0}
.qbc .pair .v-input {flex:0 0 42%; min-width:0; max-width:210px; font-size:14px}
.qbc .pair .v-switch {flex:0 0 auto}
.qbc .v-field {border-radius:13px; font-size:14px}
.qbc .v-field__input {font-size:14px}
.qbc .pair .v-selection-control {justify-content:flex-end}
.qbc .overview {padding:0 16px 16px; box-shadow:0 4px 16px rgba(30,22,60,.045)}
.qbc .overview .heading {font-size:16px}
.qbc .overview .heading:not(:first-child) {border-top:1px solid var(--line); margin-top:14px}
.qbc .datum {display:grid; grid-template-columns:17px auto minmax(0,1fr); align-items:center; gap:7px; padding:9px 0; font-size:13px; color:var(--muted)}
.qbc .datum b {text-align:end; color:rgb(var(--v-theme-on-surface)); overflow-wrap:anywhere}
.qbc [data-value]::after {content:attr(data-value)}
.qbc .about {margin-top:auto; padding:12px; border:1px solid var(--line); border-radius:13px; font-size:13px}
.qbc .choice {width:100%; padding:15px 12px; margin-bottom:12px; border-color:var(--line)}
.qbc .choice::after {content:''; flex:none; margin-inline-start:auto; width:16px; height:16px; border-radius:50%; border:1px solid var(--muted)}
.qbc .choice[aria-pressed="true"]::after {border:5px solid var(--accent)}
.qbc .notice {margin-top:14px; border-radius:12px; padding:12px 15px; font-size:13px; background:var(--tint)}
.qbc .danger {background:rgba(241,88,69,.11); border-inline-start:3px solid #ec614e}
.qbc .titlebar {justify-content:space-between; flex-wrap:wrap; margin-bottom:16px}
.qbc .titlebar .intro {margin:0; flex:1 1 300px}
.qbc details.runonce {border:0;max-width:100%}
.qbc .runonce summary {background:#7442d6;color:white;border-radius:9px;padding:9px 16px;font-size:14px;gap:6px;font-weight:600;width:fit-content}
.qbc .runonce[open] {flex:1 0 100%}
.qbc .runonce .notice {margin:10px 0}
.qbc .metrics {display:grid; grid-template-columns:repeat(4,minmax(0,1fr)); gap:12px; margin-bottom:18px}
.qbc .metric {padding:17px; gap:14px}
.qbc .metric .v-icon {background:var(--tint); width:40px; height:40px; border-radius:12px}
.qbc .metric b {font-size:24px; line-height:1.2;font-variant-numeric:tabular-nums}
.qbc .metric:nth-child(2) .v-icon {color:#11ac91;background:#11ac911a}
.qbc .metric:nth-child(3) .v-icon {color:#df941f;background:#f3a63b20}
.qbc .metric:nth-child(4) .v-icon {color:#528ce5;background:#528ce51a}
.qbc .qstatus {padding:15px 17px;margin-bottom:18px}
.qbc .qhead,.qbc .qlegend,.qbc .qitem,.qbc .qrow {display:flex;align-items:center;gap:8px;min-width:0}
.qbc .qhead b {font-size:15px;margin-inline-end:auto}
.qbc .qbar {height:8px;display:flex;gap:2px;background:var(--line);border-radius:8px;overflow:hidden;margin:12px 0 14px}
.qbc .qlegend {flex-wrap:wrap;gap:10px 22px;margin-bottom:10px}
.qbc .qitem {font-size:13px;gap:6px}
.qbc .qitem i {width:8px;height:8px;border-radius:50%}
.qbc .qitem span {color:var(--muted)}
.qbc .queue {border-top:1px solid var(--line);margin:14px 0 6px;padding-top:14px}
.qbc .qrow {padding:6px 0;font-size:13px}
.qbc .qrow span {white-space:nowrap;text-overflow:ellipsis;overflow:hidden;flex:1}
.qbc .qrow b {font-variant-numeric:tabular-nums;color:var(--accent)}
.qbc summary {cursor:pointer; padding:14px 0; display:flex; align-items:center; gap:12px; flex-wrap:wrap; list-style:none}
.qbc summary::-webkit-details-marker {display:none}
.qbc details {border-top:1px solid var(--line)}
.qbc details[open] summary .chevron {transform:rotate(180deg)}
.qbc .badge {background:var(--tint); color:var(--accent); padding:4px 9px; border-radius:8px; font-size:12px; font-weight:600}
.qbc .runinfo {margin-inline-start:auto; font-size:13px; color:var(--muted)}
.qbc .entries {padding:0 0 12px}
.qbc .entry {padding:10px 12px; border-radius:8px; font-size:13px; overflow-wrap:anywhere}
.qbc .entry:nth-child(odd) {background:rgba(var(--v-theme-on-surface),.045)}
@container qbpanel (max-width: 810px) {
  .qbc .layout {grid-template-columns:minmax(0,1fr) 195px; gap:14px}
  .qbc .rail {flex-direction:row; grid-column:1/-1; border:none; padding:0}
  .qbc .rail .caption,.qbc .about {display:none}
  .qbc .navbtn {flex:1; justify-content:center; padding:10px 3px; gap:5px; font-size:13px}
  .qbc .metrics {grid-template-columns:repeat(2,minmax(0,1fr))}
}
@container qbpanel (max-width: 620px) {
  .qbc .layout {grid-template-columns:minmax(0,1fr)}
  .qbc .navbtn {flex-direction:column}
  .qbc .box {padding-inline:13px}
  .qbc .overview {padding-bottom:10px}
  .qbc .datum {padding:6px 0}
  .qbc .metric {padding:12px; gap:8px}
  .qbc .metric .v-icon {width:30px; height:30px}
  .qbc .runinfo {order:3; width:100%}
  .qbc .chevron {margin-inline-start:auto}
  .qbc .pair:has(.v-select) {flex-wrap:wrap}
  .qbc .pair .v-select {flex-basis:100%; max-width:none}
}
@container qbpanel (max-width: 340px) {
  .qbc .metric .v-icon {display:none}
  .qbc .navbtn {font-size:12px}
  .qbc .pair:has(.v-text-field) {flex-wrap:wrap}
  .qbc .pair .v-text-field {flex-basis:100%; max-width:none}
}
"""


def node(tag, css="", *children, text="", **props):
    if css:
        props["class"] = css
    result = {"component": tag, "props": props}
    if children:
        result["content"] = list(children)
    if text:
        result["text"] = str(text)
    return result


def icon(name, size=19, css=""):
    return node("VIcon", css, text=f"mdi-{name}", size=size)


def label(title, hint):
    return node("div", "", node("b", text=title), node("div", "hint", text=hint))


def intro(symbol, title, hint):
    return node("div", "intro", icon(symbol, 23), label(title, hint))


def heading(symbol, title):
    return node("div", "heading", icon(symbol), node("span", text=title))


def panel(*children):
    return [node("div", "qbc", node("style", text=STYLE), *children)]


def setting(title, hint, component, key, **options):
    control = node(
        component,
        model=key,
        density="compact",
        **{"aria-label": title, "hide-details": True, "color": "#8956ed", **options},
    )
    return node("div", "pair", label(title, hint), control)


def minutes_field(title, hint, key, maximum):
    return setting(
        title,
        hint,
        "VTextField",
        key,
        type="number",
        min=1,
        max=maximum,
        step=1,
        suffix="分钟",
        variant="outlined",
    )


def action(css, symbol, caption, key, value, hint=None):
    # FormRender evaluates only these fixed expressions; downloader names stay in the data model.
    button = node(
        "button",
        css,
        icon(symbol),
        label(caption, hint) if hint else node("span", text=caption),
        type="button",
        onClick=f"() => {{ model.{key} = '{value}' }}",
    )
    button["props"]["aria-pressed"] = "{{ model." + key + " === '" + value + "' }}"
    return button


def datum(symbol, caption, value):
    if isinstance(value, str) and value.startswith("{{"):
        content = node("b", **{"data-value": value})
    else:
        content = node("b", text=str(value))
    return node("div", "datum", icon(symbol, 16), node("span", text=caption), content)


def settings_view(names, latest, version):
    rail = node(
        "nav",
        "rail",
        node("div", "caption", text="插件设置"),
        action("navbtn", "tune-variant", "全局运行", "section", "general"),
        action("navbtn", "delete-sweep-outline", "清理规则", "section", "rules"),
        action("navbtn", "bell-outline", "消息通知", "section", "alerts"),
        node(
            "div",
            "about",
            node("b", text=f"自用qb删种 v{version}"),
            node("div", "hint", text="保存设置后，可在数据页预览符合条件的任务。"),
        ),
    )
    general = node(
        "div",
        "",
        intro("tune-variant", "全局运行", "管理下载器、运行开关和检查周期"),
        node(
            "div",
            "box",
            heading("power", "运行状态"),
            setting(
                "整理后删种及文件",
                "开启后关闭按时长清理，关闭联动后需手动重新启用定时清理。",
                "VSwitch",
                "after_transfer",
                **{
                    "onUpdate:modelValue": "value => { model.after_transfer = value; if(value) model.enabled = false }"
                },
            ),
            node(
                "div",
                "notice danger",
                text="MP 报告整理成功后等待 60 秒，仅删除已下载完成且正在做种或排队做种的任务及文件。整理失败、排队下载或已暂停时跳过。仅调用 qB API，不读取本地文件。",
                show="model.after_transfer",
            ),
            node(
                "div",
                "",
                setting("启用定时清理", "按下方设置的间隔检查任务", "VSwitch", "enabled"),
                show="!model.after_transfer",
            ),
            setting("发送通知", "通过 MP 发送清理结果和磁盘变化", "VSwitch", "telegram"),
            setting(
                "下载器",
                "仅检查选中的 qBittorrent 实例" if names else "请先在 MP 中启用 qBittorrent",
                "VSelect",
                "downloader",
                items=names,
                placeholder="选择下载器",
                variant="outlined",
            ),
        ),
        node(
            "div",
            "box",
            heading("clock-outline", "定时清理时间"),
            minutes_field("检查间隔", "两次自动检查之间的时间", "interval", 10080),
            minutes_field("保留时长", "从任务添加到下载器时开始计算", "minutes", 525600),
            show="!model.after_transfer",
        ),
        show="!['rules','alerts'].includes(model.section)",
    )
    rules = node(
        "div",
        "",
        node(
            "div",
            "notice danger",
            text="整理联动已开启，按时长清理已关闭。新任务自动监听，旧任务可在「查看数据」预览并确认补清。",
            show="model.after_transfer",
        ),
        node(
            "div",
            "",
            intro("delete-sweep-outline", "清理规则", "仅处理已完成、剩余字节为零且达到保留时长的任务"),
            node(
                "div",
                "box",
                heading("filter-outline", "定时清理方式"),
                action(
                    "choice", "eye-outline", MODES["preview"], "mode", "preview", "列出命中任务，保留任务和文件。"
                ),
                action(
                    "choice",
                    "playlist-remove",
                    MODES["task"],
                    "mode",
                    "task",
                    "从 qBittorrent 移除任务，保留下载文件。",
                ),
                action(
                    "choice",
                    "delete-outline",
                    MODES["files"],
                    "mode",
                    "files",
                    "请求 qBittorrent 同时删除下载内容。",
                ),
            ),
            node(
                "div",
                "notice danger",
                text="删除文件可能影响共用这些文件的其他任务。保存前请核对下载器和保留时长。",
                show="model.mode === 'files'",
            ),
            node(
                "div",
                "notice",
                text="下载中、校验中、移动中或状态异常的任务会跳过。删除前会再次核对完成状态与添加时间。",
            ),
            show="!model.after_transfer",
        ),
        show="model.section === 'rules'",
    )
    alerts = node(
        "div",
        "",
        intro("bell-outline", "消息通知", "沿用 MoviePilot 的插件通知渠道"),
        node(
            "div",
            "box",
            heading("send-outline", "MP 通知"),
            setting(
                "发送运行报告",
                "删除后约 5、15、30 秒刷新 qB 空间，读数稳定后提前发送一次汇总。",
                "VSwitch",
                "telegram",
            ),
            node("div", "pair", label("报告内容", "下载器、清理方式、扫描与命中数量，以及最多 20 条任务明细。")),
        ),
        node(
            "div",
            "notice",
            text="自动联动跳过的任务只记日志和运行记录。删除结果与接口故障仍会通知，手动预览不推送。",
        ),
        show="model.section === 'alerts'",
    )
    overview = node(
        "aside",
        "box overview",
        heading("clock-outline", "运行节奏"),
        datum("power", "整理联动", "{{ model.after_transfer ? '延迟 60 秒' : '已关闭' }}"),
        datum("power", "定时清理", "{{ model.after_transfer ? '已关闭' : model.enabled ? '已开启' : '已关闭' }}"),
        datum(
            "timer-outline",
            "检查间隔",
            "{{ model.after_transfer ? '暂停' : model.interval ? model.interval + ' 分钟' : '待填写' }}",
        ),
        datum(
            "history",
            "保留时长",
            "{{ model.after_transfer ? '暂停' : model.minutes ? model.minutes + ' 分钟' : '待填写' }}",
        ),
        datum(
            "shield-check-outline",
            "清理方式",
            "{{ model.after_transfer ? '整理后含文件' : model.mode === 'files' ? '含文件' : model.mode === 'task' ? '仅任务' : '仅预览' }}",
        ),
        datum("bell-outline", "通知", "{{ model.telegram ? 'MP 通知' : '已关闭' }}"),
        heading("chart-box-outline", "最近运行"),
        datum("magnify", "已扫描", latest.total if latest else "—"),
        datum("filter-outline", "符合条件", latest.matched if latest else "—"),
        datum("delete-outline", "确认移除", latest.removed if latest else "—"),
        node("div", "hint", text=latest.when if latest else "暂无运行记录"),
    )
    return panel(node("div", "layout", rail, node("div", "", general, rules, alerts), overview))


def state_counts(rows):
    counts = [0] * len(STATE_LABELS)
    for row in rows or []:
        state = row.get("state")
        if state in SEEDING:
            counts[0] += 1
        elif state in {"downloading", "forcedDL", "stalledDL", "metaDL", "forcedMetaDL"}:
            counts[1] += 1
        elif state in {"pausedUP", "pausedDL", "stoppedUP", "stoppedDL"}:
            counts[2] += 1
        elif state == "queuedUP":
            counts[3] += 1
        elif state == "queuedDL":
            counts[4] += 1
        else:
            counts[5] += 1
    return counts


def dashboard(rows, pending, removed, plugin_id):
    counts = state_counts(rows)
    names = {r.get("hash"): r.get("name") for r in rows or []}
    total = len(rows or [])
    metrics = [
        ("database-outline", "当前种子", total if rows is not None else "—"),
        ("upload-network-outline", "做种中", counts[0] if rows is not None else "—"),
        ("timer-sand", "等待复查", len(pending)),
        ("check-circle-outline", "累计移除任务", removed),
    ]
    cards = node(
        "div",
        "metrics",
        *[
            node(
                "div",
                "box metric",
                icon(symbol, 21),
                label(f"{count:,}" if isinstance(count, int) else count, caption),
            )
            for symbol, caption, count in metrics
        ],
    )
    refresh = node(
        "VBtn", text="刷新", size="small", color="#8654e6", variant="text", **{"prepend-icon": "mdi-refresh"}
    )
    refresh["events"] = {"click": {"api": f"plugin/{plugin_id}/refresh", "method": "get"}}
    now = datetime.now().strftime("%H:%M:%S")
    head = node("div", "qhead", node("b", text="种子状态"), node("span", "hint", text=now), refresh)
    pieces = []
    legend = []
    for title, n, color in zip(
        STATE_LABELS,
        counts,
        ("#15b69a", "#8271ef", "#9ca4b8", "#f3a63b", "#429ae3", "#e57888"),
    ):
        if n:
            pieces.append(node("span", style=f"flex:{n};background:{color}"))
        legend.append(
            node(
                "span",
                "qitem",
                node("i", style=f"background:{color}"),
                node("span", text=title),
                node("b", text=str(n) if rows is not None else "—"),
            )
        )
    detail = [
        head,
        node("div", "qbar", *pieces),
        node("div", "qlegend", *legend),
        node(
            "div",
            "hint",
            text="累计为 v1.3.0 起移除的任务数。空间取自 qB 默认下载盘，可能与任务所在磁盘不同。",
        ),
    ]
    if pending:
        detail.append(
            node(
                "div",
                "qhead queue",
                icon("timer-outline"),
                node("b", text="即将复查"),
                node("span", "hint", text="预计执行时间"),
            )
        )
        for key, (_, stamp) in sorted(pending.items(), key=lambda pair: pair[1][1])[:5]:
            detail.append(
                node(
                    "div",
                    "qrow",
                    node("span", text=names.get(key) or key[:12]),
                    node("b", text=datetime.fromtimestamp(stamp + 60).strftime("%H:%M:%S")),
                )
            )
        if len(pending) > 5:
            detail.append(node("div", "hint", text=f"另有 {len(pending) - 5} 个任务等待复查"))
    return [cards, node("div", "box qstatus", *detail)]


def history_view(cfg, warning, reports, plugin_id, rows, pending, removed):
    status = "定时清理已开启" if cfg.enabled and cfg.downloader else "定时清理已关闭"
    timing = f"{status} · 检查间隔 {cfg.interval} 分钟 · 保留时长 {cfg.minutes} 分钟 · {MODES[cfg.mode]}"
    if cfg.after_transfer:
        timing = "整理监听中 · 成功后 60 秒复查 · 按时长清理已关闭"
    controls = [
        intro(
            "chart-box-outline",
            "qBittorrent 概况",
            f"{cfg.downloader or '未选择下载器'} · {timing}",
        )
    ]
    if cfg.downloader:
        button = node(
            "VBtn",
            text="预览含旧任务" if cfg.after_transfer else "立即预览",
            color="#8050e2",
            variant="flat",
            rounded="lg",
            **{"prepend-icon": "mdi-eye-outline"},
        )
        button["events"] = {"click": {"api": f"plugin/{plugin_id}/preview", "method": "post"}}
        button["props"]["variant"] = "tonal"
        controls.append(button)
        run = node(
            "VBtn",
            text="立即运行一次" if not cfg.after_transfer and cfg.mode == "preview" else "确认执行",
            color="#7442d6" if not cfg.after_transfer and cfg.mode == "preview" else "error",
            variant="flat",
            rounded="lg",
            **{"prepend-icon": "mdi-play"},
        )
        run["events"] = {
            "click": {
                "api": f"plugin/{plugin_id}/run_once",
                "method": "post",
                "params": RunRequest.from_settings(cfg).model_dump(),
            }
        }
        if cfg.after_transfer or cfg.mode != "preview":
            scope = (
                "将删除已完成且正在做种或排队做种的任务和下载文件，包括监听前的旧任务。只处理 MP 整理成功已满 60 秒的任务，失败、未完成或没有成功记录的跳过。"
                if cfg.after_transfer
                else f"处理已完成且添加满 {cfg.minutes} 分钟的任务，{MODES[cfg.mode]}。本次按时长筛选，不检查整理结果。"
            )
            controls.append(
                node(
                    "details",
                    "runonce",
                    node("summary", "", icon("play", 19), node("span", "", text="立即运行一次")),
                    node("div", "notice danger", text=f"{cfg.downloader} · {scope}"),
                    run,
                )
            )
        else:
            controls.append(run)
    else:
        controls.append(node("VBtn", text="立即运行一次", disabled=True, variant="tonal"))
    content = [node("div", "titlebar", *controls)]
    content.extend(dashboard(rows, pending, removed, plugin_id))
    if warning:
        content.append(node("div", "notice danger", text=warning))
    if not reports:
        content.append(node("div", "notice", text="暂无运行记录。预览不会删除任务或文件。"))
        return panel(*content)
    records = []
    for index, report in enumerate(reports):
        rows = [
            node("div", "entry", text=line)
            for line in [*report.disks, report.skipped, *report.details]
            if line and line != report.error
        ]
        if report.error:
            rows.insert(0, node("div", "notice danger", text=report.error))
        elif not rows:
            rows.append(
                node(
                    "div",
                    "entry",
                    text="本次没有符合条件的任务。" if not report.matched else "复查后未提交删除请求。",
                )
            )
        if len(report.details) == 20:
            rows.append(node("div", "hint", text="每次运行最多展示 20 条明细。"))
        records.append(
            node(
                "details",
                "",
                node(
                    "summary",
                    "",
                    node(
                        "span",
                        "badge",
                        text=("手动 · " if report.manual else "") + MODES.get(report.mode, report.mode),
                    ),
                    label(report.when, f"{report.downloader} · {report.timing()}"),
                    node("span", "runinfo", text=report.summary()),
                    icon("chevron-down", 18, "chevron"),
                ),
                node("div", "entries", *rows),
                **({"open": True} if not index else {}),
            )
        )
    content.append(node("div", "box", heading("history", "运行记录"), *records))
    return panel(*content)
