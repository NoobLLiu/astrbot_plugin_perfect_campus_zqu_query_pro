import asyncio
import datetime
import time
from pathlib import Path
from typing import List, Tuple, Callable, Awaitable, Dict, Optional
from zoneinfo import ZoneInfo

from astrbot.api.event import filter, AstrMessageEvent
from astrbot.api.star import Context, Star, register
from astrbot.api import logger, AstrBotConfig
from astrbot.core.message.components import Image
from astrbot.core.message.message_event_result import MessageChain

from .utils import TimeUtils, check_valid_cron_expression
from .wmxy_client import WanxiaoClient, RoomResult
from .cron_scheduler import CronScheduler
from .storage import PollStorage
from .chart import ChartData, CycleSlot, RoomSeries, render_chart

try:
    from astrbot.api.star import StarTools
except ImportError:  # 部分版本未导出 StarTools
    StarTools = None


TZ = ZoneInfo('Asia/Taipei')

HISTORY_RETENTION_DAYS = 180
MAX_ROOMS_PER_CHART = 4
CHART_KEEP_SECONDS = 86400


def get_electricity_and_water_value(room: RoomResult) -> list[float]:
    electricity_odd = 0.0
    water_odd = 0.0
    for i in room.detaillist:
        if i.businesstype == '0':
            electricity_odd = float(i.odd)
        elif i.businesstype == '1':
            water_odd = float(i.odd)

    return [electricity_odd, water_odd]


def _as_float(value, default: float) -> float:
    try:
        return float(value)
    except (TypeError, ValueError):
        return default


def _as_int(value, default: int) -> int:
    try:
        return int(value)
    except (TypeError, ValueError):
        return default


class PollerTextBuilder:
    def __init__(self, limit_electricity, limit_water, group_name: str = ''):
        self.limit_electricity = limit_electricity
        self.limit_water = limit_water
        self.group_name = group_name

    def get_current_time(self) -> str:
        current = datetime.datetime.now(tz=TZ)
        return current.strftime("%Y-%m-%d %H:%M:%S")

    def _get_room_electricity_and_water_text(self, room: RoomResult):
        electricity_odd, water_odd = get_electricity_and_water_value(room)
        return [
            f'⚡ 电费: {electricity_odd}度 {"✅" if electricity_odd > self.limit_electricity else "⚠️"}',
            f'💧 水费: {water_odd}吨 {"✅" if water_odd > self.limit_water else "⚠️"}'
        ]

    def _get_group_line(self) -> str:
        if not self.group_name:
            return ''
        return f'🏷️ 配置组: {self.group_name}\n'

    def active_room_limit_notify(self, rooms: List[RoomResult]):
        text = '⚠️ 监测到有房间的电费/水费不足！\n'
        text += self._get_group_line() + '\n'

        for i in rooms:
            text += f'🏠 {i.roomfullname}\n'

            temp = self._get_room_electricity_and_water_text(i)
            text += f'      {temp[0]}\n'
            text += f'      {temp[1]}\n'

        text += f'\n🚧 电费阈值: {self.limit_electricity}度\n🚧 水费阈值: {self.limit_water}吨\n'
        text += f'🕙 当前时间: {self.get_current_time()}'

        return text

    def passive_room_list(self, rooms: List[RoomResult], data_time: float):
        text = '🔍 您账号下绑定的所有房间信息\n'
        text += self._get_group_line() + '\n'

        for i in rooms:
            text += f'🏠 {i.roomfullname}\n'

            temp = self._get_room_electricity_and_water_text(i)
            text += f'      {temp[0]}\n'
            text += f'      {temp[1]}\n'

        text += f'\n🚧 电费阈值: {self.limit_electricity}度\n🚧 水费阈值: {self.limit_water}吨\n'
        text += f'📦 缓存更新时间: {TimeUtils.get_datetime_strftime_in_tz(
            datetime.datetime.fromtimestamp(data_time), TZ
        )}\n'
        text += f'🕙 当前时间: {self.get_current_time()}'

        return text

    def active_room_auto_notify(self, rooms: List[RoomResult], data_time: float):
        text = '⏰ 定时推送房间信息\n'
        text += self._get_group_line() + '\n'

        for i in rooms:
            text += f'🏠 {i.roomfullname}\n'

            temp = self._get_room_electricity_and_water_text(i)
            text += f'      {temp[0]}\n'
            text += f'      {temp[1]}\n'

        text += f'\n🚧 电费阈值: {self.limit_electricity}度\n🚧 水费阈值: {self.limit_water}吨\n'
        text += f'📦 缓存更新时间: {TimeUtils.get_datetime_strftime_in_tz(
            datetime.datetime.fromtimestamp(data_time), TZ
        )}\n'
        text += f'🕙 当前时间: {self.get_current_time()}'

        return text


class GroupPoller:
    """单个配置组：使用组内学号独立轮询，并推送到组内的聊天。"""

    def __init__(self, group: dict, root_config: AstrBotConfig,
                 send_func: Callable[[str, MessageChain], Awaitable[bool]],
                 storage: PollStorage, charts_dir: Path):
        self.group = group
        self.root_config = root_config
        self.send_func = send_func
        self.storage = storage
        self.charts_dir = charts_dir

        self.name = str(group.get('name') or '').strip()
        self.school_id = str(group.get('school_id') or '').strip()
        self.student_id = str(group.get('student_id') or '').strip()
        self.limit_electricity = _as_float(group.get('limit_electricity'), 10.0)
        self.limit_water = _as_float(group.get('limit_water'), 1.0)
        self.polling_time = max(10, _as_int(group.get('polling_time'), 3600))
        self.alert_interval = max(0, _as_int(group.get('alert_interval'), 3600))

        self.client = WanxiaoClient(self.school_id, self.student_id)
        self.text_builder = PollerTextBuilder(self.limit_electricity, self.limit_water, self.name)
        self._is_inited = False

        self._shared_lock = asyncio.Lock()
        self._poller: Optional[asyncio.Task] = None
        self._cron_autonotify: Optional[CronScheduler] = None
        self._poller_autonotify: Optional[asyncio.Task] = None
        self._poller_last_run: Tuple[List[RoomResult], float] = ([], 0.0)
        self._last_prune = 0.0
        self._last_alert_ts = 0.0
        self._chart_seq = 0
        self._file_stem = ''.join(
            char if char.isalnum() or char in '-_' else '_' for char in self.name
        ) or 'group'

    def __check_if_inited(self):
        if not self._is_inited:
            raise RuntimeError('请先正确初始化插件')

    @property
    def umo_list(self) -> list:
        umos = self.group.get('umo_list')
        if not isinstance(umos, list):
            umos = []
            self.group['umo_list'] = umos
        return umos

    def is_umo_bound(self, umo: str) -> bool:
        return umo in self.umo_list

    def _room_matches_whitelist(self, room: RoomResult) -> bool:
        """判断该房间是否需要进行告警。

        当 monitor_whitelist 为空时，默认对绑定的所有房间告警；
        非空时，仅当房间的 roomverify(房间ID) 或 roomfullname(房间名) 命中列表时才告警。
        """
        whitelist = self.group.get('monitor_whitelist') or []
        if not whitelist:
            return True
        return room.roomverify in whitelist or room.roomfullname in whitelist

    def _record_history(self, rooms: List[RoomResult], ts: float):
        """每次轮询都把各房间的水电余量落库，供趋势图使用。"""
        for room in rooms:
            electricity, water = get_electricity_and_water_value(room)
            self.storage.record(
                self.name, room.roomverify, room.roomfullname, ts, electricity, water
            )

        if ts - self._last_prune > 86400:
            self.storage.prune(ts - HISTORY_RETENTION_DAYS * 86400)
            self._last_prune = ts

    def _cycle_timestamps(self, scheduled_time) -> List[float]:
        """返回近 3 个定时周期的时间点，末尾追加本次推送时间。"""
        now_ts = self.cached_time or time.time()
        if self._cron_autonotify is None:
            return [now_ts - self.polling_time * 2, now_ts - self.polling_time, now_ts]

        cursor = scheduled_time if isinstance(scheduled_time, datetime.datetime) \
            else datetime.datetime.now(tz=TZ)
        if cursor.tzinfo is None:
            cursor = cursor.replace(tzinfo=TZ)

        stamps = []
        for _ in range(3):
            cursor = self._cron_autonotify.get_prev_run_time(cursor)
            stamps.append(cursor.timestamp())
        stamps.reverse()
        stamps.append(now_ts)
        return stamps

    @staticmethod
    def _nearest_sample(samples, target: float, tolerance: float):
        best = None
        best_delta = None
        for sample in samples:
            delta = abs(sample[0] - target)
            if best_delta is None or delta < best_delta:
                best, best_delta = sample, delta
        if best is None or best_delta is None or best_delta > tolerance:
            return None
        return best

    async def _build_chart_images(self, scheduled_time) -> List[Path]:
        """按近 3 个周期 + 本周期逐次轮询渲染趋势图，返回 PNG 路径列表。"""
        rooms = self.cached_rooms
        if not rooms:
            return []

        try:
            stamps = self._cycle_timestamps(scheduled_time)
            tolerance = max(self.polling_time * 1.5, 1800)
            since = min(stamps) - tolerance
            last_cycle_start = stamps[-2]

            series_list: List[RoomSeries] = []
            poll_count = 0
            for room in rooms:
                samples = self.storage.history(self.name, room.roomverify, since)
                cycle_values = []
                for target in stamps:
                    sample = self._nearest_sample(samples, target, tolerance)
                    cycle_values.append((sample[1], sample[2]) if sample else None)
                polls = [sample for sample in samples if sample[0] > last_cycle_start]
                poll_count = max(poll_count, len(polls))
                series_list.append(RoomSeries(room.roomfullname, cycle_values, polls))

            slots = [
                CycleSlot(ts, datetime.datetime.fromtimestamp(ts, TZ).strftime('%m-%d %H:%M'))
                for ts in stamps
            ]
            title = (
                f'{series_list[0].name} · 水电余量趋势' if len(series_list) == 1
                else f'{len(series_list)} 个房间 · 水电余量趋势'
            )
            subtitle = '配置组：{} · 更新于 {}'.format(
                self.name,
                TimeUtils.get_datetime_strftime_in_tz(
                    datetime.datetime.fromtimestamp(self.cached_time, TZ), TZ
                ),
            )
            footer = (
                f'数据源 getbindroom · 本周期轮询 {poll_count} 次 · '
                f'阈值 电 {self.limit_electricity:g} 度 / 水 {self.limit_water:g} 吨 · '
                f'历史保留 {HISTORY_RETENTION_DAYS} 天'
            )

            self.charts_dir.mkdir(parents=True, exist_ok=True)
            self._cleanup_charts()

            paths = []
            for offset in range(0, len(series_list), MAX_ROOMS_PER_CHART):
                data = ChartData(
                    title=title,
                    subtitle=subtitle,
                    slots=slots,
                    rooms=series_list[offset:offset + MAX_ROOMS_PER_CHART],
                    limit_electricity=self.limit_electricity,
                    limit_water=self.limit_water,
                    footer=footer,
                    tz=TZ,
                    poll_gap_seconds=max(self.polling_time * 2.5, 600),
                )
                png = await asyncio.to_thread(render_chart, data)
                self._chart_seq += 1
                path = self.charts_dir / (
                    f'{self._file_stem}-{int(self.cached_time)}-{self._chart_seq}.png'
                )
                path.write_bytes(png)
                paths.append(path)
            return paths
        except Exception as e:
            logger.error(f'配置组【{self.name}】生成水电趋势图失败：{e}')
            return []

    def _cleanup_charts(self):
        deadline = time.time() - CHART_KEEP_SECONDS
        for path in self.charts_dir.glob('*.png'):
            try:
                if path.stat().st_mtime < deadline:
                    path.unlink()
            except OSError:
                continue

    async def init(self):
        self._is_inited = True
        self._poller = asyncio.create_task(self.poller_main())

        if self.group.get('fixed_notify_cron_on', False):
            cron = self.group.get('fixed_notify_cron') or ''
            self._cron_autonotify = CronScheduler(cron, TZ)
            self._poller_autonotify = asyncio.create_task(
                self._cron_autonotify.start(self.poller_auto_notify, catch_up=True)
            )

    async def poller_auto_notify(self, scheduled_time=None):
        while True:
            try:
                if not self.umo_list:
                    logger.info(f'配置组【{self.name}】没有绑定任何聊天，跳过本次定时推送')
                    break

                # 先强制更新一下
                force_update = await self.poller_sender()
                # >0 说明已经更新了
                if force_update > 0:
                    break

                # 没有更新，那就推送！
                text = MessageChain().message(self.text_builder.active_room_auto_notify(self.cached_rooms, self.cached_time))
                for path in await self._build_chart_images(scheduled_time):
                    text.chain.append(Image.fromFileSystem(str(path)))
                for i in self.umo_list:
                    await self.send_func(i, text)

                break
            except Exception as e:
                logger.error(f'配置组【{self.name}】定时推送发生错误，等待 3 秒后重试：{e}')
                await asyncio.sleep(3)
                continue

    async def poller_sender(self):
        result = await self.client.get_rooms()
        now = time.time()
        self._poller_last_run = (result, now)
        self._record_history(result, now)

        temp = []
        for i in result:
            if not self._room_matches_whitelist(i):
                continue
            temp2 = get_electricity_and_water_value(i)
            if temp2[0] <= self.limit_electricity:
                temp.append(i)
                continue
            if temp2[1] <= self.limit_water:
                temp.append(i)
                continue

        logger.debug('配置组【{}】告警房间数量: {}'.format(self.name, len(temp)))
        if len(temp) == 0:
            return 0  # no updates

        if self.alert_interval > 0 and now - self._last_alert_ts < self.alert_interval:
            logger.info(
                f'配置组【{self.name}】距上次提醒不足 {self.alert_interval} 秒，本轮不重复提醒'
            )
            return 0

        text = MessageChain().message(self.text_builder.active_room_limit_notify(temp))
        sent = False
        for i in self.umo_list:
            if await self.send_func(i, text):
                sent = True
        if sent:
            self._last_alert_ts = time.time()
        return len(temp)

    async def poller_main(self):
        while True:
            # 外层 while 循环，使得其能够自动重启
            try:
                while True:
                    # 内层 while 循环
                    try:
                        async with self._shared_lock:
                            await self.poller_sender()
                    except Exception as e:
                        logger.error(f'配置组【{self.name}】轮询发生错误，等待 10 秒后重试：{e}')
                        await asyncio.sleep(10)
                        continue

                    await asyncio.sleep(self.polling_time)
            except asyncio.CancelledError:
                logger.warn(f"WMXY 配置组【{self.name}】轮询已取消")
                raise
            except Exception as e:
                logger.critical(f'配置组【{self.name}】轮询意外退出: {e}. 10 秒后重启。')
                await asyncio.sleep(10)

    async def add_umo(self, umo: str):
        async with self._shared_lock:
            if umo not in self.umo_list:
                self.umo_list.append(umo)
            self.root_config.save_config()

    async def remove_umo(self, umo: str):
        async with self._shared_lock:
            if umo in self.umo_list:
                self.umo_list.remove(umo)
            self.root_config.save_config()

    async def reload(self):
        async with self._shared_lock:
            if self._poller:
                self._poller.cancel()
            if self._poller_autonotify:
                self._poller_autonotify.cancel()

            self._poller_last_run = ([], 0.0)
            self._poller = asyncio.create_task(self.poller_main())
            if self._cron_autonotify:
                self._poller_autonotify = asyncio.create_task(
                    self._cron_autonotify.start(self.poller_auto_notify, True)
                )

    async def force_update(self):
        async with self._shared_lock:
            await self.poller_sender()

    async def terminate(self):
        try:
            await self.client.destroy()
        except Exception:
            pass
        if self._poller_autonotify:
            try:
                self._poller_autonotify.cancel()
            except Exception:
                pass
        if self._cron_autonotify:
            try:
                self._cron_autonotify.stop()
            except Exception:
                pass
        if self._poller:
            try:
                self._poller.cancel()
            except Exception:
                pass

    @property
    def cached_rooms(self) -> List[RoomResult]:
        return self._poller_last_run[0]

    @property
    def cached_time(self) -> float:
        return self._poller_last_run[1]


@register("astrbot_plugin_perfect_campus_zqu_query_pro", "sctop", "完美校园水电费轮询插件（加强版），支持多配置组独立轮询推送", "1.3.0")
class PerfectCampusZquQuery(Star):
    def __init__(self, context: Context, config: AstrBotConfig):
        super().__init__(context, config)
        self.config = config
        self.pollers: Dict[str, GroupPoller] = {}
        self._is_inited = False
        self.data_dir = self._resolve_data_dir()
        self.storage: Optional[PollStorage] = None

    @staticmethod
    def _resolve_data_dir() -> Path:
        if StarTools is not None:
            try:
                return Path(StarTools.get_data_dir())
            except Exception as e:
                logger.warning(f'获取插件数据目录失败，回退到插件目录下的 data 文件夹：{e}')
        return Path(__file__).resolve().parent / 'data'

    async def initialize(self):
        """可选择实现异步的插件初始化方法，当实例化该插件类之后会自动调用该方法。"""
        groups = self.config.get('groups') or []
        if not groups:
            if self.config.get('student_id'):
                logger.error(
                    '检测到旧版单账号配置，但当前版本已改为多配置组模式，请在 WebUI 插件配置的'
                    '「配置组列表」中重新添加配置组（学号、群聊等均需在新配置组中填写）。'
                )
            else:
                logger.error('尚未配置任何配置组，请先在插件配置的「配置组列表」中添加配置组。')
            return

        self.storage = PollStorage(self.data_dir / 'history.db')
        logger.info(f'水电历史数据保存在 {self.data_dir / "history.db"}')

        for index, group in enumerate(groups):
            if not isinstance(group, dict):
                logger.error(f'第 {index + 1} 个配置组格式不正确，已跳过。')
                continue

            group_name = str(group.get('name') or f'配置组{index + 1}').strip()
            if group_name in self.pollers:
                logger.error(f'配置组名称【{group_name}】重复，已跳过该配置组，请修改名称后重试。')
                continue

            group['name'] = group_name
            school_id = str(group.get('school_id') or '').strip()
            student_id = str(group.get('student_id') or '').strip()
            if school_id == '' or student_id == '':
                logger.error(f'配置组【{group_name}】未正确设置学校ID或学号，已跳过。')
                continue

            if group.get('fixed_notify_cron_on', False):
                cron = str(group.get('fixed_notify_cron') or '')
                if cron == '' or not check_valid_cron_expression(cron):
                    logger.error(f'配置组【{group_name}】的 Cron 表达式不正确，已跳过。')
                    continue
            else:
                logger.info(f'配置组【{group_name}】已关闭定时推送功能')

            poller = GroupPoller(
                group, self.config, self.send_message_callback,
                self.storage, self.data_dir / 'charts',
            )
            try:
                await poller.init()
            except Exception as e:
                logger.error(f'配置组【{group_name}】初始化失败，已跳过：{e}')
                await poller.terminate()
                continue

            self.pollers[group_name] = poller
            logger.info(
                f'配置组【{group_name}】已启动，学号 {student_id}，'
                f'轮询间隔 {poller.polling_time} 秒，绑定聊天 {len(poller.umo_list)} 个'
            )

        if self.pollers:
            self._is_inited = True
        else:
            logger.error('没有成功启动任何配置组，插件功能不可用。')

    def check_inited(self):
        if not self._is_inited:
            raise RuntimeError('请先正确初始化插件后再使用！')

    def _find_poller(self, name: str) -> Optional[GroupPoller]:
        return self.pollers.get(name)

    def _resolve_poller(self, name: str) -> Optional[GroupPoller]:
        """根据指令参数解析配置组；未指定且仅有一个配置组时自动使用它。"""
        if name:
            return self._find_poller(name)
        if len(self.pollers) == 1:
            return next(iter(self.pollers.values()))
        return None

    def _pollers_for_umo(self, umo: str) -> List[GroupPoller]:
        return [p for p in self.pollers.values() if p.is_umo_bound(umo)]

    def _group_names_text(self) -> str:
        return '、'.join(self.pollers.keys())

    def _need_group_name_hint(self, action: str) -> str:
        if not self.pollers:
            return '⚠️ 没有可用的配置组，请先在插件配置中添加配置组。'
        return (
            '⚠️ 当前存在多个配置组，请指定配置组名称：\n'
            f'/wmxy {action} <配置组名称>\n\n'
            f'可用配置组：{self._group_names_text()}'
        )

    def _group_not_found_hint(self, name: str) -> str:
        return f'⚠️ 未找到配置组【{name}】。可用配置组：{self._group_names_text()}'

    @staticmethod
    def _extract_command_arg(event: AstrMessageEvent, command: str) -> str:
        """从消息文本中提取子命令后面的参数（配置组名称）。"""
        tokens = (event.message_str or '').strip().split()
        last_index = -1
        for i, token in enumerate(tokens):
            plain = token.lstrip('/').lower()
            if plain in ('wmxy', command):
                last_index = i
        if last_index < 0:
            return ''
        return ' '.join(tokens[last_index + 1:]).strip()

    @filter.command_group('wmxy')
    async def wmxy(self):
        pass

    @filter.permission_type(filter.PermissionType.ADMIN)
    @wmxy.command('on')
    async def on(self, event: AstrMessageEvent):
        try:
            self.check_inited()

            arg = self._extract_command_arg(event, 'on')
            if arg and not self._find_poller(arg):
                yield event.plain_result(self._group_not_found_hint(arg))
                return

            poller = self._resolve_poller(arg)
            if poller is None:
                yield event.plain_result(self._need_group_name_hint('on'))
                return

            await poller.add_umo(event.unified_msg_origin)
            yield event.plain_result(f'✅ 已为本群【启用】配置组【{poller.name}】的完美校园提醒功能')
        except Exception as e:
            yield event.plain_result(f'🚨 执行失败！请稍后重试。\n错误原因：{e}')
        finally:
            event.stop_event()

    @filter.permission_type(filter.PermissionType.ADMIN)
    @wmxy.command('off')
    async def off(self, event: AstrMessageEvent):
        try:
            self.check_inited()

            arg = self._extract_command_arg(event, 'off')
            if arg and not self._find_poller(arg):
                yield event.plain_result(self._group_not_found_hint(arg))
                return

            if arg:
                targets = [self._resolve_poller(arg)]
            else:
                targets = self._pollers_for_umo(event.unified_msg_origin)

            removed = []
            for poller in targets:
                if poller is None:
                    continue
                await poller.remove_umo(event.unified_msg_origin)
                removed.append(poller.name)

            if removed:
                yield event.plain_result(
                    '✅ 已为本群【关闭】以下配置组的完美校园提醒功能：' + '、'.join(removed)
                )
            else:
                yield event.plain_result('ℹ️ 本群当前未启用任何配置组的完美校园提醒功能')
        except Exception as e:
            yield event.plain_result(f'🚨 执行失败！请稍后重试。\n错误原因：{e}')
        finally:
            event.stop_event()

    @wmxy.command('groups', alias={'group'})
    async def groups(self, event: AstrMessageEvent):
        try:
            self.check_inited()

            text = f'📋 当前共有 {len(self.pollers)} 个配置组\n\n'
            for poller in self.pollers.values():
                student_id = poller.student_id
                masked = student_id if len(student_id) <= 5 else f'{student_id[:3]}***{student_id[-2:]}'
                text += f'🏷️ {poller.name}\n'
                text += f'      学号: {masked}\n'
                text += f'      轮询间隔: {poller.polling_time} 秒\n'
                text += f'      定时推送: {"开启" if poller.group.get("fixed_notify_cron_on", False) else "关闭"}\n'
                text += f'      绑定聊天: {len(poller.umo_list)} 个\n'
            yield event.plain_result(text.strip())
        except Exception as e:
            yield event.plain_result(f'🚨 执行失败！请稍后重试。\n错误原因：{e}')
        finally:
            event.stop_event()

    @wmxy.command('list', alias={'check'})
    async def list(self, event: AstrMessageEvent):
        try:
            self.check_inited()

            pollers = self._pollers_for_umo(event.unified_msg_origin)
            if not pollers:
                return

            texts = [
                p.text_builder.passive_room_list(p.cached_rooms, p.cached_time)
                for p in pollers
            ]
            yield event.plain_result('\n\n───────\n\n'.join(texts))
        except Exception as e:
            yield event.plain_result(f'🚨 执行失败！请稍后重试。\n错误原因：{e}')
        finally:
            event.stop_event()

    @filter.permission_type(filter.PermissionType.ADMIN)
    @wmxy.command('force_update')
    async def force_update(self, event: AstrMessageEvent):
        try:
            self.check_inited()

            arg = self._extract_command_arg(event, 'force_update')
            if arg and not self._find_poller(arg):
                yield event.plain_result(self._group_not_found_hint(arg))
                return

            poller = self._resolve_poller(arg)
            targets = [poller] if poller else list(self.pollers.values())

            yield event.plain_result('⏳ 正尝试强制更新……')
            for p in targets:
                await p.force_update()
            yield event.plain_result(
                '✅ 已强制触发数据更新：' + '、'.join(p.name for p in targets)
            )
        except Exception as e:
            yield event.plain_result(f'🚨 执行失败！请稍后重试。\n错误原因：{e}')
        finally:
            event.stop_event()

    @filter.permission_type(filter.PermissionType.ADMIN)
    @wmxy.command('reload')
    async def reload(self, event: AstrMessageEvent):
        try:
            self.check_inited()

            arg = self._extract_command_arg(event, 'reload')
            if arg and not self._find_poller(arg):
                yield event.plain_result(self._group_not_found_hint(arg))
                return

            poller = self._resolve_poller(arg)
            targets = [poller] if poller else list(self.pollers.values())

            yield event.plain_result('⏳ 正尝试重载插件主要 asyncio Task')
            for p in targets:
                await p.reload()
            yield event.plain_result(
                '✅ 已强制重载插件主要 asyncio Task：' + '、'.join(p.name for p in targets)
            )
        except Exception as e:
            yield event.plain_result(f'🚨 执行失败！请稍后重试。\n错误原因：{e}')
        finally:
            event.stop_event()

    @filter.regex(r'^查电费$|^查水电$|^宿舍$|^查水费$|^水电$|^电费$')
    async def chinese_quick_list_regex(self, event: AstrMessageEvent):
        try:
            self.check_inited()

            pollers = self._pollers_for_umo(event.unified_msg_origin)
            if not pollers:
                return

            texts = [
                p.text_builder.passive_room_list(p.cached_rooms, p.cached_time)
                for p in pollers
            ]
            yield event.plain_result('\n\n───────\n\n'.join(texts))
        except Exception as e:
            yield event.plain_result(f'🚨 执行失败！请稍后重试。\n错误原因：{e}')
        finally:
            event.stop_event()

    async def send_message_callback(self, umo: str, message_chain: MessageChain) -> bool:
        for i in range(10):
            try:
                await self.context.send_message(umo, message_chain)
                return True
            except Exception as e:
                logger.error(f'无法发送消息到 {umo} (第{i + 1}次 ,MessageChain {message_chain}): {e}')
        logger.error(f'无法发送信息到 {umo} ，已取消本次发送')
        return False

    async def terminate(self):
        """可选择实现异步的插件销毁方法，当插件被卸载/停用时会调用。"""
        await asyncio.gather(*(p.terminate() for p in self.pollers.values()), return_exceptions=True)
        self.pollers.clear()
        self._is_inited = False
        if self.storage is not None:
            self.storage.close()
            self.storage = None
