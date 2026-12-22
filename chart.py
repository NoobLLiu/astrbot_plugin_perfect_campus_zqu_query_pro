import datetime
import io
import math
from dataclasses import dataclass, field
from typing import List, Optional, Tuple

import matplotlib

matplotlib.use('Agg')

import matplotlib.dates as mdates  # noqa: E402
import matplotlib.pyplot as plt  # noqa: E402
from matplotlib import font_manager  # noqa: E402
from matplotlib.lines import Line2D  # noqa: E402

C_ELEC = '#3B4CE0'
C_WATER = '#0FA3A3'
C_LIMIT = '#E8685A'
C_LIMIT_WATER = '#D89A2E'
C_TEXT = '#131A29'
C_MUTED = '#8A93A5'
C_GRID = '#EEF0F4'
ROOM_COLORS = ('#3B4CE0', '#0E9F6E', '#D97706', '#7C3AED')

_CJK_FONTS = (
    'Noto Sans CJK SC',
    'Noto Sans SC',
    'Source Han Sans SC',
    'Source Han Sans CN',
    'WenQuanYi Micro Hei',
    'WenQuanYi Zen Hei',
    'Microsoft YaHei',
    'PingFang SC',
    'Heiti SC',
    'SimHei',
    'Noto Sans CJK TC',
    'Noto Sans CJK JP',
)

_font_applied: Optional[bool] = None


def _apply_font() -> bool:
    """挑一个可用的中文字体；没有中文环境时返回 False 并改用英文标注。"""
    global _font_applied
    if _font_applied is not None:
        return _font_applied

    available = {font.name for font in font_manager.fontManager.ttflist}
    for name in _CJK_FONTS:
        if name in available:
            plt.rcParams['font.family'] = [name]
            _font_applied = True
            break
    else:
        _font_applied = False

    plt.rcParams['axes.unicode_minus'] = False
    return _font_applied


def _labels() -> dict:
    if _apply_font():
        return {
            'elec': '电量 / 度',
            'water': '水量 / 吨',
            'cycles': '近 3 个定时周期',
            'polls': '本周期逐次轮询',
            'limit_elec': '电阈值 {v:g} 度',
            'limit_water': '水阈值 {v:g} 吨',
            'no_data': '暂无历史数据',
        }
    return {
        'elec': 'Electricity / kWh',
        'water': 'Water / t',
        'cycles': 'Last 3 push cycles',
        'polls': 'Every poll this cycle',
        'limit_elec': 'limit {v:g} kWh',
        'limit_water': 'limit {v:g} t',
        'no_data': 'no history yet',
    }


@dataclass
class CycleSlot:
    """一个定时推送周期，label 为图上刻度文字。"""
    ts: float
    label: str


@dataclass
class RoomSeries:
    name: str
    # 与 CycleSlot 一一对应，缺数据的位置为 None
    cycle_values: List[Optional[Tuple[float, float]]] = field(default_factory=list)
    # (时间戳, 电量, 水量)，本周期内的每次轮询
    polls: List[Tuple[float, float, float]] = field(default_factory=list)


@dataclass
class ChartData:
    title: str
    subtitle: str
    slots: List[CycleSlot]
    rooms: List[RoomSeries]
    limit_electricity: float
    limit_water: float
    footer: str
    tz: datetime.tzinfo
    poll_gap_seconds: float = 7200.0


def _style_axes(ax):
    ax.set_facecolor('#FFFFFF')
    for side in ('top', 'right', 'left'):
        ax.spines[side].set_visible(False)
    ax.spines['bottom'].set_color('#E4E7EE')
    ax.spines['bottom'].set_linewidth(1)
    ax.grid(axis='y', color=C_GRID, linewidth=1)
    ax.set_axisbelow(True)
    ax.tick_params(axis='both', length=0, labelsize=8.5, colors=C_MUTED, pad=6)


def _twin(ax):
    twin = ax.twinx()
    for side in ('top', 'right', 'left'):
        twin.spines[side].set_visible(False)
    twin.tick_params(axis='y', length=0, labelsize=8.5, colors=C_MUTED, pad=6)
    return twin


def _last_valid(values: List[float]) -> Optional[Tuple[int, float]]:
    for index in range(len(values) - 1, -1, -1):
        if values[index] == values[index]:
            return index, values[index]
    return None


def _split_on_gap(times: List[datetime.datetime], values: List[float],
                  gap_seconds: float):
    """把时间序列按断档拆成若干段，缺口处不连线。"""
    segments = []
    start = 0
    for index in range(1, len(times)):
        if (times[index] - times[index - 1]).total_seconds() > gap_seconds:
            segments.append((times[start:index], values[start:index]))
            start = index
    if times:
        segments.append((times[start:], values[start:]))
    return segments


def render_chart(data: ChartData) -> bytes:
    """渲染一张上下两栏的浅色趋势图，返回 PNG 字节。"""
    labels = _labels()

    fig = plt.figure(figsize=(7.4, 5.8), dpi=170)
    fig.patch.set_facecolor('#FFFFFF')

    multi_room = len(data.rooms) > 1
    legend_count = len(data.rooms) + 3 if multi_room else 4
    columns = min(legend_count, 4)
    rows = math.ceil(legend_count / columns)

    grid = fig.add_gridspec(
        2, 1, height_ratios=[1.42, 1.0],
        left=0.085, right=0.895, top=0.805 - (rows - 1) * 0.045,
        bottom=0.105, hspace=0.74 + (rows - 1) * 0.14,
    )
    ax_cycle = fig.add_subplot(grid[0])
    ax_poll = fig.add_subplot(grid[1])

    fig.text(0.085, 0.945, data.title, fontsize=12.5, weight=500, color=C_TEXT)
    fig.text(0.085, 0.908, data.subtitle, fontsize=8.5, color=C_MUTED)

    legend_handles: List[Line2D] = []
    legend_labels: List[str] = []

    # ── 上栏：近 3 个定时周期 ────────────────────────────────
    _style_axes(ax_cycle)
    cycle_x = list(range(len(data.slots)))
    ax_cycle.set_xticks(cycle_x)
    ax_cycle.set_xticklabels([slot.label for slot in data.slots], fontsize=8.5)
    ax_cycle.set_xlim(-0.35, len(cycle_x) - 0.65)

    ax_cycle_water = _twin(ax_cycle)

    elec_peak = 0.0
    water_peak = 0.0
    for index, room in enumerate(data.rooms):
        color = ROOM_COLORS[index % len(ROOM_COLORS)] if multi_room else C_ELEC
        water_color = ROOM_COLORS[index % len(ROOM_COLORS)] if multi_room else C_WATER
        elec = [v[0] if v else float('nan') for v in room.cycle_values]
        water = [v[1] if v else float('nan') for v in room.cycle_values]

        ax_cycle.plot(
            cycle_x, elec, color=color, linewidth=2.3, solid_capstyle='round',
            marker='o', markersize=4.2, markeredgecolor='#FFFFFF',
            markeredgewidth=1.2, zorder=3,
        )
        ax_cycle_water.plot(
            cycle_x, water, color=water_color, linewidth=1.9,
            linestyle=(0, (5, 2)), marker='s', markersize=3.6,
            markeredgecolor='#FFFFFF', markeredgewidth=1.0, zorder=2,
        )

        if multi_room:
            legend_handles.append(Line2D([], [], color=color, linewidth=2.3,
                                         marker='o', markersize=4.2))
            legend_labels.append(room.name)
        else:
            legend_handles.append(Line2D([], [], color=C_ELEC, linewidth=2.3,
                                         marker='o', markersize=4.2))
            legend_labels.append(labels['elec'])
            legend_handles.append(Line2D([], [], color=C_WATER, linewidth=1.9,
                                         linestyle=(0, (5, 2)), marker='s',
                                         markersize=3.6))
            legend_labels.append(labels['water'])

        if multi_room:
            # 多房间时线多，末值标注会互相压住，只保留图例与刻度
            elec_peak = max([elec_peak] + [v for v in elec if v == v])
            water_peak = max([water_peak] + [v for v in water if v == v])
            continue

        elec_last = _last_valid(elec)
        if elec_last:
            elec_peak = max(elec_peak, max(v for v in elec if v == v))
            ax_cycle.annotate(
                f'{elec_last[1]:.1f}', xy=(cycle_x[elec_last[0]], elec_last[1]),
                xytext=(9, 10), textcoords='offset points',
                ha='left', va='bottom', fontsize=8.5, weight=500, color=C_ELEC,
            )
        water_last = _last_valid(water)
        if water_last:
            water_peak = max(water_peak, max(v for v in water if v == v))
            ax_cycle_water.annotate(
                f'{water_last[1]:.2f}', xy=(cycle_x[water_last[0]], water_last[1]),
                xytext=(9, -10), textcoords='offset points',
                ha='left', va='top', fontsize=8.5, weight=500, color=C_WATER,
            )

    limit_elec_line = ax_cycle.axhline(
        data.limit_electricity, color=C_LIMIT, linestyle=(0, (6, 4)),
        linewidth=1.3, zorder=1,
    )
    limit_water_line = ax_cycle_water.axhline(
        data.limit_water, color=C_LIMIT_WATER, linestyle=(0, (2, 3)),
        linewidth=1.3, zorder=1,
    )
    legend_handles += [limit_elec_line, limit_water_line]
    legend_labels += [
        labels['limit_elec'].format(v=data.limit_electricity),
        labels['limit_water'].format(v=data.limit_water),
    ]
    if multi_room:
        legend_handles.append(Line2D([], [], color=C_MUTED, linewidth=1.7,
                                     linestyle=(0, (5, 2))))
        legend_labels.append(labels['water'])

    ax_cycle.set_ylim(0, max(elec_peak * 1.24, data.limit_electricity * 1.6, 1.0))
    ax_cycle_water.set_ylim(0, max(water_peak * 1.4, data.limit_water * 2.4, 0.5))

    # ── 下栏：本周期逐次轮询 ────────────────────────────────
    _style_axes(ax_poll)
    ax_poll_water = _twin(ax_poll)

    poll_elec_values: List[float] = []
    poll_water_values: List[float] = []
    poll_times: List[datetime.datetime] = []
    for index, room in enumerate(data.rooms):
        if not room.polls:
            continue
        color = ROOM_COLORS[index % len(ROOM_COLORS)] if multi_room else C_ELEC
        water_color = ROOM_COLORS[index % len(ROOM_COLORS)] if multi_room else C_WATER
        times = [datetime.datetime.fromtimestamp(p[0], data.tz) for p in room.polls]
        elec = [p[1] for p in room.polls]
        water = [p[2] for p in room.polls]
        poll_times = times

        # 轮询中断处断开阶梯线，避免把断档画成一条水平直线
        for seg_times, seg_elec in _split_on_gap(times, elec, data.poll_gap_seconds):
            ax_poll.fill_between(seg_times, seg_elec, 0, step='post', color=color,
                                 alpha=0.05 if multi_room else 0.08, linewidth=0)
            ax_poll.step(seg_times, seg_elec, where='post', color=color,
                         linewidth=1.9, solid_joinstyle='round')
        for seg_times, seg_water in _split_on_gap(times, water, data.poll_gap_seconds):
            ax_poll_water.step(seg_times, seg_water, where='post', color=water_color,
                               linewidth=1.5, linestyle=(0, (5, 2)))
        ax_poll.plot(times, elec, linestyle='none', marker='o', markersize=2.8,
                     color=color, zorder=3)
        ax_poll_water.plot(times, water, linestyle='none', marker='s',
                           markersize=2.6, color=water_color, zorder=3)
        poll_elec_values.extend(elec)
        poll_water_values.extend(water)

    if poll_times:
        ax_poll.xaxis.set_major_locator(
            mdates.AutoDateLocator(minticks=3, maxticks=6, tz=data.tz)
        )
        ax_poll.xaxis.set_major_formatter(mdates.DateFormatter('%H:%M', tz=data.tz))
        ax_poll.set_xlim(poll_times[0], poll_times[-1])
    else:
        ax_poll.text(0.5, 0.5, labels['no_data'], transform=ax_poll.transAxes,
                     ha='center', va='center', fontsize=9, color=C_MUTED)

    ax_poll.axhline(data.limit_electricity, color=C_LIMIT,
                    linestyle=(0, (6, 4)), linewidth=1.3, zorder=1)
    ax_poll_water.axhline(data.limit_water, color=C_LIMIT_WATER,
                          linestyle=(0, (2, 3)), linewidth=1.3, zorder=1)
    ax_poll.set_ylim(0, max(max(poll_elec_values, default=0) * 1.24,
                            data.limit_electricity * 1.6, 1.0))
    ax_poll_water.set_ylim(0, max(max(poll_water_values, default=0) * 1.4,
                                  data.limit_water * 2.4, 0.5))

    # ── 图例与页脚 ──────────────────────────────────────────
    ax_cycle.set_title(labels['cycles'], loc='left', fontsize=10, weight=500,
                       color=C_TEXT, pad=16 + (rows - 1) * 15)
    ax_poll.set_title(labels['polls'], loc='left', fontsize=10, weight=500,
                      color=C_TEXT, pad=16)
    ax_cycle.legend(
        handles=legend_handles, labels=legend_labels, ncol=columns,
        loc='lower right', bbox_to_anchor=(1.0, 1.0), frameon=False,
        fontsize=8, handlelength=2.0, columnspacing=1.3, borderpad=0,
        labelspacing=0.5,
    )

    footer = data.footer if not multi_room else f'{data.footer} · 虚线为水量'
    fig.text(0.085, 0.048, footer, fontsize=7.5, color=C_MUTED)

    buffer = io.BytesIO()
    fig.savefig(buffer, format='png', facecolor='#FFFFFF')
    plt.close(fig)
    return buffer.getvalue()
