"""对本地日历枚举五段 Cron 及 interval/date 计划，只有数据库边界使用无时区的 UTC datetime。"""

import re
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from croniter import CroniterError, croniter

from strider_console.services.pending import schedule_window


class InvalidSchedule(ValueError):
    pass


# croniter 还支持随机、哈希、秒、年等扩展；计划只接受确定的五段表达式。
_VALUE = r"(?:[0-9]{1,2}|[a-zA-Z]{3})"
_ITEM = re.compile(rf"(?:\*|{_VALUE}(?:-{_VALUE})?)(?:/[0-9]{{1,2}})?")
_ISO_TS = re.compile(
    r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}"
    r"(?:\.[0-9]{1,6})?(?:Z|[+-](?:[01][0-9]|2[0-3]):[0-5][0-9])"
)
SCHEDULE_KINDS = ("cron", "interval", "date")
INTERVAL_MODES = ("fixed_rate",)
MIN_INTERVAL_SECONDS = 60
MAX_INTERVAL_SECONDS = 31_536_000


def utc_text(moment: datetime) -> str:
    return moment.isoformat() + "Z"


def parse_timezone(timezone) -> ZoneInfo:
    if (
        not isinstance(timezone, str)
        or len(timezone) > 128
        or not re.fullmatch(r"[A-Za-z0-9_+/-]+", timezone)
        or timezone.startswith(("posix/", "right/"))
        or timezone == "localtime"
    ):
        raise InvalidSchedule("invalid_timezone")
    try:
        return ZoneInfo(timezone)
    except (ValueError, ZoneInfoNotFoundError) as exc:
        raise InvalidSchedule("invalid_timezone") from exc


def parse_utc_datetime(raw) -> datetime:
    if isinstance(raw, datetime):
        if raw.tzinfo is not None:
            dt = raw.astimezone(UTC).replace(tzinfo=None)
        else:
            dt = raw
    elif isinstance(raw, str) and _ISO_TS.fullmatch(raw):
        try:
            dt = datetime.fromisoformat(raw).astimezone(UTC).replace(tzinfo=None)
        except (ValueError, OverflowError) as exc:
            raise InvalidSchedule("invalid_run_at") from exc
    else:
        raise InvalidSchedule("invalid_run_at")
    if dt.year < 2000 or dt.year > 9999:
        raise InvalidSchedule("invalid_run_at")
    return dt


class Calendar:
    def __init__(self, cron, timezone):
        if not isinstance(cron, str) or len(cron) > 256:
            raise InvalidSchedule("invalid_cron")
        fields = cron.split()
        if len(fields) != 5 or any(
            not _ITEM.fullmatch(item) for field in fields for item in field.split(",")
        ):
            raise InvalidSchedule("invalid_cron")
        self.cron = " ".join(fields)
        self.zone = parse_timezone(timezone)

    def after(self, utc: datetime):
        """严格晚于给定时刻。回拨时只取 fold=0；春季跳时用往返转换排除虚构时间。"""
        local = utc.replace(tzinfo=UTC).astimezone(self.zone)
        try:
            it = croniter(self.cron, local.replace(tzinfo=None), ret_type=datetime)
            while True:
                wall = it.get_next()
                first = wall.replace(tzinfo=self.zone, fold=0).astimezone(UTC)
                if first.astimezone(self.zone).replace(tzinfo=None) != wall:
                    continue
                candidate = first.replace(tzinfo=None)
                if candidate > utc:
                    yield candidate
        except CroniterError as exc:
            raise InvalidSchedule("invalid_cron") from exc

    def preview(self, now):
        upcoming = self.after(now)
        times = []
        for _ in range(5):
            moment = next(upcoming)
            times.append(
                {
                    "utc": utc_text(moment),
                    "local": moment.replace(tzinfo=UTC).astimezone(self.zone).isoformat(),
                }
            )
        return times


@dataclass(frozen=True)
class ScheduleSpec:
    kind: str
    zone: ZoneInfo
    cron: str | None = None
    interval_seconds: int | None = None
    interval_mode: str | None = None
    run_at: datetime | None = None

    @property
    def timezone(self) -> str:
        return self.zone.key

    @classmethod
    def from_payload(cls, body: dict) -> "ScheduleSpec":
        kind = body.get("kind", "cron")
        if kind not in SCHEDULE_KINDS:
            raise InvalidSchedule("invalid_schedule_kind")
        if kind == "cron":
            if (
                body.get("interval_seconds") is not None
                or body.get("interval_mode") is not None
                or body.get("run_at") is not None
            ):
                raise InvalidSchedule("invalid_request")
            cal = Calendar(body.get("cron"), body.get("timezone"))
            return cls(kind="cron", zone=cal.zone, cron=cal.cron)
        zone = parse_timezone(body.get("timezone"))
        if kind == "interval":
            if body.get("cron") is not None or body.get("run_at") is not None:
                raise InvalidSchedule("invalid_request")
            seconds = body.get("interval_seconds")
            if (
                type(seconds) is not int
                or not MIN_INTERVAL_SECONDS <= seconds <= MAX_INTERVAL_SECONDS
            ):
                raise InvalidSchedule("invalid_interval")
            mode = body.get("interval_mode", "fixed_rate")
            if mode not in INTERVAL_MODES:
                raise InvalidSchedule("invalid_interval")
            return cls(
                kind="interval",
                zone=zone,
                interval_seconds=seconds,
                interval_mode=mode,
            )
        if (
            body.get("cron") is not None
            or body.get("interval_seconds") is not None
            or body.get("interval_mode") is not None
        ):
            raise InvalidSchedule("invalid_request")
        run_at = parse_utc_datetime(body.get("run_at"))
        return cls(kind="date", zone=zone, run_at=run_at)

    @classmethod
    def from_row(cls, plan) -> "ScheduleSpec":
        kind = getattr(plan, "kind", None) or "cron"
        zone = parse_timezone(plan.timezone)
        if kind == "cron":
            cal = Calendar(plan.cron, plan.timezone)
            return cls(kind="cron", zone=cal.zone, cron=cal.cron)
        if kind == "interval":
            return cls(
                kind="interval",
                zone=zone,
                interval_seconds=plan.interval_seconds,
                interval_mode=plan.interval_mode or "fixed_rate",
            )
        return cls(kind="date", zone=zone, run_at=plan.run_at)

    def first_after(self, now: datetime) -> datetime:
        if self.kind == "cron":
            return next(Calendar(self.cron, self.timezone).after(now))
        if self.kind == "interval":
            return now + timedelta(seconds=self.interval_seconds)
        if self.run_at is None or self.run_at <= now:
            raise InvalidSchedule("schedule_in_past")
        return self.run_at

    def _format_pair(self, moment: datetime) -> dict[str, str]:
        try:
            local = moment.replace(tzinfo=UTC).astimezone(self.zone).isoformat()
        except OverflowError as exc:
            raise InvalidSchedule("invalid_run_at") from exc
        return {
            "utc": utc_text(moment),
            "local": local,
        }

    def preview(self, now: datetime, *, catch_up_minutes: int | None = None) -> dict:
        if self.kind == "cron":
            return {"times": Calendar(self.cron, self.timezone).preview(now)}
        if self.kind == "interval":
            step = timedelta(seconds=self.interval_seconds)
            moment = now
            times = []
            try:
                for _ in range(5):
                    moment = moment + step
                    times.append(self._format_pair(moment))
            except OverflowError as exc:
                raise InvalidSchedule("invalid_interval") from exc
            return {"times": times}
        moment = self.first_after(now)
        result: dict = {"times": [self._format_pair(moment)]}
        if catch_up_minutes is not None:
            try:
                latest = moment + schedule_window(self.kind, catch_up_minutes)
                result["latest_start_at"] = self._format_pair(latest)
            except OverflowError as exc:
                raise InvalidSchedule("invalid_window") from exc
        return result
