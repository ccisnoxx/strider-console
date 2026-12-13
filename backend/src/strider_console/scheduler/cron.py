"""对本地日历枚举五段 Cron，只有数据库边界使用无时区的 UTC datetime。"""

import re
from datetime import UTC, datetime
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from croniter import CroniterError, croniter


class InvalidSchedule(ValueError):
    pass


# croniter 还支持随机、哈希、秒、年等扩展；计划只接受确定的五段表达式。
_VALUE = r"(?:[0-9]{1,2}|[a-zA-Z]{3})"
_ITEM = re.compile(rf"(?:\*|{_VALUE}(?:-{_VALUE})?)(?:/[0-9]{{1,2}})?")


def utc_text(moment: datetime) -> str:
    return moment.isoformat() + "Z"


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
        if (
            not isinstance(timezone, str)
            or len(timezone) > 128
            or not re.fullmatch(r"[A-Za-z0-9_+/-]+", timezone)
            or timezone.startswith(("posix/", "right/"))
            or timezone == "localtime"
        ):
            raise InvalidSchedule("invalid_timezone")
        try:
            self.zone = ZoneInfo(timezone)
        except (ValueError, ZoneInfoNotFoundError) as exc:
            raise InvalidSchedule("invalid_timezone") from exc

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
