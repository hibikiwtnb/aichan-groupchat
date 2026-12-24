#!/usr/bin/env python3
from datetime import datetime, timedelta, timezone

JST = timezone(timedelta(hours=9))
WEEKDAYS = "一二三四五六日"


def now_line():
    now = datetime.now(JST)
    return f"目前時間：{now:%Y-%m-%d}（{WEEKDAYS[now.weekday()]}）{now:%H:%M} JST"


if __name__ == "__main__":
    print(now_line())
