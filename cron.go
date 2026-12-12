package main

import (
	"fmt"
	"strconv"
	"strings"
	"time"
)

// 5-field cron: minute hour dom month dow. Supports * , - / and selects.
type CronSchedule struct {
	Min, Hour, Dom, Mon, Dow uint64
	domStar, dowStar         bool
}

func parseCron(expr string) (*CronSchedule, error) {
	f := strings.Fields(expr)
	if len(f) != 5 {
		return nil, fmt.Errorf("cron 需要 5 个字段（分 时 日 月 周），当前 %d 个", len(f))
	}
	var err error
	c := &CronSchedule{}
	c.domStar = f[2] == "*"
	c.dowStar = f[4] == "*"
	if c.Min, err = parseCronField(f[0], 0, 59); err != nil {
		return nil, fmt.Errorf("分钟字段: %v", err)
	}
	if c.Hour, err = parseCronField(f[1], 0, 23); err != nil {
		return nil, fmt.Errorf("小时字段: %v", err)
	}
	if c.Dom, err = parseCronField(f[2], 1, 31); err != nil {
		return nil, fmt.Errorf("日期字段: %v", err)
	}
	if c.Mon, err = parseCronField(f[3], 1, 12); err != nil {
		return nil, fmt.Errorf("月份字段: %v", err)
	}
	if c.Dow, err = parseCronField(f[4], 0, 6); err != nil {
		return nil, fmt.Errorf("星期字段: %v", err)
	}
	return c, nil
}

func parseCronField(f string, lo, hi int) (uint64, error) {
	var bits uint64
	for _, part := range strings.Split(f, ",") {
		step := 1
		if i := strings.Index(part, "/"); i >= 0 {
			n, err := strconv.Atoi(part[i+1:])
			if err != nil || n <= 0 {
				return 0, fmt.Errorf("步长无效: %s", part)
			}
			step = n
			part = part[:i]
		}
		a, b := lo, hi
		if part != "*" && part != "" {
			if i := strings.Index(part, "-"); i >= 0 {
				var err error
				a, err = strconv.Atoi(part[:i])
				if err != nil {
					return 0, fmt.Errorf("数值无效: %s", part)
				}
				b, err = strconv.Atoi(part[i+1:])
				if err != nil {
					return 0, fmt.Errorf("数值无效: %s", part)
				}
			} else {
				v, err := strconv.Atoi(part)
				if err != nil {
					return 0, fmt.Errorf("数值无效: %s", part)
				}
				a, b = v, v
			}
		}
		if a < lo || b > hi || a > b {
			return 0, fmt.Errorf("超出范围 %d-%d: %s", lo, hi, part)
		}
		for v := a; v <= b; v += step {
			bits |= 1 << uint(v)
		}
	}
	return bits, nil
}

func (c *CronSchedule) match(t time.Time) bool {
	if c.Min&(1<<uint(t.Minute())) == 0 ||
		c.Hour&(1<<uint(t.Hour())) == 0 ||
		c.Mon&(1<<uint(int(t.Month()))) == 0 {
		return false
	}
	domOK := c.Dom&(1<<uint(t.Day())) != 0
	dowOK := c.Dow&(1<<uint(int(t.Weekday()))) != 0
	if c.domStar && c.dowStar {
		return true
	}
	if c.domStar {
		return dowOK
	}
	if c.dowStar {
		return domOK
	}
	return domOK || dowOK
}

func (c *CronSchedule) reachable() bool {
	// 月份/星期位必然有值；只需检查日期位在至少一个有效月份里存在匹配日
	for mon := 1; mon <= 12; mon++ {
		if c.Mon&(1<<uint(mon)) == 0 {
			continue
		}
		maxDay := daysInMonth(2024, time.Month(mon))
		for day := 1; day <= maxDay; day++ {
			if c.Dom&(1<<uint(day)) != 0 {
				return true
			}
		}
	}
	return false
}

func daysInMonth(year int, mon time.Month) int {
	return time.Date(year, mon+1, 0, 0, 0, 0, 0, time.UTC).Day()
}

func (c *CronSchedule) Next(from time.Time) time.Time {
	if !c.reachable() {
		return time.Time{} // 永不匹配：返回零值，调用方据此跳过自动扫描
	}
	t := from.Truncate(time.Minute).Add(time.Minute)
	for i := 0; i < 4*366*24*60; i++ {
		if c.match(t) {
			return t
		}
		t = t.Add(time.Minute)
	}
	return time.Time{}
}
