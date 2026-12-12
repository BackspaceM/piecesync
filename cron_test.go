package main

import (
	"testing"
	"time"
)

func TestParseCronAndNext(t *testing.T) {
	c, err := parseCron("*/15 * * * *")
	if err != nil {
		t.Fatalf("parseCron: %v", err)
	}
	from := time.Date(2024, 1, 1, 0, 1, 0, 0, time.Local)
	next := c.Next(from)
	if next.Minute()%15 != 0 {
		t.Fatalf("next minute = %d, want multiple of 15", next.Minute())
	}
	if !next.After(from) {
		t.Fatal("next must be after from")
	}
}

func TestCronUnreachable(t *testing.T) {
	c, err := parseCron("0 0 31 2 *") // 2月31日，永不匹配
	if err != nil {
		t.Fatalf("parseCron: %v", err)
	}
	if c.reachable() {
		t.Fatal("2月31日不应可达")
	}
	if !c.Next(time.Now()).IsZero() {
		t.Fatal("不可达 cron 的 Next 应返回零值")
	}
}

func TestCronLeapDay(t *testing.T) {
	c, err := parseCron("0 0 29 2 *")
	if err != nil {
		t.Fatalf("parseCron: %v", err)
	}
	if !c.reachable() {
		t.Fatal("2月29日应可达")
	}
}
