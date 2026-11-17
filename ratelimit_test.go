package main

import (
	"bytes"
	"context"
	"io"
	"sync"
	"testing"
	"time"
)

// fakeClock — время, которое двигает только сон ограничителя.
type fakeClock struct {
	mutex   sync.Mutex
	current time.Time
	slept   time.Duration
}

func (clock *fakeClock) now() time.Time {
	clock.mutex.Lock()
	defer clock.mutex.Unlock()
	return clock.current
}

func (clock *fakeClock) sleep(ctx context.Context, delay time.Duration) error {
	clock.mutex.Lock()
	defer clock.mutex.Unlock()
	clock.current = clock.current.Add(delay)
	clock.slept += delay
	return nil
}

func fakeLimiter(bytesPerSecond float64) (*rateLimiter, *fakeClock) {
	clock := &fakeClock{current: time.Date(2026, 11, 17, 12, 0, 0, 0, time.UTC)}
	limiter := newRateLimiter(bytesPerSecond)
	limiter.now, limiter.sleep = clock.now, clock.sleep
	return limiter, clock
}

func TestRateLimiterHoldsRate(t *testing.T) {
	limiter, clock := fakeLimiter(1 << 20) // 1 МБ/с
	for chunk := 0; chunk < 160; chunk++ { // 10 МБ кусками по 64 КБ
		if err := limiter.wait(context.Background(), 64<<10); err != nil {
			t.Fatal(err)
		}
	}
	// 10 МБ при 1 МБ/с — 10 с, из них запас (100 мс) без ожидания.
	if expected := 10*time.Second - limiter.burst; clock.slept < expected-time.Millisecond || clock.slept > expected+time.Millisecond {
		t.Fatalf("спали %s, ожидалось %s", clock.slept, expected)
	}
}

func TestRateLimiterLargeBlock(t *testing.T) {
	limiter, clock := fakeLimiter(512 << 10) // 0,5 МБ/с, блок 1 МБ больше запаса
	limiter.wait(context.Background(), 1<<20)
	limiter.wait(context.Background(), 1<<20)
	if expected := 4*time.Second - limiter.burst; clock.slept < expected-time.Millisecond || clock.slept > expected+time.Millisecond {
		t.Fatalf("спали %s, ожидалось %s", clock.slept, expected)
	}
}

func TestRateLimiterIdleDoesNotAccumulate(t *testing.T) {
	limiter, clock := fakeLimiter(1 << 20)
	limiter.wait(context.Background(), 1<<20)
	clock.current = clock.current.Add(time.Minute) // минуту простоя нельзя «потратить» разом
	slept := clock.slept
	limiter.wait(context.Background(), 2<<20)
	if waited := clock.slept - slept; waited < 2*time.Second-limiter.burst-time.Millisecond {
		t.Fatalf("после простоя ждали %s — простой накопился в запас", waited)
	}
}

func TestRateLimiterSharedByStreams(t *testing.T) {
	limiter, clock := fakeLimiter(4 << 20) // 4 МБ/с на всех
	var waitGroup sync.WaitGroup
	for stream := 0; stream < 4; stream++ {
		waitGroup.Add(1)
		go func() {
			defer waitGroup.Done()
			for chunk := 0; chunk < 64; chunk++ { // по 4 МБ на поток
				limiter.wait(context.Background(), 64<<10)
			}
		}()
	}
	waitGroup.Wait()
	// 16 МБ при общем пределе 4 МБ/с — время к концу не меньше 4 с (сон в подделке последовательный).
	if elapsed := clock.current.Sub(time.Date(2026, 11, 17, 12, 0, 0, 0, time.UTC)); elapsed < 4*time.Second-limiter.burst-time.Millisecond {
		t.Fatalf("16 МБ прошли за %s — предел не общий", elapsed)
	}
}

func TestRateLimiterNilAndCancel(t *testing.T) {
	var noLimit *rateLimiter
	if err := noLimit.wait(context.Background(), 1<<30); err != nil {
		t.Fatal(err)
	}
	if newRateLimiter(0) != nil {
		t.Fatal("предел 0 — без ограничителя")
	}
	limiter := newRateLimiter(1024)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := limiter.wait(ctx, 1<<20); err == nil {
		t.Fatal("отмененный контекст должен прервать ожидание")
	}
}

func TestMeteredReaderRealTime(t *testing.T) {
	data := bytes.Repeat([]byte("onec"), 1<<20) // 4 МБ
	var counted int
	reader := &meteredReader{ctx: context.Background(), source: bytes.NewReader(data), limiter: newRateLimiter(20 << 20),
		counter: func(count int) { counted += count }}
	started := time.Now()
	copied, err := io.Copy(io.Discard, reader)
	elapsed := time.Since(started)
	if err != nil || copied != int64(len(data)) || counted != len(data) {
		t.Fatalf("прочитано %d, посчитано %d, ошибка %v", copied, counted, err)
	}
	// 4 МБ при 20 МБ/с — 0,2 с минус запас 0,1 с.
	if elapsed < 90*time.Millisecond || elapsed > 2*time.Second {
		t.Fatalf("4 МБ при 20 МБ/с прочитаны за %s", elapsed)
	}
}
