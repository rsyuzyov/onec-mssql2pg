package main

import (
	"context"
	"io"
	"sync"
	"time"
)

// Ограничитель байт/с для чтения из источника и канала (профиль gentle держит сеть ниже доли канала).
//
// Схема — «виртуальное расписание» (GCRA): каждая порция в n байт сдвигает время, к которому
// канал «освободится», на n/скорость; если это время ушло вперед больше чем на запас (burst),
// вызывающий спит разницу. Один ограничитель на процесс делится всеми потоками: лимит — общий.
// Порции любого размера, в том числе больше запаса (блок 1 МБ при лимите 0,5 МБ/с), проходят —
// просто с соответствующей паузой.

type rateLimiter struct {
	mutex          sync.Mutex
	bytesPerSecond float64
	burst          time.Duration
	freeAt         time.Time // к этому моменту канал «выберет» все уже пропущенные байты
	now            func() time.Time
	sleep          func(ctx context.Context, delay time.Duration) error
}

// newRateLimiter — ограничитель на bytesPerSecond; 0 и меньше — без ограничения (nil).
func newRateLimiter(bytesPerSecond float64) *rateLimiter {
	if bytesPerSecond <= 0 {
		return nil
	}
	return &rateLimiter{bytesPerSecond: bytesPerSecond, burst: 100 * time.Millisecond, now: time.Now, sleep: sleepContext}
}

func sleepContext(ctx context.Context, delay time.Duration) error {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// reserve учитывает count байт и возвращает, сколько ждать до их пропуска.
func (limiter *rateLimiter) reserve(count int) time.Duration {
	limiter.mutex.Lock()
	defer limiter.mutex.Unlock()
	moment := limiter.now()
	if limiter.freeAt.Before(moment) {
		limiter.freeAt = moment
	}
	limiter.freeAt = limiter.freeAt.Add(time.Duration(float64(count) / limiter.bytesPerSecond * float64(time.Second)))
	return limiter.freeAt.Sub(moment) - limiter.burst
}

// wait пропускает count байт, при нужде засыпая; nil-ограничитель ничего не ждет.
func (limiter *rateLimiter) wait(ctx context.Context, count int) error {
	if limiter == nil || count <= 0 {
		return nil
	}
	if delay := limiter.reserve(count); delay > 0 {
		return limiter.sleep(ctx, delay)
	}
	return nil
}

// meteredReader считает прочитанные байты и придерживает чтение по ограничителю: источник
// (bcp, сокет читателя) упирается в полный буфер канала и сам сбавляет ход.
type meteredReader struct {
	ctx     context.Context
	source  io.Reader
	limiter *rateLimiter
	counter func(count int) // может быть nil
}

func (reader *meteredReader) Read(buffer []byte) (int, error) {
	count, err := reader.source.Read(buffer)
	if count > 0 {
		if reader.counter != nil {
			reader.counter(count)
		}
		if waitErr := reader.limiter.wait(reader.ctx, count); waitErr != nil && err == nil {
			err = waitErr
		}
	}
	return count, err
}

// meteredWriter — то же для записи (отдача читателя в сеть).
type meteredWriter struct {
	ctx     context.Context
	target  io.Writer
	limiter *rateLimiter
}

func (writer *meteredWriter) Write(chunk []byte) (int, error) {
	if err := writer.limiter.wait(writer.ctx, len(chunk)); err != nil {
		return 0, err
	}
	return writer.target.Write(chunk)
}
