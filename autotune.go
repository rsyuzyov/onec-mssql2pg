package main

import (
	"context"
	"database/sql"
	"fmt"
	"log"
	"sync"
	"time"
)

// Регулировка потоков по ходу заливки (-autotune, по умолчанию выключена).
//
// Статический план (-mode plan) мерит одну таблицу в начале, а заливка идет по сотням таблиц
// разной ширины, и нагрузка на источнике меняется. Регулировка раз в interval смотрит скорость
// (байт двоичного COPY и строк в секунду) и загрузку ЦП VM источника (тот же монитор планировщика
// SQL Server, что в плане) и меняет число потоков на единицу:
//   - ЦП источника выше предела профиля — минус поток;
//   - после добавленного потока скорость выросла больше чем на growth (5 %) — пробуем еще один;
//     не выросла — добавленный снимаем и holdIntervals интервалов не пробуем;
//   - иначе, если есть запас, — плюс поток (проба).
// Новый поток берет следующую часть, снятый дочитывает свою и останавливается: COPY не прерывается.

// workerGate — сколько потоков сейчас могут брать части; предел меняется на ходу.
type workerGate struct {
	mutex  sync.Mutex
	cond   *sync.Cond
	limit  int
	active int
}

func newWorkerGate(limit int) *workerGate {
	gate := &workerGate{limit: max(limit, 1)}
	gate.cond = sync.NewCond(&gate.mutex)
	return gate
}

// acquire ждет свободного места; false — ctx отменен.
func (gate *workerGate) acquire(ctx context.Context) bool {
	stop := context.AfterFunc(ctx, func() {
		gate.mutex.Lock()
		gate.cond.Broadcast()
		gate.mutex.Unlock()
	})
	defer stop()
	gate.mutex.Lock()
	defer gate.mutex.Unlock()
	for gate.active >= gate.limit {
		if ctx.Err() != nil {
			return false
		}
		gate.cond.Wait()
	}
	if ctx.Err() != nil {
		return false
	}
	gate.active++
	return true
}

func (gate *workerGate) release() {
	gate.mutex.Lock()
	gate.active--
	gate.cond.Broadcast()
	gate.mutex.Unlock()
}

func (gate *workerGate) setLimit(limit int) {
	gate.mutex.Lock()
	gate.limit = max(limit, 1)
	gate.cond.Broadcast()
	gate.mutex.Unlock()
}

func (gate *workerGate) current() (limit, active int) {
	gate.mutex.Lock()
	defer gate.mutex.Unlock()
	return gate.limit, gate.active
}

// autotuneConfig — параметры регулировки.
type autotuneConfig struct {
	minWorkers    int
	maxWorkers    int
	interval      time.Duration
	busyLimit     float64 // предел ЦП VM источника, %; 0 — без предела
	growth        float64 // во сколько раз должна вырасти скорость после +1 поток (1.05)
	holdIntervals int     // после отката и снятия по ЦП — столько интервалов без проб
}

// autotuneObservation — что видно за интервал.
type autotuneObservation struct {
	BytesPerSecond float64 // двоичный COPY, ушедший в PG
	RowsPerSecond  float64
	SourceBusy     float64 // ЦП VM источника, %; -1 — неизвестно
}

// autotuneDecision — решение на интервал.
type autotuneDecision struct {
	Workers int
	Reason  string
}

// autotuneController — чистая логика решений (без часов и базы — для тестов таблицей наблюдений).
type autotuneController struct {
	config    autotuneConfig
	workers   int
	lastAdded bool    // в прошлом интервале добавлен поток — сейчас его проверяем
	baseline  float64 // скорость до добавления, байт/с
	hold      int
}

func newAutotuneController(config autotuneConfig, workers int) *autotuneController {
	if config.minWorkers < 1 {
		config.minWorkers = 1
	}
	if config.maxWorkers < config.minWorkers {
		config.maxWorkers = config.minWorkers
	}
	if config.growth <= 1 {
		config.growth = 1.05
	}
	workers = min(max(workers, config.minWorkers), config.maxWorkers)
	return &autotuneController{config: config, workers: workers}
}

// decide — число потоков на следующий интервал и причина.
func (controller *autotuneController) decide(observation autotuneObservation) autotuneDecision {
	config := controller.config
	keep := func(reason string) autotuneDecision {
		return autotuneDecision{Workers: controller.workers, Reason: reason}
	}
	overLimit := config.busyLimit > 0 && observation.SourceBusy >= 0 && observation.SourceBusy > config.busyLimit
	if overLimit {
		controller.lastAdded = false
		controller.hold = config.holdIntervals
		if controller.workers > config.minWorkers {
			controller.workers--
			return keep(fmt.Sprintf("ЦП источника %.0f %% > предел %.0f %% — минус поток", observation.SourceBusy, config.busyLimit))
		}
		return keep(fmt.Sprintf("ЦП источника %.0f %% > предел %.0f %%, но потоков уже минимум", observation.SourceBusy, config.busyLimit))
	}
	growthNote := ""
	if controller.lastAdded {
		controller.lastAdded = false
		grew := observation.BytesPerSecond > controller.baseline*config.growth || (controller.baseline <= 0 && observation.BytesPerSecond > 0)
		change := 0.0
		if controller.baseline > 0 {
			change = (observation.BytesPerSecond/controller.baseline - 1) * 100
		}
		if !grew {
			controller.workers--
			controller.hold = config.holdIntervals
			return keep(fmt.Sprintf("после плюс потока скорость %+.0f %% (нужно больше %+.0f %%) — откат", change, (config.growth-1)*100))
		}
		growthNote = fmt.Sprintf("после плюс потока скорость %+.0f %%; ", change)
	}
	if controller.hold > 0 {
		controller.hold--
		return keep(growthNote + "пауза после отката")
	}
	if controller.workers >= config.maxWorkers {
		return keep(growthNote + fmt.Sprintf("потоков уже предел %d", config.maxWorkers))
	}
	controller.workers++
	controller.lastAdded = true
	controller.baseline = observation.BytesPerSecond
	return keep(growthNote + "проба: плюс поток")
}

// runAutotune — раз в interval наблюдение и решение; предел потоков — в gate.
func runAutotune(ctx context.Context, db *sql.DB, st *stats, gate *workerGate, config autotuneConfig, startWorkers int) {
	controller := newAutotuneController(config, startWorkers)
	gate.setLimit(controller.workers)
	log.Printf("регулировка по ходу: потоков %d (от %d до %d), раз в %s, предел ЦП источника %s",
		controller.workers, controller.config.minWorkers, controller.config.maxWorkers, config.interval, formatBusyLimit(config.busyLimit))
	ticker := time.NewTicker(config.interval)
	defer ticker.Stop()
	lastBytes, lastRows, lastTime := st.bytes.Load(), st.rows.Load(), time.Now()
	loadWarned := false
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		now := time.Now()
		seconds := now.Sub(lastTime).Seconds()
		bytesNow, rowsNow := st.bytes.Load(), st.rows.Load()
		observation := autotuneObservation{BytesPerSecond: float64(bytesNow-lastBytes) / seconds,
			RowsPerSecond: float64(rowsNow-lastRows) / seconds, SourceBusy: -1}
		lastBytes, lastRows, lastTime = bytesNow, rowsNow, now
		loadCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		idle, _, err := sourceLoad(loadCtx, db, 1)
		cancel()
		if err == nil {
			observation.SourceBusy = 100 - idle
		} else if !loadWarned && ctx.Err() == nil {
			loadWarned = true
			log.Printf("регулировка: загрузка источника не читается (%v) — потоки только по скорости", err)
		}
		before := controller.workers
		decision := controller.decide(observation)
		gate.setLimit(decision.Workers)
		_, active := gate.current()
		busyText := "?"
		if observation.SourceBusy >= 0 {
			busyText = fmt.Sprintf("%.0f %%", observation.SourceBusy)
		}
		log.Printf("регулировка: %s строк/с, COPY %s, ЦП источника %s; потоков %d → %d (работают %d): %s",
			formatCount(observation.RowsPerSecond), fmt.Sprintf("%.1f МБ/с", observation.BytesPerSecond/(1<<20)), busyText, before, decision.Workers, active, decision.Reason)
	}
}

// autotuneBusyLimit — предел ЦП VM источника для регулировки: занятое до заливки плюс доля
// свободного по профилю; профиль без доли (max) — порог замера профиля.
func autotuneBusyLimit(spec profileSpec, share float64, shareSet bool, idleBefore float64) float64 {
	if !shareSet {
		share = spec.SourceCPUShare
	}
	if share <= 0 {
		return spec.ProbeStopBusy
	}
	if idleBefore < 0 {
		idleBefore = 50
	}
	return min(100-idleBefore+share*idleBefore, 95)
}

func formatBusyLimit(limit float64) string {
	if limit <= 0 {
		return "нет"
	}
	return fmt.Sprintf("%.0f %%", limit)
}
