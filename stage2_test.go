package main

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// ---------- временный каталог и предохранитель ----------

func TestPrepareTempDirCreatesMissing(t *testing.T) {
	missing := filepath.Join(t.TempDir(), "нет", "такого")
	directory, err := prepareTempDir(missing)
	if err != nil {
		t.Fatal(err)
	}
	if info, statErr := os.Stat(directory); statErr != nil || !info.IsDir() {
		t.Fatalf("каталог не создан: %v", statErr)
	}
	leftovers, _ := os.ReadDir(directory)
	if len(leftovers) != 0 {
		t.Fatalf("пробный файл остался: %v", leftovers)
	}
}

func TestPrepareTempDirRejectsFile(t *testing.T) {
	plainFile := filepath.Join(t.TempDir(), "file.txt")
	os.WriteFile(plainFile, []byte("x"), 0o600)
	_, err := prepareTempDir(plainFile)
	if err == nil || !strings.Contains(err.Error(), "не каталог") || !strings.Contains(err.Error(), "-temp-dir") {
		t.Fatalf("ожидалась понятная ошибка, получено %v", err)
	}
	_, err = prepareTempDir(filepath.Join(plainFile, "sub"))
	if err == nil {
		t.Fatal("каталог внутри файла «создан»")
	}
}

func TestPrepareTempDirReadOnly(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("под root права каталога не мешают записи")
	}
	readOnly := filepath.Join(t.TempDir(), "ro")
	os.Mkdir(readOnly, 0o500)
	defer os.Chmod(readOnly, 0o700)
	_, err := prepareTempDir(readOnly)
	if err == nil || !strings.Contains(err.Error(), "пробный файл") {
		t.Fatalf("ожидалась ошибка записи, получено %v", err)
	}
}

func TestNormalizeFailure(t *testing.T) {
	first := normalizeFailure(`_accumrg4178 [3/12]: читатель 10.0.0.5:5480: _AccumRg4178 [3/12]: open C:\Temp\x\onec-mssql2pg-123456.fmt: The system cannot find the path specified.`,
		"_accumrg4178", "_AccumRg4178")
	second := normalizeFailure(`_reference115 [1/1]: читатель 10.0.0.5:5480: _Reference115 [1/1]: open C:\Temp\x\onec-mssql2pg-987.fmt: The system cannot find the path specified.`,
		"_reference115", "_Reference115")
	if first != second {
		t.Fatalf("одна причина — разные ключи:\n%s\n%s", first, second)
	}
	other := normalizeFailure("_reference115: запись: ERROR: no space left on device", "_reference115")
	if other == first {
		t.Fatal("разные причины — один ключ")
	}
}

func TestFailureStreak(t *testing.T) {
	sameCause := func(table string) error {
		return fmt.Errorf("%s [1/1]: bcp: open /tmp/x/onec-mssql2pg-%d.fmt: no such file or directory", table, len(table)*7919)
	}
	streak := &failureStreak{limit: 3}
	if streak.observe(sameCause("_a"), "_a") || streak.observe(sameCause("_bb"), "_bb") {
		t.Fatal("сработал раньше порога")
	}
	streak.success() // удачная часть — счет заново
	if streak.observe(sameCause("_c"), "_c") || streak.observe(sameCause("_dd"), "_dd") {
		t.Fatal("счет не обнулился после удачной части")
	}
	if streak.observe(errors.New("другая ошибка")) {
		t.Fatal("другая ошибка продолжила серию")
	}
	for index, table := range []string{"_e", "_f"} {
		if streak.observe(sameCause(table), table) {
			t.Fatalf("сработал на %d-й", index+1)
		}
	}
	if !streak.observe(sameCause("_g"), "_g") {
		t.Fatal("не сработал на третьей одинаковой подряд")
	}
	if streak.observe(sameCause("_h"), "_h") {
		t.Fatal("сработал второй раз")
	}
	if err := streak.failure(); err == nil || !strings.Contains(err.Error(), "no such file") {
		t.Fatalf("ошибка остановки: %v", err)
	}
	disabled := &failureStreak{limit: 0}
	for range 100 {
		if disabled.observe(sameCause("_x"), "_x") {
			t.Fatal("выключенный предохранитель сработал")
		}
	}
}

// ---------- несколько читателей ----------

func TestParseRelayList(t *testing.T) {
	targets, err := parseRelayList("a.example:5480, b.example:5480=2,[::1]:5480")
	if err != nil {
		t.Fatal(err)
	}
	if len(targets) != 3 || targets[1].address != "b.example:5480" || targets[1].weight != 2 || targets[2].address != "[::1]:5480" {
		t.Fatalf("разбор: %+v", targets)
	}
	for _, bad := range []string{"", "a.example", "a:1,a:1", "a:1=0", "a:1=x"} {
		if _, err := parseRelayList(bad); err == nil {
			t.Fatalf("%q принят", bad)
		}
	}
}

func TestRelayPickLeastLoaded(t *testing.T) {
	client := testClient([]byte("t"), "none", "a:1", "b:1", "c:1")
	client.endpoints[2].weight = 2
	var picked []string
	for range 8 {
		picked = append(picked, client.pick(nil).address)
	}
	counts := map[string]int{}
	for _, address := range picked {
		counts[address]++
	}
	if counts["a:1"] != 2 || counts["b:1"] != 2 || counts["c:1"] != 4 {
		t.Fatalf("раздача по весам: %v", counts)
	}
	client.endpoints[0].downUntil.Store(time.Now().Add(time.Hour).UnixNano())
	for range 4 {
		if client.pick(nil).address == "a:1" {
			t.Fatal("недоступный читатель получил часть, когда есть другие")
		}
	}
	attempts := newRelayAttempts()
	attempts.tried[client.endpoints[1]], attempts.tried[client.endpoints[2]] = true, true
	if endpoint := client.pick(attempts); endpoint == nil || endpoint.address != "a:1" {
		t.Fatal("последний непробованный (пусть и недоступный) должен быть выбран")
	}
	attempts.tried[client.endpoints[0]] = true
	if client.pick(attempts) != nil {
		t.Fatal("все пробованы — выбирать некого")
	}
}

// startReader — фиктивный читатель: rows строк на часть; cutAfter > 0 — обрыв после стольких байт.
func startReader(t *testing.T, token []byte, rows, cutAfter int) (*relayServer, string) {
	t.Helper()
	server := &relayServer{token: token, openSource: func(ctx context.Context, task Task, yearOffset int, fx *fixes, tuning readTuning) (rowSource, error) {
		return &fakeSource{total: rows}, nil
	}}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := listener.Addr().String()
	if cutAfter > 0 {
		startTestServer(t, server, cutListener{Listener: listener, limit: cutAfter})
	} else {
		startTestServer(t, server, listener)
	}
	return server, address
}

// deadAddress — адрес, на котором никто не слушает.
func deadAddress(t *testing.T) string {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := listener.Addr().String()
	listener.Close()
	return address
}

func TestRelayFailoverBeforeData(t *testing.T) {
	token := []byte("test-token-0123456789")
	_, alive := startReader(t, token, 5000, 0)
	client := testClient(token, "fastest", deadAddress(t), alive)
	for round := range 3 {
		received, _, _, err := collect(client)
		if err != nil {
			t.Fatalf("круг %d: %v", round, err)
		}
		if len(received) != len(expectedRows(5000)) {
			t.Fatalf("круг %d: %d байт", round, len(received))
		}
	}
	dead := client.endpoints[0]
	if dead.failures.Load() != 1 {
		t.Fatalf("сбоев у мертвого читателя %d — после первого его надо обходить", dead.failures.Load())
	}
	if client.endpoints[1].counters.parts.Load() != 3 || dead.counters.active.Load() != 0 || client.endpoints[1].counters.active.Load() != 0 {
		t.Fatal("счетчики частей и активных")
	}
	lines := client.summaryLines()
	if len(lines) != 3 || !strings.Contains(lines[1], "сбоев соединения 1") {
		t.Fatalf("сводка по читателям: %q", lines)
	}
}

func TestRelayCutAfterDataNeedsWholeRetry(t *testing.T) {
	token := []byte("test-token-0123456789")
	const rowCount = 60000 // ~4 МБ без сжатия — несколько блоков по 1 МБ
	_, broken := startReader(t, token, rowCount, 1_500_000)
	_, healthy := startReader(t, token, rowCount, 0)
	client := testClient(token, "none", broken, healthy)
	client.endpoints[1].counters.active.Add(1) // первым выбран будет обрывающийся
	attempts := newRelayAttempts()
	var firstTry int
	_, err := client.fetchWith(context.Background(), testTask(), 0, attempts, func(block []byte, rows int64) error {
		firstTry += len(block)
		blockPool.Put(block[:0])
		return nil
	})
	client.endpoints[1].counters.active.Add(-1)
	var transport *relayTransportError
	if !errors.As(err, &transport) || !transport.delivered || firstTry == 0 {
		t.Fatalf("ожидался обрыв после данных (delivered), получено %v, блоков %d байт", err, firstTry)
	}
	saved := relay
	relay = client
	defer func() { relay = saved }()
	if !retryablePart(err, attempts) {
		t.Fatal("часть не помечена к повтору, хотя есть непробованный читатель")
	}
	var received []byte
	_, err = client.fetchWith(context.Background(), testTask(), 0, attempts, func(block []byte, rows int64) error {
		received = append(received, block...)
		blockPool.Put(block[:0])
		return nil
	})
	if err != nil || len(received) != len(expectedRows(rowCount)) {
		t.Fatalf("повтор целиком: %d байт, err %v", len(received), err)
	}
	if retryablePart(errors.New("x"), attempts) {
		t.Fatal("обычная ошибка помечена к повтору")
	}
}

func TestRelayReaderErrorNotRetried(t *testing.T) {
	token := []byte("test-token-0123456789")
	failing := &relayServer{token: token, openSource: func(ctx context.Context, task Task, yearOffset int, fx *fixes, tuning readTuning) (rowSource, error) {
		return nil, errors.New("ошибка SQL")
	}}
	listener, _ := net.Listen("tcp", "127.0.0.1:0")
	startTestServer(t, failing, listener)
	healthyServer, healthy := startReader(t, token, 10, 0)
	client := testClient(token, "none", listener.Addr().String(), healthy)
	client.endpoints[1].counters.active.Add(1)
	_, _, _, err := collect(client)
	client.endpoints[1].counters.active.Add(-1)
	if err == nil || !strings.Contains(err.Error(), "ошибка SQL") {
		t.Fatalf("ошибка читателя должна дойти как есть, получено %v", err)
	}
	if healthyServer.counters.parts.Load() != 0 {
		t.Fatal("ошибку SQL повторили на другом читателе")
	}
}

// fakeWriters — писатели таблиц без PostgreSQL: «коммит» — все блоки дошли и попытку не сняли.
type fakeWriters struct {
	mutex     sync.Mutex
	committed map[string]int64 // таблица — байт в зафиксированной попытке
	commits   map[string]int
	rollbacks atomic.Int64
}

func (writers *fakeWriters) start(ctx context.Context, pg *pgxpool.Pool, table *Table, parts int) *tableWriter {
	ctx, cancel := context.WithCancel(ctx)
	tw := &tableWriter{t: table, blocks: make(chan []byte, 8), pending: parts, cancel: cancel, ctx: ctx, done: make(chan error, 1), started: time.Now()}
	go func() {
		var total int64
		for block := range tw.blocks {
			total += int64(len(block))
			blockPool.Put(block[:0])
		}
		if ctx.Err() != nil {
			writers.rollbacks.Add(1)
			tw.done <- fmt.Errorf("%s: откат: %w", table.Name, ctx.Err())
			return
		}
		writers.mutex.Lock()
		writers.committed[table.Name] += total
		writers.commits[table.Name]++
		writers.mutex.Unlock()
		tw.done <- nil
	}()
	return tw
}

func useFakeWriters(t *testing.T) *fakeWriters {
	writers := &fakeWriters{committed: map[string]int64{}, commits: map[string]int{}}
	saved := newTableWriter
	newTableWriter = writers.start
	t.Cleanup(func() { newTableWriter = saved })
	return writers
}

func splitTasks(table *Table, parts int) []Task {
	var tasks []Task
	for part := 1; part <= parts; part++ {
		tasks = append(tasks, Task{T: table, Part: part, Parts: parts})
	}
	return tasks
}

func TestFaninRestartsTableOnReaderCut(t *testing.T) {
	writers := useFakeWriters(t)
	token := []byte("test-token-0123456789")
	const rowCount = 40000
	brokenServer, broken := startReader(t, token, rowCount, 1_500_000)
	_, healthy := startReader(t, token, rowCount, 0)
	client := testClient(token, "none", broken, healthy)
	savedRelay, savedDown := relay, relayDownPeriod
	relay, relayDownPeriod = client, time.Hour
	defer func() { relay, relayDownPeriod = savedRelay, savedDown }()

	big := &Table{Name: "_big", MsName: "_Big"}
	small := &Table{Name: "_small", MsName: "_Small"}
	tasks := append(splitTasks(big, 4), splitTasks(small, 1)...)
	st := &stats{total: int64(len(tasks))}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	errs := runFanin(ctx, nil, nil, tasks, faninOptions{gate: newWorkerGate(3), workers: 3, perTable: 4,
		streak: &failureStreak{limit: 20}, stopRun: cancel}, st)
	if len(errs) != 0 {
		t.Fatalf("ошибки: %v", errs)
	}
	partBytes := int64(len(expectedRows(rowCount)))
	if writers.committed["_big"] != 4*partBytes || writers.committed["_small"] != partBytes {
		t.Fatalf("зафиксировано %v, ожидалось %d и %d", writers.committed, 4*partBytes, partBytes)
	}
	if writers.commits["_big"] != 1 || writers.commits["_small"] != 1 {
		t.Fatalf("коммитов: %v", writers.commits)
	}
	if writers.rollbacks.Load() == 0 || client.endpoints[0].failures.Load() == 0 {
		t.Fatal("обрыва не было — тест ничего не проверил")
	}
	if brokenServer.counters.parts.Load() != 0 {
		t.Fatal("обрывающийся читатель отдал часть целиком")
	}
	if st.done.Load() != st.total || st.rows.Load() != 5*rowCount {
		t.Fatalf("задач %d из %d, строк %d", st.done.Load(), st.total, st.rows.Load())
	}
}

func TestFaninSingleReaderCutFailsTable(t *testing.T) {
	writers := useFakeWriters(t)
	token := []byte("test-token-0123456789")
	_, broken := startReader(t, token, 40000, 1_500_000)
	client := testClient(token, "none", broken)
	savedRelay := relay
	relay = client
	defer func() { relay = savedRelay }()
	table := &Table{Name: "_t", MsName: "_T"}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	errs := runFanin(ctx, nil, nil, splitTasks(table, 2), faninOptions{gate: newWorkerGate(2), workers: 2, perTable: 2,
		streak: &failureStreak{limit: 20}, stopRun: cancel}, &stats{total: 2})
	if len(errs) == 0 {
		t.Fatal("с одним читателем обрыв должен быть ошибкой таблицы")
	}
	if writers.commits["_t"] != 0 {
		t.Fatal("недолитая таблица зафиксирована")
	}
}

func TestFaninStreakStopsRun(t *testing.T) {
	useFakeWriters(t)
	token := []byte("test-token-0123456789")
	var opened atomic.Int64
	failing := &relayServer{token: token, openSource: func(ctx context.Context, task Task, yearOffset int, fx *fixes, tuning readTuning) (rowSource, error) {
		opened.Add(1)
		return nil, fmt.Errorf("open C:\\Temp\\gone\\onec-mssql2pg-%d.fmt: The system cannot find the path specified", opened.Load()*7919)
	}}
	listener, _ := net.Listen("tcp", "127.0.0.1:0")
	startTestServer(t, failing, listener)
	savedRelay := relay
	relay = testClient(token, "none", listener.Addr().String())
	defer func() { relay = savedRelay }()
	var tasks []Task
	for index := range 300 {
		tasks = append(tasks, splitTasks(&Table{Name: fmt.Sprintf("_t%d", index), MsName: fmt.Sprintf("_T%d", index)}, 1)...)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	streak := &failureStreak{limit: 5}
	runFanin(ctx, nil, nil, tasks, faninOptions{gate: newWorkerGate(2), workers: 2, perTable: 1, streak: streak, stopRun: cancel}, &stats{total: 300})
	if !streak.fired() {
		t.Fatal("предохранитель не сработал")
	}
	if opened.Load() > 20 {
		t.Fatalf("после срабатывания перебрано %d частей", opened.Load())
	}
	if err := streak.failure(); err == nil || !strings.Contains(err.Error(), "cannot find the path") {
		t.Fatalf("ошибка остановки: %v", err)
	}
}

// ---------- регулировка ----------

func TestWorkerGate(t *testing.T) {
	gate := newWorkerGate(2)
	ctx := context.Background()
	if !gate.acquire(ctx) || !gate.acquire(ctx) {
		t.Fatal("два места")
	}
	acquired := make(chan bool, 1)
	go func() { acquired <- gate.acquire(ctx) }()
	select {
	case <-acquired:
		t.Fatal("третий прошел при пределе 2")
	case <-time.After(50 * time.Millisecond):
	}
	gate.setLimit(3)
	if !<-acquired {
		t.Fatal("поднятый предел не пустил")
	}
	gate.setLimit(1)
	gate.release()
	gate.release()
	if _, active := gate.current(); active != 1 {
		t.Fatalf("активных %d", active)
	}
	canceled, cancel := context.WithCancel(ctx)
	go func() { acquired <- gate.acquire(canceled) }()
	time.Sleep(20 * time.Millisecond)
	cancel()
	if <-acquired {
		t.Fatal("отмена не прервала ожидание")
	}
}

func TestAutotuneController(t *testing.T) {
	config := autotuneConfig{minWorkers: 1, maxWorkers: 6, busyLimit: 60, growth: 1.05, holdIntervals: 2}
	type step struct {
		bytesMB float64
		busy    float64
		workers int
		reason  string
	}
	cases := []struct {
		name  string
		start int
		steps []step
	}{
		{"рост — добавляем, пока растет, потом откат и пауза", 2, []step{
			{100, 30, 3, "проба"},
			{140, 35, 4, "проба"}, // +40 % — еще поток
			{180, 40, 5, "проба"}, // +29 %
			{182, 42, 4, "откат"}, // +1 % — снять добавленный
			{181, 40, 4, "пауза"}, // пауза 2 интервала
			{180, 40, 4, "пауза"},
			{181, 40, 5, "проба"}, // снова проба
		}},
		{"ЦП источника выше предела — минус поток и пауза", 4, []step{
			{100, 70, 3, "предел"},
			{90, 65, 2, "предел"},
			{80, 50, 2, "пауза"},
			{80, 50, 2, "пауза"},
			{80, 50, 3, "проба"},
			{120, 62, 2, "предел"}, // рост был, но ЦП выше предела — предел важнее
		}},
		{"минимум потоков не снимается", 1, []step{
			{50, 90, 1, "минимум"},
		}},
		{"предел потоков", 6, []step{
			{100, 10, 6, "предел 6"},
		}},
		{"загрузка неизвестна — только по скорости", 2, []step{
			{100, -1, 3, "проба"},
			{100, -1, 2, "откат"},
		}},
		{"скорость с нуля", 1, []step{
			{0, 20, 2, "проба"},
			{30, 20, 3, "проба"},
		}},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			controller := newAutotuneController(config, testCase.start)
			for index, expected := range testCase.steps {
				decision := controller.decide(autotuneObservation{BytesPerSecond: expected.bytesMB * (1 << 20), SourceBusy: expected.busy})
				if decision.Workers != expected.workers || !strings.Contains(decision.Reason, expected.reason) {
					t.Fatalf("шаг %d (%.0f МБ/с, ЦП %.0f): %d потоков «%s», ожидалось %d «%s»", index+1, expected.bytesMB, expected.busy,
						decision.Workers, decision.Reason, expected.workers, expected.reason)
				}
			}
		})
	}
}

func TestAutotuneBusyLimit(t *testing.T) {
	if limit := autotuneBusyLimit(profiles["gentle"], 0, false, 80); limit != 40 {
		t.Fatalf("gentle при 20 %% занятости: %.0f, ожидалось 20 + 25 %% от 80 = 40", limit)
	}
	if limit := autotuneBusyLimit(profiles["balanced"], 0.1, true, 100); limit != 10 {
		t.Fatalf("-source-cpu-limit 10 %%: %.0f", limit)
	}
	if limit := autotuneBusyLimit(profiles["max"], 0, false, 90); limit != profiles["max"].ProbeStopBusy {
		t.Fatalf("max: %.0f", limit)
	}
}

// laterCutListener — первые intact соединений отдает целиком, следующие обрывает после limit байт:
// читатель успевает отдать часть таблицы целиком и только потом падает.
type laterCutListener struct {
	net.Listener
	intact   int
	limit    int
	accepted *atomic.Int64
}

func (listener laterCutListener) Accept() (net.Conn, error) {
	conn, err := listener.Listener.Accept()
	if err != nil {
		return nil, err
	}
	if listener.accepted.Add(1) <= int64(listener.intact) {
		return conn, nil
	}
	return &cutConn{Conn: conn, left: listener.limit}, nil
}

// Перезапуск таблицы после того, как упавший читатель уже отдал ей целую часть: строки этой части уходят из
// счетчика вместе с откатом попытки (полный прогон 28.11: итог «строк 293 994 344» при 266 192 000 залитых).
func TestFaninRestartKeepsRowCount(t *testing.T) {
	writers := useFakeWriters(t)
	token := []byte("test-token-0123456789")
	const rowCount = 40000
	brokenServer := &relayServer{token: token, openSource: func(ctx context.Context, task Task, yearOffset int, fx *fixes, tuning readTuning) (rowSource, error) {
		return &fakeSource{total: rowCount}, nil
	}}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	startTestServer(t, brokenServer, laterCutListener{Listener: listener, intact: 1, limit: 1_500_000, accepted: &atomic.Int64{}})
	_, healthy := startReader(t, token, rowCount, 0)
	client := testClient(token, "none", listener.Addr().String(), healthy)
	savedRelay, savedDown := relay, relayDownPeriod
	relay, relayDownPeriod = client, time.Hour
	defer func() { relay, relayDownPeriod = savedRelay, savedDown }()

	big := &Table{Name: "_big", MsName: "_Big"}
	tasks := splitTasks(big, 6)
	st := &stats{total: int64(len(tasks))}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	errs := runFanin(ctx, nil, nil, tasks, faninOptions{gate: newWorkerGate(2), workers: 2, perTable: 2,
		streak: &failureStreak{limit: 20}, stopRun: cancel}, st)
	if len(errs) != 0 {
		t.Fatalf("ошибки: %v", errs)
	}
	if brokenServer.counters.parts.Load() == 0 || writers.rollbacks.Load() == 0 {
		t.Fatalf("сценарий не сложился: упавший читатель отдал частей %d, откатов %d", brokenServer.counters.parts.Load(), writers.rollbacks.Load())
	}
	if writers.commits["_big"] != 1 || writers.committed["_big"] != 6*int64(len(expectedRows(rowCount))) {
		t.Fatalf("коммитов %v, байт %v", writers.commits, writers.committed)
	}
	if st.done.Load() != st.total || st.rows.Load() != 6*rowCount {
		t.Fatalf("задач %d из %d, строк %d — ожидалось %d", st.done.Load(), st.total, st.rows.Load(), 6*rowCount)
	}
}
