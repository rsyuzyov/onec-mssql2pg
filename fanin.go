package main

import (
	"bufio"
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"log"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// Заливка «много читателей — один COPY на таблицу». Части таблицы читаются из MS SQL параллельно
// и кодируются в двоичный формат COPY, блоками целых строк; все блоки таблицы уходят в одну
// транзакцию PostgreSQL: BEGIN; TRUNCATE; COPY ... (FORMAT binary, FREEZE); COMMIT.
// При wal_level=minimal журнал для таблицы, очищенной в той же транзакции, не пишется вовсе,
// а FREEZE сразу замораживает строки — после заливки не будет массовой заморозки автоочисткой.

const faninBlock = 1 << 20 // размер блока строк, байт

// tableWriter — единственный поток записи таблицы в PostgreSQL.
type tableWriter struct {
	t       *Table
	blocks  chan []byte
	pending int // сколько частей таблицы еще не дочитано
	mu      sync.Mutex
	cancel  context.CancelFunc
	ctx     context.Context
	done    chan error
	started time.Time
}

// newTableWriter — запуск писателя таблицы (переменная — для тестов очереди без PostgreSQL).
var newTableWriter = startTableWriter

func startTableWriter(ctx context.Context, pg *pgxpool.Pool, t *Table, parts int) *tableWriter {
	ctx, cancel := context.WithCancel(ctx)
	tw := &tableWriter{t: t, blocks: make(chan []byte, 8), pending: parts, cancel: cancel, ctx: ctx,
		done: make(chan error, 1), started: time.Now()}
	go func() { tw.done <- tw.run(pg) }()
	return tw
}

func (tw *tableWriter) run(pg *pgxpool.Pool) error {
	conn, err := pg.Acquire(tw.ctx)
	if err != nil {
		tw.cancel()
		tw.drain()
		return err
	}
	defer conn.Release()
	if _, err := conn.Exec(tw.ctx, "set synchronous_commit = off; begin; truncate "+qpgTable(tw.t.Name)); err != nil {
		tw.cancel()
		tw.drain()
		return fmt.Errorf("%s: truncate: %w", tw.t.Name, err)
	}
	pr, pw := io.Pipe()
	go func() {
		bw := bufio.NewWriterSize(pw, faninBlock)
		bw.Write(binHeader)
		var err error
		for b := range tw.blocks {
			if err == nil {
				_, err = bw.Write(b)
			}
			blockPool.Put(b[:0])
		}
		if err == nil {
			bw.Write([]byte{0xff, 0xff})
			err = bw.Flush()
		}
		pw.CloseWithError(err)
	}()
	cols := make([]string, len(tw.t.Cols))
	for i, c := range tw.t.Cols {
		cols[i] = qpg(c.Name)
	}
	_, err = conn.Conn().PgConn().CopyFrom(tw.ctx, pr,
		fmt.Sprintf("copy %s (%s) from stdin with (format binary, freeze)", qpgTable(tw.t.Name), strings.Join(cols, ", ")))
	if err != nil {
		tw.cancel()
		pr.CloseWithError(err)
		tw.drain()
		conn.Exec(context.Background(), "rollback")
		return fmt.Errorf("%s: запись: %w", tw.t.Name, err)
	}
	if _, err := conn.Exec(tw.ctx, "commit"); err != nil {
		return fmt.Errorf("%s: commit: %w", tw.t.Name, err)
	}
	return nil
}

// drain вычитывает оставшиеся блоки, чтобы читатели не повисли на полном канале.
func (tw *tableWriter) drain() {
	go func() {
		for range tw.blocks {
		}
	}()
}

// partDone — читатель части закончил; последний закрывает поток таблицы.
func (tw *tableWriter) partDone() { tw.partsDone(1) }

// partsDone — count частей больше не придут (дочитаны или сняты при перезапуске таблицы).
func (tw *tableWriter) partsDone(count int) {
	if count <= 0 {
		return
	}
	tw.mu.Lock()
	tw.pending -= count
	last := tw.pending == 0
	tw.mu.Unlock()
	if last {
		close(tw.blocks)
	}
}

// blockPool — блоки строк между читателями и писателями: писатель возвращает блок после записи.
var blockPool = sync.Pool{New: func() any { return make([]byte, 0, faninBlock+64<<10) }}

func newBlock() []byte { return blockPool.Get().([]byte)[:0] }

// readPart читает часть таблицы и отдает писателю блоки целых строк. attempts — какие читатели
// -relay уже пробовали эту часть (nil без -relay).
func readPart(db *sql.DB, tk Task, tw *tableWriter, yearOffset int, st *stats, fx *fixes, attempts *relayAttempts) (int64, error) {
	t := tk.T
	ctx := tw.ctx
	if relay != nil {
		// Блоки читатель у источника собирает так же — целыми строками; пересылаются как есть.
		var deliveredRows int64
		trailer, err := relay.fetchWith(ctx, tk, yearOffset, attempts, func(block []byte, rows int64) error {
			st.rows.Add(rows)
			st.bytes.Add(int64(len(block)))
			deliveredRows += rows
			select {
			case tw.blocks <- block:
				return nil
			case <-ctx.Done():
				blockPool.Put(block[:0])
				return ctx.Err()
			}
		})
		fx.nulChars += trailer.NulChars
		if err != nil {
			st.rows.Add(-deliveredRows) // строки откатятся с транзакцией таблицы
			return trailer.Rows, fmt.Errorf("%s: %w", t.Name, err)
		}
		return trailer.Rows, nil
	}
	source, err := openRowSource(ctx, db, tk, yearOffset, fx, directTuning)
	if err != nil {
		return 0, err
	}
	defer source.abort()
	buf := bytes.NewBuffer(newBlock())
	var n int64
	send := func() error {
		if buf.Len() == 0 {
			return nil
		}
		// Блок уходит писателю целиком, без копии; читатель берет новый из пула.
		b := buf.Bytes()
		buf = bytes.NewBuffer(newBlock())
		st.bytes.Add(int64(len(b)))
		select {
		case tw.blocks <- b:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	for {
		more, err := source.writeRow(buf)
		if err != nil {
			return n, fmt.Errorf("%s: %w", t.Name, err)
		}
		if !more {
			break
		}
		n++
		if n%10000 == 0 {
			st.rows.Add(10000)
		}
		if buf.Len() >= faninBlock {
			if err := send(); err != nil {
				return n, err
			}
		}
	}
	st.rows.Add(n % 10000)
	if err := source.finish(); err != nil {
		return n, fmt.Errorf("%s: %w", t.Name, err)
	}
	return n, send()
}

// faninOptions — параметры runFanin.
type faninOptions struct {
	gate       *workerGate // сколько потоков сейчас берут части (регулировка по ходу)
	workers    int         // горутин-потоков (верхний предел регулировки)
	perTable   int
	yearOffset int
	streak     *failureStreak
	stopRun    context.CancelFunc // остановить всю заливку (предохранитель)
}

// faninEntry — часть в очереди; generation — попытка таблицы, к которой часть относится.
type faninEntry struct {
	task       Task
	generation int
}

// faninTable — состояние таблицы: ее писатель, части и перезапуски.
type faninTable struct {
	tasks      []Task
	writer     *tableWriter // nil — писатель этой попытки еще не запущен
	generation int
	restarts   int
	completed  int // дочитано частей в текущей попытке
	// строк в дочитанных частях текущей попытки: при перезапуске таблицы они уходят из счетчика вместе с откатом
	completedRows int64
}

// runFanin — заливка задач схемой «много читателей — один COPY на таблицу».
//
// Обрыв связи с читателем -relay после того, как блоки части уже ушли в COPY, лечится только
// заново всей таблицей: транзакция попытки откатывается (BEGIN; TRUNCATE; COPY — ни строки не
// остается), а все части таблицы ставятся в очередь в новую попытку — их возьмут остальные
// читатели. Перезапусков у таблицы не больше, чем читателей минус один; с одним читателем
// таблица просто падает с ошибкой, как раньше.
func runFanin(ctx context.Context, db *sql.DB, pg *pgxpool.Pool, tasks []Task, options faninOptions, st *stats) []string {
	tables := map[string]*faninTable{}
	var pending []faninEntry
	for _, tk := range tasks {
		state, ok := tables[tk.T.Name]
		if !ok {
			state = &faninTable{}
			tables[tk.T.Name] = state
		}
		state.tasks = append(state.tasks, tk)
		pending = append(pending, faninEntry{task: tk})
	}
	maxRestarts := 0
	if relay != nil {
		maxRestarts = len(relay.endpoints) - 1
	}
	var mu sync.Mutex
	var errMu sync.Mutex
	var errs []string
	addErr := func(e string) {
		errMu.Lock()
		errs = append(errs, e)
		errMu.Unlock()
		log.Print("ОШИБКА ", e)
	}
	// Итог таблицы — когда ее писатель закончил; ошибка снятой (перезапущенной) попытки — не ошибка.
	var wgW sync.WaitGroup
	waitWriter := func(state *faninTable, generation int, tw *tableWriter) {
		defer wgW.Done()
		err := <-tw.done
		mu.Lock()
		superseded := generation != state.generation
		mu.Unlock()
		if superseded {
			return
		}
		if err != nil {
			if options.streak.fired() && ctx.Err() != nil {
				return
			}
			addErr(err.Error())
			return
		}
		if d := time.Since(tw.started); d > 10*time.Second {
			log.Printf("таблица %s записана за %s", tw.t.Name, d.Round(time.Second))
		}
	}
	// Очередь с ограничением читателей на таблицу: один процесс PG пишет таблицу примерно
	// со скоростью 0,9 млн строк/с, и лишние читатели одной таблицы только ждали бы его —
	// свободные потоки берут части других таблиц, и писателей работает несколько.
	active := map[string]int{}
	cond := sync.NewCond(&mu)
	stopWaiting := context.AfterFunc(ctx, func() {
		mu.Lock()
		cond.Broadcast()
		mu.Unlock()
	})
	defer stopWaiting()
	next := func() (faninEntry, *tableWriter, bool) {
		mu.Lock()
		defer mu.Unlock()
		for {
			if len(pending) == 0 || ctx.Err() != nil {
				return faninEntry{}, nil, false
			}
			threadLimit := options.workers
			if options.gate != nil {
				threadLimit, _ = options.gate.current()
			}
			for index, entry := range pending {
				name := entry.task.T.Name
				if active[name] < tableReaderCap(options.perTable, threadLimit, otherTablePending(pending, name)) {
					pending = append(pending[:index], pending[index+1:]...)
					active[name]++
					state := tables[name]
					if state.writer == nil {
						state.writer = newTableWriter(ctx, pg, entry.task.T, len(state.tasks))
						wgW.Add(1)
						go waitWriter(state, state.generation, state.writer)
					}
					return entry, state.writer, true
				}
			}
			cond.Wait()
		}
	}
	// restart — новая попытка таблицы после обрыва связи с читателем; вызывается под mu.
	restart := func(state *faninTable, reason error) {
		old := state.writer
		state.generation++
		state.restarts++
		state.writer = nil
		var kept []faninEntry
		removed := 0
		for _, entry := range pending {
			if entry.task.T.Name == old.t.Name {
				removed++
				continue
			}
			kept = append(kept, entry)
		}
		// Части новой попытки — в начало очереди: таблица уже начата, держать ее на хвосте незачем.
		fresh := make([]faninEntry, 0, len(state.tasks)+len(kept))
		for _, tk := range state.tasks {
			fresh = append(fresh, faninEntry{task: tk, generation: state.generation})
		}
		pending = append(fresh, kept...)
		st.done.Add(-int64(state.completed)) // дочитанные части снятой попытки прочитаются заново
		st.rows.Add(-state.completedRows)    // и их строки откатятся с транзакцией попытки (иначе итог «строк» больше залитого)
		state.completed, state.completedRows = 0, 0
		old.cancel()
		old.partsDone(removed)
		log.Printf("таблица %s: обрыв связи с читателем (%v) — попытка откатывается, таблица заново целиком (перезапуск %d из %d)",
			old.t.Name, reason, state.restarts, maxRestarts)
		cond.Broadcast()
	}
	var wg sync.WaitGroup
	for w := 0; w < options.workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			var fx fixes
			defer func() {
				st.fxMu.Lock()
				st.fx.nulChars += fx.nulChars
				st.fxMu.Unlock()
			}()
			for {
				// Потоки сверх предела регулировки ждут здесь — между частями, не посреди COPY.
				if !options.gate.acquire(ctx) {
					return
				}
				entry, tw, ok := next()
				if !ok {
					options.gate.release()
					return
				}
				tk := entry.task
				var attempts *relayAttempts
				if relay != nil {
					attempts = newRelayAttempts()
				}
				t0 := time.Now()
				var partFx fixes
				n, err := readPart(db, tk, tw, options.yearOffset, st, &partFx, attempts)
				ownFailure := err != nil && tw.ctx.Err() == nil // упала сама, а не снята вместе с таблицей
				mu.Lock()
				state := tables[tk.T.Name]
				stale := entry.generation != state.generation
				handled := false
				var transport *relayTransportError
				if err != nil && !stale && errors.As(err, &transport) && state.restarts < maxRestarts && ctx.Err() == nil {
					restart(state, err)
					handled = true
				}
				if err == nil && !stale {
					state.completed++
					state.completedRows += n
				}
				if err == nil && stale {
					st.rows.Add(-n) // часть дочитана, но ее попытка уже снята — строки откатятся
				}
				mu.Unlock()
				switch {
				case err == nil:
					if !stale {
						fx.nulChars += partFx.nulChars
					}
					options.streak.success()
					if tk.Parts > 1 && time.Since(t0) > 30*time.Second {
						log.Printf("прочитано %s [%d/%d]: %d строк за %s", tk.T.Name, tk.Part, tk.Parts, n, time.Since(t0).Round(time.Second))
					}
				case handled || stale:
					// Попытка таблицы снята — части пойдут заново.
				case options.streak.fired() && ctx.Err() != nil:
					tw.cancel()
				default:
					tw.cancel()
					addErr(fmt.Sprintf("%s [%d/%d]: %v", tk.T.Name, tk.Part, tk.Parts, err))
					if ownFailure && options.streak.observe(err, tk.T.Name, tk.T.MsName) {
						log.Printf("предохранитель: %d частей подряд с одной ошибкой — заливка останавливается", options.streak.limit)
						options.stopRun()
					}
				}
				tw.partDone()
				if !stale && !handled {
					st.done.Add(1)
				}
				mu.Lock()
				active[tk.T.Name]--
				cond.Broadcast()
				mu.Unlock()
				options.gate.release()
			}
		}()
	}
	wg.Wait()
	// Части, которые так и не взяли (остановка), — писателям: иначе их поток не закроется.
	mu.Lock()
	for _, entry := range pending {
		if state := tables[entry.task.T.Name]; state.writer != nil && entry.generation == state.generation {
			state.writer.cancel()
			state.writer.partDone()
		}
	}
	pending = nil
	mu.Unlock()
	wgW.Wait()
	return errs
}

// tableReaderCap — сколько читателей сейчас может взять одна таблица. Пока в очереди есть части других таблиц,
// таблица берет не больше половины потоков (округляя вверх): самая долгая таблица идет первой, но не забирает все
// потоки — иначе остальные таблицы ждали бы ее целиком и хвост не сокращался бы (28.11: LOB-справочник на всех
// потоках ~8 мин, потом остальные ~6). Других таблиц в очереди нет — до perTable, как раньше.
func tableReaderCap(perTable, threadLimit int, othersWaiting bool) int {
	if !othersWaiting || threadLimit <= 1 {
		return perTable
	}
	return max(1, min(perTable, (threadLimit+1)/2))
}

// otherTablePending — в очереди есть части не этой таблицы.
func otherTablePending(pending []faninEntry, name string) bool {
	for _, entry := range pending {
		if entry.task.T.Name != name {
			return true
		}
	}
	return false
}
