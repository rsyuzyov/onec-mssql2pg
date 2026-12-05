package main

import (
	"bufio"
	"context"
	"database/sql"
	"encoding/hex"
	"fmt"
	"io"
	"log"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// Task — таблица целиком или диапазон ее ведущего ключа.
type Task struct {
	T     *Table
	Where string // условие на ключ, пусто — вся таблица
	Part  int
	Solo  bool // цельная таблица: TRUNCATE и COPY в одной транзакции (при wal_level=minimal — еще и без WAL)
	Parts int
	Est   int64
}

func qms(name string) string { return "[" + strings.ReplaceAll(name, "]", "]]") + "]" }
func qpg(name string) string { return `"` + strings.ReplaceAll(name, `"`, `""`) + `"` }

// pgSchemaName — целевая схема PostgreSQL (-pg-schema), по умолчанию public.
func pgSchemaName() string {
	if targetSchema == "" {
		return "public"
	}
	return targetSchema
}

// qpgTable — имя таблицы с целевой схемой (для Babelfish: complex2009_dbo."_1ssystem").
func qpgTable(name string) string {
	if pgSchemaName() == "public" {
		return qpg(name)
	}
	return qpg(pgSchemaName()) + "." + qpg(name)
}

// splitTable режет большую таблицу на части по кластерному ключу. Колонки ключа с единственным
// значением (разделитель, тип составного поля) уходят в условие равенства; колонка с немногими
// значениями делится по значениям со спуском к следующей колонке; колонка с многими значениями
// режется диапазонами по квантилям выборки TABLESAMPLE.
func splitTable(ctx context.Context, db *sql.DB, t *Table, parts int) ([]Task, error) {
	single := []Task{{T: t, Part: 1, Parts: 1, Est: t.Rows}}
	if parts <= 1 || len(t.Keys) == 0 {
		return single, nil
	}
	pct := 200000.0 * 100 / float64(t.Rows+1)
	if pct > 100 {
		pct = 100
	}
	if pct < 0.001 {
		pct = 0.001
	}
	var conds []string
	if err := splitRange(ctx, db, t, nil, 0, parts, pct, &conds); err != nil {
		return nil, err
	}
	if len(conds) <= 1 {
		return single, nil
	}
	tasks := make([]Task, len(conds))
	for i, c := range conds {
		tasks[i] = Task{T: t, Where: c, Part: i + 1, Parts: len(conds), Est: t.Rows / int64(len(conds))}
	}
	return tasks, nil
}

func and(c []string) string { return strings.Join(c, " and ") }

// splitRange добавляет в out непересекающиеся условия, покрывающие строки с условием prefix.
func splitRange(ctx context.Context, db *sql.DB, t *Table, prefix []string, ki, parts int, pct float64, out *[]string) error {
	whole := func() { *out = append(*out, and(prefix)) }
	if parts <= 1 || ki >= len(t.Keys) {
		whole()
		return nil
	}
	k := t.Keys[ki]
	col := qms(k.Name)
	lit := func(b []byte) string { return fmt.Sprintf("convert(%s, 0x%s)", k.Type, hex.EncodeToString(b)) }
	with := func(extra ...string) []string { return append(append([]string{}, prefix...), extra...) }
	where := ""
	if len(prefix) > 0 {
		where = " where " + and(prefix)
	}
	rows, err := db.QueryContext(ctx, fmt.Sprintf(
		"select convert(varbinary(900), x.c) from (select %s c from %s tablesample system (%.4f percent) repeatable (1541) with (nolock)%s) x where x.c is not null order by x.c",
		col, qms(t.MsName), pct, where))
	if err != nil {
		return err
	}
	var sample [][]byte
	for rows.Next() {
		var b []byte
		if err := rows.Scan(&b); err != nil {
			rows.Close()
			return err
		}
		sample = append(sample, b)
	}
	rows.Close()
	if len(sample) < 100 {
		whole()
		return nil
	}
	// Частоты значений в выборке (она отсортирована).
	type grp struct {
		v []byte
		n int
	}
	var groups []grp
	for _, b := range sample {
		if len(groups) > 0 && string(groups[len(groups)-1].v) == string(b) {
			groups[len(groups)-1].n++
		} else {
			groups = append(groups, grp{b, 1})
		}
	}
	if len(groups) <= 64 {
		// Немного значений: по каждому — свое равенство и спуск к следующей колонке ключа.
		var vals []string
		for _, g := range groups {
			sub := int(float64(parts)*float64(g.n)/float64(len(sample)) + 0.5)
			if sub < 1 {
				sub = 1
			}
			vals = append(vals, lit(g.v))
			if err := splitRange(ctx, db, t, with(fmt.Sprintf("%s = %s", col, lit(g.v))), ki+1, sub, pct, out); err != nil {
				return err
			}
		}
		// Значения, не попавшие в выборку, и NULL — отдельной частью.
		*out = append(*out, and(with(fmt.Sprintf("(%s not in (%s) or %s is null)", col, strings.Join(vals, ", "), col))))
		return nil
	}
	var bounds [][]byte
	for i := 1; i < parts; i++ {
		b := sample[len(sample)*i/parts]
		if len(bounds) > 0 && string(bounds[len(bounds)-1]) == string(b) {
			continue
		}
		bounds = append(bounds, b)
	}
	for i := 0; i <= len(bounds); i++ {
		var c []string
		if i > 0 {
			c = append(c, fmt.Sprintf("%s > %s", col, lit(bounds[i-1])))
		}
		if i < len(bounds) {
			c = append(c, fmt.Sprintf("%s <= %s", col, lit(bounds[i])))
		}
		if i == 0 {
			c = []string{"(" + and(c) + " or " + col + " is null)"}
		}
		*out = append(*out, and(with(c...)))
	}
	return nil
}

type stats struct {
	rows  atomic.Int64
	bytes atomic.Int64 // двоичный COPY, ушедший в PG (для регулировки по ходу)
	fx    fixes
	fxMu  sync.Mutex
	done  atomic.Int64
	total int64
}

// copyBinary — писать в PG двоичным COPY (по умолчанию) или текстовым.
var copyBinary = true

// binHeader: PGCOPY, 0x0a 0xff 0x0d 0x0a 0x00, flags int32, header extension length int32.
var binHeader = []byte{'P', 'G', 'C', 'O', 'P', 'Y', 0x0a, 0xff, 0x0d, 0x0a, 0x00, 0, 0, 0, 0, 0, 0, 0, 0}

// countingWriter считает байты, ушедшие в COPY.
type countingWriter struct {
	target  io.Writer
	counter *atomic.Int64
}

func (writer countingWriter) Write(chunk []byte) (int, error) {
	written, err := writer.target.Write(chunk)
	writer.counter.Add(int64(written))
	return written, err
}

// runTask — одна задача своим COPY. attempts — какие читатели -relay уже пробовали эту часть
// (nil без -relay): обрыв посреди части отменяет COPY, и runCopy повторяет задачу у другого читателя.
func runTask(ctx context.Context, db *sql.DB, pg *pgxpool.Pool, tk Task, yearOffset int, st *stats, attempts *relayAttempts) (int64, error) {
	t := tk.T
	off := yearOffset // сдвиг лет есть и в служебных таблицах (config, configcas...)
	var fx fixes
	pgCols := make([]string, len(t.Cols))
	for i, c := range t.Cols {
		pgCols[i] = qpg(c.Name)
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	pr, pw := io.Pipe()
	sink := countingWriter{target: pw, counter: &st.bytes}
	var n int64
	if relay != nil {
		go func() {
			bw := bufio.NewWriterSize(sink, 1<<20)
			bw.Write(binHeader)
			var deliveredRows int64
			trailer, err := relay.fetchWith(ctx, tk, off, attempts, func(block []byte, rows int64) error {
				st.rows.Add(rows)
				deliveredRows += rows
				_, writeErr := bw.Write(block)
				blockPool.Put(block[:0])
				return writeErr
			})
			n = trailer.Rows
			fx.nulChars += trailer.NulChars
			if err != nil {
				st.rows.Add(-deliveredRows) // часть не записана; повтор посчитает строки заново
			}
			if err == nil {
				bw.Write([]byte{0xff, 0xff})
				err = bw.Flush()
			}
			if err != nil {
				err = fmt.Errorf("%s: %w", t.Name, err)
			}
			pw.CloseWithError(err)
		}()
	} else if copyBinary {
		source, err := openRowSource(ctx, db, tk, off, &fx, directTuning)
		if err != nil {
			return 0, err
		}
		defer source.abort()
		go func() {
			bw := bufio.NewWriterSize(sink, 1<<20)
			bw.Write(binHeader)
			var err error
			for {
				var more bool
				more, err = source.writeRow(bw)
				if err != nil || !more {
					break
				}
				n++
				if n%10000 == 0 {
					st.rows.Add(10000)
				}
			}
			st.rows.Add(n % 10000)
			if err == nil {
				err = source.finish()
			}
			if err == nil {
				bw.Write([]byte{0xff, 0xff})
				err = bw.Flush()
			}
			if err != nil {
				err = fmt.Errorf("%s: %w", t.Name, err)
			}
			pw.CloseWithError(err)
		}()
	} else {
		msCols := make([]string, len(t.Cols))
		var encs []encoder
		for i, c := range t.Cols {
			e, err := makeEncoder(c, off, &fx)
			if err != nil {
				return 0, err
			}
			encs = append(encs, e)
			msCols[i] = qms(c.MsName)
			if isCp1251Source(c) {
				msCols[i] = cp1251SelectExpr(c)
			}
		}
		vals := make([]any, len(t.Cols))
		dests := make([]any, len(t.Cols))
		for i := range vals {
			dests[i] = &vals[i]
		}
		q := fmt.Sprintf("select %s from %s with (nolock)", strings.Join(msCols, ", "), qms(t.MsName))
		if tk.Where != "" {
			q += " where " + tk.Where
		}
		rows, err := db.QueryContext(ctx, q)
		if err != nil {
			return 0, fmt.Errorf("%s: чтение: %w", t.Name, err)
		}
		defer rows.Close()
		go func() {
			bw := bufio.NewWriterSize(sink, 1<<20)
			var err error
			for rows.Next() {
				if err = rows.Scan(dests...); err != nil {
					break
				}
				for i, e := range encs {
					if i > 0 {
						bw.WriteByte('\t')
					}
					if err = e(bw, vals[i]); err != nil {
						err = fmt.Errorf("%s.%s: %w", t.Name, t.Cols[i].Name, err)
						break
					}
				}
				bw.WriteByte('\n')
				if err != nil {
					break
				}
				n++
				if n%10000 == 0 {
					st.rows.Add(10000)
				}
			}
			if err == nil {
				err = rows.Err()
			}
			st.rows.Add(n % 10000)
			if err == nil {
				err = bw.Flush()
			}
			pw.CloseWithError(err)
		}()
	}

	conn, err := pg.Acquire(ctx)
	if err != nil {
		pr.CloseWithError(err)
		return 0, err
	}
	defer conn.Release()
	if _, err := conn.Exec(ctx, "set synchronous_commit = off"); err != nil {
		pr.CloseWithError(err)
		return 0, err
	}
	cmd := fmt.Sprintf("copy %s (%s) from stdin", qpgTable(t.Name), strings.Join(pgCols, ", "))
	if copyBinary {
		cmd += " with (format binary)"
	}
	if tk.Solo {
		if _, err := conn.Exec(ctx, "begin; truncate "+qpgTable(t.Name)); err != nil {
			pr.CloseWithError(err)
			return 0, fmt.Errorf("%s: truncate: %w", t.Name, err)
		}
	}
	_, err = conn.Conn().PgConn().CopyFrom(ctx, pr, cmd)
	if err != nil {
		cancel()
		pr.CloseWithError(err)
		if tk.Solo {
			conn.Exec(context.Background(), "rollback")
		}
		return n, fmt.Errorf("%s: запись: %w", t.Name, err)
	}
	if tk.Solo {
		if _, err := conn.Exec(ctx, "commit"); err != nil {
			return n, fmt.Errorf("%s: commit: %w", t.Name, err)
		}
	}
	st.fxMu.Lock()
	st.fx.nulChars += fx.nulChars
	st.fxMu.Unlock()
	return n, nil
}

// partsFor — на сколько частей резать таблицу: по числу строк и по объему, берется большее.
func partsFor(t *Table, splitRows, splitMB int64) int {
	parts := 1
	if splitRows > 0 && t.Rows > splitRows {
		parts = int(t.Rows/splitRows) + 1
	}
	if splitMB > 0 && t.SizeMB > splitMB {
		if p := int(t.SizeMB/splitMB) + 1; p > parts {
			parts = p
		}
	}
	if parts > 64 {
		parts = 64
	}
	return parts
}

// copyOpts — параметры заливки.
type copyOpts struct {
	workers        int
	splitRows      int64
	splitMB        int64
	yearOffset     int
	truncate       bool
	unloggedSplit  bool            // разрезанные таблицы — UNLOGGED на время заливки (SET LOGGED после — перезапись в один поток)
	phase          string          // all | pre | load | post
	perTable       int             // fanin: не больше читателей на одну таблицу
	fanin          bool            // wal_level=minimal: много читателей — один COPY на таблицу, без WAL
	shardK, shardN int             // заливка на нескольких хостах: этот экземпляр берет задачи с номером i%N == K
	failStreak     int             // столько частей подряд с одной ошибкой — остановка заливки; 0 — без остановки
	autotune       *autotuneConfig // регулировка потоков по ходу; nil — потоков ровно workers
	lobSlowdown    float64         // во сколько раз LOB вне строки читается медленнее строк; 0 — defaultLOBSlowdown
}

// defaultLOBSlowdown — во сколько раз байт LOB вне строки (LOB_DATA, ROW_OVERFLOW_DATA) читается дольше байта
// в строке, если замера plan нет. Замеры 28.11 на двух стендах: холодный bcp одним потоком — LOB 13–18 МБ/с,
// строки в строке 140–168 МБ/с, ×9–11 и на SATA SSD, и на NVMe: LOB-страницы лежат вне строки и читаются
// вразброс. Берем 10 — порядок величины; ошибка в 2 раза порядок крупных таблиц почти не меняет.
const defaultLOBSlowdown = 10

// expectedCost — ожидаемое время таблицы в «байтах строк»: объем в строке + объем LOB × замедление LOB + 100 байт
// на строку (накладные на строку у узких таблиц). LOB-объем — реальный (tableLOBMB), не общий размер: шапка
// с коротким nvarchar(max) — обычная таблица, а справочник с файлами — долгая, хотя по размеру сравнима с ТЧ.
func expectedCost(table *Table, lobSlowdown float64) int64 {
	if lobSlowdown <= 0 {
		lobSlowdown = defaultLOBSlowdown
	}
	lobMB := min(tableLOBMB(table), table.SizeMB)
	inRowMB := table.SizeMB - lobMB
	return int64((float64(inRowMB)+float64(lobMB)*lobSlowdown)*1024*1024) + table.Rows*100
}

// sortTasksByExpectedTime — самые долгие по ожидаемому времени таблицы первыми (все части таблицы рядом, в порядке
// частей): хвост заливки — одна долгая таблица, и чем раньше она начата, тем короче хвост (28.11: LOB-справочник
// шел последним, 8 мин хвоста после остальных 6). Так во всех режимах — без fanin, с fanin (один COPY на таблицу)
// и через -relay. Порядок одинаков у всех экземпляров (выборка для границ — REPEATABLE, копия неизменна):
// на этом держится деление задач между хостами.
func sortTasksByExpectedTime(tasks []Task) {
	tableCost := map[*Table]int64{}
	for _, task := range tasks {
		tableCost[task.T] += task.Est
	}
	sort.SliceStable(tasks, func(i, j int) bool {
		left, right := tasks[i], tasks[j]
		if tableCost[left.T] != tableCost[right.T] {
			return tableCost[left.T] > tableCost[right.T]
		}
		if left.T.Name != right.T.Name {
			return left.T.Name < right.T.Name
		}
		return left.Part < right.Part
	})
}

// lobSlowdownFromProbe — замедление LOB по замеру plan: скорость строк одним потоком / скорость LOB одним потоком
// (в пределах 1…100); замера нет — 0 (берется defaultLOBSlowdown).
func lobSlowdownFromProbe(probe probeResult) float64 {
	if probe.LOB == nil || probe.LOB.Skipped != "" || probe.LOB.RawBytesPerSecond <= 0 || probe.TableHasLOB {
		return 0
	}
	single, ok := singleStep(probe.Steps)
	if !ok || single.RawBytesPerSecond <= 0 {
		return 0
	}
	return min(max(single.RawBytesPerSecond/probe.LOB.RawBytesPerSecond, 1), 100)
}

func runCopy(ctx context.Context, db *sql.DB, pg *pgxpool.Pool, tables []*Table, o copyOpts) error {
	workers, splitRows, splitMB, yearOffset, truncate := o.workers, o.splitRows, o.splitMB, o.yearOffset, o.truncate
	var tasks []Task
	for _, t := range tables {
		parts := partsFor(t, splitRows, splitMB)
		tt, err := splitTable(ctx, db, t, parts)
		if err != nil {
			return fmt.Errorf("%s: разбиение: %w", t.Name, err)
		}
		// Оценка задачи — доля ожидаемого времени таблицы (expectedCost), а не строк и не объема.
		for i := range tt {
			tt[i].Est = expectedCost(t, o.lobSlowdown) / int64(len(tt))
		}
		tasks = append(tasks, tt...)
	}
	sortTasksByExpectedTime(tasks)

	// При wal_level=minimal журнал не пишется для таблицы, очищенной в той же транзакции (цельные
	// таблицы), и для UNLOGGED (разрезанные: их части льются параллельно, после — SET LOGGED).
	var walLevel string
	if err := pg.QueryRow(ctx, "select current_setting('wal_level')").Scan(&walLevel); err != nil {
		return err
	}
	var unlogged, split []string
	for i := range tasks {
		if tasks[i].Parts == 1 {
			// Цельную таблицу задача очищает сама при любом wal_level: без этого повторный перелив
			// (например, -nokey в окне) дописывает строки к уже лежащим.
			tasks[i].Solo = true
		} else if tasks[i].Part == 1 {
			split = append(split, tasks[i].T.Name)
		}
	}
	if walLevel == "minimal" && o.unloggedSplit {
		unlogged = split
	}
	pre, load, post := o.phase == "all" || o.phase == "pre", o.phase == "all" || o.phase == "load", o.phase == "all" || o.phase == "post"
	if pre {
		// Цельные таблицы очищает сама задача (TRUNCATE в ее транзакции), разрезанные — здесь, один раз.
		if truncate {
			for _, t := range tables {
				if _, err := pg.Exec(ctx, "truncate "+qpgTable(t.Name)); err != nil {
					return fmt.Errorf("%s: truncate: %w", t.Name, err)
				}
			}
		} else if !useFaninFor(o, walLevel) {
			// Разрезанные таблицы части льют параллельно, очистить их внутри задачи нельзя: непустая — ошибка,
			// а не тихое удвоение строк.
			for _, name := range split {
				var nonEmpty bool
				if err := pg.QueryRow(ctx, "select exists (select 1 from "+qpgTable(name)+")").Scan(&nonEmpty); err != nil {
					return fmt.Errorf("%s: проверка пустоты: %w", name, err)
				}
				if nonEmpty {
					return fmt.Errorf("%s: таблица не пуста, а части льются без очистки — запустить с -truncate", name)
				}
			}
		}
		for _, t := range unlogged {
			if _, err := pg.Exec(ctx, "alter table "+qpgTable(t)+" set unlogged"); err != nil {
				return fmt.Errorf("%s: set unlogged: %w", t, err)
			}
		}
	}
	if walLevel == "minimal" {
		log.Printf("wal_level=minimal: без журнала цельные таблицы (%d задач); разрезанных %d, из них UNLOGGED %d",
			len(tasks)-countParts(tasks, split), len(split), len(unlogged))
	} else {
		log.Printf("wal_level=%s: журнал пишется (ускорить — режим prepare)", walLevel)
	}
	useFanin := useFaninFor(o, walLevel)
	if o.shardN > 1 {
		var mine []Task
		if useFanin {
			// У таблицы один писатель — делим по таблицам: крупные по очереди туда, где меньше строк.
			total := map[string]int64{}
			var names []string
			for _, tk := range tasks {
				if _, ok := total[tk.T.Name]; !ok {
					names = append(names, tk.T.Name)
				}
				total[tk.T.Name] += tk.Est
			}
			sort.SliceStable(names, func(i, j int) bool {
				if total[names[i]] != total[names[j]] {
					return total[names[i]] > total[names[j]]
				}
				return names[i] < names[j]
			})
			load := make([]int64, o.shardN)
			owner := map[string]int{}
			for _, n := range names {
				k := 0
				for i := range load {
					if load[i] < load[k] {
						k = i
					}
				}
				owner[n] = k
				load[k] += total[n] + 1
			}
			for _, tk := range tasks {
				if owner[tk.T.Name] == o.shardK {
					mine = append(mine, tk)
				}
			}
		} else {
			for i, tk := range tasks {
				if i%o.shardN == o.shardK {
					mine = append(mine, tk)
				}
			}
		}
		log.Printf("экземпляр %d из %d: задач %d из %d", o.shardK+1, o.shardN, len(mine), len(tasks))
		tasks = mine
	}
	if !load {
		tasks = nil
	}
	if !post {
		unlogged = nil
	}

	st := &stats{total: int64(len(tasks))}
	start := time.Now()
	// runCtx снимает предохранитель: N частей подряд с одной ошибкой — дальше не перебираем.
	runCtx, cancelRun := context.WithCancel(ctx)
	defer cancelRun()
	streak := &failureStreak{limit: o.failStreak}
	maxWorkers := workers
	if o.autotune != nil {
		maxWorkers = max(workers, o.autotune.maxWorkers)
	}
	gate := newWorkerGate(workers)
	if o.autotune != nil {
		go runAutotune(runCtx, db, st, gate, *o.autotune, workers)
	}
	stop := make(chan struct{})
	go func() {
		tick := time.NewTicker(30 * time.Second)
		defer tick.Stop()
		var last int64
		for {
			select {
			case <-stop:
				return
			case <-tick.C:
				r := st.rows.Load()
				log.Printf("прогресс: задач %d/%d, строк %d, %.0f строк/с за 30 с", st.done.Load(), st.total, r, float64(r-last)/30)
				last = r
			}
		}
	}()

	var errs []string
	if useFanin {
		log.Printf("схема «много читателей — один COPY на таблицу»: без журнала и с FREEZE")
		errs = runFanin(runCtx, db, pg, tasks, faninOptions{gate: gate, workers: maxWorkers, perTable: o.perTable,
			yearOffset: yearOffset, streak: streak, stopRun: cancelRun}, st)
	} else {
		ch := make(chan Task)
		var wg sync.WaitGroup
		var errMu sync.Mutex
		for w := 0; w < maxWorkers; w++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for {
					// Потоки сверх предела регулировки ждут здесь — между частями, не посреди COPY.
					if !gate.acquire(runCtx) {
						return
					}
					tk, ok := <-ch
					if !ok {
						gate.release()
						return
					}
					t0 := time.Now()
					var attempts *relayAttempts
					if relay != nil {
						attempts = newRelayAttempts()
					}
					n, err := runTask(runCtx, db, pg, tk, yearOffset, st, attempts)
					for err != nil && runCtx.Err() == nil && retryablePart(err, attempts) {
						log.Printf("повтор %s [%d/%d] у другого читателя: %v", tk.T.Name, tk.Part, tk.Parts, err)
						n, err = runTask(runCtx, db, pg, tk, yearOffset, st, attempts)
					}
					st.done.Add(1)
					gate.release()
					if err != nil {
						if streak.fired() && runCtx.Err() != nil {
							continue // заливку уже остановил предохранитель: отмененные части не в счет
						}
						errMu.Lock()
						errs = append(errs, err.Error())
						errMu.Unlock()
						log.Printf("ОШИБКА %s [%d/%d]: %v", tk.T.Name, tk.Part, tk.Parts, err)
						if streak.observe(err, tk.T.Name, tk.T.MsName) {
							log.Printf("предохранитель: %d частей подряд с одной ошибкой — заливка останавливается", o.failStreak)
							cancelRun()
						}
						continue
					}
					streak.success()
					if d := time.Since(t0); d > 10*time.Second || tk.Parts > 1 {
						log.Printf("готово %s [%d/%d]: %d строк за %s", tk.T.Name, tk.Part, tk.Parts, n, d.Round(time.Second))
					}
				}
			}()
		}
	feed:
		for _, tk := range tasks {
			select {
			case ch <- tk:
			case <-runCtx.Done():
				break feed
			}
		}
		close(ch)
		wg.Wait()
	}
	close(stop)
	if len(unlogged) > 0 {
		t0 := time.Now()
		if err := parallelExec(ctx, pg, unlogged, workers, func(t string) string { return "alter table " + qpgTable(t) + " set logged" }); err != nil {
			errs = append(errs, err.Error())
		}
		log.Printf("SET LOGGED для %d таблиц за %s", len(unlogged), time.Since(t0).Round(time.Second))
	}
	log.Printf("итого: задач %d, строк %d за %s; удалено символов U+0000: %d",
		st.total, st.rows.Load(), time.Since(start).Round(time.Second), st.fx.nulChars)
	if stopErr := streak.failure(); stopErr != nil {
		return fmt.Errorf("%w (ошибок всего: %d; выполнено задач %d из %d)", stopErr, len(errs), st.done.Load(), st.total)
	}
	if len(errs) > 0 {
		return fmt.Errorf("ошибок: %d, первая: %s", len(errs), errs[0])
	}
	return nil
}

func countParts(tasks []Task, tables []string) int {
	set := map[string]bool{}
	for _, t := range tables {
		set[t] = true
	}
	n := 0
	for _, tk := range tasks {
		if set[tk.T.Name] {
			n++
		}
	}
	return n
}

// parallelExec выполняет по команде на таблицу в workers потоков.
func parallelExec(ctx context.Context, pg *pgxpool.Pool, tables []string, workers int, stmt func(string) string) error {
	ch := make(chan string)
	var mu sync.Mutex
	var errs []string
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for t := range ch {
				if _, err := pg.Exec(ctx, stmt(t)); err != nil {
					mu.Lock()
					errs = append(errs, fmt.Sprintf("%s: %v", t, err))
					mu.Unlock()
				}
			}
		}()
	}
	for _, t := range tables {
		ch <- t
	}
	close(ch)
	wg.Wait()
	if len(errs) > 0 {
		return fmt.Errorf("ошибок %d, первая: %s", len(errs), errs[0])
	}
	return nil
}

// useFaninFor — части таблицы сходятся в один COPY (с очисткой в той же транзакции): только при wal_level=minimal.
func useFaninFor(o copyOpts, walLevel string) bool {
	return o.fanin && walLevel == "minimal" && copyBinary && !o.unloggedSplit
}
