package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log"
	"math"
	"runtime"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/klauspost/compress/zstd"
)

// Опись и пробный замер для плана (-mode plan, copy -profile). Все запросы к MS SQL — только
// чтение: каталог и счетчики sys.dm_*, а замер читает строки крупнейшей таблицы и выбрасывает их,
// в PostgreSQL ничего не пишется.

// ---------- опись ----------

// ringBufferQuery — загрузка ЦП VM и SQL Server по монитору планировщика (запись раз в минуту).
const ringBufferQuery = `
select top (@count)
  x.record.value('(./Record/SchedulerMonitorEvent/SystemHealth/SystemIdle)[1]', 'int'),
  x.record.value('(./Record/SchedulerMonitorEvent/SystemHealth/ProcessUtilization)[1]', 'int')
from (select convert(xml, record) as record, [timestamp] from sys.dm_os_ring_buffers
      where ring_buffer_type = N'RING_BUFFER_SCHEDULER_MONITOR' and record like N'%<SystemHealth>%') x
order by x.[timestamp] desc`

// sourceLoad — средние свободно/SQL Server по последним count записям монитора (−1 — не прочитано).
func sourceLoad(ctx context.Context, db *sql.DB, count int) (idlePercent, sqlPercent float64, err error) {
	rows, err := db.QueryContext(ctx, ringBufferQuery, sql.Named("count", count))
	if err != nil {
		return -1, -1, err
	}
	defer rows.Close()
	var idleSum, sqlSum float64
	var records int
	for rows.Next() {
		var idle, sqlUtilization sql.NullInt64
		if err := rows.Scan(&idle, &sqlUtilization); err != nil {
			return -1, -1, err
		}
		idleSum += float64(idle.Int64)
		sqlSum += float64(sqlUtilization.Int64)
		records++
	}
	if err := rows.Err(); err != nil {
		return -1, -1, err
	}
	if records == 0 {
		return -1, -1, errors.New("монитор планировщика пуст")
	}
	idlePercent, sqlPercent = idleSum/float64(records), sqlSum/float64(records)
	if sourceOnLinux(ctx, db) {
		linuxIdleNote.Do(func() {
			log.Printf("источник — SQL Server на Linux: монитор планировщика не заполняет SystemIdle, свободное ЦП VM считаю как 100 %% − ЦП SQL Server (чужие процессы VM не видны)")
		})
		idlePercent = linuxIdlePercent(sqlPercent)
	}
	return idlePercent, sqlPercent, nil
}

// SQL Server на Linux пишет в монитор планировщика SystemIdle = 0 при простаивающей VM (проверено 28.11.2026:
// 2022 CU28 в Docker в LXC — SystemIdle 0 во всех записях, ЦП контейнера 0,01 ядра), и без поправки опись
// видит «VM занята 100 %»: замер плана не идет, gentle дает один поток, -autotune только снимает потоки.
// Поэтому на Linux свободное — 100 % − ЦП SQL Server: нагрузку других процессов VM так не видно.
var (
	sourceLinuxCache sync.Map // *sql.DB → bool
	linuxIdleNote    sync.Once
)

// sourceOnLinux — источник работает на Linux (sys.dm_os_host_info, SQL Server 2017+; нет представления — Windows).
func sourceOnLinux(ctx context.Context, db *sql.DB) bool {
	if cached, ok := sourceLinuxCache.Load(db); ok {
		return cached.(bool)
	}
	var platform sql.NullString
	err := db.QueryRowContext(ctx, "select host_platform from sys.dm_os_host_info").Scan(&platform)
	if err != nil && ctx.Err() != nil {
		return false // отмена — не запоминаем
	}
	onLinux := err == nil && strings.EqualFold(strings.TrimSpace(platform.String), "Linux")
	sourceLinuxCache.Store(db, onLinux)
	return onLinux
}

// linuxIdlePercent — свободное ЦП VM на Linux-источнике по одной загрузке SQL Server.
func linuxIdlePercent(sqlPercent float64) float64 {
	return min(max(100-sqlPercent, 0), 100)
}

// sourceSQLCPUSeconds — ЦП процесса SQL Server (сумма по его потокам), секунд: разность двух
// замеров — сколько ЦП SQL Server потратил за промежуток.
func sourceSQLCPUSeconds(ctx context.Context, db *sql.DB) (float64, error) {
	var milliseconds sql.NullInt64
	err := db.QueryRowContext(ctx, "select sum(cast(kernel_time as bigint) + cast(usermode_time as bigint)) from sys.dm_os_threads").Scan(&milliseconds)
	if err != nil {
		return -1, err
	}
	return float64(milliseconds.Int64) / 1000, nil
}

func collectSourceInfo(ctx context.Context, db *sql.DB) sourceInfo {
	info := sourceInfo{IdlePercent: -1, SQLPercent: -1}
	note := func(what string, err error) {
		info.InventoryErrors = append(info.InventoryErrors, fmt.Sprintf("%s: %v", what, err))
	}
	if err := db.QueryRowContext(ctx, "select cpu_count, physical_memory_kb / 1024 from sys.dm_os_sys_info").Scan(&info.Cores, &info.MemoryMB); err != nil {
		if fallbackErr := db.QueryRowContext(ctx, "select cpu_count from sys.dm_os_sys_info").Scan(&info.Cores); fallbackErr != nil {
			note("sys.dm_os_sys_info", fallbackErr)
		}
	}
	if idle, sqlPercent, err := sourceLoad(ctx, db, 10); err != nil {
		note("загрузка (sys.dm_os_ring_buffers)", err)
	} else {
		info.IdlePercent, info.SQLPercent = idle, sqlPercent
	}
	rows, err := db.QueryContext(ctx, `
		select db_name(s.database_id), count(*), sum(case when r.session_id is not null then 1 else 0 end),
		       max(case when s.database_id = db_id() then 1 else 0 end)
		from sys.dm_exec_sessions s left join sys.dm_exec_requests r on r.session_id = s.session_id
		where s.is_user_process = 1 and s.session_id <> @@spid and s.database_id > 4
		  and s.program_name not like N'onec-mssql2pg%' and s.program_name not like N'BCP%'
		  and s.program_name not like N'go-mssqldb%' and s.program_name not like N'%ODBC%'
		group by s.database_id`)
	if err != nil {
		note("сеансы (sys.dm_exec_sessions)", err)
	} else {
		for rows.Next() {
			var activity dbActivity
			var sameDB int
			var name sql.NullString
			if err := rows.Scan(&name, &activity.Sessions, &activity.Running, &sameDB); err != nil {
				note("сеансы", err)
				break
			}
			activity.Name = name.String
			if sameDB == 1 {
				info.SameDBSessions = activity.Sessions
				continue
			}
			info.OtherDatabases = append(info.OtherDatabases, activity)
		}
		rows.Close()
	}
	if err := db.QueryRowContext(ctx, "select count(*) from sys.databases where database_id > 4 and state = 0 and database_id <> db_id()").Scan(&info.OtherUserDBs); err != nil {
		note("sys.databases", err)
	}
	return info
}

func collectHostInfo() hostInfo {
	total, available := hostMemoryMB()
	return hostInfo{Cores: runtime.NumCPU(), MemoryMB: total, AvailableMB: available, LoadAverage: hostLoadAverage()}
}

// pgIsLocal — PostgreSQL на этом же хосте: сокет или localhost.
func pgIsLocal(pg *pgxpool.Pool) bool {
	host := pg.Config().ConnConfig.Host
	return strings.HasPrefix(host, "/") || host == "localhost" || host == "127.0.0.1" || host == "::1"
}

func collectPGInfo(ctx context.Context, pg *pgxpool.Pool, utility hostInfo) (pgInfo, error) {
	info := pgInfo{Local: pgIsLocal(pg)}
	err := pg.QueryRow(ctx, `select current_setting('max_connections')::int, (select count(*) from pg_stat_activity)::int,
		pg_size_bytes(current_setting('shared_buffers')) / 1048576, pg_size_bytes(current_setting('maintenance_work_mem')) / 1048576,
		pg_size_bytes(current_setting('max_wal_size')) / 1048576, current_setting('wal_level')`).Scan(
		&info.MaxConnections, &info.UsedConnections, &info.SharedBuffersMB, &info.MaintenanceWorkMemMB, &info.MaxWalSizeMB, &info.WalLevel)
	if info.Local {
		info.Cores, info.MemoryMB = utility.Cores, utility.MemoryMB
	}
	return info, err
}

func collectTablesInfo(tables []*Table) tablesInfo {
	info := tablesInfo{Count: len(tables)}
	ordered := append([]*Table(nil), tables...)
	sort.Slice(ordered, func(left, right int) bool { return ordered[left].SizeMB > ordered[right].SizeMB })
	for index, table := range ordered {
		info.Rows += table.Rows
		info.SizeMB += table.SizeMB
		if tableHasLOB(table) {
			info.LOBTables++
		}
		info.LOBSizeMB += tableLOBMB(table)
		if index < 10 {
			info.Largest = append(info.Largest, tableBrief{Name: table.Name, Rows: table.Rows, SizeMB: table.SizeMB})
		}
	}
	return info
}

// collectInventory — вся опись, только чтением.
func collectInventory(ctx context.Context, db *sql.DB, pg *pgxpool.Pool, tables []*Table, readerNote string) planInputs {
	inputs := planInputs{CreatedAt: time.Now().UTC(), Reader: readerKind, ReaderNote: readerNote}
	if relay != nil {
		inputs.Reader = "relay"
	}
	inputs.Source = collectSourceInfo(ctx, db)
	inputs.Utility = collectHostInfo()
	pgData, err := collectPGInfo(ctx, pg, inputs.Utility)
	if err != nil {
		log.Printf("опись PG: %v", err)
	}
	inputs.PG = pgData
	inputs.Tables = collectTablesInfo(tables)
	if relay != nil {
		inputs.RelayAddress = relay.addresses()
		inputs.RelayReaders = len(relay.endpoints)
		pingCtx, cancel := context.WithTimeout(ctx, relayHandshakeTO)
		problems := relay.ping(pingCtx)
		cancel()
		if len(problems) == len(relay.endpoints) {
			var texts []string
			for _, endpoint := range relay.endpoints {
				texts = append(texts, problems[endpoint.address])
			}
			inputs.RelayError = strings.Join(texts, "; ")
		} else if len(problems) > 0 {
			inputs.RelayProblems = problems
			// Недоступные не берут частей замера, пока есть доступные.
			for _, endpoint := range relay.endpoints {
				if _, failed := problems[endpoint.address]; failed {
					endpoint.downUntil.Store(time.Now().Add(time.Hour).UnixNano())
				}
			}
		}
	}
	return inputs
}

// ---------- замер ----------

// probeSink — приемник строк замера: считает байты, первые sampleLimit байт сохраняет для оценки сжатия.
type probeSink struct {
	bytes       *atomic.Int64
	sample      []byte
	sampleLimit int
	scratch     [64]byte
}

func (sink *probeSink) keep(chunk []byte) {
	if room := sink.sampleLimit - len(sink.sample); room > 0 {
		sink.sample = append(sink.sample, chunk[:min(room, len(chunk))]...)
	}
}

func (sink *probeSink) Write(chunk []byte) (int, error) {
	sink.bytes.Add(int64(len(chunk)))
	sink.keep(chunk)
	return len(chunk), nil
}

func (sink *probeSink) WriteByte(octet byte) error {
	sink.bytes.Add(1)
	sink.keep([]byte{octet})
	return nil
}

func (sink *probeSink) WriteString(text string) (int, error) { return sink.Write([]byte(text)) }

func (sink *probeSink) AvailableBuffer() []byte { return sink.scratch[:0] }

// compressionRatio — сжатие выборки zstd fastest блоками по 1 МБ (как в канале читателя).
func compressionRatio(sample []byte) float64 {
	if len(sample) < 1<<20 {
		return 0
	}
	encoder, err := zstd.NewWriter(nil, zstd.WithEncoderLevel(zstd.SpeedFastest), zstd.WithEncoderConcurrency(1))
	if err != nil {
		return 0
	}
	defer encoder.Close()
	var packedTotal int
	var packed []byte
	for offset := 0; offset < len(sample); offset += faninBlock {
		block := sample[offset:min(offset+faninBlock, len(sample))]
		packed = encoder.EncodeAll(block, packed[:0])
		packedTotal += len(packed)
	}
	return float64(len(sample)) / float64(max(packedTotal, 1))
}

type probeConfig struct {
	threadSteps  []int
	stepDuration time.Duration
	warmup       time.Duration
	stopBusy     float64
	tuning       readTuning
	yearOffset   int
}

// probeThreadSteps — ступени 1, 2, 4, 8 до предела профиля.
func probeThreadSteps(limit int) []int {
	var steps []int
	for threads := 1; threads <= limit && threads <= 8; threads *= 2 {
		steps = append(steps, threads)
	}
	return steps
}

// runProbe читает крупнейшую таблицу ступенями по числу потоков и меряет скорость и ЦП.
func runProbe(ctx context.Context, db *sql.DB, table *Table, config probeConfig) probeResult {
	result := probeResult{Table: table.Name, ThroughRelay: relay != nil}
	if relay != nil {
		result.RelayCompress = relay.compress
	}
	totalThreads := 0
	for _, threads := range config.threadSteps {
		totalThreads += threads
	}
	// Каждой ступени — свои, еще не читанные части: иначе вторая ступень читала бы из кэша SQL Server.
	tasks, err := splitTable(ctx, db, table, max(totalThreads, 2))
	if err != nil {
		result.Skipped = fmt.Sprintf("разбиение %s: %v", table.Name, err)
		return result
	}
	var nextPart atomic.Int64
	var sample []byte
	for stepIndex, threads := range config.threadSteps {
		busyBefore := -1.0
		if idle, _, err := sourceLoad(ctx, db, 1); err == nil {
			busyBefore = 100 - idle
			if busyBefore > config.stopBusy {
				result.StoppedReason = fmt.Sprintf("перед ступенью %d потоков ЦП VM источника %.0f %% > %.0f %% (предел профиля)", threads, busyBefore, config.stopBusy)
				break
			}
		}
		step, stepSample, err := probeOneStep(ctx, db, tasks, &nextPart, threads, config, stepIndex == 0)
		if err != nil {
			result.StoppedReason = fmt.Sprintf("ступень %d потоков: %v", threads, err)
			break
		}
		step.SourceBusyBefore = busyBefore
		if stepIndex == 0 {
			sample = stepSample
		}
		log.Printf("замер: %d потоков — %s строк/с, COPY %s, сеть %s, ЦП утилиты %.2f ядра, ЦП SQL %.2f ядра",
			threads, formatCount(step.RowsPerSecond), formatRate(step.RawBytesPerSecond), formatRate(step.WireBytesPerSecond), step.UtilityCores, step.SourceSQLCores)
		// Ступень без роста (меньше +15 % к лучшей из предыдущих) — это может быть шум (холодные части, чужая
		// нагрузка): повторяем один раз на новых частях и берем лучшую из двух попыток. Стенд 28.11: 2 потока дали
		// 422 тыс. строк/с против 469 у одного, повтор — 825 тыс.; без повтора gentle получал -workers 1.
		bestBefore := 0.0
		for _, previousStep := range result.Steps {
			bestBefore = math.Max(bestBefore, previousStep.RowsPerSecond)
		}
		if bestBefore > 0 && step.RowsPerSecond < bestBefore*growthThreshold && ctx.Err() == nil {
			retryStep, _, retryErr := probeOneStep(ctx, db, tasks, &nextPart, threads, config, false)
			if retryErr == nil {
				log.Printf("замер: %d потоков повторно (первая попытка без роста к предыдущим) — %s строк/с, COPY %s",
					threads, formatCount(retryStep.RowsPerSecond), formatRate(retryStep.RawBytesPerSecond))
				firstRows := step.RowsPerSecond
				if retryStep.RowsPerSecond > step.RowsPerSecond {
					retryStep.SourceBusyBefore = busyBefore
					step = retryStep
				}
				step.Repeated, step.FirstRowsPerSecond, step.RetryRowsPerSecond = true, firstRows, retryStep.RowsPerSecond
			}
		}
		result.Steps = append(result.Steps, step)
	}
	if relay != nil {
		raw, wire := relay.counters.rawBytes.Load(), relay.counters.wireBytes.Load()
		if wire > 0 && result.RelayCompress != "none" {
			result.CompressionRatio = float64(raw) / float64(wire)
		}
	}
	if result.CompressionRatio == 0 {
		result.CompressionRatio = compressionRatio(sample)
	}
	return result
}

// probeOneStep — одна ступень: threads потоков читают части, пока не выйдет время.
func probeOneStep(ctx context.Context, db *sql.DB, tasks []Task, nextPart *atomic.Int64, threads int, config probeConfig, keepSample bool) (probeStep, []byte, error) {
	step := probeStep{Threads: threads, SourceSQLCores: -1}
	stepCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	var rowsRead, rawBytes, wireBytes atomic.Int64
	relayWireStart := int64(0)
	if relay != nil {
		relayWireStart = relay.counters.wireBytes.Load()
	}
	wireNow := func() int64 {
		if relay != nil {
			return relay.counters.wireBytes.Load() - relayWireStart
		}
		return wireBytes.Load()
	}
	// Несколько читателей: свой поток каждого — по счетчикам читателя.
	readerSnapshot := func() (raw, wire []int64) {
		if relay == nil || len(relay.endpoints) < 2 {
			return nil, nil
		}
		for _, endpoint := range relay.endpoints {
			raw = append(raw, endpoint.counters.rawBytes.Load())
			wire = append(wire, endpoint.counters.wireBytes.Load())
		}
		return raw, wire
	}
	tuning := config.tuning
	tuning.counter = func(count int) { wireBytes.Add(int64(count)) }
	sqlBefore, sqlErr := sourceSQLCPUSeconds(ctx, db)
	cpuBefore := processCPUSeconds()
	started := time.Now()

	var firstErr error
	var errMutex sync.Mutex
	var sample []byte
	var waitGroup sync.WaitGroup
	for threadIndex := 0; threadIndex < threads; threadIndex++ {
		waitGroup.Add(1)
		go func(threadIndex int) {
			defer waitGroup.Done()
			sink := &probeSink{bytes: &rawBytes}
			if keepSample && threadIndex == 0 {
				sink.sampleLimit = 64 << 20
			}
			defer func() {
				if sink.sampleLimit > 0 {
					errMutex.Lock()
					sample = sink.sample
					errMutex.Unlock()
				}
			}()
			for stepCtx.Err() == nil {
				task := tasks[int(nextPart.Add(1)-1)%len(tasks)]
				err := probeReadTask(stepCtx, db, task, config.yearOffset, tuning, sink, &rowsRead)
				if err != nil && stepCtx.Err() == nil {
					errMutex.Lock()
					if firstErr == nil {
						firstErr = fmt.Errorf("%s [%d/%d]: %w", task.T.Name, task.Part, task.Parts, err)
					}
					errMutex.Unlock()
					cancel()
					return
				}
			}
		}(threadIndex)
	}
	// Окно замера — после разгона (подключение, запуск bcp), чтобы старт не занижал скорость.
	sleepContext(stepCtx, config.warmup)
	windowStart := time.Now()
	rowsStart, rawStart, wireStart := rowsRead.Load(), rawBytes.Load(), wireNow()
	readerRawStart, readerWireStart := readerSnapshot()
	sleepContext(stepCtx, config.stepDuration)
	window := time.Since(windowStart).Seconds()
	rowsEnd, rawEnd, wireEnd := rowsRead.Load(), rawBytes.Load(), wireNow()
	readerRawEnd, readerWireEnd := readerSnapshot()
	sqlAfter, sqlAfterErr := sourceSQLCPUSeconds(ctx, db)
	sqlWindow := time.Since(started).Seconds()
	cancel()
	waitGroup.Wait()
	if firstErr != nil {
		return step, nil, firstErr
	}
	elapsed := time.Since(started).Seconds()
	step.Seconds = window
	step.RowsPerSecond = float64(rowsEnd-rowsStart) / window
	step.RawBytesPerSecond = float64(rawEnd-rawStart) / window
	step.WireBytesPerSecond = float64(wireEnd-wireStart) / window
	for index := range readerRawStart {
		step.PerReader = append(step.PerReader, readerRate{Address: relay.endpoints[index].address,
			RawBytesPerSecond:  float64(readerRawEnd[index]-readerRawStart[index]) / window,
			WireBytesPerSecond: float64(readerWireEnd[index]-readerWireStart[index]) / window})
	}
	step.UtilityCores = (processCPUSeconds() - cpuBefore) / elapsed
	if sqlErr == nil && sqlAfterErr == nil && sqlAfter >= sqlBefore {
		step.SourceSQLCores = (sqlAfter - sqlBefore) / sqlWindow
	}
	return step, sample, nil
}

// probeReadTask читает часть в приемник замера (напрямую или через читатель у источника).
func probeReadTask(ctx context.Context, db *sql.DB, task Task, yearOffset int, tuning readTuning, sink *probeSink, rowsRead *atomic.Int64) error {
	if relay != nil {
		_, err := relay.fetch(ctx, task, yearOffset, func(block []byte, rows int64) error {
			sink.Write(block)
			blockPool.Put(block[:0])
			rowsRead.Add(rows)
			return nil
		})
		return err
	}
	var fx fixes
	source, err := openRowSource(ctx, db, task, yearOffset, &fx, tuning)
	if err != nil {
		return err
	}
	defer source.abort()
	var pendingRows int64
	for {
		more, err := source.writeRow(sink)
		if err != nil {
			rowsRead.Add(pendingRows)
			return err
		}
		if !more {
			break
		}
		pendingRows++
		if pendingRows == 1000 {
			rowsRead.Add(pendingRows)
			pendingRows = 0
		}
	}
	rowsRead.Add(pendingRows)
	return source.finish()
}

// LOB-таблица — та, у которой большие объекты вне строки занимают заметную долю: не меньше lobTableMinMB и не
// меньше lobTableShare ее объема (LOB_DATA + ROW_OVERFLOW_DATA по sys.allocation_units). Шапка документа
// с коротким nvarchar(max) хранит его в строке — LOB-таблицей она не считается.
const (
	lobTableMinMB = 64
	lobTableShare = 0.10
)

// tableHasLOB — таблица читается как LOB-таблица (LOB-страницы вне строки, у холодной таблицы — случайное чтение
// диска), поэтому канал по ней не определяется. Объем LOB неизвестен — по типам колонок: (n)varchar(max),
// varbinary(max), image, (n)text, xml.
func tableHasLOB(table *Table) bool {
	if table.LOBKnown {
		return table.LOBMB >= lobTableMinMB && float64(table.LOBMB) >= lobTableShare*float64(table.SizeMB)
	}
	return hasLOBColumns(table)
}

// hasLOBColumns — есть колонка типа большого объекта.
func hasLOBColumns(table *Table) bool {
	for _, column := range table.Cols {
		switch column.MsType {
		case "image", "text", "ntext", "xml":
			return true
		case "varchar", "nvarchar", "varbinary":
			if column.MsLen == -1 {
				return true
			}
		}
	}
	return false
}

// tableLOBMB — объем LOB таблицы для оценки времени: реальный (LOB_DATA + ROW_OVERFLOW_DATA), а если он неизвестен —
// весь объем таблицы с LOB-колонками.
func tableLOBMB(table *Table) int64 {
	if table.LOBKnown {
		return table.LOBMB
	}
	if hasLOBColumns(table) {
		return table.SizeMB
	}
	return 0
}

// largestTable — таблица для замера: самая большая по объему, с ключом (чтобы резалась на части) и без LOB.
// Замер по LOB-таблице мерит диск источника, а не канал (28.11: холодный справочник с image — 15 МБ/с, и план
// gentle ставил предел сети 4,5 МБ/с). Таблиц без LOB с ключом нет — берется самая большая с ключом, любая.
func largestTable(tables []*Table) *Table {
	var best, bestAny *Table
	for _, table := range tables {
		if len(table.Keys) == 0 {
			continue
		}
		if bestAny == nil || table.SizeMB > bestAny.SizeMB {
			bestAny = table
		}
		if !tableHasLOB(table) && (best == nil || table.SizeMB > best.SizeMB) {
			best = table
		}
	}
	if best == nil {
		best = bestAny
	}
	if best == nil && len(tables) > 0 {
		best = tables[0]
	}
	return best
}

// largestLOBTable — самая большая таблица с LOB и ключом (для отдельного замера чтения LOB); nil — таких нет.
func largestLOBTable(tables []*Table) *Table {
	var best *Table
	for _, table := range tables {
		if len(table.Keys) > 0 && tableHasLOB(table) && (best == nil || table.SizeMB > best.SizeMB) {
			best = table
		}
	}
	return best
}

// planRunContext — что нужно описи и замеру внутри main.
type planRunContext struct {
	db           *sql.DB
	pg           *pgxpool.Pool
	tables       []*Table
	readerNote   string
	linkBytes    float64
	probeSeconds int
	yearOffset   int
	overrides    planOverrides
}

// gather — опись и (если не выключен) замер в пределах профиля.
func (planContext planRunContext) gather(ctx context.Context, spec profileSpec) planInputs {
	inputs := collectInventory(ctx, planContext.db, planContext.pg, planContext.tables, planContext.readerNote)
	inputs.ProbeProfile = spec.Name
	inputs.LinkBytesPerSecond = planContext.linkBytes
	if planContext.probeSeconds <= 0 {
		inputs.Probe.Skipped = "-probe-seconds 0"
		return inputs
	}
	if inputs.RelayError != "" {
		inputs.Probe.Skipped = "читатель недоступен"
		return inputs
	}
	table := largestTable(planContext.tables)
	if table == nil {
		inputs.Probe.Skipped = "нет таблиц"
		return inputs
	}
	tuning := readTuning{maxDop: spec.MaxDop, lowPriority: spec.LowPriority}
	if relay != nil {
		savedTuning := relay.tuning
		relay.tuning = tuning
		defer func() { relay.tuning = savedTuning }()
	}
	config := probeConfig{threadSteps: probeThreadSteps(spec.ProbeMaxThreads), stepDuration: time.Duration(planContext.probeSeconds) * time.Second,
		warmup: 2 * time.Second, stopBusy: spec.ProbeStopBusy, tuning: tuning, yearOffset: planContext.yearOffset}
	if planContext.overrides.Workers > 0 && planContext.overrides.Workers < spec.ProbeMaxThreads {
		config.threadSteps = probeThreadSteps(planContext.overrides.Workers)
	}
	log.Printf("замер: таблица %s, ступени %v потоков по %d с, только чтение", table.Name, config.threadSteps, planContext.probeSeconds)
	inputs.Probe = runProbe(ctx, planContext.db, table, config)
	inputs.Probe.TableHasLOB = tableHasLOB(table)
	// LOB-таблицы канал не определяют, но время заливки — да: одна ступень в один поток на самой большой из них.
	if lobTable := largestLOBTable(planContext.tables); lobTable != nil && lobTable != table && inputs.Probe.StoppedReason == "" && ctx.Err() == nil {
		lobConfig := config
		lobConfig.threadSteps = []int{1}
		log.Printf("замер LOB: таблица %s, 1 поток %d с, только чтение", lobTable.Name, planContext.probeSeconds)
		lobResult := runProbe(ctx, planContext.db, lobTable, lobConfig)
		lob := &lobProbe{Table: lobTable.Name, Threads: 1}
		switch {
		case lobResult.Skipped != "":
			lob.Skipped = lobResult.Skipped
		case len(lobResult.Steps) == 0:
			lob.Skipped = lobResult.StoppedReason
		default:
			lob.Seconds = lobResult.Steps[0].Seconds
			lob.RowsPerSecond = lobResult.Steps[0].RowsPerSecond
			lob.RawBytesPerSecond = lobResult.Steps[0].RawBytesPerSecond
			lob.WireBytesPerSecond = lobResult.Steps[0].WireBytesPerSecond
		}
		inputs.Probe.LOB = lob
	}
	return inputs
}

func (planContext planRunContext) walLevel(ctx context.Context) string {
	var level string
	planContext.pg.QueryRow(ctx, "select current_setting('wal_level')").Scan(&level)
	return level
}
