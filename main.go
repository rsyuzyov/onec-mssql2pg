// onec-mssql2pg переносит данные информационной базы 1С из MS SQL Server в PostgreSQL.
//
// Структура базы в PostgreSQL (таблицы 1С, служебные таблицы, функции) должна быть создана
// заранее, например pg_dump --schema-only с базы, построенной платформой. Утилита переносит
// только данные: читает таблицы MS SQL параллельно, большие — диапазонами ключа, и пишет
// в PostgreSQL через COPY. Индексы строятся отдельно, после заливки.
package main

import (
	"context"
	"database/sql"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"os"
	"os/exec"
	"regexp"
	"runtime/debug"
	"runtime/pprof"
	"sort"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	_ "github.com/microsoft/go-mssqldb"
)

var targetSchema = "public"
var sourceCP1251 bool

func main() {
	mode := flag.String("mode", "copy", "copy | plan | splits | verify-counts | verify-binarydata | verify-pg | ddl | prepare | restore | delta | cdc-enable | cdc-disable | serve")
	workers := flag.Int("workers", 24, "число параллельных потоков")
	splitRows := flag.Int64("split-rows", 20_000_000, "таблицы больше этого числа строк делятся на части по ключу")
	splitMB := flag.Int64("split-mb", 2048, "таблицы больше этого объема (МБ, с LOB) делятся на части по ключу")
	ddlFile := flag.String("ddl", "", "режим ddl: файл с командами (CREATE INDEX, ALTER TABLE ...), выполняются параллельно")
	format := flag.String("format", "binary", "формат COPY в PostgreSQL: binary | text")
	pgSchemaFlag := flag.String("pg-schema", "public", "схема PostgreSQL; для Babelfish — <база>_dbo, например complex2009_dbo")
	sourceCP1251Flag := flag.Bool("source-cp1251", false, "строки char/varchar/text в MSSQL — байты cp1251 (1С 7.7) при любом collation: читаются как varbinary и перекодируются; nchar/nvarchar не трогаются. Для -mode serve — указать и у читателя")
	reader := flag.String("reader", "auto", "copy, serve: чем читать строки MS SQL — auto (bcp, если он есть и запускается, иначе драйвер) | bcp (без bcp — ошибка) | driver")
	bcpBinary := flag.String("bcp", defaultBcpPath(), "-reader bcp: путь к bcp (например /opt/mssql-tools18/bin/bcp)")
	listen := flag.String("listen", "", "serve: адрес:порт читателя у источника, например 10.0.0.5:5480")
	relayAllow := flag.String("relay-allow", "", "serve: адреса и сети заливки через запятую (10.0.0.7, 10.0.1.0/24); пусто — любой адрес, токен проверяется всегда")
	relayCert := flag.String("relay-cert", "", "serve: сертификат TLS читателя (PEM); вместе с -relay-key включает TLS")
	relayKey := flag.String("relay-key", "", "serve: закрытый ключ TLS читателя (PEM)")
	relayStreams := flag.Int("relay-streams", 32, "serve: не больше одновременно читаемых частей")
	relayAddress := flag.String("relay", "", "copy, plan: читать строки через читатель у источника (-mode serve) по адресу host:port, со сжатием; несколько читателей — через запятую (host1:port,host2:port), части раздаются наименее загруженному, вес — суффикс =N (host:port=2)")
	compress := flag.String("compress", "fastest", "copy -relay: сжатие zstd — fastest | default | better | best | none")
	relayCA := flag.String("relay-ca", "", "copy -relay: сертификат читателя или его УЦ (PEM) — включает TLS")
	relayServerName := flag.String("relay-server-name", "", "copy -relay: имя в сертификате читателя (по умолчанию — хост из -relay)")
	exitOnEOF := flag.Bool("exit-on-eof", false, "serve: завершиться, когда закроется stdin (запуск через ssh: оборвался сеанс — читатель не остается висеть)")
	envStdin := flag.Bool("env-stdin", false, "прочитать переменные окружения NAME=value со stdin до пустой строки (пароли и токен через stdin ssh)")
	gcPercent := flag.Int("gc", 400, "GOGC для утилиты: реже сборка мусора ценой памяти")
	stateFile := flag.String("state", "onec-mssql2pg-state.json", "prepare/restore: файл с прежними настройками сервера")
	restartCmd := flag.String("restart-cmd", "", "prepare/restore: команда перезапуска PostgreSQL; без нее — выход с кодом 3")
	safe := flag.Bool("safe", false, "prepare: не выключать fsync и full_page_writes (по умолчанию выключаются: до конца переноса база не боевая)")
	mwm := flag.String("maintenance-work-mem", "2GB", "prepare: maintenance_work_mem на время заливки и индексов")
	maintWorkers := flag.Int("maint-workers", 8, "prepare: max_parallel_maintenance_workers")
	cpuProfile := flag.String("cpuprofile", "", "записать профиль процессора (pprof) в файл")
	fanin := flag.Bool("fanin", true, "copy при wal_level=minimal: части таблицы читаются параллельно и сходятся в один COPY (без WAL, с FREEZE)")
	perTable := flag.Int("readers-per-table", 8, "copy с fanin: не больше читателей на одну таблицу (один процесс PG пишет ~0,9 млн строк/с)")
	unloggedSplit := flag.Bool("unlogged-split", false, "copy: разрезанные таблицы UNLOGGED на время заливки (SET LOGGED после переписывает таблицу в один поток — обычно невыгодно)")
	phase := flag.String("phase", "all", "copy: all | pre (очистка) | load (заливка своей доли) | post (SET LOGGED) — для запуска на нескольких хостах")
	shard := flag.String("shard", "", "copy: доля задач K/N (1..N) для запуска на N хостах, например 1/2")
	nokey := flag.Bool("nokey", false, "copy: только таблицы без уникального ключа (в окне их переливают целиком — докатить нечем)")
	lockTimeout := flag.Int("lock-timeout", 2000, "cdc-enable: ожидание блокировки таблицы, мс; не дождались — таблица откладывается")
	rounds := flag.Int("rounds", 20, "cdc-enable: кругов повтора для отложенных таблиц")
	loop := flag.Int("loop", 0, "delta: повторять каждые N секунд (0 — один проход)")
	only := flag.String("only", "", "регулярное выражение: переносить только эти таблицы (имена PG)")
	exclude := flag.String("exclude", "", "регулярное выражение: не переносить эти таблицы (имена PG)")
	truncate := flag.Bool("truncate", false, "очистить целевые таблицы перед заливкой")
	ignoreCols := flag.String("ignore-cols", "", "verify-pg: колонки через запятую, которые не сравнивать (например _version)")
	yearOffset := flag.Int("year-offset", -1, "сдвиг лет дат 1С в MS SQL; -1 — взять из _YearOffset")
	serviceTables := flag.Bool("service", true, "verify-counts: сверять и служебные таблицы (без «_» в начале и _yearoffset), которые есть в обеих базах; -only/-exclude на них не действуют")
	sampleSize := flag.Int("sample", 20, "verify-binarydata: ссылок 0x0201<guid> на колонку-хранилище")
	sampleTimeout := flag.Int("sample-timeout", 60, "verify-binarydata: секунд на просмотр одной колонки (колонка без ссылок читается целиком)")
	profileName := flag.String("profile", "", "plan, copy: профиль агрессивности gentle | balanced | max; copy без профиля — прежнее поведение (параметры только из флагов), plan по умолчанию — balanced")
	sourceCPULimit := flag.String("source-cpu-limit", "", "plan, copy -profile: доля свободного ЦП источника на заливку (25%, 0.25, none) — вместо значения профиля")
	netLimitText := flag.String("net-limit", "", "plan, copy, serve: предел сети — 40% или 0.4 (доля канала, нужна ширина: -link или замер), 50 или 50MB/s (МБ/с), 400mbit; none — без предела")
	linkText := flag.String("link", "", "plan, copy, serve: ширина канала между источником и PostgreSQL, например 1gbit, 10gbit, 125MB/s")
	planJSON := flag.String("plan-json", "", "plan: записать опись, замер и планы всех профилей в файл JSON (для copy -plan-file)")
	planFilePath := flag.String("plan-file", "", "copy -profile: взять опись и замер из файла plan -plan-json, без нового замера")
	probeSeconds := flag.Int("probe-seconds", 10, "plan, copy -profile: секунд на ступень пробного замера (0 — без замера)")
	tempDir := flag.String("temp-dir", "", "copy, plan, serve: каталог для файлов формата bcp; пусто — TMP/TEMP (Windows) или TMPDIR (Linux); нет каталога — создается, не пишется — ошибка при старте")
	failStreak := flag.Int("fail-streak", 20, "copy: столько частей подряд упали с одной ошибкой (без учета имени таблицы и номера части) — заливка останавливается; 0 — не останавливать")
	autotune := flag.Bool("autotune", false, "copy: регулировать число потоков по ходу — раз в -autotune-interval по скорости и ЦП источника (предел — из -profile или -source-cpu-limit, без них — balanced); потоки добавляются и снимаются только между частями")
	autotuneMax := flag.Int("autotune-max", 0, "copy -autotune: не больше стольких потоков; 0 — вдвое больше начального, не больше 64")
	autotuneInterval := flag.Int("autotune-interval", 30, "copy -autotune: секунд между решениями")
	lowPriority := flag.Bool("low-priority", false, "serve: читатель и его bcp с низким приоритетом (Windows BelowNormal, Linux nice 10)")
	flag.Parse()
	explicitFlags := map[string]bool{}
	flag.Visit(func(setFlag *flag.Flag) { explicitFlags[setFlag.Name] = true })
	if *profileName != "" {
		if _, known := profiles[*profileName]; !known {
			log.Fatalf("-profile: gentle | balanced | max, получено %q", *profileName)
		}
	}
	linkBytes := 0.0
	if *linkText != "" {
		parsedLink, err := parseLink(*linkText)
		if err != nil {
			log.Fatal(err)
		}
		linkBytes = parsedLink
	}
	var netLimitOverride netLimitSpec
	if *netLimitText != "" {
		parsedLimit, err := parseNetLimit(*netLimitText)
		if err != nil {
			log.Fatal(err)
		}
		netLimitOverride = parsedLimit
	}
	if *envStdin {
		if err := readEnvFromStdin(os.Stdin); err != nil {
			log.Fatal(err)
		}
	}
	if *cpuProfile != "" {
		f, err := os.Create(*cpuProfile)
		if err != nil {
			log.Fatal(err)
		}
		pprof.StartCPUProfile(f)
		defer pprof.StopCPUProfile()
	}
	copyBinary = *format == "binary"
	targetSchema = *pgSchemaFlag
	sourceCP1251 = *sourceCP1251Flag
	readerKind, bcpPath = *reader, *bcpBinary
	debug.SetGCPercent(*gcPercent)

	ctx := context.Background()
	shardK, shardN := 0, 1
	if *shard != "" {
		if _, err := fmt.Sscanf(*shard, "%d/%d", &shardK, &shardN); err != nil || shardK < 1 || shardK > shardN {
			log.Fatalf("-shard: нужно K/N, 1 <= K <= N, получено %q", *shard)
		}
		shardK--
	}
	msDSN, pgDSN, refDSN := os.Getenv("MSSQL_DSN"), os.Getenv("PG_DSN"), os.Getenv("PG_REF_DSN")
	if *mode == "serve" {
		if msDSN == "" {
			log.Fatal("serve: нужна переменная окружения MSSQL_DSN")
		}
		if _, err := setupBcp(msDSN, *mode); err != nil {
			log.Fatal(err)
		}
		if err := setupTempDir(*tempDir); err != nil {
			log.Fatal(err)
		}
		db, err := sql.Open("sqlserver", msDSN)
		if err != nil {
			log.Fatal(err)
		}
		db.SetMaxOpenConns(*relayStreams + 2)
		defer db.Close()
		if *lowPriority || *profileName == "gentle" {
			if err := lowerOwnPriority(); err != nil {
				log.Printf("низкий приоритет: %v", err)
			} else {
				log.Print("читатель работает с низким приоритетом (bcp наследует)")
			}
		}
		serveLimit := netLimitOverride.BytesPerSecond
		if netLimitOverride.Fraction > 0 {
			if linkBytes == 0 {
				log.Fatal("serve: -net-limit долей канала требует -link (ширина канала)")
			}
			serveLimit = netLimitOverride.Fraction * linkBytes
		}
		if *exitOnEOF {
			// sshd в Windows не снимает процессы сеанса при обрыве, а stdin при этом закрывается.
			go func() {
				io.Copy(io.Discard, os.Stdin)
				log.Print("stdin закрыт — читатель завершается")
				os.Exit(0)
			}()
		}
		if err := runRelayServe(ctx, db, *listen, *relayAllow, *relayCert, *relayKey, *relayStreams, serveLimit); err != nil {
			log.Fatal(err)
		}
		return
	}
	if *relayAddress != "" {
		if *mode != "copy" && *mode != "plan" {
			log.Fatal("-relay — только для -mode copy и plan")
		}
		if !copyBinary {
			log.Fatal("-relay работает только с -format binary")
		}
		client, err := newRelayClient(*relayAddress, *compress, *relayCA, *relayServerName)
		if err != nil {
			log.Fatal(err)
		}
		relay = client
		readerKind = "driver" // строки читает читатель у источника; здесь драйвер — только для каталога и границ частей
		if len(client.endpoints) > 1 {
			log.Printf("читателей у источника: %d (%s)", len(client.endpoints), client.addresses())
		}
		defer func() {
			for _, line := range relay.summaryLines() {
				log.Printf("канал: %s", line)
			}
		}()
	}
	needMs := *mode == "copy" || *mode == "plan" || *mode == "splits" || *mode == "verify-counts" || *mode == "verify-binarydata" || *mode == "delta" || *mode == "cdc-enable" || *mode == "cdc-disable"
	if pgDSN == "" || (needMs && msDSN == "") || (*mode == "verify-pg" && refDSN == "") {
		log.Fatal("нужны переменные окружения MSSQL_DSN и PG_DSN (для verify-pg — PG_DSN и PG_REF_DSN)")
	}
	readerNote, err := setupBcp(msDSN, *mode)
	if err != nil {
		log.Fatal(err)
	}
	if err := setupTempDir(*tempDir); err != nil {
		log.Fatal(err)
	}
	usePlan := *mode == "plan" || (*mode == "copy" && *profileName != "")
	pgCfg, err := pgxpool.ParseConfig(pgDSN)
	if err != nil {
		log.Fatal(err)
	}
	pgCfg.MaxConns = int32(*workers + 2)
	if usePlan || *autotune {
		pgCfg.MaxConns = int32(max(*workers, 64) + 2) // потоков по плану пока не знаем; соединения открываются по нужде
	}
	pg, err := pgxpool.NewWithConfig(ctx, pgCfg)
	if err != nil {
		log.Fatal(err)
	}
	defer pg.Close()

	pgCols, err := loadPg(ctx, pg)
	if err != nil {
		log.Fatal("PG: ", err)
	}
	filter := func(name string) bool {
		if *only != "" && !regexp.MustCompile(*only).MatchString(name) {
			return false
		}
		if *exclude != "" && regexp.MustCompile(*exclude).MatchString(name) {
			return false
		}
		return true
	}

	if *mode == "prepare" || *mode == "restore" {
		var err error
		if *mode == "prepare" {
			err = runPrepare(ctx, pg, *stateFile, *restartCmd, *safe, *mwm, *maintWorkers)
		} else {
			err = runRestore(ctx, pg, *stateFile, *restartCmd)
		}
		if errors.Is(err, errRestart) {
			log.Print("перезапусти PostgreSQL и запусти режим еще раз (или передай -restart-cmd)")
			os.Exit(3)
		}
		if err != nil {
			log.Fatal(err)
		}
		return
	}

	if *mode == "ddl" {
		if err := runDDL(ctx, pg, *ddlFile, *workers); err != nil {
			log.Fatal(err)
		}
		return
	}

	if *mode == "verify-pg" {
		refCfg, err := pgxpool.ParseConfig(refDSN)
		if err != nil {
			log.Fatal(err)
		}
		refCfg.MaxConns = int32(*workers + 2)
		ref, err := pgxpool.NewWithConfig(ctx, refCfg)
		if err != nil {
			log.Fatal(err)
		}
		defer ref.Close()
		var names []string
		for n := range pgCols {
			if filter(n) {
				names = append(names, n)
			}
		}
		sort.Strings(names)
		var ignore []string
		if *ignoreCols != "" {
			ignore = strings.Split(*ignoreCols, ",")
		}
		if err := verifyPg(ctx, pg, ref, names, *workers, ignore); err != nil {
			log.Fatal(err)
		}
		return
	}

	db, err := sql.Open("sqlserver", msDSN)
	if err != nil {
		log.Fatal(err)
	}
	db.SetMaxOpenConns(*workers + 2)
	if usePlan || *autotune {
		db.SetMaxOpenConns(max(*workers, 64) + 2)
	}
	defer db.Close()

	msCols, counts, keys, sizes, err := loadMs(ctx, db)
	if err != nil {
		log.Fatal("MS SQL: ", err)
	}
	if *yearOffset < 0 {
		*yearOffset = 0
		if _, ok := msCols["_yearoffset"]; ok {
			if err := db.QueryRowContext(ctx, "select top 1 Offset from _YearOffset").Scan(yearOffset); err != nil && err != sql.ErrNoRows {
				log.Fatal("_YearOffset: ", err)
			}
		}
	}
	all, problems := buildTables(pgCols, msCols, counts, keys, sizes)
	for _, p := range problems {
		log.Print("структура: ", p)
	}
	if err := applyLOBSizes(ctx, db, all); err != nil {
		log.Printf("объем LOB (sys.allocation_units) не прочитан (%v) — LOB-таблицы по типам колонок", err)
	}
	var tables []*Table
	var total int64
	for _, t := range all {
		if filter(t.Name) {
			tables = append(tables, t)
			total += t.Rows
		}
	}
	if *nokey {
		keys, err := uniqueKeys(ctx, db)
		if err != nil {
			log.Fatal(err)
		}
		var nk []*Table
		for _, t := range tables {
			if len(keys[strings.ToLower(t.MsName)]) == 0 {
				nk = append(nk, t)
			}
		}
		log.Printf("-nokey: таблиц без уникального ключа %d из %d", len(nk), len(tables))
		tables = nk
		total = 0
		for _, t := range tables {
			total += t.Rows
		}
	}
	sort.Slice(tables, func(i, j int) bool { return tables[i].Rows > tables[j].Rows })
	log.Printf("таблиц к переносу: %d, строк по статистике: %d, сдвиг лет: %d", len(tables), total, *yearOffset)

	overrides := planOverrides{NetLimit: netLimitOverride}
	if explicitFlags["workers"] {
		overrides.Workers = *workers
	}
	if explicitFlags["compress"] {
		overrides.Compress = *compress
	}
	if explicitFlags["split-mb"] {
		overrides.SplitMB = *splitMB
	}
	if explicitFlags["split-rows"] {
		overrides.SplitRows = *splitRows
	}
	if explicitFlags["readers-per-table"] {
		overrides.ReadersPerTable = *perTable
	}
	if *sourceCPULimit != "" {
		share, err := parseShare("-source-cpu-limit", *sourceCPULimit)
		if err != nil {
			log.Fatal(err)
		}
		overrides.SourceCPUShare, overrides.SourceCPUSet = share, true
	}
	planContext := planRunContext{db: db, pg: pg, tables: tables, readerNote: readerNote, linkBytes: linkBytes,
		probeSeconds: *probeSeconds, yearOffset: *yearOffset, overrides: overrides}

	switch *mode {
	case "plan":
		selected := *profileName
		if selected == "" {
			selected = "balanced"
		}
		inputs := planContext.gather(ctx, profiles[selected])
		printInputs(os.Stdout, inputs)
		plans := map[string]planResult{}
		for _, name := range profileOrder {
			plans[name] = computePlan(inputs, profiles[name], overrides, relay != nil)
			printPlan(os.Stdout, plans[name], name == selected)
		}
		fmt.Printf("\nЗаливка по плану %s: onec-mssql2pg %s", selected, plans[selected].commandLine(relay != nil))
		if *planJSON != "" {
			fmt.Printf(" -plan-file %s", *planJSON)
		}
		fmt.Println()
		if *planJSON != "" {
			if err := writePlanFile(*planJSON, inputs, plans); err != nil {
				log.Fatal(err)
			}
			log.Printf("план записан в %s", *planJSON)
		}
	case "splits":
		for _, t := range tables {
			parts := partsFor(t, *splitRows, *splitMB)
			tasks, err := splitTable(ctx, db, t, parts)
			if err != nil {
				log.Fatalf("%s: %v", t.Name, err)
			}
			for _, tk := range tasks {
				fmt.Printf("%s [%d/%d] ~%d: %s\n", t.Name, tk.Part, tk.Parts, tk.Est, tk.Where)
			}
		}
	case "copy":
		lobSlowdown := 0.0
		if *profileName != "" {
			spec := profiles[*profileName]
			var inputs planInputs
			if *planFilePath != "" {
				inputs, err = readPlanFile(*planFilePath)
				if err != nil {
					log.Fatal(err)
				}
				if linkBytes > 0 {
					inputs.LinkBytesPerSecond = linkBytes
				}
				log.Printf("план: опись и замер из %s (%s)", *planFilePath, inputs.CreatedAt.Local().Format("02.01.2006 15:04"))
			} else {
				inputs = planContext.gather(ctx, spec)
				printInputs(os.Stderr, inputs)
			}
			result := computePlan(inputs, spec, overrides, relay != nil)
			printPlan(os.Stderr, result, true)
			lobSlowdown = lobSlowdownFromProbe(inputs.Probe)
			*workers, *splitMB, *splitRows, *perTable = result.Workers, result.SplitMB, result.SplitRows, result.ReadersPerTable
			db.SetMaxOpenConns(*workers + 2)
			tuning := readTuning{maxDop: result.MaxDop, lowPriority: result.LowPriority, limiter: newRateLimiter(result.NetLimitBytesPerSecond)}
			if relay != nil {
				relay.compress = result.Compress
				relay.tuning = tuning
			} else {
				directTuning = tuning
			}
			if result.PGPrepare && planContext.walLevel(ctx) != "minimal" {
				log.Print("профиль max: PostgreSQL не в режиме заливки (wal_level не minimal) — быстрее после -mode prepare")
			}
			log.Printf("план %s: потоков %d, сжатие %s, предел сети %s, MAXDOP %d, низкий приоритет bcp: %v",
				result.Profile, result.Workers, result.Compress, formatRate(result.NetLimitBytesPerSecond), result.MaxDop, result.LowPriority)
		} else if netLimitOverride.Set || linkBytes > 0 {
			// Без профиля -net-limit тоже действует: МБ/с — как есть, доля — от -link.
			limit := netLimitOverride.BytesPerSecond
			if netLimitOverride.Fraction > 0 {
				if linkBytes == 0 {
					log.Fatal("-net-limit долей канала без -profile требует -link")
				}
				limit = netLimitOverride.Fraction * linkBytes
			}
			if relay != nil {
				relay.tuning.limiter = newRateLimiter(limit)
			} else {
				directTuning.limiter = newRateLimiter(limit)
			}
			log.Printf("предел сети: %s", formatRate(limit))
		}
		var autotuneSettings *autotuneConfig
		if *autotune {
			spec := profiles["balanced"]
			if *profileName != "" {
				spec = profiles[*profileName]
			}
			ceiling := *autotuneMax
			if ceiling <= 0 {
				ceiling = min(max(*workers*2, *workers+2), 64)
			}
			idleBefore := -1.0
			if idle, _, err := sourceLoad(ctx, db, 3); err == nil {
				idleBefore = idle
			} else {
				log.Printf("регулировка: загрузка источника до заливки не прочитана (%v) — считаю свободной половину", err)
			}
			autotuneSettings = &autotuneConfig{minWorkers: 1, maxWorkers: max(ceiling, *workers), interval: time.Duration(max(*autotuneInterval, 5)) * time.Second,
				busyLimit: autotuneBusyLimit(spec, overrides.SourceCPUShare, overrides.SourceCPUSet, idleBefore), growth: 1.05, holdIntervals: 4}
			db.SetMaxOpenConns(autotuneSettings.maxWorkers + 2)
		}
		if lobSlowdown > 0 {
			log.Printf("порядок задач: самые долгие первыми; LOB вне строки в %.1f раза медленнее строк (замер plan)", lobSlowdown)
		} else {
			log.Printf("порядок задач: самые долгие первыми; LOB вне строки в %d раз медленнее строк (без замера plan — оценка)", defaultLOBSlowdown)
		}
		if err := runCopy(ctx, db, pg, tables, copyOpts{workers: *workers, splitRows: *splitRows, splitMB: *splitMB,
			yearOffset: *yearOffset, truncate: *truncate, unloggedSplit: *unloggedSplit, phase: *phase, fanin: *fanin, perTable: *perTable,
			shardK: shardK, shardN: shardN, failStreak: *failStreak, autotune: autotuneSettings, lobSlowdown: lobSlowdown}); err != nil {
			log.Fatal(err)
		}
	case "cdc-enable":
		if err := cdcEnable(ctx, db, tables, *rounds, *lockTimeout); err != nil {
			log.Fatal(err)
		}
	case "cdc-disable":
		if err := cdcDisable(ctx, db); err != nil {
			log.Fatal(err)
		}
	case "delta":
		for {
			if err := runDelta(ctx, db, pg, tables, *workers, *yearOffset); err != nil {
				if *loop == 0 {
					log.Fatal(err)
				}
				log.Print(err)
			}
			if *loop == 0 {
				break
			}
			time.Sleep(time.Duration(*loop) * time.Second)
		}
	case "verify-counts":
		var pairs []countPair
		inPairs := map[string]bool{}
		for _, table := range tables {
			pairs = append(pairs, countPair{pgName: table.Name, msName: table.MsName, service: isServiceTable(table.Name)})
			inPairs[table.Name] = true
		}
		if *serviceTables {
			servicePairs, onlyPg, onlyMs := serviceCountPairs(pgCols, msCols)
			for _, pair := range servicePairs {
				if !inPairs[pair.pgName] {
					pairs = append(pairs, pair)
				}
			}
			log.Printf("служебных таблиц в обеих базах: %d", len(servicePairs))
			if len(onlyPg) > 0 {
				log.Printf("служебные только в PG (свои у платформы, не расхождение): %s", strings.Join(onlyPg, ", "))
			}
			if len(onlyMs) > 0 {
				log.Printf("служебные только в MS SQL (не расхождение, но проверь, что они не нужны платформе): %s", strings.Join(onlyMs, ", "))
			}
		}
		if err := verifyCounts(ctx, db, pg, pairs, *workers); err != nil {
			log.Fatal(err)
		}
	case "verify-binarydata":
		if err := verifyBinaryData(ctx, db, pg, pgCols, msCols, tables, *sampleSize, *workers, time.Duration(*sampleTimeout)*time.Second); err != nil {
			log.Fatal(err)
		}
	default:
		log.Fatalf("неизвестный режим %q", *mode)
	}
}

// setupBcp выбирает, чем читать строки таблиц (copy, plan и serve), и готовит вход для bcp. Остальные
// режимы (verify, delta, cdc) читают драйвером всегда. note — почему auto ушел на драйвер.
func setupBcp(msDSN, mode string) (note string, err error) {
	if mode != "copy" && mode != "serve" && mode != "plan" {
		readerKind = "driver"
		return "", nil
	}
	if relay != nil {
		return "строки читает читатель у источника (-relay)", nil
	}
	probe := func() (string, int, error) {
		path, err := exec.LookPath(bcpPath)
		if err != nil {
			return "", 0, err
		}
		major, err := bcpMajorVersion(path)
		return path, major, err
	}
	choice, err := chooseReader(readerKind, copyBinary, msDSN, probe)
	if err != nil {
		return "", err
	}
	readerKind, bcpLogin = choice.kind, choice.login
	if choice.kind == "bcp" {
		bcpPath = choice.path
		log.Printf("чтение через bcp: %s (версия %d)", bcpPath, choice.major)
		return fmt.Sprintf("bcp %d", choice.major), nil
	} else if choice.note != "" {
		log.Print(choice.note)
	}
	return choice.note, nil
}

// setupTempDir — для чтения через bcp: временный каталог есть (или создан) и пишется. Драйверу
// и читателю за -relay каталог не нужен — их не проверяем, чтобы не ломать прежние запуски.
func setupTempDir(requested string) error {
	if readerKind != "bcp" {
		return nil
	}
	directory, err := prepareTempDir(requested)
	if err != nil {
		return err
	}
	bcpTempDir = directory
	log.Printf("временный каталог для bcp: %s", directory)
	return nil
}

// readerChoice — итог выбора способа чтения.
type readerChoice struct {
	kind  string // driver | bcp
	path  string
	major int
	login *bcpConn
	note  string // почему auto ушел на драйвер
}

// chooseReader: driver — драйвер; bcp — bcp, а без него ошибка; auto — bcp, если он запускается
// (bcp -v) и подходит к задаче, иначе драйвер с пояснением.
func chooseReader(requested string, binaryFormat bool, msDSN string, probe func() (string, int, error)) (readerChoice, error) {
	switch requested {
	case "driver":
		return readerChoice{kind: "driver"}, nil
	case "bcp", "auto":
	default:
		return readerChoice{}, fmt.Errorf("-reader: auto, bcp или driver, получено %q", requested)
	}
	forced := requested == "bcp"
	fallback := func(reason string) (readerChoice, error) {
		if forced {
			return readerChoice{}, fmt.Errorf("-reader bcp: %s", reason)
		}
		return readerChoice{kind: "driver", note: reason + ", чтение драйвером"}, nil
	}
	if !binaryFormat {
		return fallback("bcp работает только с -format binary")
	}
	path, major, err := probe()
	if err != nil {
		return fallback(fmt.Sprintf("bcp не найден (%v)", err))
	}
	login, err := parseBcpDSN(msDSN, major)
	if err != nil {
		return fallback(err.Error())
	}
	return readerChoice{kind: "bcp", path: path, major: major, login: login}, nil
}
