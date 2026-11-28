package main

import (
	"encoding/json"
	"fmt"
	"io"
	"math"
	"os"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"
)

// Автоматический план заливки (-mode plan, -profile). План собирается из описи (ядра и загрузка
// источника, ядра и память хоста утилиты, настройки PostgreSQL, объем таблиц, есть ли bcp
// и читатель у источника) и пробного замера только на чтение. Расчет — чистая функция
// computePlan: одни и те же входы дают одни и те же параметры, их можно сохранить (-plan-json)
// и отдать заливке (-plan-file), не повторяя замер.

// profileSpec — профиль агрессивности.
type profileSpec struct {
	Name             string
	Purpose          string
	SourceCPUShare   float64 // доля свободного ЦП источника, которую может занять заливка; 0 — без предела
	NetShare         float64 // доля канала; 0 — весь канал
	UtilityCoreShare float64 // доля ядер хоста утилиты
	PGCoreShare      float64 // доля ядер хоста PostgreSQL (один поток COPY — один процесс PG)
	MaxDop           int     // OPTION (MAXDOP n) в запросах чтения; 0 — без подсказки
	LowPriority      bool    // bcp и читатель — с низким приоритетом (BelowNormal / nice 10)
	ProbeMaxThreads  int     // замер: не больше стольких потоков
	ProbeStopBusy    float64 // замер не идет на следующую ступень, если ЦП VM источника занят больше, %
	PGPrepare        bool    // советовать режим prepare (wal_level=minimal, без fsync)
	FallbackWorkers  int     // потоков, если замера нет
}

var profileOrder = []string{"gentle", "balanced", "max"}

var profiles = map[string]profileSpec{
	"gentle": {Name: "gentle", Purpose: "рабочее время, бой рядом", SourceCPUShare: 0.25, NetShare: 0.40,
		UtilityCoreShare: 0.5, PGCoreShare: 0.5, MaxDop: 1, LowPriority: true, ProbeMaxThreads: 2, ProbeStopBusy: 50,
		FallbackWorkers: 2},
	"balanced": {Name: "balanced", Purpose: "вечер, нагрузка на источнике малая", SourceCPUShare: 0.50, NetShare: 0.70,
		UtilityCoreShare: 0.75, PGCoreShare: 0.75, ProbeMaxThreads: 4, ProbeStopBusy: 60, FallbackWorkers: 4},
	"max": {Name: "max", Purpose: "окно переезда: источник и канал только наши", UtilityCoreShare: 1, PGCoreShare: 1,
		ProbeMaxThreads: 8, ProbeStopBusy: 90, PGPrepare: true, FallbackWorkers: 16},
}

// ---------- входы расчета (опись и замер; сохраняются в -plan-json) ----------

type sourceInfo struct {
	Cores           int          `json:"cores"`
	MemoryMB        int64        `json:"memoryMB"`
	IdlePercent     float64      `json:"idlePercent"` // свободно ЦП VM за ~10 мин; -1 — неизвестно
	SQLPercent      float64      `json:"sqlPercent"`  // из него SQL Server; -1 — неизвестно
	OtherDatabases  []dbActivity `json:"otherDatabases,omitempty"`
	SameDBSessions  int          `json:"sameDbSessions"` // чужие сеансы в базе-источнике
	OtherUserDBs    int          `json:"otherUserDbs"`   // других пользовательских баз на сервере
	InventoryErrors []string     `json:"inventoryErrors,omitempty"`
}

type dbActivity struct {
	Name     string `json:"name"`
	Sessions int    `json:"sessions"`
	Running  int    `json:"running"`
}

type hostInfo struct {
	Cores       int     `json:"cores"`
	MemoryMB    int64   `json:"memoryMB"`
	AvailableMB int64   `json:"availableMB"`
	LoadAverage float64 `json:"loadAverage"` // -1 — неизвестно
}

type pgInfo struct {
	Local                bool   `json:"local"` // PostgreSQL на хосте утилиты (сокет или localhost)
	MaxConnections       int    `json:"maxConnections"`
	UsedConnections      int    `json:"usedConnections"`
	SharedBuffersMB      int64  `json:"sharedBuffersMB"`
	MaintenanceWorkMemMB int64  `json:"maintenanceWorkMemMB"`
	MaxWalSizeMB         int64  `json:"maxWalSizeMB"`
	WalLevel             string `json:"walLevel"`
	Cores                int    `json:"cores"`    // 0 — неизвестно (PG на другом хосте)
	MemoryMB             int64  `json:"memoryMB"` // 0 — неизвестно
}

type tableBrief struct {
	Name   string `json:"name"`
	Rows   int64  `json:"rows"`
	SizeMB int64  `json:"sizeMB"`
}

type tablesInfo struct {
	Count     int          `json:"count"`
	Rows      int64        `json:"rows"`
	SizeMB    int64        `json:"sizeMB"`
	Largest   []tableBrief `json:"largest"`
	LOBTables int          `json:"lobTables,omitempty"` // таблиц с LOB-колонками
	LOBSizeMB int64        `json:"lobSizeMB,omitempty"` // их объем
}

type probeStep struct {
	Threads            int          `json:"threads"`
	Seconds            float64      `json:"seconds"`
	RowsPerSecond      float64      `json:"rowsPerSecond"`
	RawBytesPerSecond  float64      `json:"rawBytesPerSecond"`   // двоичный COPY
	WireBytesPerSecond float64      `json:"wireBytesPerSecond"`  // по сети: поток bcp, COPY драйвера или сжатый канал
	UtilityCores       float64      `json:"utilityCores"`        // ЦП утилиты с дочерними bcp, ядер
	SourceSQLCores     float64      `json:"sourceSqlCores"`      // ЦП SQL Server за ступень, ядер; -1 — неизвестно
	SourceBusyBefore   float64      `json:"sourceBusyBefore"`    // ЦП VM источника перед ступенью, %; -1 — неизвестно
	PerReader          []readerRate `json:"perReader,omitempty"` // несколько читателей: поток каждого
	Repeated           bool         `json:"repeated,omitempty"`  // первая попытка дала меньше предыдущей ступени — ступень повторена, взята лучшая
	FirstRowsPerSecond float64      `json:"firstRowsPerSecond,omitempty"`
	RetryRowsPerSecond float64      `json:"retryRowsPerSecond,omitempty"`
}

// readerRate — поток одного читателя за ступень замера.
type readerRate struct {
	Address            string  `json:"address"`
	RawBytesPerSecond  float64 `json:"rawBytesPerSecond"`
	WireBytesPerSecond float64 `json:"wireBytesPerSecond"`
}

type probeResult struct {
	Table            string      `json:"table"`
	Steps            []probeStep `json:"steps"`
	ThroughRelay     bool        `json:"throughRelay"`
	RelayCompress    string      `json:"relayCompress,omitempty"`
	CompressionRatio float64     `json:"compressionRatio"` // zstd fastest на выборке (или фактическое в канале); 0 — неизвестно
	StoppedReason    string      `json:"stoppedReason,omitempty"`
	Skipped          string      `json:"skipped,omitempty"`
	TableHasLOB      bool        `json:"tableHasLob,omitempty"` // замер шел по LOB-таблице (других с ключом нет): канал по нему не определяется
	LOB              *lobProbe   `json:"lob,omitempty"`         // отдельный замер чтения самой большой LOB-таблицы
}

// lobProbe — чтение самой большой таблицы с LOB одним потоком: для оценки времени, канал по нему не определяется.
type lobProbe struct {
	Table              string  `json:"table"`
	Threads            int     `json:"threads"`
	Seconds            float64 `json:"seconds"`
	RowsPerSecond      float64 `json:"rowsPerSecond"`
	RawBytesPerSecond  float64 `json:"rawBytesPerSecond"`
	WireBytesPerSecond float64 `json:"wireBytesPerSecond"`
	Skipped            string  `json:"skipped,omitempty"`
}

type planInputs struct {
	CreatedAt          time.Time         `json:"createdAt"`
	ProbeProfile       string            `json:"probeProfile"`
	Source             sourceInfo        `json:"source"`
	Utility            hostInfo          `json:"utility"`
	PG                 pgInfo            `json:"pg"`
	Tables             tablesInfo        `json:"tables"`
	Reader             string            `json:"reader"` // bcp | driver
	ReaderNote         string            `json:"readerNote,omitempty"`
	RelayAddress       string            `json:"relayAddress,omitempty"`
	RelayError         string            `json:"relayError,omitempty"` // все читатели недоступны
	RelayReaders       int               `json:"relayReaders,omitempty"`
	RelayProblems      map[string]string `json:"relayProblems,omitempty"` // недоступна часть читателей: адрес — ошибка
	LinkBytesPerSecond float64           `json:"linkBytesPerSecond"`      // -link; 0 — не задан
	Probe              probeResult       `json:"probe"`
}

// planOverrides — явные флаги: важнее профиля.
type planOverrides struct {
	Workers         int // 0 — по расчету
	Compress        string
	SourceCPUShare  float64
	SourceCPUSet    bool
	NetLimit        netLimitSpec
	SplitMB         int64
	SplitRows       int64
	ReadersPerTable int
}

// ---------- результат ----------

type planLine struct {
	Name   string `json:"name"`
	Value  string `json:"value"`
	Reason string `json:"reason"`
}

type planResult struct {
	Profile                string     `json:"profile"`
	Workers                int        `json:"workers"`
	Compress               string     `json:"compress"` // none, если сжатия нет или нет -relay
	SplitMB                int64      `json:"splitMB"`
	SplitRows              int64      `json:"splitRows"`
	ReadersPerTable        int        `json:"readersPerTable"`
	NetLimitBytesPerSecond float64    `json:"netLimitBytesPerSecond"` // 0 — без предела
	MaxDop                 int        `json:"maxDop"`
	LowPriority            bool       `json:"lowPriority"`
	PGPrepare              bool       `json:"pgPrepare"`
	IndexWorkers           int        `json:"indexWorkers"`
	MaintenanceWorkMemMB   int64      `json:"maintenanceWorkMemMB"`
	Bottleneck             string     `json:"bottleneck"`
	Lines                  []planLine `json:"lines"`
	Warnings               []string   `json:"warnings"`
}

// Оценки, которые замер не дает (замеры стенда 16–17.11).
const (
	pgCoreSecondsPerRow          = 1.1e-6 // процесс PG пишет ~0,9 млн строк/с на ядро
	relayReaderCoresPerStream    = 1.0    // читатель у источника на поток: bcp + кодирование + zstd ≈ ядро
	relayClientCoreSecondsPerRow = 0.8e-6 // заливка за читателем: распаковка и передача в PG (CT106: 114 с на 143 млн строк)
	defaultSQLCoresPerThread     = 0.15   // ЦП SQL Server на поток чтения, если замер его не дал
	growthThreshold              = 1.15   // ступень с ростом меньше 15 % — рост кончился
	linkPayloadShare             = 0.94   // полезная доля канала Ethernet (TCP/IP поверх кадров)
)

// standardLinksBits — ширины каналов, к которым примеряется полка замера.
var standardLinksBits = []float64{100e6, 1e9, 2.5e9, 10e9, 25e9}

// ---------- разбор величин ----------

var quantityPattern = regexp.MustCompile(`^\s*([0-9]+(?:[.,][0-9]+)?)\s*([a-zA-Zа-яА-Я/%]*)\s*$`)

// parseLink — ширина канала: 1gbit, 10gbit, 100mbit, 2.5gbit, 125MB/s. Битовые единицы — номинал,
// в расчет идет полезная доля (~94 %); MB/s и GB/s — байты, как есть.
func parseLink(text string) (float64, error) {
	match := quantityPattern.FindStringSubmatch(strings.ToLower(text))
	if match == nil {
		return 0, fmt.Errorf("-link: ожидается вида 1gbit, 10gbit, 100mbit, 125MB/s — получено %q", text)
	}
	number, _ := strconv.ParseFloat(strings.Replace(match[1], ",", ".", 1), 64)
	switch match[2] {
	case "gbit", "gbit/s", "gbps", "g":
		return number * 1e9 / 8 * linkPayloadShare, nil
	case "mbit", "mbit/s", "mbps", "m":
		return number * 1e6 / 8 * linkPayloadShare, nil
	case "mb/s", "mb":
		return number * (1 << 20), nil
	case "gb/s", "gb":
		return number * (1 << 30), nil
	}
	return 0, fmt.Errorf("-link: неизвестная единица %q (gbit, mbit, MB/s, GB/s)", match[2])
}

// netLimitSpec — предел сети: доля канала или байт/с.
type netLimitSpec struct {
	Set            bool
	Fraction       float64
	BytesPerSecond float64
}

// parseNetLimit — 40% | 0.4 (доля канала) | 50 | 50MB/s (МБ/с) | 400mbit | none.
func parseNetLimit(text string) (netLimitSpec, error) {
	lowered := strings.ToLower(strings.TrimSpace(text))
	if lowered == "none" || lowered == "0" || lowered == "off" {
		return netLimitSpec{Set: true}, nil
	}
	match := quantityPattern.FindStringSubmatch(lowered)
	if match == nil {
		return netLimitSpec{}, fmt.Errorf("-net-limit: ожидается 40%%, 0.4, 50 (МБ/с), 50MB/s, 400mbit или none — получено %q", text)
	}
	number, _ := strconv.ParseFloat(strings.Replace(match[1], ",", ".", 1), 64)
	switch match[2] {
	case "%":
		return netLimitSpec{Set: true, Fraction: number / 100}, nil
	case "":
		if number < 1 {
			return netLimitSpec{Set: true, Fraction: number}, nil
		}
		return netLimitSpec{Set: true, BytesPerSecond: number * (1 << 20)}, nil
	case "mb/s", "mb":
		return netLimitSpec{Set: true, BytesPerSecond: number * (1 << 20)}, nil
	case "mbit", "mbit/s", "mbps":
		return netLimitSpec{Set: true, BytesPerSecond: number * 1e6 / 8}, nil
	case "gbit", "gbit/s", "gbps":
		return netLimitSpec{Set: true, BytesPerSecond: number * 1e9 / 8}, nil
	}
	return netLimitSpec{}, fmt.Errorf("-net-limit: неизвестная единица %q", match[2])
}

// parseShare — доля: 25% | 0.25 | 25 | none (0).
func parseShare(flagName, text string) (float64, error) {
	lowered := strings.ToLower(strings.TrimSpace(text))
	if lowered == "none" || lowered == "off" || lowered == "0" {
		return 0, nil
	}
	number, err := strconv.ParseFloat(strings.Replace(strings.TrimSuffix(lowered, "%"), ",", ".", 1), 64)
	if err != nil || number < 0 {
		return 0, fmt.Errorf("%s: ожидается доля вида 25%% или 0.25 (none — без предела), получено %q", flagName, text)
	}
	if strings.HasSuffix(lowered, "%") || number > 1 {
		number /= 100
	}
	if number > 1 {
		number = 1
	}
	return number, nil
}

// ---------- расчет ----------

// saturationOf — где кончился рост: число потоков последней ступени с заметным ростом.
// Ступень без роста больше чем на 15 % к лучшей из предыдущих — неудача. Одна неудача посреди лесенки — не конец
// роста: если следующая ступень снова растет, неудача считается шумом (стенд 28.11: 1 поток 168 МБ/с, 2 — 132,
// 4 — 210, 8 — 416; прежнее правило «первая же неудача» давало -workers 1 всем профилям). Рост кончился, если после
// последней ступени с ростом идут две неудачи подряд — или неудача на последней ступени лесенки: дальше мерить
// нечего. Ступень, давшая меньше предыдущей, замер повторяет (Repeated) и берет лучшую попытку, поэтому
// неудача-провал на последней ступени подтверждена двумя замерами.
func saturationOf(steps []probeStep) (threads int, plateau probeStep, saturated bool) {
	if len(steps) == 0 {
		return 0, probeStep{}, false
	}
	ordered := append([]probeStep(nil), steps...)
	sort.Slice(ordered, func(left, right int) bool { return ordered[left].Threads < ordered[right].Threads })
	best := ordered[0] // последняя ступень с заметным ростом
	failures := 0
	plateau = ordered[0]
	for index := 1; index < len(ordered); index++ {
		current := ordered[index]
		if current.RowsPerSecond >= best.RowsPerSecond*growthThreshold {
			best, failures, plateau = current, 0, current
			continue
		}
		failures++
		if current.RowsPerSecond > plateau.RowsPerSecond {
			plateau = current
		}
		if failures >= 2 {
			return best.Threads, plateau, true
		}
	}
	if failures > 0 {
		return best.Threads, plateau, true
	}
	return best.Threads, plateau, false
}

// matchStandardLink — стандартный канал, в полку которого похоже уперся замер (0 — не похоже).
// Верхний допуск широкий: замер считает поток bcp или COPY, а он на 5–10 % больше TDS в сети
// (numeric в bcp — 19 байт, в TDS — 5–17; на стенде 1 Гбит/с поток bcp давал 121 МБ/с).
func matchStandardLink(bytesPerSecond float64) float64 {
	for _, bits := range standardLinksBits {
		payload := bits / 8 * linkPayloadShare
		if bytesPerSecond >= 0.85*payload && bytesPerSecond <= 1.15*payload {
			return payload
		}
	}
	return 0
}

// smallestLinkAtLeast — наименьший стандартный канал не уже наблюдаемого потока.
func smallestLinkAtLeast(bytesPerSecond float64) float64 {
	for _, bits := range standardLinksBits {
		if payload := bits / 8 * linkPayloadShare; payload >= bytesPerSecond {
			return payload
		}
	}
	return bytesPerSecond
}

func singleStep(steps []probeStep) (probeStep, bool) {
	for _, step := range steps {
		if step.Threads == 1 && step.RowsPerSecond > 0 {
			return step, true
		}
	}
	return probeStep{}, false
}

// sqlCoresPerThread — ЦП SQL Server на поток по ступеням замера (среднее); ok=false — замер не дал.
func sqlCoresPerThread(steps []probeStep) (float64, bool) {
	var sum float64
	var count int
	for _, step := range steps {
		if step.SourceSQLCores > 0 && step.Threads > 0 {
			sum += step.SourceSQLCores / float64(step.Threads)
			count++
		}
	}
	if count == 0 {
		return 0, false
	}
	return sum / float64(count), true
}

type workerCap struct {
	name    string
	workers int
	reason  string
}

// computePlan — параметры заливки для профиля по описи и замеру; явные флаги важнее профиля.
func computePlan(inputs planInputs, spec profileSpec, overrides planOverrides, relayEnabled bool) planResult {
	result := planResult{Profile: spec.Name, MaxDop: spec.MaxDop, LowPriority: spec.LowPriority}
	addLine := func(name, value, reason string) {
		result.Lines = append(result.Lines, planLine{Name: name, Value: value, Reason: reason})
	}
	warn := func(format string, arguments ...any) {
		result.Warnings = append(result.Warnings, fmt.Sprintf(format, arguments...))
	}
	steps := inputs.Probe.Steps
	single, haveSingle := singleStep(steps)
	saturationThreads, plateau, saturated := saturationOf(steps)
	// Замер по LOB-таблице (других с ключом нет) мерит диск источника, а не канал: ширину по нему не выводим.
	linkFromProbe := !inputs.Probe.TableHasLOB

	// Канал: -link, иначе полка замера, похожая на стандартный канал, иначе «не меньше наблюдаемого».
	linkBytes, linkReason := inputs.LinkBytesPerSecond, "задан -link"
	bottleneck := ""
	if saturated {
		switch {
		case inputs.Utility.Cores > 0 && plateau.UtilityCores >= 0.85*float64(inputs.Utility.Cores):
			bottleneck = "ЦП утилиты"
		case inputs.Source.Cores > 0 && plateau.SourceSQLCores >= 0.85*float64(inputs.Source.Cores):
			bottleneck = "ЦП источника"
		case linkBytes > 0 && plateau.WireBytesPerSecond >= 0.85*linkBytes:
			bottleneck = "сеть"
		case linkBytes == 0 && linkFromProbe && matchStandardLink(plateau.WireBytesPerSecond) > 0:
			bottleneck = "сеть"
			linkBytes = matchStandardLink(plateau.WireBytesPerSecond)
			linkReason = fmt.Sprintf("полка замера %s ≈ канал %s", formatRate(plateau.WireBytesPerSecond), formatLink(linkBytes))
		default:
			bottleneck = "источник (диск или канал), точнее не видно"
		}
	}
	if linkBytes == 0 && len(steps) > 0 && linkFromProbe {
		var observed float64
		for _, step := range steps {
			observed = math.Max(observed, step.WireBytesPerSecond)
		}
		linkBytes = smallestLinkAtLeast(observed)
		linkReason = fmt.Sprintf("оценка снизу: замер дал %s, канал не уже %s — точнее задай -link", formatRate(observed), formatLink(linkBytes))
	}
	if inputs.LinkBytesPerSecond > 0 && saturated && bottleneck != "сеть" && !probeCompressedOf(inputs.Probe) && plateau.WireBytesPerSecond < 0.6*inputs.LinkBytesPerSecond &&
		bottleneck != "ЦП утилиты" && bottleneck != "ЦП источника" {
		warn("канал занят или уже, чем -link: полка %s при -link %s", formatRate(plateau.WireBytesPerSecond), formatLink(inputs.LinkBytesPerSecond))
	}
	result.Bottleneck = bottleneck
	if result.Bottleneck == "" {
		if len(steps) == 0 {
			result.Bottleneck = "неизвестно (нет замера)"
		} else {
			result.Bottleneck = fmt.Sprintf("не достигнут: рост до %d потоков", saturationThreads)
		}
	}

	// Предел сети.
	netLimit, netReason := 0.0, "без предела (профиль)"
	netSpec := overrides.NetLimit
	if !netSpec.Set && spec.NetShare > 0 {
		netSpec = netLimitSpec{Set: true, Fraction: spec.NetShare}
		netReason = fmt.Sprintf("%.0f %% канала (профиль)", spec.NetShare*100)
	} else if overrides.NetLimit.Set {
		netReason = "задан -net-limit"
	}
	if netSpec.BytesPerSecond > 0 {
		netLimit = netSpec.BytesPerSecond
	} else if netSpec.Fraction > 0 {
		if linkBytes > 0 {
			netLimit = netSpec.Fraction * linkBytes
			netReason += fmt.Sprintf(" от %s (%s)", formatLink(linkBytes), linkReason)
		} else {
			netReason = "доля канала задана, но ширина неизвестна (нет замера и -link) — без предела"
			warn("предел сети не применен: ширина канала неизвестна — задай -link")
		}
	}

	// Сжатие — только через читатель у источника (-relay).
	ratio := inputs.Probe.CompressionRatio
	compress := "none"
	probeCompressed := probeCompressedOf(inputs.Probe)
	// Сожмем ли поток: только через читатель, если сжатие не выключено явно и данные сжимаются.
	compressLikely := relayEnabled && overrides.Compress != "none" &&
		(overrides.Compress != "" || probeCompressed || ratio >= 1.5)
	rawPerThread, wirePerThread := 0.0, 0.0
	if haveSingle {
		rawPerThread = single.RawBytesPerSecond
		wirePerThread = single.WireBytesPerSecond
		switch {
		case compressLikely && !probeCompressed && ratio > 0:
			wirePerThread = rawPerThread / ratio
		case !compressLikely && probeCompressed:
			wirePerThread = rawPerThread
		}
	}
	// Замер шел без сжатия и уперся в сеть, а заливка пойдет со сжатием — эта полка ее не держит.
	liftedBySaturation := saturated && bottleneck == "сеть" && compressLikely && !probeCompressed

	// Пределы по потокам.
	var caps []workerCap
	if liftedBySaturation {
		addLine("замер", fmt.Sprintf("полка на %d потоках", saturationThreads),
			fmt.Sprintf("упор в сеть без сжатия; со сжатием ×%.1f полка выше — потоки по остальным пределам", ratio))
	} else if saturated {
		capReason := fmt.Sprintf("замер: рост кончился на %d потоках (упор: %s)", saturationThreads, bottleneck)
		caps = append(caps, workerCap{"замер", saturationThreads, capReason})
	} else if len(steps) > 0 {
		addLine("замер", fmt.Sprintf("до %d потоков", saturationThreads), "рост не кончился — выше не мерили (предел профиля)")
	}
	if haveSingle && inputs.Utility.Cores > 0 {
		perThread := single.UtilityCores
		pgNote := ""
		if relayEnabled && !inputs.Probe.ThroughRelay {
			// Замер шел напрямую (bcp здесь), а заливка пойдет через читатель: bcp и кодирование — у источника.
			perThread = single.RowsPerSecond * relayClientCoreSecondsPerRow
			pgNote = ", оценка для -relay"
		}
		if inputs.PG.Local {
			perThread += single.RowsPerSecond * pgCoreSecondsPerRow
			pgNote = " + процесс PG на том же хосте"
		}
		if perThread > 0 {
			budget := float64(inputs.Utility.Cores) * spec.UtilityCoreShare
			count := int(budget / perThread)
			caps = append(caps, workerCap{"ядра утилиты", count, fmt.Sprintf("%d ядер × %.0f %% / %.2f ядра на поток (утилита и bcp%s)",
				inputs.Utility.Cores, spec.UtilityCoreShare*100, perThread, pgNote)})
		}
	}
	sourceShare := spec.SourceCPUShare
	if overrides.SourceCPUSet {
		sourceShare = overrides.SourceCPUShare
	}
	if sourceShare > 0 && inputs.Source.Cores > 0 {
		idle := inputs.Source.IdlePercent
		idleNote := fmt.Sprintf("свободно %.0f %%", idle)
		if idle < 0 {
			idle = 50
			idleNote = "загрузка неизвестна, считаю свободной половину"
		}
		perThread, measured := sqlCoresPerThread(steps)
		perNote := "по замеру"
		if !measured {
			perThread, perNote = defaultSQLCoresPerThread, "оценка"
		}
		switch {
		case relayEnabled && inputs.RelayReaders > 1:
			// Несколько читателей — помощники рядом с источником, а не на нем: их ЦП не в счет источника.
			perNote += "; читатели-помощники вне источника — их ЦП не в счет (читатель на самом источнике — задай -source-cpu-limit с запасом)"
		case relayEnabled:
			perThread += relayReaderCoresPerStream
			perNote += " + читатель у источника ≈1 ядро"
		}
		budget := float64(inputs.Source.Cores) * idle / 100 * sourceShare
		count := int(budget / perThread)
		caps = append(caps, workerCap{"ЦП источника", count, fmt.Sprintf("%d ядер, %s, предел %.0f %% свободного = %.1f ядра / %.2f на поток (%s)",
			inputs.Source.Cores, idleNote, sourceShare*100, budget, perThread, perNote)})
	}
	if netLimit > 0 && wirePerThread > 0 {
		perThread := wirePerThread
		count := int(math.Ceil(netLimit / perThread))
		caps = append(caps, workerCap{"сеть", count, fmt.Sprintf("предел %s / %s на поток (дальше держит ограничитель)",
			formatRate(netLimit), formatRate(perThread))})
	}
	if inputs.PG.MaxConnections > 0 {
		free := inputs.PG.MaxConnections - inputs.PG.UsedConnections - 5
		caps = append(caps, workerCap{"соединения PG", free - 2, fmt.Sprintf("max_connections %d, занято %d, запас 5",
			inputs.PG.MaxConnections, inputs.PG.UsedConnections)})
	}
	if inputs.PG.Cores > 0 && spec.PGCoreShare < 1 {
		count := int(float64(inputs.PG.Cores) * spec.PGCoreShare)
		caps = append(caps, workerCap{"ядра PG", count, fmt.Sprintf("%d ядер × %.0f %% (профиль)", inputs.PG.Cores, spec.PGCoreShare*100)})
	}

	workers, workersReason := 0, ""
	for _, limit := range caps {
		if limit.workers < 1 {
			limit.workers = 1
		}
		if workers == 0 || limit.workers < workers {
			workers, workersReason = limit.workers, limit.name
		}
	}
	if workers == 0 {
		workers, workersReason = spec.FallbackWorkers, "нет замера — значение профиля по умолчанию"
	}
	if workers > 64 {
		workers = 64
	}
	var capTexts []string
	for _, limit := range caps {
		capTexts = append(capTexts, fmt.Sprintf("%s %d", limit.name, max(limit.workers, 1)))
	}
	if overrides.Workers > 0 {
		workers, workersReason = overrides.Workers, "задан -workers"
	}
	result.Workers = workers
	reasonText := workersReason
	if len(capTexts) > 0 {
		reasonText = fmt.Sprintf("min(%s) → %s", strings.Join(capTexts, "; "), workersReason)
		if overrides.Workers > 0 {
			reasonText = fmt.Sprintf("задан -workers (расчет: min(%s))", strings.Join(capTexts, "; "))
		}
	}
	addLine("-workers", strconv.Itoa(workers), reasonText)
	for _, limit := range caps {
		addLine("  "+limit.name, strconv.Itoa(max(limit.workers, 1)), limit.reason)
	}

	// Сжатие: только если упор в сеть (или в ее предел) и данные сжимаются.
	demand := float64(workers) * rawPerThread
	networkBound := bottleneck == "сеть" || (netLimit > 0 && demand > netLimit) || (linkBytes > 0 && demand > 0.8*linkBytes)
	switch {
	case overrides.Compress != "":
		compress = overrides.Compress
		addLine("-compress", compress, "задан -compress")
	case !relayEnabled:
		compress = "none"
		reason := "нет -relay: сжатие только через читатель у источника"
		if networkBound && ratio >= 1.5 && spec.Name != "gentle" {
			warn("упор в сеть: читатель у источника (-mode serve) и -relay сняли бы его — сжатие на выборке ×%.1f", ratio)
		}
		addLine("-compress", "—", reason)
	case compressLikely && networkBound:
		compress = "fastest"
		ratioText := "коэффициент неизвестен"
		if ratio > 0 {
			ratioText = fmt.Sprintf("×%.1f на выборке", ratio)
		}
		addLine("-compress", compress, fmt.Sprintf("упор в сеть (%s при спросе %s), сжатие %s; уровень fastest — ЦП читателя у источника и так предел потока",
			formatRate(math.Max(netLimit, linkBytes)), formatRate(demand), ratioText))
	default:
		compress = "none"
		addLine("-compress", compress, fmt.Sprintf("сеть не предел (спрос %s), сжатие ×%.1f не окупает ЦП читателя", formatRate(demand), ratio))
	}
	result.Compress = compress

	result.NetLimitBytesPerSecond = netLimit
	if netLimit > 0 {
		addLine("-net-limit", formatRate(netLimit), netReason)
	} else {
		addLine("-net-limit", "нет", netReason)
	}
	if inputs.Probe.TableHasLOB {
		warn("замер шел по таблице с LOB (%s) — других с ключом нет: ширина канала по нему не определяется, задай -link", inputs.Probe.Table)
	}
	if lobLine, lobReason := lobPlanLine(inputs); lobLine != "" {
		addLine("LOB", lobLine, lobReason)
	}
	if estimate, reason := estimateDuration(inputs, workers, netLimit, compress != "none", ratio); estimate != "" {
		addLine("оценка времени", estimate, reason)
	}

	// Части таблиц — пропорционально объему: около четырех частей на поток по всей базе.
	splitMB := clampInt64(roundDown(inputs.Tables.SizeMB/int64(workers*4), 256), 512, 8192)
	splitRows := clampInt64(roundDown(inputs.Tables.Rows/int64(workers*4), 1_000_000), 5_000_000, 50_000_000)
	splitReason := fmt.Sprintf("≈ объем базы %s / (%d потоков × 4); крупные таблицы первыми", formatMB(inputs.Tables.SizeMB), workers)
	if inputs.Tables.SizeMB == 0 {
		splitMB, splitRows, splitReason = 2048, 20_000_000, "объем неизвестен — по умолчанию"
	}
	if overrides.SplitMB > 0 {
		splitMB, splitReason = overrides.SplitMB, "задан -split-mb"
	}
	if overrides.SplitRows > 0 {
		splitRows = overrides.SplitRows
	}
	result.SplitMB, result.SplitRows = splitMB, splitRows
	addLine("-split-mb / -split-rows", fmt.Sprintf("%d / %d", splitMB, splitRows), splitReason)
	result.ReadersPerTable = min(8, workers)
	if overrides.ReadersPerTable > 0 {
		result.ReadersPerTable = overrides.ReadersPerTable
	}
	addLine("-readers-per-table", strconv.Itoa(result.ReadersPerTable), "один процесс PG пишет ~0,9 млн строк/с — больше 8 читателей на таблицу не нужно")

	if spec.MaxDop > 0 {
		addLine("MAXDOP", strconv.Itoa(spec.MaxDop), "OPTION (MAXDOP 1) в запросах чтения: один SELECT не занимает все ядра источника")
	}
	if spec.LowPriority {
		addLine("приоритет", "низкий", "bcp и читатель — BelowNormal (Windows) / nice 10 (Linux)")
	}

	// PostgreSQL: prepare и индексы.
	result.PGPrepare = spec.PGPrepare
	switch {
	case spec.PGPrepare && inputs.PG.WalLevel == "minimal":
		addLine("PG", "prepare уже", "wal_level=minimal: без журнала, части сходятся в один COPY (fanin)")
	case spec.PGPrepare:
		addLine("PG", "prepare", "окно: -mode prepare (wal_level=minimal, без fsync) до заливки, restore после — база еще не боевая")
	case inputs.PG.WalLevel == "minimal":
		addLine("PG", "как есть (minimal)", "сервер уже в режиме заливки")
	default:
		addLine("PG", "обычный режим", "профиль бережный: настройки сервера не трогаем")
	}
	indexWorkers := 0
	if inputs.PG.Cores > 0 {
		share := 0.5
		if spec.PGCoreShare >= 1 {
			share = 1
		}
		indexWorkers = max(1, int(float64(inputs.PG.Cores)*share))
	}
	if indexWorkers > 0 && inputs.PG.MemoryMB > 0 {
		budget := inputs.PG.MemoryMB - inputs.PG.SharedBuffersMB
		mwm := clampInt64(roundDown(budget/int64(indexWorkers*2), 64), 64, 4096)
		result.IndexWorkers, result.MaintenanceWorkMemMB = indexWorkers, mwm
		addLine("индексы", fmt.Sprintf("-mode ddl -workers %d, maintenance_work_mem %dMB", indexWorkers, mwm),
			fmt.Sprintf("(память %s − shared_buffers %s) / (%d потоков × 2)", formatMB(inputs.PG.MemoryMB), formatMB(inputs.PG.SharedBuffersMB), indexWorkers))
	} else {
		addLine("индексы", "—", "ядра и память PG неизвестны (PG не на этом хосте) — задать вручную")
	}

	// Предупреждения.
	if len(inputs.Source.OtherDatabases) > 0 || inputs.Source.OtherUserDBs > 0 {
		var names []string
		for _, activity := range inputs.Source.OtherDatabases {
			names = append(names, fmt.Sprintf("%s (%d сеансов)", activity.Name, activity.Sessions))
		}
		detail := strings.Join(names, ", ")
		if detail == "" {
			detail = fmt.Sprintf("%d баз", inputs.Source.OtherUserDBs)
		}
		warn("источник общий с другой нагрузкой (%s): полное чтение вытесняет кэш SQL Server — лучше снимок или реплика", detail)
	}
	if inputs.Source.SameDBSessions > 0 {
		warn("в базе-источнике %d чужих сеансов: данные могут меняться во время заливки — нужен снимок, реплика или окно", inputs.Source.SameDBSessions)
	}
	if inputs.Source.IdlePercent >= 0 && inputs.Source.IdlePercent < 40 {
		warn("источник занят: свободно %.0f %% ЦП", inputs.Source.IdlePercent)
	}
	if inputs.Reader == "driver" && inputs.RelayAddress == "" {
		warn("чтение драйвером (%s): bcp на поток примерно вдвое быстрее и вдвое дешевле по ЦП", strings.TrimSpace(inputs.ReaderNote))
	}
	if inputs.RelayError != "" {
		warn("читатель -relay недоступен: %s", inputs.RelayError)
	}
	for _, address := range sortedKeys(inputs.RelayProblems) {
		warn("читатель %s недоступен (части возьмут остальные): %s", address, inputs.RelayProblems[address])
	}
	if inputs.RelayReaders > 1 {
		if perReader := lastPerReader(steps); len(perReader) > 0 {
			var texts []string
			var total float64
			for _, rate := range perReader {
				texts = append(texts, fmt.Sprintf("%s %.1f МБ/с", rate.Address, rate.WireBytesPerSecond/(1<<20)))
				total += rate.WireBytesPerSecond
			}
			addLine("читатели", strconv.Itoa(inputs.RelayReaders), fmt.Sprintf("по сети на последней ступени: %s; всего %s — части раздаются наименее загруженному",
				strings.Join(texts, ", "), fmt.Sprintf("%.1f МБ/с", total/(1<<20))))
		} else {
			addLine("читатели", strconv.Itoa(inputs.RelayReaders), "части раздаются наименее загруженному")
		}
	}
	if inputs.PG.MaxConnections > 0 && workers+2 > inputs.PG.MaxConnections-inputs.PG.UsedConnections {
		warn("max_connections %d: свободных соединений меньше, чем потоков", inputs.PG.MaxConnections)
	}
	if inputs.Probe.Skipped != "" {
		warn("замера нет: %s", inputs.Probe.Skipped)
	}
	if inputs.Probe.StoppedReason != "" {
		warn("замер остановлен: %s", inputs.Probe.StoppedReason)
	}
	if spec.Name == "max" && inputs.ProbeProfile != "" && inputs.ProbeProfile != "max" && !saturated {
		warn("замер шел в профиле %s (до %d потоков): для max рост выше не измерен — потоки по остальным пределам",
			inputs.ProbeProfile, profiles[inputs.ProbeProfile].ProbeMaxThreads)
	}
	if spec.Name == "max" && inputs.PG.Local && bottleneck == "ЦП утилиты" {
		warn("упор в ЦП хоста утилиты и PG: читатель у источника (-relay) перенес бы чтение на хост MS SQL")
	}
	return result
}

// lastPerReader — поток каждого читателя на последней ступени замера, где он есть.
func lastPerReader(steps []probeStep) []readerRate {
	for index := len(steps) - 1; index >= 0; index-- {
		if len(steps[index].PerReader) > 0 {
			return steps[index].PerReader
		}
	}
	return nil
}

func sortedKeys(values map[string]string) []string {
	keys := make([]string, 0, len(values))
	for key := range values {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}

// probeCompressedOf — замер шел через читатель со сжатием: малый поток в сети — не признак занятого канала.
func probeCompressedOf(probe probeResult) bool {
	return probe.ThroughRelay && probe.RelayCompress != "" && probe.RelayCompress != "none"
}

func clampInt64(value, low, high int64) int64 {
	if value < low {
		return low
	}
	if value > high {
		return high
	}
	return value
}

func roundDown(value, step int64) int64 {
	if step <= 0 {
		return value
	}
	return value / step * step
}

// ---------- печать ----------

func formatRate(bytesPerSecond float64) string {
	if bytesPerSecond <= 0 {
		return "без предела"
	}
	return fmt.Sprintf("%.1f МБ/с", bytesPerSecond/(1<<20))
}

func formatLink(bytesPerSecond float64) string {
	bits := bytesPerSecond * 8 / linkPayloadShare
	switch {
	case bits >= 1e9:
		return fmt.Sprintf("%.3g Гбит/с", bits/1e9)
	default:
		return fmt.Sprintf("%.0f Мбит/с", bits/1e6)
	}
}

func formatMB(megabytes int64) string {
	if megabytes >= 10*1024 {
		return fmt.Sprintf("%.0f ГБ", float64(megabytes)/1024)
	}
	return fmt.Sprintf("%d МБ", megabytes)
}

func formatCount(count float64) string {
	switch {
	case count >= 1e6:
		return fmt.Sprintf("%.2f млн", count/1e6)
	case count >= 1e3:
		return fmt.Sprintf("%.0f тыс.", count/1e3)
	default:
		return fmt.Sprintf("%.0f", count)
	}
}

// printInputs — опись и замер.
func printInputs(output io.Writer, inputs planInputs) {
	source := inputs.Source
	fmt.Fprintln(output, "Опись:")
	sourceLoad := "загрузка неизвестна"
	if source.IdlePercent >= 0 {
		sourceLoad = fmt.Sprintf("ЦП VM занят %.0f %% (SQL Server %.0f %%) за ~10 мин", 100-source.IdlePercent, source.SQLPercent)
	}
	fmt.Fprintf(output, "  источник: %d ядер, память %s, %s; других баз %d, с сеансами %d; чужих сеансов в базе %d\n",
		source.Cores, formatMB(source.MemoryMB), sourceLoad, source.OtherUserDBs, len(source.OtherDatabases), source.SameDBSessions)
	for _, problem := range source.InventoryErrors {
		fmt.Fprintf(output, "    не прочитано: %s\n", problem)
	}
	utility := inputs.Utility
	loadText := ""
	if utility.LoadAverage >= 0 {
		loadText = fmt.Sprintf(", load average %.1f (в контейнере LXC — хоста)", utility.LoadAverage)
	}
	fmt.Fprintf(output, "  утилита: %d ядер, память %s (доступно %s)%s\n", utility.Cores, formatMB(utility.MemoryMB), formatMB(utility.AvailableMB), loadText)
	pgData := inputs.PG
	where := "на другом хосте"
	if pgData.Local {
		where = "на этом хосте"
	}
	fmt.Fprintf(output, "  PostgreSQL %s: max_connections %d (занято %d), shared_buffers %s, maintenance_work_mem %s, wal_level %s, max_wal_size %s\n",
		where, pgData.MaxConnections, pgData.UsedConnections, formatMB(pgData.SharedBuffersMB), formatMB(pgData.MaintenanceWorkMemMB),
		pgData.WalLevel, formatMB(pgData.MaxWalSizeMB))
	fmt.Fprintf(output, "  таблиц %d, строк %s, объем %s; крупнейшие:", inputs.Tables.Count, formatCount(float64(inputs.Tables.Rows)), formatMB(inputs.Tables.SizeMB))
	for index, table := range inputs.Tables.Largest {
		if index >= 3 {
			break
		}
		fmt.Fprintf(output, " %s %s строк %s;", table.Name, formatCount(float64(table.Rows)), formatMB(table.SizeMB))
	}
	if inputs.Tables.LOBTables > 0 {
		fmt.Fprintf(output, " с LOB %d таблиц, %s;", inputs.Tables.LOBTables, formatMB(inputs.Tables.LOBSizeMB))
	}
	fmt.Fprintln(output)
	readerText := inputs.Reader
	if inputs.ReaderNote != "" {
		readerText += " — " + inputs.ReaderNote
	}
	fmt.Fprintf(output, "  чтение: %s", readerText)
	if inputs.RelayAddress != "" {
		noun := "читатель"
		if inputs.RelayReaders > 1 {
			noun = "читатели"
		}
		switch {
		case inputs.RelayError != "":
			fmt.Fprintf(output, "; %s %s НЕДОСТУПЕН: %s", noun, inputs.RelayAddress, inputs.RelayError)
		case len(inputs.RelayProblems) > 0:
			fmt.Fprintf(output, "; %s %s, недоступны: %s", noun, inputs.RelayAddress, strings.Join(sortedKeys(inputs.RelayProblems), ", "))
		default:
			fmt.Fprintf(output, "; %s %s доступен", noun, inputs.RelayAddress)
		}
	}
	fmt.Fprintln(output)
	if inputs.LinkBytesPerSecond > 0 {
		fmt.Fprintf(output, "  канал (-link): %s, полезно %s\n", formatLink(inputs.LinkBytesPerSecond), formatRate(inputs.LinkBytesPerSecond))
	}
	probe := inputs.Probe
	if probe.Skipped != "" {
		fmt.Fprintf(output, "Замер: нет (%s)\n", probe.Skipped)
		return
	}
	path := "напрямую"
	if probe.ThroughRelay {
		path = "через читатель, сжатие " + probe.RelayCompress
	}
	fmt.Fprintf(output, "Замер (только чтение, без записи в PG; таблица %s, %s, профиль %s):\n", probe.Table, path, inputs.ProbeProfile)
	fmt.Fprintf(output, "  %7s %12s %12s %12s %14s %12s %12s\n", "потоков", "строк/с", "COPY, МБ/с", "поток*, МБ/с", "ЦП утилиты", "ЦП SQL", "VM до, %")
	for _, step := range probe.Steps {
		sqlText, busyText := "?", "?"
		if step.SourceSQLCores >= 0 {
			sqlText = fmt.Sprintf("%.2f ядра", step.SourceSQLCores)
		}
		if step.SourceBusyBefore >= 0 {
			busyText = fmt.Sprintf("%.0f", step.SourceBusyBefore)
		}
		fmt.Fprintf(output, "  %7d %12s %12.1f %12.1f %9.2f ядра %12s %12s\n", step.Threads, formatCount(step.RowsPerSecond),
			step.RawBytesPerSecond/(1<<20), step.WireBytesPerSecond/(1<<20), step.UtilityCores, sqlText, busyText)
	}
	for _, step := range probe.Steps {
		if step.Repeated {
			fmt.Fprintf(output, "  %d потоков — повтор: первая попытка %s строк/с была ниже предыдущей ступени, повтор %s строк/с, взята лучшая\n",
				step.Threads, formatCount(step.FirstRowsPerSecond), formatCount(step.RetryRowsPerSecond))
		}
	}
	for _, step := range probe.Steps {
		if len(step.PerReader) == 0 {
			continue
		}
		var texts []string
		var total float64
		for _, rate := range step.PerReader {
			texts = append(texts, fmt.Sprintf("%s %.1f МБ/с (COPY %.1f)", rate.Address, rate.WireBytesPerSecond/(1<<20), rate.RawBytesPerSecond/(1<<20)))
			total += rate.WireBytesPerSecond
		}
		fmt.Fprintf(output, "  %d потоков по читателям: %s; всего по сети %.1f МБ/с\n", step.Threads, strings.Join(texts, ", "), total/(1<<20))
	}
	if probe.ThroughRelay {
		fmt.Fprintln(output, "  * поток — сжатый канал читателя (по сети)")
	} else {
		fmt.Fprintln(output, "  * поток — выход bcp (≈ TDS по сети, на 5–10 % больше) или COPY драйвера")
	}
	if probe.CompressionRatio > 0 {
		fmt.Fprintf(output, "  сжатие zstd fastest: ×%.1f\n", probe.CompressionRatio)
	}
	if probe.StoppedReason != "" {
		fmt.Fprintf(output, "  замер остановлен: %s\n", probe.StoppedReason)
	}
	if probe.TableHasLOB {
		fmt.Fprintln(output, "  ⚠ таблица замера с LOB (других с ключом нет): ширина канала по замеру не определяется")
	}
	if lob := probe.LOB; lob != nil {
		if lob.Skipped != "" {
			fmt.Fprintf(output, "  LOB: %s — замер не прошел: %s\n", lob.Table, lob.Skipped)
		} else {
			fmt.Fprintf(output, "  LOB: %s, %d поток — %s строк/с, COPY %.1f МБ/с, поток %.1f МБ/с (для оценки времени, канал по нему не определяется)\n",
				lob.Table, lob.Threads, formatCount(lob.RowsPerSecond), lob.RawBytesPerSecond/(1<<20), lob.WireBytesPerSecond/(1<<20))
		}
	}
}

// printPlan — параметры профиля с причинами и предупреждения.
func printPlan(output io.Writer, result planResult, selected bool) {
	mark := ""
	if selected {
		mark = " (выбран)"
	}
	spec := profiles[result.Profile]
	fmt.Fprintf(output, "\nПлан %s%s — %s; упор: %s\n", result.Profile, mark, spec.Purpose, result.Bottleneck)
	for _, line := range result.Lines {
		fmt.Fprintf(output, "  %-24s %-14s %s\n", line.Name, line.Value, line.Reason)
	}
	for _, warning := range result.Warnings {
		fmt.Fprintf(output, "  ⚠ %s\n", warning)
	}
}

// commandLine — флаги copy, которые дает план (для копирования в скрипт).
func (result planResult) commandLine(relayEnabled bool) string {
	parts := []string{"-mode copy", "-profile " + result.Profile, fmt.Sprintf("-workers %d", result.Workers),
		fmt.Sprintf("-split-mb %d", result.SplitMB), fmt.Sprintf("-split-rows %d", result.SplitRows),
		fmt.Sprintf("-readers-per-table %d", result.ReadersPerTable)}
	if relayEnabled {
		parts = append(parts, "-compress "+result.Compress)
	}
	if result.NetLimitBytesPerSecond > 0 {
		parts = append(parts, fmt.Sprintf("-net-limit %.0fMB/s", result.NetLimitBytesPerSecond/(1<<20)))
	}
	return strings.Join(parts, " ")
}

// planFile — то, что пишет -plan-json и читает -plan-file.
type planFile struct {
	Version int                   `json:"version"`
	Inputs  planInputs            `json:"inputs"`
	Plans   map[string]planResult `json:"plans"`
}

func writePlanFile(path string, inputs planInputs, plans map[string]planResult) error {
	encoded, err := json.MarshalIndent(planFile{Version: 1, Inputs: inputs, Plans: plans}, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, append(encoded, '\n'), 0o640)
}

func readPlanFile(path string) (planInputs, error) {
	content, err := os.ReadFile(path)
	if err != nil {
		return planInputs{}, fmt.Errorf("-plan-file: %w", err)
	}
	var file planFile
	if err := json.Unmarshal(content, &file); err != nil {
		return planInputs{}, fmt.Errorf("-plan-file %s: %w", path, err)
	}
	if file.Version != 1 {
		return planInputs{}, fmt.Errorf("-plan-file %s: версия %d не поддерживается", path, file.Version)
	}
	return file.Inputs, nil
}

// lobPlanLine — строка плана о таблицах с LOB: сколько, объем и скорость чтения на пробе (если мерили).
func lobPlanLine(inputs planInputs) (value, reason string) {
	if inputs.Tables.LOBTables == 0 {
		return "", ""
	}
	value = fmt.Sprintf("%d табл., %s", inputs.Tables.LOBTables, formatMB(inputs.Tables.LOBSizeMB))
	lob := inputs.Probe.LOB
	switch {
	case lob != nil && lob.Skipped == "" && lob.Seconds > 0:
		reason = fmt.Sprintf("чтение %s на пробе (%s, %d поток); канал по ним не определяется", formatRate(lob.RawBytesPerSecond), lob.Table, lob.Threads)
	case lob != nil && lob.Skipped != "":
		reason = fmt.Sprintf("замер LOB не прошел (%s); канал по ним не определяется", lob.Skipped)
	case inputs.Probe.TableHasLOB:
		reason = fmt.Sprintf("основной замер шел по LOB-таблице %s — других с ключом нет", inputs.Probe.Table)
	default:
		reason = "не мерили; канал по ним не определяется"
	}
	return value, reason
}

// estimateDuration — грубая оценка времени чтения: таблицы без LOB — скоростью замера на ступени не выше
// workers (и не выше предела сети), таблицы с LOB — скоростью пробы LOB в один поток. Рост с потоками выше
// измеренного не учитывается, поэтому это оценка сверху; запись в PG (один COPY на таблицу) — отдельный предел.
func estimateDuration(inputs planInputs, workers int, netLimit float64, compressed bool, ratio float64) (value, reason string) {
	var rawRate float64
	measuredThreads := 0
	for _, step := range inputs.Probe.Steps {
		if step.Threads <= workers && step.Threads > measuredThreads && step.RawBytesPerSecond > 0 {
			rawRate, measuredThreads = step.RawBytesPerSecond, step.Threads
		}
	}
	if inputs.Probe.TableHasLOB {
		rawRate = 0 // замер по LOB — для таблиц без LOB скорость неизвестна
	}
	if netLimit > 0 {
		rawLimit := netLimit
		if compressed && ratio > 1 {
			rawLimit = netLimit * ratio
		}
		if rawRate == 0 || rawLimit < rawRate {
			rawRate = rawLimit
		}
	}
	plainMB := inputs.Tables.SizeMB - inputs.Tables.LOBSizeMB
	var parts []string
	var totalSeconds float64
	known := true
	if plainMB > 0 {
		if rawRate > 0 {
			seconds := float64(plainMB) * (1 << 20) / rawRate
			totalSeconds += seconds
			source := fmt.Sprintf("замер %d потоков", measuredThreads)
			if measuredThreads == 0 {
				source = "предел сети"
			}
			parts = append(parts, fmt.Sprintf("без LOB %s при %s (%s) ≈ %s", formatMB(plainMB), formatRate(rawRate), source, formatDuration(seconds)))
		} else {
			known = false
			parts = append(parts, fmt.Sprintf("без LOB %s — скорость неизвестна", formatMB(plainMB)))
		}
	}
	if inputs.Tables.LOBSizeMB > 0 {
		lob := inputs.Probe.LOB
		lobRate := 0.0
		if lob != nil && lob.Skipped == "" {
			lobRate = lob.RawBytesPerSecond
		} else if inputs.Probe.TableHasLOB {
			lobRate = rawRate
			for _, step := range inputs.Probe.Steps {
				if step.Threads <= workers && step.RawBytesPerSecond > lobRate {
					lobRate = step.RawBytesPerSecond
				}
			}
		}
		if lobRate > 0 {
			seconds := float64(inputs.Tables.LOBSizeMB) * (1 << 20) / lobRate
			totalSeconds += seconds
			parts = append(parts, fmt.Sprintf("LOB %s при %s (проба) ≈ %s", formatMB(inputs.Tables.LOBSizeMB), formatRate(lobRate), formatDuration(seconds)))
		} else {
			known = false
			parts = append(parts, fmt.Sprintf("LOB %s — скорость неизвестна", formatMB(inputs.Tables.LOBSizeMB)))
		}
	}
	if len(parts) == 0 {
		return "", ""
	}
	if !known {
		return "?", strings.Join(parts, "; ")
	}
	return "≤ " + formatDuration(totalSeconds), strings.Join(parts, " + ") + "; сумма — оценка сверху: рост с потоками выше замера не учтен, а LOB-таблицы делятся на части и идут параллельно с остальными"
}

// formatDuration — «1 ч 05 мин», «12 мин», «45 с».
func formatDuration(seconds float64) string {
	switch {
	case seconds < 60:
		return fmt.Sprintf("%.0f с", seconds)
	case seconds < 3600:
		return fmt.Sprintf("%.0f мин", math.Ceil(seconds/60))
	default:
		totalMinutes := int(math.Ceil(seconds / 60))
		return fmt.Sprintf("%d ч %02d мин", totalMinutes/60, totalMinutes%60)
	}
}
