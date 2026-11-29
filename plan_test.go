package main

import (
	"fmt"
	"math"
	"strings"
	"testing"
)

const megabyte = 1 << 20

// standInputs — входы, похожие на стенд: источник 12 ядер, утилита и PG на одном хосте 16 ядер,
// одиночный поток bcp ~520 тыс. строк/с и ~53 МБ/с, полка сети 1 Гбит/с на двух потоках.
func standInputs() planInputs {
	return planInputs{
		ProbeProfile: "max",
		Source:       sourceInfo{Cores: 12, MemoryMB: 24575, IdlePercent: 88, SQLPercent: 1},
		Utility:      hostInfo{Cores: 16, MemoryMB: 32768, AvailableMB: 32000, LoadAverage: -1},
		PG:           pgInfo{Local: true, MaxConnections: 100, UsedConnections: 6, SharedBuffersMB: 8192, WalLevel: "replica", Cores: 16, MemoryMB: 32768},
		Tables:       tablesInfo{Count: 1576, Rows: 625_000_000, SizeMB: 180_000},
		Reader:       "bcp",
		Probe: probeResult{Table: "_accumrg4123", CompressionRatio: 5.4, Steps: []probeStep{
			{Threads: 1, RowsPerSecond: 520_000, RawBytesPerSecond: 60 * megabyte, WireBytesPerSecond: 53 * megabyte, UtilityCores: 1.6, SourceSQLCores: 0.12},
			{Threads: 2, RowsPerSecond: 980_000, RawBytesPerSecond: 118 * megabyte, WireBytesPerSecond: 106 * megabyte, UtilityCores: 3.1, SourceSQLCores: 0.25},
			{Threads: 4, RowsPerSecond: 1_030_000, RawBytesPerSecond: 124 * megabyte, WireBytesPerSecond: 111 * megabyte, UtilityCores: 3.4, SourceSQLCores: 0.27},
			{Threads: 8, RowsPerSecond: 1_040_000, RawBytesPerSecond: 125 * megabyte, WireBytesPerSecond: 112 * megabyte, UtilityCores: 3.6, SourceSQLCores: 0.3},
		}},
	}
}

func hasWarning(result planResult, fragment string) bool {
	for _, warning := range result.Warnings {
		if strings.Contains(warning, fragment) {
			return true
		}
	}
	return false
}

func TestComputePlan(t *testing.T) {
	cases := []struct {
		name        string
		profile     string
		relay       bool
		mutate      func(inputs *planInputs)
		overrides   planOverrides
		workers     int
		compress    string
		netLimitMB  float64 // 0 — без предела
		bottleneck  string
		maxDop      int
		lowPriority bool
		prepare     bool
		warning     string
		limitedBy   string // чем ограничены потоки (в причине строки -workers)
	}{
		{name: "упор в сеть, max без читателя — потоков по полке и совет про -relay", profile: "max",
			workers: 2, compress: "none", bottleneck: "сеть", prepare: true, warning: "-relay", limitedBy: "замер"},
		{name: "упор в сеть, max с читателем — сжатие снимает полку", profile: "max", relay: true,
			workers: 16, compress: "fastest", bottleneck: "сеть", prepare: true, limitedBy: "ядра утилиты"},
		{name: "упор в сеть, balanced — 70 % канала", profile: "balanced",
			workers: 2, compress: "none", netLimitMB: 0.70 * 1e9 / 8 * linkPayloadShare / megabyte, bottleneck: "сеть"},
		{name: "gentle — 40 % канала, MAXDOP 1, низкий приоритет", profile: "gentle",
			workers: 1, compress: "none", netLimitMB: 0.40 * 1e9 / 8 * linkPayloadShare / megabyte, bottleneck: "сеть",
			maxDop: 1, lowPriority: true, limitedBy: "сеть"},
		{name: "упор в ЦП источника", profile: "balanced",
			mutate: func(inputs *planInputs) {
				inputs.Source.Cores, inputs.Source.IdlePercent = 4, 35
				for index := range inputs.Probe.Steps {
					inputs.Probe.Steps[index].SourceSQLCores = 0.5 * float64(inputs.Probe.Steps[index].Threads)
				}
				inputs.Probe.Steps = inputs.Probe.Steps[:2]
				inputs.Probe.Steps[1].RowsPerSecond, inputs.Probe.Steps[1].WireBytesPerSecond = 1_040_000, 60*megabyte
				inputs.LinkBytesPerSecond = 10e9 / 8 * linkPayloadShare
			},
			workers: 1, compress: "none", netLimitMB: 0.70 * 10e9 / 8 * linkPayloadShare / megabyte, limitedBy: "ЦП источника",
			warning: "источник занят"},
		{name: "мало ядер утилиты", profile: "balanced",
			mutate: func(inputs *planInputs) {
				inputs.Utility.Cores, inputs.PG.Cores = 2, 2
				inputs.LinkBytesPerSecond = 10e9 / 8 * linkPayloadShare
				inputs.Probe.Steps = inputs.Probe.Steps[:1]
			},
			workers: 1, compress: "none", netLimitMB: 0.70 * 10e9 / 8 * linkPayloadShare / megabyte, limitedBy: "ядра утилиты"},
		{name: "явные флаги важнее профиля", profile: "gentle",
			overrides: planOverrides{Workers: 6, NetLimit: netLimitSpec{Set: true, BytesPerSecond: 30 * megabyte}},
			workers:   6, compress: "none", netLimitMB: 30, bottleneck: "сеть", maxDop: 1, lowPriority: true, limitedBy: "задан -workers"},
		{name: "без замера — значение профиля", profile: "max",
			mutate:  func(inputs *planInputs) { inputs.Probe = probeResult{Skipped: "-probe-seconds 0"} },
			workers: 64, compress: "none", prepare: true, warning: "замера нет", limitedBy: "соединения PG"},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			inputs := standInputs()
			if testCase.mutate != nil {
				testCase.mutate(&inputs)
			}
			result := computePlan(inputs, profiles[testCase.profile], testCase.overrides, testCase.relay)
			report := func() string {
				var text strings.Builder
				printPlan(&text, result, true)
				return text.String()
			}
			if result.Workers != testCase.workers {
				t.Errorf("потоков %d, ожидалось %d\n%s", result.Workers, testCase.workers, report())
			}
			if result.Compress != testCase.compress {
				t.Errorf("сжатие %q, ожидалось %q\n%s", result.Compress, testCase.compress, report())
			}
			if gotMB := result.NetLimitBytesPerSecond / megabyte; math.Abs(gotMB-testCase.netLimitMB) > 0.5 {
				t.Errorf("предел сети %.1f МБ/с, ожидалось %.1f\n%s", gotMB, testCase.netLimitMB, report())
			}
			if testCase.bottleneck != "" && result.Bottleneck != testCase.bottleneck {
				t.Errorf("упор %q, ожидался %q", result.Bottleneck, testCase.bottleneck)
			}
			if result.MaxDop != testCase.maxDop || result.LowPriority != testCase.lowPriority || result.PGPrepare != testCase.prepare {
				t.Errorf("MAXDOP %d, приоритет %v, prepare %v; ожидалось %d, %v, %v", result.MaxDop, result.LowPriority, result.PGPrepare,
					testCase.maxDop, testCase.lowPriority, testCase.prepare)
			}
			if testCase.warning != "" && !hasWarning(result, testCase.warning) {
				t.Errorf("нет предупреждения %q\n%s", testCase.warning, report())
			}
			if testCase.limitedBy != "" && !strings.Contains(result.Lines[0].Reason, testCase.limitedBy) &&
				!strings.Contains(planLineValue(result, "-workers"), testCase.limitedBy) {
				t.Errorf("потоки ограничены не тем: %s\n%s", planLineValue(result, "-workers"), report())
			}
		})
	}
}

// planLineFull — значение и причина строки плана.
func planLineFull(result planResult, name string) (value, reason string) {
	for _, line := range result.Lines {
		if line.Name == name {
			return line.Value, line.Reason
		}
	}
	return "", ""
}

func planLineValue(result planResult, name string) string {
	for _, line := range result.Lines {
		if line.Name == name {
			return line.Reason
		}
	}
	return ""
}

// Стенд 17.11: широкая таблица, один поток bcp уже упирается в канал 1 Гбит/с (поток bcp на 5–10 % больше TDS).
func TestComputePlanOneThreadFillsLink(t *testing.T) {
	inputs := standInputs()
	inputs.ProbeProfile = "gentle"
	inputs.Probe.Steps = []probeStep{
		{Threads: 1, RowsPerSecond: 238_000, RawBytesPerSecond: 121 * megabyte, WireBytesPerSecond: 120.9 * megabyte, UtilityCores: 1.12, SourceSQLCores: 0.39},
		{Threads: 2, RowsPerSecond: 253_000, RawBytesPerSecond: 121.8 * megabyte, WireBytesPerSecond: 121.7 * megabyte, UtilityCores: 1.27, SourceSQLCores: 0.47},
	}
	result := computePlan(inputs, profiles["gentle"], planOverrides{}, false)
	if result.Bottleneck != "сеть" || result.Workers != 1 || math.Abs(result.NetLimitBytesPerSecond/megabyte-44.8) > 0.2 {
		t.Fatalf("упор %q, потоков %d, предел %.1f МБ/с", result.Bottleneck, result.Workers, result.NetLimitBytesPerSecond/megabyte)
	}
}

// Через читатель со сжатием малый поток в сети — не «канал занят», и про драйвер не предупреждаем.
func TestComputePlanRelayWarnings(t *testing.T) {
	inputs := standInputs()
	inputs.Reader, inputs.RelayAddress, inputs.LinkBytesPerSecond = "relay", "reader:5480", 1e9/8*linkPayloadShare
	inputs.Probe = probeResult{ThroughRelay: true, RelayCompress: "fastest", CompressionRatio: 7.5, Steps: []probeStep{
		{Threads: 1, RowsPerSecond: 257_000, RawBytesPerSecond: 130 * megabyte, WireBytesPerSecond: 18 * megabyte, UtilityCores: 0.24, SourceSQLCores: 0.5},
		{Threads: 2, RowsPerSecond: 446_000, RawBytesPerSecond: 227 * megabyte, WireBytesPerSecond: 31 * megabyte, UtilityCores: 0.32, SourceSQLCores: 1.2},
		{Threads: 4, RowsPerSecond: 474_000, RawBytesPerSecond: 215 * megabyte, WireBytesPerSecond: 27 * megabyte, UtilityCores: 0.28, SourceSQLCores: 1.25},
	}}
	result := computePlan(inputs, profiles["balanced"], planOverrides{}, true)
	if hasWarning(result, "канал занят") || hasWarning(result, "драйвером") {
		t.Fatalf("лишние предупреждения: %v", result.Warnings)
	}
	if result.Compress != "fastest" || result.Workers != 2 {
		t.Fatalf("сжатие %q, потоков %d", result.Compress, result.Workers)
	}
}

func TestComputePlanSharedSourceWarning(t *testing.T) {
	inputs := standInputs()
	inputs.Source.OtherDatabases = []dbActivity{{Name: "erp", Sessions: 40, Running: 3}}
	inputs.Source.SameDBSessions = 2
	result := computePlan(inputs, profiles["gentle"], planOverrides{}, false)
	if !hasWarning(result, "вытесняет кэш") || !hasWarning(result, "чужих сеансов") {
		t.Fatalf("нет предупреждений об общем источнике: %v", result.Warnings)
	}
}

func TestComputePlanIndexMemory(t *testing.T) {
	result := computePlan(standInputs(), profiles["max"], planOverrides{}, false)
	// (32768 − 8192) / (16 × 2) = 768 МБ
	if result.IndexWorkers != 16 || result.MaintenanceWorkMemMB != 768 {
		t.Fatalf("индексы: потоков %d, maintenance_work_mem %d", result.IndexWorkers, result.MaintenanceWorkMemMB)
	}
	gentle := computePlan(standInputs(), profiles["gentle"], planOverrides{}, false)
	if gentle.IndexWorkers != 8 || gentle.MaintenanceWorkMemMB != 1536 {
		t.Fatalf("gentle индексы: потоков %d, maintenance_work_mem %d", gentle.IndexWorkers, gentle.MaintenanceWorkMemMB)
	}
}

func TestSaturation(t *testing.T) {
	steps := []probeStep{{Threads: 1, RowsPerSecond: 100}, {Threads: 2, RowsPerSecond: 190}, {Threads: 4, RowsPerSecond: 360}}
	if threads, _, saturated := saturationOf(steps); saturated || threads != 4 {
		t.Fatalf("рост до 4 без полки: %d %v", threads, saturated)
	}
	steps = append(steps, probeStep{Threads: 8, RowsPerSecond: 380})
	if threads, plateau, saturated := saturationOf(steps); !saturated || threads != 4 || plateau.Threads != 8 {
		t.Fatalf("полка на 4: %d %v %d", threads, saturated, plateau.Threads)
	}
}

func TestParseQuantities(t *testing.T) {
	link, err := parseLink("1gbit")
	if err != nil || math.Abs(link-117.5e6) > 1e5 {
		t.Fatalf("1gbit: %v %v", link, err)
	}
	if link, _ := parseLink("125MB/s"); link != 125*megabyte {
		t.Fatalf("125MB/s: %v", link)
	}
	if _, err := parseLink("быстро"); err == nil {
		t.Fatal("ожидалась ошибка")
	}
	limitCases := map[string]netLimitSpec{
		"40%":     {Set: true, Fraction: 0.4},
		"0.4":     {Set: true, Fraction: 0.4},
		"50":      {Set: true, BytesPerSecond: 50 * megabyte},
		"50MB/s":  {Set: true, BytesPerSecond: 50 * megabyte},
		"400mbit": {Set: true, BytesPerSecond: 50e6},
		"none":    {Set: true},
	}
	for text, expected := range limitCases {
		got, err := parseNetLimit(text)
		if err != nil || math.Abs(got.Fraction-expected.Fraction) > 1e-9 || math.Abs(got.BytesPerSecond-expected.BytesPerSecond) > 1 {
			t.Errorf("-net-limit %s: %+v %v, ожидалось %+v", text, got, err, expected)
		}
	}
	shareCases := map[string]float64{"25%": 0.25, "0.25": 0.25, "25": 0.25, "none": 0}
	for text, expected := range shareCases {
		if got, err := parseShare("-source-cpu-limit", text); err != nil || math.Abs(got-expected) > 1e-9 {
			t.Errorf("%s: %v %v", text, got, err)
		}
	}
}

func TestQueryHint(t *testing.T) {
	task := Task{T: &Table{MsName: "_T1", Cols: []Col{{Name: "_fld1", MsName: "_Fld1", MsType: "int", PgType: "int4"}}}, Where: "[_Fld1] > 5"}
	query, _, _ := bcpPlan(task, 0, &fixes{}, readTuning{maxDop: 1})
	if !strings.HasSuffix(query, "where [_Fld1] > 5 option (maxdop 1)") {
		t.Fatalf("запрос без MAXDOP: %s", query)
	}
	query, _, _ = bcpPlan(task, 0, &fixes{}, readTuning{})
	if strings.Contains(query, "option") {
		t.Fatalf("лишняя подсказка: %s", query)
	}
}

// Несколько читателей-помощников: их ЦП не в счет источника, поток каждого — в строке плана.
func TestComputePlanSeveralReaders(t *testing.T) {
	single := standInputs()
	single.Reader, single.RelayAddress, single.RelayReaders = "relay", "reader1:5480", 1
	single.Probe = probeResult{ThroughRelay: true, RelayCompress: "none", Steps: []probeStep{
		{Threads: 1, RowsPerSecond: 500_000, RawBytesPerSecond: 60 * megabyte, WireBytesPerSecond: 60 * megabyte, UtilityCores: 0.3, SourceSQLCores: 0.15},
	}}
	several := single
	several.RelayAddress, several.RelayReaders = "reader1:5480,reader2:5480", 2
	several.RelayProblems = map[string]string{"reader2:5480": "connection refused"}
	several.Probe.Steps = []probeStep{{Threads: 1, RowsPerSecond: 500_000, RawBytesPerSecond: 60 * megabyte, WireBytesPerSecond: 60 * megabyte,
		UtilityCores: 0.3, SourceSQLCores: 0.15, PerReader: []readerRate{{Address: "reader1:5480", WireBytesPerSecond: 40 * megabyte},
			{Address: "reader2:5480", WireBytesPerSecond: 20 * megabyte}}}}
	sourceCap := func(result planResult) string {
		for _, line := range result.Lines {
			if strings.TrimSpace(line.Name) == "ЦП источника" {
				return line.Value
			}
		}
		return ""
	}
	singleResult := computePlan(single, profiles["balanced"], planOverrides{}, true)
	severalResult := computePlan(several, profiles["balanced"], planOverrides{}, true)
	// 12 ядер × 88 % × 50 % = 5,3 ядра: с читателем на источнике по 1,15 на поток — 4, помощники вне — по 0,15 — 35.
	if sourceCap(singleResult) != "4" || sourceCap(severalResult) != "35" {
		t.Fatalf("предел ЦП источника: один читатель %q, два %q", sourceCap(singleResult), sourceCap(severalResult))
	}
	var readersLine string
	for _, line := range severalResult.Lines {
		if line.Name == "читатели" {
			readersLine = line.Reason
		}
	}
	if !strings.Contains(readersLine, "reader2:5480 20.0 МБ/с") || !strings.Contains(readersLine, "всего 60.0 МБ/с") {
		t.Fatalf("строка читателей: %q", readersLine)
	}
	if !hasWarning(severalResult, "reader2:5480 недоступен") {
		t.Fatalf("нет предупреждения о недоступном читателе: %v", severalResult.Warnings)
	}
}

// На Linux-источнике свободное ЦП — по загрузке SQL Server (SystemIdle там 0).
func TestLinuxIdlePercent(t *testing.T) {
	for _, testCase := range []struct{ sqlPercent, wantIdle float64 }{{0, 100}, {14, 86}, {100, 0}, {130, 0}, {-5, 100}} {
		if gotIdle := linuxIdlePercent(testCase.sqlPercent); gotIdle != testCase.wantIdle {
			t.Errorf("SQL %.0f %%: свободно %.0f %%, ожидалось %.0f %%", testCase.sqlPercent, gotIdle, testCase.wantIdle)
		}
	}
}

// Замер — по крупнейшей таблице без LOB; таблицы с LOB — отдельно, крупнейшая из них.
func TestProbeTableSkipsLOB(t *testing.T) {
	key := []KeyCol{{Name: "_IDRRef", Type: "binary(16)"}}
	lobReference := &Table{Name: "_reference500", SizeMB: 36_000, Keys: key, Cols: []Col{{Name: "_idrref", MsType: "binary", MsLen: 16}, {Name: "_fld501", MsType: "image", MsLen: 16}}}
	lobStorage := &Table{Name: "_inforg10", SizeMB: 20_000, Keys: key, Cols: []Col{{Name: "_fld11", MsType: "varbinary", MsLen: -1}}}
	tabularPart := &Table{Name: "_document200_vt300", SizeMB: 26_000, Keys: key, Cols: []Col{{Name: "_fld305", MsType: "nvarchar", MsLen: 300}, {Name: "_fld304", MsType: "numeric", MsLen: 9}}}
	heapWithoutKey := &Table{Name: "_inforgsl1", SizeMB: 50_000, Cols: []Col{{Name: "_fld1", MsType: "nvarchar", MsLen: 50}}}
	register := &Table{Name: "_accumrg100", SizeMB: 12_000, Keys: key, Cols: []Col{{Name: "_fld106", MsType: "nvarchar", MsLen: 50}}}
	tables := []*Table{lobReference, lobStorage, tabularPart, heapWithoutKey, register}
	if probeTable := largestTable(tables); probeTable != tabularPart {
		t.Fatalf("замер по %s, ожидалась крупнейшая без LOB с ключом _document200_vt300", probeTable.Name)
	}
	if lobTable := largestLOBTable(tables); lobTable != lobReference {
		t.Fatalf("LOB-замер по %v, ожидалась _reference500", lobTable)
	}
	for _, testCase := range []struct {
		column Col
		lob    bool
	}{{Col{MsType: "nvarchar", MsLen: -1}, true}, {Col{MsType: "varchar", MsLen: -1}, true}, {Col{MsType: "ntext", MsLen: 16}, true},
		{Col{MsType: "text", MsLen: 16}, true}, {Col{MsType: "xml", MsLen: -1}, true}, {Col{MsType: "nvarchar", MsLen: 8000}, false},
		{Col{MsType: "binary", MsLen: 16}, false}, {Col{MsType: "varbinary", MsLen: 8000}, false}} {
		if got := tableHasLOB(&Table{Cols: []Col{testCase.column}}); got != testCase.lob {
			t.Errorf("%s(%d): LOB %v, ожидалось %v", testCase.column.MsType, testCase.column.MsLen, got, testCase.lob)
		}
	}
	// Только LOB-таблицы с ключом — замер по крупнейшей из них (как раньше), отдельного LOB-замера не нужно.
	onlyLOB := []*Table{lobStorage, lobReference, heapWithoutKey}
	if probeTable := largestTable(onlyLOB); probeTable != lobReference {
		t.Fatalf("без таблиц без LOB замер по %s, ожидалась _reference500", probeTable.Name)
	}
}

// LOB в плане: отдельная строка, учет в оценке времени; канал по LOB-замеру не выводится, -link главнее.
func TestComputePlanLOB(t *testing.T) {
	inputs := standInputs()
	inputs.Tables.LOBTables, inputs.Tables.LOBSizeMB = 3, 36_000
	inputs.Probe.LOB = &lobProbe{Table: "_reference500", Threads: 1, Seconds: 10, RawBytesPerSecond: 15 * megabyte, WireBytesPerSecond: 15 * megabyte}
	result := computePlan(inputs, profiles["max"], planOverrides{}, false)
	lobValue, lobReason := planLineFull(result, "LOB")
	if lobValue != "3 табл., 35 ГБ" || !strings.Contains(lobReason, "15.0 МБ/с на пробе") {
		t.Fatalf("строка LOB: %q / %q", lobValue, lobReason)
	}
	estimate, estimateReason := planLineFull(result, "оценка времени")
	t.Log(estimateReason)
	// без LOB 144 000 МБ при полке 2 потоков (max дает 2 потока) 118 МБ/с ≈ 21 мин; LOB 36 000 МБ при 15 МБ/с = 40 мин
	if estimate != "≤ 1 ч 01 мин" {
		t.Fatalf("оценка времени: %q", estimate)
	}

	// Замер только по LOB-таблице: ширина канала по нему не выводится — предел gentle не ставится, просьба задать -link.
	lobOnly := standInputs()
	lobOnly.Probe.TableHasLOB = true
	lobOnly.Probe.Table = "_reference500"
	lobOnly.Probe.Steps = []probeStep{{Threads: 1, RowsPerSecond: 1000, RawBytesPerSecond: 15 * megabyte, WireBytesPerSecond: 15 * megabyte, UtilityCores: 0.1, SourceSQLCores: 0.2},
		{Threads: 2, RowsPerSecond: 1000, RawBytesPerSecond: 15 * megabyte, WireBytesPerSecond: 15 * megabyte, UtilityCores: 0.1, SourceSQLCores: 0.2}}
	gentle := computePlan(lobOnly, profiles["gentle"], planOverrides{}, false)
	if gentle.NetLimitBytesPerSecond != 0 || !hasWarning(gentle, "задай -link") {
		t.Fatalf("gentle по LOB-замеру: предел %.1f МБ/с, предупреждения %v", gentle.NetLimitBytesPerSecond/megabyte, gentle.Warnings)
	}
	lobOnly.LinkBytesPerSecond = 125 * megabyte
	withLink := computePlan(lobOnly, profiles["gentle"], planOverrides{}, false)
	if math.Abs(withLink.NetLimitBytesPerSecond-50*megabyte) > 1 {
		t.Fatalf("gentle с -link 1 Гбит/с: предел %.1f МБ/с, ожидалось 40 %% = 50 МБ/с", withLink.NetLimitBytesPerSecond/megabyte)
	}
}

// Шум замера: одна неудача посреди лесенки не останавливает рост; две подряд или неудача на последней ступени — да.
func TestSaturationNoise(t *testing.T) {
	rates := func(values ...float64) []probeStep {
		var steps []probeStep
		for index, value := range values {
			steps = append(steps, probeStep{Threads: 1 << index, RowsPerSecond: value})
		}
		return steps
	}
	cases := []struct {
		name      string
		steps     []probeStep
		threads   int
		saturated bool
	}{
		{"стенд 28.11, max: провал на 2 потоках, дальше рост", rates(168, 132, 210, 416), 8, false},
		{"две неудачи подряд — полка, хотя 8 потоков снова выросли", rates(100, 105, 108, 300), 1, true},
		{"неудача на последней ступени — полка", rates(100, 190, 360, 380), 4, true},
		{"рост на каждой ступени", rates(100, 190, 360, 700), 8, false},
		{"одна ступень", rates(100), 1, false},
	}
	for _, testCase := range cases {
		threads, _, saturated := saturationOf(testCase.steps)
		if threads != testCase.threads || saturated != testCase.saturated {
			t.Errorf("%s: потоков %d, полка %v; ожидалось %d, %v", testCase.name, threads, saturated, testCase.threads, testCase.saturated)
		}
	}
	// gentle (1 и 2 потока): провал на 2 подтвержден повтором — полка на 1; повтор показал рост — полки нет.
	confirmed := []probeStep{{Threads: 1, RowsPerSecond: 140}, {Threads: 2, RowsPerSecond: 133, Repeated: true, FirstRowsPerSecond: 133, RetryRowsPerSecond: 120}}
	if threads, _, saturated := saturationOf(confirmed); threads != 1 || !saturated {
		t.Errorf("подтвержденный провал: %d %v", threads, saturated)
	}
	recovered := []probeStep{{Threads: 1, RowsPerSecond: 140}, {Threads: 2, RowsPerSecond: 250, Repeated: true, FirstRowsPerSecond: 133, RetryRowsPerSecond: 250}}
	if threads, _, saturated := saturationOf(recovered); threads != 2 || saturated {
		t.Errorf("повтор показал рост: %d %v", threads, saturated)
	}
}

// LOB — по реальному объему вне строки (sys.allocation_units), а не по типу: шапка с коротким nvarchar(max) — не LOB.
func TestLOBByAllocation(t *testing.T) {
	key := []KeyCol{{Name: "_IDRRef", Type: "binary(16)"}}
	maxComment := []Col{{Name: "_fld204", MsType: "nvarchar", MsLen: -1}}
	documentHeader := &Table{Name: "_document200", SizeMB: 1_400, Keys: key, Cols: maxComment, LOBMB: 0, LOBKnown: true}
	emptyRegister := &Table{Name: "_inforg2000", SizeMB: 0, Keys: key, Cols: maxComment, LOBMB: 0, LOBKnown: true}
	fileReference := &Table{Name: "_reference500", SizeMB: 36_000, Keys: key, Cols: []Col{{Name: "_fld501", MsType: "image", MsLen: 16}}, LOBMB: 33_000, LOBKnown: true}
	smallOverflow := &Table{Name: "_document300", SizeMB: 5_000, Keys: key, Cols: maxComment, LOBMB: 200, LOBKnown: true} // 4 % — не LOB-таблица
	unknownVolume := &Table{Name: "_inforg10", SizeMB: 900, Keys: key, Cols: maxComment}                                  // объем не прочитан — по типу
	for _, testCase := range []struct {
		table *Table
		lob   bool
		lobMB int64
	}{{documentHeader, false, 0}, {emptyRegister, false, 0}, {fileReference, true, 33_000}, {smallOverflow, false, 200}, {unknownVolume, true, 900}} {
		if got := tableHasLOB(testCase.table); got != testCase.lob {
			t.Errorf("%s: LOB-таблица %v, ожидалось %v", testCase.table.Name, got, testCase.lob)
		}
		if got := tableLOBMB(testCase.table); got != testCase.lobMB {
			t.Errorf("%s: объем LOB %d МБ, ожидалось %d", testCase.table.Name, got, testCase.lobMB)
		}
	}
	info := collectTablesInfo([]*Table{documentHeader, emptyRegister, fileReference, smallOverflow})
	if info.LOBTables != 1 || info.LOBSizeMB != 33_200 {
		t.Fatalf("опись: LOB-таблиц %d, объем LOB %d МБ; ожидалось 1 и 33200", info.LOBTables, info.LOBSizeMB)
	}
	// Замер — по крупнейшей не-LOB таблице: шапка с коротким nvarchar(max) годится.
	if probeTable := largestTable([]*Table{fileReference, documentHeader}); probeTable != documentHeader {
		t.Fatalf("замер по %s, ожидалась _document200", probeTable.Name)
	}
}

// Порядок задач — по ожидаемому времени: LOB-справочник (объем вне строки × замедление LOB) раньше ТЧ большего
// объема в строке; шапка с коротким nvarchar(max) — по объему, как обычная таблица.
func TestTaskOrderByExpectedTime(t *testing.T) {
	fileReference := &Table{Name: "_reference500", SizeMB: 20_000, Rows: 2_000_000, LOBMB: 18_000, LOBKnown: true}
	tabularPart := &Table{Name: "_document200_vt300", SizeMB: 26_000, Rows: 90_000_000, LOBKnown: true}
	register := &Table{Name: "_accumrg100", SizeMB: 12_000, Rows: 100_000_000, LOBKnown: true}
	documentHeader := &Table{Name: "_document200", SizeMB: 1_400, Rows: 9_000_000, Cols: []Col{{MsType: "nvarchar", MsLen: -1}}, LOBKnown: true}
	unknownLOB := &Table{Name: "_inforg10", SizeMB: 4_000, Rows: 1_000, Cols: []Col{{MsType: "image", MsLen: 16}}} // объем LOB не прочитан — весь размер
	makeTasks := func(lobSlowdown float64) []Task {
		var tasks []Task
		for _, table := range []*Table{register, documentHeader, tabularPart, unknownLOB, fileReference} {
			for part := 1; part <= 2; part++ {
				tasks = append(tasks, Task{T: table, Part: part, Parts: 2, Est: expectedCost(table, lobSlowdown) / 2})
			}
		}
		sortTasksByExpectedTime(tasks)
		return tasks
	}
	order := func(tasks []Task) string {
		var names []string
		for _, task := range tasks {
			names = append(names, fmt.Sprintf("%s/%d", task.T.Name, task.Part))
		}
		return strings.Join(names, " ")
	}
	// замедление 10 (без plan): справочник 2 000 + 18 000 × 10 = 182 000 «МБ», LOB без объема 40 000, ТЧ 26 000 + 100 байт × 90 млн строк ≈ 34 600
	want := "_reference500/1 _reference500/2 _inforg10/1 _inforg10/2 _document200_vt300/1 _document200_vt300/2 _accumrg100/1 _accumrg100/2 _document200/1 _document200/2"
	if got := order(makeTasks(0)); got != want {
		t.Fatalf("порядок без plan:\n%s\nожидалось\n%s", got, want)
	}
	// замер plan показал LOB всего в 1,2 раза медленнее: ТЧ (26 000) долше справочника (2 000 + 21 600)
	if got := order(makeTasks(1.2)); !strings.HasPrefix(got, "_document200_vt300/1 _document200_vt300/2 _reference500/1") {
		t.Fatalf("порядок при замедлении 1,2: %s", got)
	}
	probe := probeResult{Steps: []probeStep{{Threads: 1, RowsPerSecond: 470_000, RawBytesPerSecond: 150 * megabyte}}, LOB: &lobProbe{RawBytesPerSecond: 15 * megabyte}}
	if slowdown := lobSlowdownFromProbe(probe); math.Abs(slowdown-10) > 1e-9 {
		t.Fatalf("замедление по замеру %.2f, ожидалось 10", slowdown)
	}
	if slowdown := lobSlowdownFromProbe(probeResult{Steps: probe.Steps}); slowdown != 0 {
		t.Fatalf("без замера LOB замедление %.2f, ожидалось 0 (по умолчанию)", slowdown)
	}
	// Пока ждут другие таблицы — не больше половины потоков на одну; одна осталась — до perTable.
	for _, testCase := range []struct {
		perTable, threads int
		others            bool
		want              int
	}{{8, 5, true, 3}, {8, 5, false, 8}, {2, 8, true, 2}, {8, 1, true, 8}, {8, 2, true, 1}} {
		if got := tableReaderCap(testCase.perTable, testCase.threads, testCase.others); got != testCase.want {
			t.Errorf("perTable %d, потоков %d, другие %v: %d, ожидалось %d", testCase.perTable, testCase.threads, testCase.others, got, testCase.want)
		}
	}
}
