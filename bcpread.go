package main

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log"
	"math/bits"
	"net/url"
	"os"
	"os/exec"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Чтение MS SQL через bcp (-reader bcp). Драйвер database/sql на каждое значение строит объект
// (driver.Value) и разбирает поток TDS построчно — на этом и на сборке мусора уходила половина
// процессора утилиты. bcp из mssql-tools18 выгружает тот же SELECT в двоичный поток (queryout),
// раскладку полей задает файл формата: у каждого поля префикс длины и данные в виде MS SQL.
// Утилита читает поток из канала и сразу пишет двоичный COPY PostgreSQL — без объектов на значение.
//
// Раскладка (проверена на bcp 18.7 и SQL Server 2017): префикс длины little-endian, NULL — все
// байты префикса 0xFF; числа little-endian; numeric — точность, масштаб, знак (1 — плюс) и 16 байт
// модуля; datetime2 — 5 байт времени в сотнях наносекунд и 3 байта дней от 0001-01-01;
// datetime — дни от 1900-01-01 (int32) и трехсотые доли секунды (uint32).

// readerKind — чем читать MS SQL: driver (database/sql) или bcp (после выбора; -reader auto решается при старте).
var readerKind = "driver"

// bcpPath — исполняемый файл bcp.
var bcpPath = "bcp"

// bcpConn — параметры входа для bcp, из MSSQL_DSN.
type bcpConn struct {
	server, user, password, database string
	extraArgs                        []string
}

var bcpLogin *bcpConn

// parseBcpDSN разбирает DSN вида sqlserver://user:password@host:port?database=db&encrypt=disable.
// bcpMajor — основная версия bcp: ключи шифрования -Y и -u есть только с 18 (mssql-tools18,
// ODBC Driver 18); у bcp из ODBC 13/17 их нет, а шифрование по умолчанию и так необязательное.
func parseBcpDSN(dsn string, bcpMajor int) (*bcpConn, error) {
	parsed, err := url.Parse(dsn)
	if err != nil || parsed.Scheme != "sqlserver" {
		return nil, fmt.Errorf("-reader bcp: нужен MSSQL_DSN вида sqlserver://user:password@host:port?database=...")
	}
	conn := &bcpConn{server: parsed.Hostname()}
	if port := parsed.Port(); port != "" {
		conn.server += "," + port
	}
	if instance := strings.Trim(parsed.Path, "/"); instance != "" {
		conn.server = parsed.Hostname() + `\` + instance
	}
	if parsed.User == nil || parsed.User.Username() == "" {
		return nil, fmt.Errorf("-reader bcp: в MSSQL_DSN нет пользователя (вход Windows bcp не поддерживает)")
	}
	conn.user = parsed.User.Username()
	conn.password, _ = parsed.User.Password()
	query := parsed.Query()
	conn.database = query.Get("database")
	if conn.database == "" {
		return nil, fmt.Errorf("-reader bcp: в MSSQL_DSN нет database")
	}
	// Шифрование как у драйвера: encrypt=disable|false — без обязательного TLS.
	if bcpMajor >= 18 {
		switch strings.ToLower(query.Get("encrypt")) {
		case "disable", "false", "no", "optional":
			conn.extraArgs = append(conn.extraArgs, "-Yo")
		case "strict":
			conn.extraArgs = append(conn.extraArgs, "-Ys")
		default:
			conn.extraArgs = append(conn.extraArgs, "-Ym")
		}
		if trust := strings.ToLower(query.Get("TrustServerCertificate")); trust == "true" || trust == "" {
			conn.extraArgs = append(conn.extraArgs, "-u")
		}
	}
	packetSize := query.Get("packet size")
	if packetSize == "" {
		packetSize = "32767"
	}
	conn.extraArgs = append(conn.extraArgs, "-a", packetSize)
	return conn, nil
}

var bcpVersionPattern = regexp.MustCompile(`(\d+)\.\d+\.\d+`)

// bcpMajorVersion — основная версия bcp по выводу «bcp -v» (строка версии локализована, номер — нет).
func bcpMajorVersion(path string) (int, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	output, err := exec.CommandContext(ctx, path, "-v").CombinedOutput()
	if err != nil {
		return 0, fmt.Errorf("%s -v: %v", path, err)
	}
	match := bcpVersionPattern.FindSubmatch(output)
	if match == nil {
		return 0, fmt.Errorf("%s -v: не нашел номер версии", path)
	}
	major, _ := strconv.Atoi(string(match[1]))
	return major, nil
}

// bcpField — поле потока bcp: строка файла формата и кодировщик значения в двоичный COPY.
type bcpField struct {
	hostType  string
	prefixLen int
	dataLen   int                                 // 0 — без ограничения (max)
	encode    func(output wr, value []byte) error // value == nil — NULL
}

const (
	daysTo2000         = 730119 // от 0001-01-01 до 2000-01-01 (эпоха PostgreSQL)
	days1900           = 693595 // от 0001-01-01 до 1900-01-01
	daysIn400Years     = 146097
	microsecondsPerDay = 86400 * 1_000_000
)

// makeBcpField строит выражение SELECT и поле bcp для колонки; ok=false — тип не поддержан
// (тогда таблица читается драйвером).
func makeBcpField(column Col, yearOffset int, fx *fixes) (expr string, field bcpField, ok bool) {
	quoted := qms(column.MsName)
	expr = quoted
	maxLen := column.MsLen
	switch {
	case column.MsType == "timestamp": // rowversion -> _version int4 = 1, как у платформы
		return expr, bcpField{hostType: "SQLBINARY", prefixLen: 2, dataLen: 8, encode: func(output wr, value []byte) error {
			if value == nil {
				putNull(output)
				return nil
			}
			putInt(output, 4, 1)
			return nil
		}}, true
	case column.MsType == "nvarchar" || column.MsType == "nchar" || column.MsType == "ntext":
		lengthText, prefixLen, dataLen := "max", 8, 0
		if maxLen > 0 && column.MsType != "ntext" {
			lengthText, prefixLen, dataLen = strconv.Itoa(maxLen), 2, maxLen
		}
		expr = fmt.Sprintf("cast(%s as varbinary(%s))", quoted, lengthText)
		if column.MsType == "ntext" {
			expr = fmt.Sprintf("cast(cast(%s as nvarchar(max)) as varbinary(max))", quoted)
		}
		toText := column.PgType == "text" || column.PgType == "varchar" || column.PgType == "bpchar"
		return expr, bcpField{hostType: "SQLBINARY", prefixLen: prefixLen, dataLen: dataLen, encode: func(output wr, value []byte) error {
			if value == nil {
				putNull(output)
				return nil
			}
			if toText {
				text := utf16to8(value)
				putLen(output, len(text))
				output.WriteString(text)
				return nil
			}
			writeUTF16(output, value, fx)
			return nil
		}}, true
	case column.PgType == "bool" && column.MsType == "bit":
		return expr, bcpField{hostType: "SQLBIT", prefixLen: 1, dataLen: 1, encode: func(output wr, value []byte) error {
			if value == nil {
				putNull(output)
				return nil
			}
			if len(value) != 1 {
				return fmt.Errorf("bit: длина %d", len(value))
			}
			putLen(output, 1)
			output.WriteByte(value[0] & 1)
			return nil
		}}, true
	case column.PgType == "bool" && column.MsType == "binary" && maxLen > 0:
		return expr, bcpField{hostType: "SQLBINARY", prefixLen: 2, dataLen: maxLen, encode: func(output wr, value []byte) error {
			if value == nil {
				putNull(output)
				return nil
			}
			flag := byte(0)
			for _, octet := range value {
				if octet != 0 {
					flag = 1
					break
				}
			}
			putLen(output, 1)
			output.WriteByte(flag)
			return nil
		}}, true
	case column.PgType == "bytea" && (column.MsType == "binary" || column.MsType == "varbinary" || column.MsType == "image"):
		prefixLen, dataLen := 2, maxLen
		if column.MsType == "image" || maxLen <= 0 {
			prefixLen, dataLen = 8, 0
			expr = fmt.Sprintf("cast(%s as varbinary(max))", quoted)
		}
		return expr, bcpField{hostType: "SQLBINARY", prefixLen: prefixLen, dataLen: dataLen, encode: func(output wr, value []byte) error {
			if value == nil {
				putNull(output)
				return nil
			}
			putLen(output, len(value))
			output.Write(value)
			return nil
		}}, true
	case column.PgType == "timestamp" && (column.MsType == "datetime2" || column.MsType == "datetime"):
		hostType := "SQLDATETIME2"
		if column.MsType == "datetime" {
			hostType = "SQLDATETIME"
		}
		datetime := column.MsType == "datetime"
		return expr, bcpField{hostType: hostType, prefixLen: 1, dataLen: 8, encode: func(output wr, value []byte) error {
			if value == nil {
				putNull(output)
				return nil
			}
			if len(value) != 8 {
				return fmt.Errorf("%s: длина %d вместо 8", column.MsType, len(value))
			}
			var days, micros int64
			if datetime {
				days = int64(int32(binary.LittleEndian.Uint32(value))) + days1900
				ticks := int64(binary.LittleEndian.Uint32(value[4:]))
				// Как go-mssqldb: трехсотые доли округляются до миллисекунды.
				millis := int64(float64(ticks%300)/0.3 + 0.5)
				micros = (ticks/300)*1_000_000 + millis*1000
			} else {
				ticks := int64(value[0]) | int64(value[1])<<8 | int64(value[2])<<16 | int64(value[3])<<24 | int64(value[4])<<32
				days = int64(value[5]) | int64(value[6])<<8 | int64(value[7])<<16
				micros = ticks / 10
			}
			var pgMicros int64
			if yearOffset%400 == 0 {
				// Сдвиг на целые 400-летия — ровно столько-то дней, как у AddDate.
				days -= int64(yearOffset/400) * daysIn400Years
				pgMicros = (days-daysTo2000)*microsecondsPerDay + micros
			} else {
				moment := time.Date(1, 1, 1, 0, 0, 0, 0, time.UTC).AddDate(0, 0, int(days)).Add(time.Duration(micros) * time.Microsecond)
				moment = moment.AddDate(-yearOffset, 0, 0)
				pgMicros = moment.UnixMicro() - pgEpoch
			}
			putInt(output, 8, uint64(pgMicros))
			return nil
		}}, true
	case column.PgType == "numeric" && (column.MsType == "numeric" || column.MsType == "decimal"):
		var numericBuf []byte
		return expr, bcpField{hostType: "SQLNUMERIC", prefixLen: 1, dataLen: 19, encode: func(output wr, value []byte) error {
			if value == nil {
				putNull(output)
				return nil
			}
			var err error
			numericBuf, err = numericFromMs(value, numericBuf)
			if err != nil {
				return err
			}
			putLen(output, len(numericBuf))
			output.Write(numericBuf)
			return nil
		}}, true
	case (column.PgType == "int2" || column.PgType == "int4" || column.PgType == "int8") &&
		(column.MsType == "int" || column.MsType == "bigint" || column.MsType == "smallint" || column.MsType == "tinyint"):
		hostTypes := map[string]string{"int": "SQLINT", "bigint": "SQLBIGINT", "smallint": "SQLSMALLINT", "tinyint": "SQLTINYINT"}
		msSizes := map[string]int{"int": 4, "bigint": 8, "smallint": 2, "tinyint": 1}
		pgSize := map[string]int{"int2": 2, "int4": 4, "int8": 8}[column.PgType]
		msSize := msSizes[column.MsType]
		unsigned := column.MsType == "tinyint"
		return expr, bcpField{hostType: hostTypes[column.MsType], prefixLen: 1, dataLen: msSize, encode: func(output wr, value []byte) error {
			if value == nil {
				putNull(output)
				return nil
			}
			var number int64
			switch {
			case unsigned:
				number = int64(value[0])
			case msSize == 2:
				number = int64(int16(binary.LittleEndian.Uint16(value)))
			case msSize == 4:
				number = int64(int32(binary.LittleEndian.Uint32(value)))
			default:
				number = int64(binary.LittleEndian.Uint64(value))
			}
			putInt(output, pgSize, uint64(number))
			return nil
		}}, true
	}
	return "", bcpField{}, false
}

// numericFromMs — двоичный numeric PostgreSQL из numeric MS SQL в раскладке bcp
// (точность, масштаб, знак, 16 байт модуля little-endian), без промежуточных объектов.
func numericFromMs(value []byte, buf []byte) ([]byte, error) {
	if len(value) != 19 {
		return nil, fmt.Errorf("numeric: длина %d вместо 19", len(value))
	}
	scale := int(value[1])
	negative := value[2] == 0
	low := binary.LittleEndian.Uint64(value[3:11])
	high := binary.LittleEndian.Uint64(value[11:19])
	// Десятичные цифры модуля (до 39).
	var digitsBuf [48]byte
	var digits []byte
	const tenPow19 = 10_000_000_000_000_000_000
	if high == 0 {
		digits = strconv.AppendUint(digitsBuf[:0], low, 10)
	} else {
		if high >= tenPow19 {
			return nil, fmt.Errorf("numeric: модуль вне 38 знаков")
		}
		quotient, remainder := bits.Div64(high, low, tenPow19)
		digits = strconv.AppendUint(digitsBuf[:0], quotient, 10)
		var tail [20]byte
		tailDigits := strconv.AppendUint(tail[:0], remainder, 10)
		for padding := len(tailDigits); padding < 19; padding++ {
			digits = append(digits, '0')
		}
		digits = append(digits, tailDigits...)
	}
	if len(digits) <= scale {
		var padded [48]byte
		zeros := scale + 1 - len(digits)
		for position := 0; position < zeros; position++ {
			padded[position] = '0'
		}
		copy(padded[zeros:], digits)
		digits = padded[:zeros+len(digits)]
	}
	return numericBinParts(negative, digits[:len(digits)-scale], digits[len(digits)-scale:], buf), nil
}

// bcpSource — строки задачи из процесса bcp.
type bcpSource struct {
	command    *exec.Cmd
	pipe       bcpOutput
	formatPath string
	reader     nativeReader
	fields     []bcpField
	output     tailBuffer
	columnHead [2]byte
	rows       int64
	waited     bool
	waitMu     sync.Mutex    // finish и abort могут прийти из разных горутин при ошибке записи
	exited     chan struct{} // bcp завершился, итог — в exitErr
	exitErr    error
}

// startBcp запускает bcp queryout для задачи. Пароль передается на stdin (bcp спрашивает его,
// если нет -P), поэтому в списке процессов его не видно.
func startBcp(ctx context.Context, query string, fields []bcpField, columnCount int, tuning readTuning) (*bcpSource, error) {
	if bcpLogin == nil {
		return nil, errors.New("-reader bcp: нет параметров входа")
	}
	formatFile, err := os.CreateTemp(bcpTempDir, "onec-mssql2pg-*.fmt")
	if err != nil {
		return nil, err
	}
	var formatText strings.Builder
	fmt.Fprintf(&formatText, "14.0\n%d\n", len(fields))
	for index, field := range fields {
		fmt.Fprintf(&formatText, "%d %s %d %d \"\" %d c%d \"\"\n", index+1, field.hostType, field.prefixLen, field.dataLen, index+1, index+1)
	}
	_, err = formatFile.WriteString(formatText.String())
	formatFile.Close()
	if err != nil {
		os.Remove(formatFile.Name())
		return nil, err
	}
	output, err := newBcpOutput()
	if err != nil {
		os.Remove(formatFile.Name())
		return nil, err
	}
	args := []string{query, "queryout", output.target(), "-f", formatFile.Name(), "-S", bcpLogin.server,
		"-U", bcpLogin.user, "-d", bcpLogin.database}
	args = append(args, bcpLogin.extraArgs...)
	source := &bcpSource{pipe: output, formatPath: formatFile.Name(), fields: fields, exited: make(chan struct{})}
	source.command = exec.CommandContext(ctx, bcpPath, args...)
	if tuning.lowPriority {
		lowPriorityCommand(source.command)
	}
	source.command.Stdin = strings.NewReader(bcpLogin.password + "\n")
	source.command.Stdout = &source.output
	source.command.Stderr = &source.output
	output.attach(source.command)
	bindChildToParent(source.command)
	if err := source.command.Start(); err != nil {
		output.close()
		os.Remove(formatFile.Name())
		return nil, fmt.Errorf("bcp: %w", err)
	}
	go func() {
		source.exitErr = source.command.Wait()
		close(source.exited)
	}()
	stream, err := output.started(source.exited)
	if err != nil {
		source.abort()
		<-source.exited
		return nil, fmt.Errorf("bcp: %v: %s", err, bcpErrorText(decodeBcpOutput(source.output.String())))
	}
	if tuning.limiter != nil || tuning.counter != nil {
		// Поток bcp по объему близок к TDS — его и меряем, и придерживаем.
		stream = &meteredReader{ctx: ctx, source: stream, limiter: tuning.limiter, counter: tuning.counter}
	}
	source.reader = nativeReader{source: stream, buffer: make([]byte, 1<<20)}
	binary.BigEndian.PutUint16(source.columnHead[:], uint16(columnCount))
	return source, nil
}

// writeRow читает строку из потока bcp и пишет ее в двоичный COPY; false — строки кончились.
func (source *bcpSource) writeRow(output wr) (bool, error) {
	more, err := source.reader.more()
	if err != nil || !more {
		return false, err
	}
	output.Write(source.columnHead[:])
	for index := range source.fields {
		field := &source.fields[index]
		value, err := source.reader.field(field.prefixLen)
		if err != nil {
			return false, fmt.Errorf("поле %d: %w", index+1, err)
		}
		if err := field.encode(output, value); err != nil {
			return false, fmt.Errorf("поле %d: %w", index+1, err)
		}
	}
	source.rows++
	return true, nil
}

// bcpRowsCopied — итог bcp: английский и русский вывод (bcp из ODBC 13/17 на русской Windows).
// «176184 rows copied.» или «Скопировано строк: 176184.»
var bcpRowsCopied = regexp.MustCompile(`(\d+) rows copied|Скопировано строк: (\d+)`)

// finish дожидается bcp и сверяет число строк с его итогом: ошибка посреди выгрузки иначе
// выглядела бы как конец данных.
func (source *bcpSource) finish() error {
	source.waitMu.Lock()
	defer source.waitMu.Unlock()
	if source.waited {
		return errors.New("bcp: выгрузка прервана")
	}
	defer os.Remove(source.formatPath)
	source.pipe.close()
	source.waited = true
	<-source.exited
	waitErr := source.exitErr
	text := decodeBcpOutput(source.output.String())
	if waitErr != nil {
		return fmt.Errorf("bcp: %v: %s", waitErr, bcpErrorText(text))
	}
	if strings.Contains(text, "Error =") {
		return fmt.Errorf("bcp: %s", bcpErrorText(text))
	}
	match := bcpRowsCopied.FindStringSubmatch(text)
	if match == nil {
		return fmt.Errorf("bcp: нет итога «rows copied»: %s", bcpErrorText(text))
	}
	if copied, _ := strconv.ParseInt(match[1]+match[2], 10, 64); copied != source.rows {
		return fmt.Errorf("bcp: выгружено %d строк, прочитано %d", copied, source.rows)
	}
	return nil
}

// abort останавливает bcp при ошибке.
func (source *bcpSource) abort() {
	source.waitMu.Lock()
	defer source.waitMu.Unlock()
	if source.waited {
		return
	}
	source.waited = true
	if source.command.Process != nil {
		source.command.Process.Kill()
	}
	source.pipe.close()
	<-source.exited
	os.Remove(source.formatPath)
}

// bcpErrorText — строки ошибок из вывода bcp (или его хвост).
func bcpErrorText(text string) string {
	var errorLines []string
	for _, line := range strings.Split(text, "\n") {
		if strings.Contains(line, "Error") || strings.Contains(line, "SQLState") {
			errorLines = append(errorLines, strings.TrimSpace(line))
		}
	}
	if len(errorLines) > 0 {
		return strings.Join(errorLines, "; ")
	}
	text = strings.TrimSpace(text)
	if len(text) > 500 {
		text = text[len(text)-500:]
	}
	return text
}

// tailBuffer хранит начало и конец вывода bcp: он пишет строку на каждую 1000 строк данных.
type tailBuffer struct {
	head bytes.Buffer
	tail []byte
}

const tailKeep = 16 << 10

func (buffer *tailBuffer) Write(chunk []byte) (int, error) {
	if buffer.head.Len() < tailKeep {
		room := tailKeep - buffer.head.Len()
		if room > len(chunk) {
			room = len(chunk)
		}
		buffer.head.Write(chunk[:room])
	}
	buffer.tail = append(buffer.tail, chunk...)
	if len(buffer.tail) > 2*tailKeep {
		buffer.tail = append(buffer.tail[:0], buffer.tail[len(buffer.tail)-tailKeep:]...)
	}
	return len(chunk), nil
}

func (buffer *tailBuffer) String() string {
	return buffer.head.String() + "\n...\n" + string(buffer.tail)
}

// nativeReader — разбор потока полей с префиксами длины поверх своего буфера: значение —
// срез буфера, действует до следующего чтения.
type nativeReader struct {
	source     io.Reader
	buffer     []byte
	start, end int
	eof        bool
}

// fill добивается, чтобы в буфере было не меньше need байт.
func (reader *nativeReader) fill(need int) error {
	if reader.end-reader.start >= need {
		return nil
	}
	if need > len(reader.buffer) {
		grown := make([]byte, need+need/2)
		reader.end = copy(grown, reader.buffer[reader.start:reader.end])
		reader.start = 0
		reader.buffer = grown
	} else if reader.start+need > len(reader.buffer) {
		reader.end = copy(reader.buffer, reader.buffer[reader.start:reader.end])
		reader.start = 0
	}
	for reader.end-reader.start < need {
		if reader.eof {
			return io.ErrUnexpectedEOF
		}
		count, err := reader.source.Read(reader.buffer[reader.end:])
		reader.end += count
		if err == io.EOF {
			reader.eof = true
		} else if err != nil {
			return err
		}
	}
	return nil
}

// more — есть ли еще данные (начало следующей строки).
func (reader *nativeReader) more() (bool, error) {
	err := reader.fill(1)
	if err == io.ErrUnexpectedEOF {
		return false, nil
	}
	return err == nil, err
}

func (reader *nativeReader) take(count int) ([]byte, error) {
	if err := reader.fill(count); err != nil {
		return nil, err
	}
	chunk := reader.buffer[reader.start : reader.start+count]
	reader.start += count
	return chunk, nil
}

// field читает префикс длины и значение; nil — NULL.
func (reader *nativeReader) field(prefixLen int) ([]byte, error) {
	prefix, err := reader.take(prefixLen)
	if err != nil {
		return nil, err
	}
	var length uint64
	switch prefixLen {
	case 1:
		length = uint64(prefix[0])
		if length == 0xFF {
			return nil, nil
		}
	case 2:
		length = uint64(binary.LittleEndian.Uint16(prefix))
		if length == 0xFFFF {
			return nil, nil
		}
	case 4:
		length = uint64(binary.LittleEndian.Uint32(prefix))
		if length == 0xFFFFFFFF {
			return nil, nil
		}
	case 8:
		length = binary.LittleEndian.Uint64(prefix)
		if length == ^uint64(0) {
			return nil, nil
		}
	}
	if length > 1<<31 {
		return nil, fmt.Errorf("длина поля %d: поток bcp разошелся с файлом формата", length)
	}
	value, err := reader.take(int(length))
	if err != nil {
		return nil, err
	}
	if value == nil {
		value = []byte{}
	}
	return value, nil
}

// bcpPlan — SELECT и поля bcp задачи; ok=false — в таблице есть колонка, которую bcp-путь не знает.
func bcpPlan(task Task, yearOffset int, fx *fixes, tuning readTuning) (query string, fields []bcpField, unsupported string) {
	table := task.T
	exprs := make([]string, len(table.Cols))
	fields = make([]bcpField, len(table.Cols))
	for index, column := range table.Cols {
		expr, field, ok := makeBcpField(column, yearOffset, fx)
		if !ok {
			return "", nil, fmt.Sprintf("%s (%s -> %s)", column.Name, column.MsType, column.PgType)
		}
		exprs[index], fields[index] = expr, field
	}
	query = fmt.Sprintf("select %s from %s with (nolock)", strings.Join(exprs, ", "), qms(table.MsName))
	if task.Where != "" {
		query += " where " + task.Where
	}
	return query + tuning.queryHint(), fields, ""
}

// rowSource — строки задачи для двоичного COPY: из драйвера или из bcp.
type rowSource interface {
	writeRow(output wr) (bool, error) // false — строки кончились
	finish() error                    // проверка, что источник дочитан без ошибок
	abort()                           // остановить при ошибке; после finish ничего не делает
}

// driverSource — чтение через database/sql (rows.Scan в приемники makeBinCol).
type driverSource struct {
	rows       *sql.Rows
	dests      []any
	encoders   []func(w wr) error
	table      *Table
	columnHead [2]byte
	closed     bool
	ctx        context.Context
	tuning     readTuning
	counted    countingWr // объем строк COPY — для ограничителя и замера (TDS драйвера не видно)
}

func (source *driverSource) writeRow(output wr) (bool, error) {
	if !source.rows.Next() {
		return false, nil
	}
	if err := source.rows.Scan(source.dests...); err != nil {
		return false, err
	}
	target := output
	metered := source.tuning.limiter != nil || source.tuning.counter != nil
	if metered {
		source.counted.inner, source.counted.count = output, 0
		target = &source.counted
	}
	target.Write(source.columnHead[:])
	for index, encoder := range source.encoders {
		if err := encoder(target); err != nil {
			return false, fmt.Errorf("%s: %w", source.table.Cols[index].Name, err)
		}
	}
	if metered {
		if source.tuning.counter != nil {
			source.tuning.counter(source.counted.count)
		}
		if err := source.tuning.limiter.wait(source.ctx, source.counted.count); err != nil {
			return false, err
		}
	}
	return true, nil
}

// countingWr пропускает запись в inner и считает байты.
type countingWr struct {
	inner wr
	count int
}

func (writer *countingWr) Write(chunk []byte) (int, error) {
	writer.count += len(chunk)
	return writer.inner.Write(chunk)
}

func (writer *countingWr) WriteByte(octet byte) error {
	writer.count++
	return writer.inner.WriteByte(octet)
}

func (writer *countingWr) WriteString(text string) (int, error) {
	writer.count += len(text)
	return writer.inner.WriteString(text)
}

func (writer *countingWr) AvailableBuffer() []byte { return writer.inner.AvailableBuffer() }

// readTuning — как читать источник: подсказка MAXDOP, низкий приоритет bcp, ограничитель
// байт/с и счетчик прочитанного (замер плана).
type readTuning struct {
	maxDop      int // 0 — без подсказки
	lowPriority bool
	limiter     *rateLimiter
	counter     func(count int)
}

// queryHint — OPTION (MAXDOP n) к запросу чтения: в общем с боем сервере параллельный план
// одного SELECT не занимает все ядра.
func (tuning readTuning) queryHint() string {
	if tuning.maxDop > 0 {
		return fmt.Sprintf(" option (maxdop %d)", tuning.maxDop)
	}
	return ""
}

// directTuning — настройки чтения для прямого пути (copy без -relay); задаются профилем и флагами.
var directTuning readTuning

func (source *driverSource) finish() error {
	source.closed = true
	err := source.rows.Err()
	source.rows.Close()
	return err
}

func (source *driverSource) abort() {
	if !source.closed {
		source.closed = true
		source.rows.Close()
	}
}

// bcpFallbackLogged — таблицы, о переходе которых на драйвер уже сказано в журнале.
var bcpFallbackLogged sync.Map

// openRowSource открывает чтение задачи: bcp, если выбран и все колонки ему знакомы, иначе драйвер.
func openRowSource(ctx context.Context, db *sql.DB, task Task, yearOffset int, fx *fixes, tuning readTuning) (rowSource, error) {
	table := task.T
	if readerKind == "bcp" {
		query, fields, unsupported := bcpPlan(task, yearOffset, fx, tuning)
		if unsupported == "" {
			source, err := startBcp(ctx, query, fields, len(table.Cols), tuning)
			if err != nil {
				return nil, fmt.Errorf("%s: %w", table.Name, err)
			}
			return source, nil
		}
		if _, seen := bcpFallbackLogged.LoadOrStore(table.Name, true); !seen {
			log.Printf("%s: колонка %s не читается через bcp — таблица идет драйвером", table.Name, unsupported)
		}
	}
	exprs := make([]string, len(table.Cols))
	source := &driverSource{table: table, dests: make([]any, len(table.Cols)), encoders: make([]func(w wr) error, len(table.Cols)),
		ctx: ctx, tuning: tuning}
	for index, column := range table.Cols {
		binColumn, err := makeBinCol(column, yearOffset, fx)
		if err != nil {
			return nil, fmt.Errorf("%s.%s: %w", table.Name, column.Name, err)
		}
		exprs[index], source.dests[index], source.encoders[index] = binColumn.expr, binColumn.dest, binColumn.enc
	}
	query := fmt.Sprintf("select %s from %s with (nolock)", strings.Join(exprs, ", "), qms(table.MsName))
	if task.Where != "" {
		query += " where " + task.Where
	}
	query += tuning.queryHint()
	rows, err := db.QueryContext(ctx, query)
	if err != nil {
		return nil, fmt.Errorf("%s: чтение: %w", table.Name, err)
	}
	source.rows = rows
	binary.BigEndian.PutUint16(source.columnHead[:], uint16(len(table.Cols)))
	return source, nil
}
