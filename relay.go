package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"crypto/tls"
	"crypto/x509"
	"database/sql"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/klauspost/compress/zstd"
)

// Схема «читатель у источника — сжатие — сеть — писатель у PostgreSQL» (-mode serve и -relay).
//
// Когда сеть между MS SQL и PostgreSQL — 1–2 Гбит/с, заливка упирается в нее: ни TDS, ни протокол
// PostgreSQL поток не сжимают, а двоичный COPY таблиц 1С сжимается zstd в 3–30 раз. Тогда на хосте
// MS SQL запускается читатель (-mode serve): он читает части таблиц локально (драйвером или bcp),
// кодирует строки в двоичный COPY, сжимает блоки и отдает их по TCP. Заливка (-mode copy -relay)
// на хосте PostgreSQL строит план как обычно (каталог и границы частей — прямым запросом к MS SQL,
// это мало данных), а строки каждой части берет у читателя: распаковывает и пишет тем же
// BEGIN; TRUNCATE; COPY ... FREEZE; COMMIT. Соединение — одно на часть таблицы.
//
// Протокол — кадры «тип (1 байт), длина (4 байта BE), содержимое»:
//
//	читатель → H: метка протокола и случайное число читателя (32 байта)
//	заливка  → A: метка, случайное число заливки, HMAC-SHA256(токен, "client" | оба числа)
//	читатель → K: HMAC-SHA256(токен, "server" | оба числа) — заливка проверяет, что читатель свой
//	заливка  → Q: запрос (JSON): задача (таблица, колонки, условие части), сдвиг лет, сжатие
//	читатель → D: блок целых строк: способ сжатия (1), длина без сжатия (4), строк (4), данные
//	читатель → F: итог (JSON): строк, байт без сжатия, исправлений; или E: текст ошибки
//
// Токен в сеть не уходит. Без F часть не считается прочитанной: обрыв соединения — ошибка задачи,
// и транзакция таблицы откатывается.

const (
	relayMagic     = "onec-mssql2pg/relay/1"
	relayNonceSize = 32
	relayMaxFrame  = 1<<30 + 64 // строка 1С с хранилищем значения может весить сотни МБ

	frameHello   = 'H'
	frameAuth    = 'A'
	frameAuthOK  = 'K'
	frameRequest = 'Q'
	frameData    = 'D'
	frameFinish  = 'F'
	frameError   = 'E'

	codecNone = 0
	codecZstd = 1
)

// relayHandshakeTO — срок на подключение и приветствие (переменная — для тестов).
var relayHandshakeTO = 30 * time.Second

// relayRequest — что прочитать.
type relayRequest struct {
	Task       Task   `json:"task"`
	YearOffset int    `json:"yearOffset"`
	Compress   string `json:"compress"` // none | fastest | default | better | best
	// Профиль бережного чтения (gentle): OPTION (MAXDOP n) и bcp с низким приоритетом. Читатель
	// прежней версии эти поля не знает и просто читает как раньше.
	MaxDop      int  `json:"maxDop,omitempty"`
	LowPriority bool `json:"lowPriority,omitempty"`
}

// relayTrailer — итог части у читателя.
type relayTrailer struct {
	Rows     int64 `json:"rows"`
	RawBytes int64 `json:"rawBytes"`
	NulChars int64 `json:"nulChars"`
}

// writeFrame пишет кадр из одного или нескольких кусков содержимого.
func writeFrame(output *bufio.Writer, kind byte, pieces ...[]byte) error {
	total := 0
	for _, piece := range pieces {
		total += len(piece)
	}
	var head [5]byte
	head[0] = kind
	binary.BigEndian.PutUint32(head[1:], uint32(total))
	if _, err := output.Write(head[:]); err != nil {
		return err
	}
	for _, piece := range pieces {
		if _, err := output.Write(piece); err != nil {
			return err
		}
	}
	return nil
}

// readFrame читает кадр в scratch (растет при нужде); содержимое действует до следующего вызова.
func readFrame(input *bufio.Reader, scratch []byte) (kind byte, payload []byte, err error) {
	var head [5]byte
	if _, err := io.ReadFull(input, head[:]); err != nil {
		return 0, scratch, err
	}
	length := binary.BigEndian.Uint32(head[1:])
	if length > relayMaxFrame {
		return 0, scratch, fmt.Errorf("кадр %c длиной %d: больше предела", head[0], length)
	}
	if cap(scratch) < int(length) {
		scratch = make([]byte, length)
	}
	payload = scratch[:length]
	if _, err := io.ReadFull(input, payload); err != nil {
		if err == io.EOF {
			err = io.ErrUnexpectedEOF
		}
		return 0, scratch, err
	}
	return head[0], payload, nil
}

func relayProof(token []byte, side string, serverNonce, clientNonce []byte) []byte {
	mac := hmac.New(sha256.New, token)
	mac.Write([]byte(relayMagic))
	mac.Write([]byte(side))
	mac.Write(serverNonce)
	mac.Write(clientNonce)
	return mac.Sum(nil)
}

// relayToken — общий токен канала из переменной окружения RELAY_TOKEN (не из командной строки).
func relayToken() ([]byte, error) {
	token := os.Getenv("RELAY_TOKEN")
	if len(token) < 16 {
		return nil, errors.New("нужна переменная окружения RELAY_TOKEN — общий токен канала, не короче 16 символов")
	}
	return []byte(token), nil
}

// compressLevel — уровень zstd по имени; ok=false — без сжатия.
func compressLevel(name string) (zstd.EncoderLevel, bool, error) {
	if name == "none" {
		return 0, false, nil
	}
	known, level := zstd.EncoderLevelFromString(name)
	if !known {
		return 0, false, fmt.Errorf("-compress: none | fastest | default | better | best, получено %q", name)
	}
	return level, true, nil
}

// relayCounters — сколько прошло через канал (для журнала и замеров).
type relayCounters struct {
	rawBytes  atomic.Int64
	wireBytes atomic.Int64
	rows      atomic.Int64
	active    atomic.Int64
	parts     atomic.Int64
}

func (counters *relayCounters) summary() string {
	raw, wire := counters.rawBytes.Load(), counters.wireBytes.Load()
	ratio := 0.0
	if wire > 0 {
		ratio = float64(raw) / float64(wire)
	}
	return fmt.Sprintf("частей %d, строк %d, COPY %.0f МБ, по сети %.0f МБ (сжатие ×%.1f)",
		counters.parts.Load(), counters.rows.Load(), float64(raw)/(1<<20), float64(wire)/(1<<20), ratio)
}

// ---------- читатель (-mode serve) ----------

// relayServer — читатель у источника.
type relayServer struct {
	token      []byte
	allowed    []*net.IPNet // пусто — любой адрес (токен проверяется всегда)
	tlsConfig  *tls.Config
	maxStreams int
	// openSource открывает строки задачи; в бою — openRowSource поверх локального MS SQL.
	openSource func(ctx context.Context, task Task, yearOffset int, fx *fixes, tuning readTuning) (rowSource, error)
	counters   relayCounters
	limiter    *rateLimiter // -net-limit читателя: общий предел отдачи в сеть, байт/с (nil — без предела)
}

// parseAllowed разбирает список адресов и сетей через запятую (192.168.1.5, 10.0.0.0/8).
func parseAllowed(list string) ([]*net.IPNet, error) {
	var networks []*net.IPNet
	for _, item := range strings.Split(list, ",") {
		item = strings.TrimSpace(item)
		if item == "" {
			continue
		}
		if !strings.Contains(item, "/") {
			if ip := net.ParseIP(item); ip != nil && ip.To4() != nil {
				item += "/32"
			} else {
				item += "/128"
			}
		}
		_, network, err := net.ParseCIDR(item)
		if err != nil {
			return nil, fmt.Errorf("-relay-allow: %q: %w", item, err)
		}
		networks = append(networks, network)
	}
	return networks, nil
}

func (server *relayServer) permitted(address net.Addr) bool {
	if len(server.allowed) == 0 {
		return true
	}
	tcpAddress, ok := address.(*net.TCPAddr)
	if !ok {
		return false
	}
	for _, network := range server.allowed {
		if network.Contains(tcpAddress.IP) {
			return true
		}
	}
	return false
}

// serve принимает соединения, пока не закрыт listener или не отменен ctx.
func (server *relayServer) serve(ctx context.Context, listener net.Listener) error {
	if server.maxStreams <= 0 {
		server.maxStreams = 64
	}
	slots := make(chan struct{}, server.maxStreams)
	stop := context.AfterFunc(ctx, func() { listener.Close() })
	defer stop()
	var wait sync.WaitGroup
	defer wait.Wait()
	for {
		conn, err := listener.Accept()
		if err != nil {
			if ctx.Err() != nil || errors.Is(err, net.ErrClosed) {
				return nil
			}
			var netErr net.Error
			if errors.As(err, &netErr) && netErr.Timeout() {
				time.Sleep(100 * time.Millisecond)
				continue
			}
			return err
		}
		if !server.permitted(conn.RemoteAddr()) {
			log.Printf("канал: отказ %s — адрес не в -relay-allow", conn.RemoteAddr())
			conn.Close()
			continue
		}
		wait.Add(1)
		go func() {
			defer wait.Done()
			server.handle(ctx, conn, slots)
		}()
	}
}

func (server *relayServer) handle(ctx context.Context, rawConn net.Conn, slots chan struct{}) {
	defer rawConn.Close()
	if tcpConn, ok := rawConn.(*net.TCPConn); ok {
		tcpConn.SetKeepAlive(true)
		tcpConn.SetKeepAlivePeriod(30 * time.Second)
	}
	conn := rawConn
	if server.tlsConfig != nil {
		conn = tls.Server(rawConn, server.tlsConfig)
	}
	conn.SetDeadline(time.Now().Add(relayHandshakeTO))
	input := bufio.NewReaderSize(conn, 64<<10)
	var sink io.Writer = conn
	if server.limiter != nil {
		sink = &meteredWriter{ctx: ctx, target: conn, limiter: server.limiter}
	}
	output := bufio.NewWriterSize(sink, 1<<20)
	fail := func(text string) {
		writeFrame(output, frameError, []byte(text))
		output.Flush()
	}
	serverNonce := make([]byte, relayNonceSize)
	rand.Read(serverNonce)
	if err := writeFrame(output, frameHello, []byte(relayMagic), serverNonce); err != nil {
		return
	}
	if err := output.Flush(); err != nil {
		return
	}
	kind, payload, err := readFrame(input, nil)
	if err != nil || kind != frameAuth || len(payload) != len(relayMagic)+relayNonceSize+sha256.Size ||
		string(payload[:len(relayMagic)]) != relayMagic {
		if err == nil {
			fail("канал: неверное приветствие")
		}
		return
	}
	clientNonce := append([]byte(nil), payload[len(relayMagic):len(relayMagic)+relayNonceSize]...)
	clientProof := payload[len(relayMagic)+relayNonceSize:]
	if subtle.ConstantTimeCompare(clientProof, relayProof(server.token, "client", serverNonce, clientNonce)) != 1 {
		log.Printf("канал: отказ %s — неверный токен", rawConn.RemoteAddr())
		time.Sleep(time.Second) // перебор токена — не быстрее раза в секунду на соединение
		fail("канал: неверный токен")
		return
	}
	writeFrame(output, frameAuthOK, relayProof(server.token, "server", serverNonce, clientNonce))
	if err := output.Flush(); err != nil {
		return
	}
	kind, payload, err = readFrame(input, nil)
	if err != nil || kind != frameRequest {
		if err == nil {
			fail("канал: ожидался запрос")
		}
		return
	}
	var request relayRequest
	if err := json.Unmarshal(payload, &request); err != nil || request.Task.T == nil {
		fail(fmt.Sprintf("канал: разбор запроса: %v", err))
		return
	}
	conn.SetDeadline(time.Time{})

	select {
	case slots <- struct{}{}:
		defer func() { <-slots }()
	case <-ctx.Done():
		return
	}
	streamCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	// Заливка после запроса ничего не шлет: конец чтения с ее стороны — обрыв, чтение части снимается.
	go func() {
		var probe [1]byte
		input.Read(probe[:])
		cancel()
	}()
	server.counters.active.Add(1)
	defer server.counters.active.Add(-1)
	started := time.Now()
	trailer, wireBytes, err := server.stream(streamCtx, request, output)
	task := request.Task
	if err != nil {
		if streamCtx.Err() != nil && ctx.Err() == nil {
			// Заливка закрыла соединение сама (замер плана, отмена, ошибка записи у нее) — не ошибка читателя.
			log.Printf("прервано заливкой %s [%d/%d]: прочитано %d строк", task.T.Name, task.Part, task.Parts, trailer.Rows)
			return
		}
		log.Printf("ОШИБКА %s [%d/%d]: %v", task.T.Name, task.Part, task.Parts, err)
		if streamCtx.Err() == nil {
			fail(fmt.Sprintf("%s [%d/%d]: %v", task.T.Name, task.Part, task.Parts, err))
		}
		return
	}
	server.counters.parts.Add(1)
	if elapsed := time.Since(started); elapsed > 10*time.Second || task.Parts > 1 {
		ratio := float64(trailer.RawBytes) / float64(max(wireBytes, 1))
		log.Printf("отдано %s [%d/%d]: %d строк, COPY %.0f МБ, по сети %.0f МБ (×%.1f) за %s", task.T.Name, task.Part, task.Parts,
			trailer.Rows, float64(trailer.RawBytes)/(1<<20), float64(wireBytes)/(1<<20), ratio, elapsed.Round(time.Second))
	}
}

// rawBlock — блок целых строк двоичного COPY.
type rawBlock struct {
	data []byte
	rows int64
}

// stream читает часть и отдает ее блоками: чтение и кодирование строк — в одной горутине,
// сжатие и запись в сеть — в другой.
func (server *relayServer) stream(ctx context.Context, request relayRequest, output *bufio.Writer) (relayTrailer, int64, error) {
	var trailer relayTrailer
	level, compressed, err := compressLevel(request.Compress)
	if err != nil {
		return trailer, 0, err
	}
	var encoder *zstd.Encoder
	if compressed {
		encoder, err = zstd.NewWriter(nil, zstd.WithEncoderLevel(level), zstd.WithEncoderConcurrency(1), zstd.WithEncoderCRC(true))
		if err != nil {
			return trailer, 0, err
		}
		defer encoder.Close()
	}
	var fx fixes
	source, err := server.openSource(ctx, request.Task, request.YearOffset, &fx, readTuning{maxDop: request.MaxDop, lowPriority: request.LowPriority})
	if err != nil {
		return trailer, 0, err
	}
	defer source.abort()

	blocks := make(chan rawBlock, 2)
	var wireBytes int64
	writerDone := make(chan error, 1)
	go func() {
		var writeErr error
		var packed []byte
		var head [9]byte
		for block := range blocks {
			if writeErr == nil {
				codec, body := byte(codecNone), block.data
				if encoder != nil {
					packed = encoder.EncodeAll(block.data, packed[:0])
					if len(packed) < len(block.data) {
						codec, body = codecZstd, packed
					}
				}
				head[0] = codec
				binary.BigEndian.PutUint32(head[1:5], uint32(len(block.data)))
				binary.BigEndian.PutUint32(head[5:9], uint32(block.rows))
				writeErr = writeFrame(output, frameData, head[:], body)
				wireBytes += int64(len(body)) + 5 + int64(len(head))
				server.counters.wireBytes.Add(int64(len(body)) + 5 + int64(len(head)))
			}
			blockPool.Put(block.data[:0])
		}
		writerDone <- writeErr
	}()

	buffer := bytes.NewBuffer(newBlock())
	var blockRows int64
	send := func() bool {
		if buffer.Len() == 0 {
			return true
		}
		block := rawBlock{data: buffer.Bytes(), rows: blockRows}
		trailer.RawBytes += int64(len(block.data))
		server.counters.rawBytes.Add(int64(len(block.data)))
		server.counters.rows.Add(blockRows)
		buffer, blockRows = bytes.NewBuffer(newBlock()), 0
		select {
		case blocks <- block:
			return true
		case <-ctx.Done():
			blockPool.Put(block.data[:0])
			return false
		}
	}
	var readErr error
	for {
		more, err := source.writeRow(buffer)
		if err != nil {
			readErr = err
			break
		}
		if !more {
			break
		}
		trailer.Rows++
		blockRows++
		if buffer.Len() >= faninBlock && !send() {
			readErr = ctx.Err()
			break
		}
	}
	if readErr == nil {
		readErr = source.finish()
	}
	if readErr == nil && !send() {
		readErr = ctx.Err()
	}
	close(blocks)
	writeErr := <-writerDone
	if readErr != nil {
		return trailer, wireBytes, readErr
	}
	if writeErr != nil {
		return trailer, wireBytes, fmt.Errorf("отдача: %w", writeErr)
	}
	trailer.NulChars = fx.nulChars
	encoded, _ := json.Marshal(trailer)
	if err := writeFrame(output, frameFinish, encoded); err != nil {
		return trailer, wireBytes, fmt.Errorf("отдача: %w", err)
	}
	if err := output.Flush(); err != nil {
		return trailer, wireBytes, fmt.Errorf("отдача: %w", err)
	}
	return trailer, wireBytes, nil
}

// serverTLS — TLS читателя из файлов сертификата и ключа (PEM); оба пустые — без TLS.
func serverTLS(certFile, keyFile string) (*tls.Config, error) {
	if certFile == "" && keyFile == "" {
		return nil, nil
	}
	certificate, err := tls.LoadX509KeyPair(certFile, keyFile)
	if err != nil {
		return nil, fmt.Errorf("-relay-cert/-relay-key: %w", err)
	}
	return &tls.Config{Certificates: []tls.Certificate{certificate}, MinVersion: tls.VersionTLS13}, nil
}

// runRelayServe — режим serve: слушает адрес и отдает части таблиц.
func runRelayServe(ctx context.Context, db *sql.DB, listenAddress, allowList, certFile, keyFile string, maxStreams int, netLimit float64) error {
	if listenAddress == "" {
		return errors.New("-listen: адрес и порт читателя, например 10.0.0.5:5480 (адрес — тот, что смотрит в сторону PostgreSQL)")
	}
	token, err := relayToken()
	if err != nil {
		return err
	}
	allowed, err := parseAllowed(allowList)
	if err != nil {
		return err
	}
	tlsConfig, err := serverTLS(certFile, keyFile)
	if err != nil {
		return err
	}
	server := &relayServer{token: token, allowed: allowed, tlsConfig: tlsConfig, maxStreams: maxStreams,
		limiter: newRateLimiter(netLimit),
		openSource: func(ctx context.Context, task Task, yearOffset int, fx *fixes, tuning readTuning) (rowSource, error) {
			return openRowSource(ctx, db, task, yearOffset, fx, tuning)
		}}
	listener, err := net.Listen("tcp", listenAddress)
	if err != nil {
		return err
	}
	log.Printf("читатель слушает %s (чтение: %s, TLS: %v, разрешено: %s, предел отдачи: %s)", listener.Addr(), readerKind, tlsConfig != nil,
		orAny(allowList), formatRate(netLimit))
	go func() {
		tick := time.NewTicker(30 * time.Second)
		defer tick.Stop()
		var lastWire int64
		for range tick.C {
			wire := server.counters.wireBytes.Load()
			if active := server.counters.active.Load(); active > 0 || wire != lastWire {
				log.Printf("канал: потоков %d, %s, %.1f МБ/с по сети за 30 с", active, server.counters.summary(), float64(wire-lastWire)/(1<<20)/30)
			}
			lastWire = wire
		}
	}()
	return server.serve(ctx, listener)
}

func orAny(list string) string {
	if strings.TrimSpace(list) == "" {
		return "любой адрес"
	}
	return list
}

// ---------- заливка (-relay) ----------

// relayClient — подключение заливки к читателю.
type relayClient struct {
	address   string
	token     []byte
	tlsConfig *tls.Config
	compress  string
	counters  relayCounters
	tuning    readTuning // MAXDOP и приоритет — уходят читателю в запросе; limiter — предел приема по сети здесь
}

// relay — читатель, через которого заливка берет строки (nil — читает MS SQL сама).
var relay *relayClient

// newRelayClient — клиент читателя; caFile — сертификат (или УЦ) читателя для TLS, пусто — без TLS.
func newRelayClient(address, compress, caFile, serverName string) (*relayClient, error) {
	token, err := relayToken()
	if err != nil {
		return nil, err
	}
	if _, _, err := compressLevel(compress); err != nil {
		return nil, err
	}
	client := &relayClient{address: address, token: token, compress: compress}
	if caFile != "" {
		pemData, err := os.ReadFile(caFile)
		if err != nil {
			return nil, fmt.Errorf("-relay-ca: %w", err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pemData) {
			return nil, fmt.Errorf("-relay-ca: в %s нет сертификатов PEM", caFile)
		}
		if serverName == "" {
			serverName, _, _ = net.SplitHostPort(address)
		}
		client.tlsConfig = &tls.Config{RootCAs: pool, ServerName: serverName, MinVersion: tls.VersionTLS13}
	}
	return client, nil
}

// relaySession — соединение с читателем после взаимной проверки токена.
type relaySession struct {
	rawConn net.Conn
	conn    net.Conn
	input   *bufio.Reader
	output  *bufio.Writer
	stop    func() bool
	wrap    func(error) error
}

func (session *relaySession) close() {
	session.stop()
	session.rawConn.Close()
}

// connect — подключение и приветствие: читатель свой (знает токен), и мы свои для него.
func (client *relayClient) connect(ctx context.Context) (*relaySession, error) {
	dialer := net.Dialer{Timeout: relayHandshakeTO, KeepAlive: 30 * time.Second}
	rawConn, err := dialer.DialContext(ctx, "tcp", client.address)
	if err != nil {
		return nil, fmt.Errorf("канал: %w", err)
	}
	conn := rawConn
	if client.tlsConfig != nil {
		conn = tls.Client(rawConn, client.tlsConfig)
	}
	session := &relaySession{rawConn: rawConn, conn: conn, stop: context.AfterFunc(ctx, func() { rawConn.Close() })}
	conn.SetDeadline(time.Now().Add(relayHandshakeTO))
	var wire io.Reader = conn
	if client.tuning.limiter != nil {
		// Прием придерживается — читатель упирается в окно TCP и сам сбавляет ход.
		wire = &meteredReader{ctx: ctx, source: conn, limiter: client.tuning.limiter}
	}
	session.input = bufio.NewReaderSize(wire, 1<<20)
	session.output = bufio.NewWriterSize(conn, 64<<10)
	session.wrap = func(err error) error {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			return errors.New("канал: соединение с читателем оборвалось до конца части")
		}
		return fmt.Errorf("канал: %w", err)
	}
	fail := func(err error) (*relaySession, error) {
		session.close()
		return nil, err
	}
	input, output := session.input, session.output
	kind, payload, err := readFrame(input, nil)
	if err != nil {
		return fail(session.wrap(err))
	}
	if kind == frameError {
		return fail(fmt.Errorf("читатель: %s", payload))
	}
	if kind != frameHello || len(payload) != len(relayMagic)+relayNonceSize || string(payload[:len(relayMagic)]) != relayMagic {
		return fail(errors.New("канал: на том конце не читатель onec-mssql2pg этой версии"))
	}
	serverNonce := append([]byte(nil), payload[len(relayMagic):]...)
	clientNonce := make([]byte, relayNonceSize)
	rand.Read(clientNonce)
	writeFrame(output, frameAuth, []byte(relayMagic), clientNonce, relayProof(client.token, "client", serverNonce, clientNonce))
	if err := output.Flush(); err != nil {
		return fail(session.wrap(err))
	}
	kind, payload, err = readFrame(input, nil)
	if err != nil {
		return fail(session.wrap(err))
	}
	if kind == frameError {
		return fail(fmt.Errorf("читатель: %s", payload))
	}
	if kind != frameAuthOK || !hmac.Equal(payload, relayProof(client.token, "server", serverNonce, clientNonce)) {
		return fail(errors.New("канал: читатель не подтвердил токен"))
	}
	return session, nil
}

// ping — читатель доступен и токен подходит (запроса не шлет: читатель просто закроет соединение).
func (client *relayClient) ping(ctx context.Context) error {
	session, err := client.connect(ctx)
	if err != nil {
		return err
	}
	session.close()
	return nil
}

// fetch читает часть у читателя и отдает блоки целых строк в onBlock (блок из blockPool переходит
// во владение onBlock). Ошибка — если читатель сообщил о ней или соединение оборвалось до итога.
func (client *relayClient) fetch(ctx context.Context, task Task, yearOffset int, onBlock func(block []byte, rows int64) error) (relayTrailer, error) {
	var trailer relayTrailer
	session, err := client.connect(ctx)
	if err != nil {
		return trailer, err
	}
	defer session.close()
	conn, input, output, wrap := session.conn, session.input, session.output, session.wrap
	var kind byte
	var payload []byte
	request, err := json.Marshal(relayRequest{Task: task, YearOffset: yearOffset, Compress: client.compress,
		MaxDop: client.tuning.maxDop, LowPriority: client.tuning.lowPriority})
	if err != nil {
		return trailer, err
	}
	writeFrame(output, frameRequest, request)
	if err := output.Flush(); err != nil {
		return trailer, wrap(err)
	}
	conn.SetDeadline(time.Time{})

	decoder, err := zstd.NewReader(nil, zstd.WithDecoderConcurrency(1), zstd.WithDecodeAllCapLimit(true),
		zstd.WithDecoderMaxMemory(relayMaxFrame))
	if err != nil {
		return trailer, err
	}
	defer decoder.Close()
	var scratch []byte
	var gotRows, gotBytes int64
	for {
		kind, payload, err = readFrame(input, scratch)
		scratch = payload[:0]
		if err != nil {
			return trailer, wrap(err)
		}
		switch kind {
		case frameData:
			if len(payload) < 9 {
				return trailer, errors.New("канал: короткий кадр данных")
			}
			codec := payload[0]
			rawLength := int(binary.BigEndian.Uint32(payload[1:5]))
			rows := int64(binary.BigEndian.Uint32(payload[5:9]))
			body := payload[9:]
			block := newBlock()
			if cap(block) < rawLength {
				block = make([]byte, 0, rawLength)
			}
			switch codec {
			case codecNone:
				block = append(block, body...)
			case codecZstd:
				block, err = decoder.DecodeAll(body, block[:0])
				if err != nil {
					return trailer, fmt.Errorf("канал: распаковка: %w", err)
				}
			default:
				return trailer, fmt.Errorf("канал: неизвестный способ сжатия %d", codec)
			}
			if len(block) != rawLength {
				return trailer, fmt.Errorf("канал: блок %d байт вместо %d", len(block), rawLength)
			}
			gotRows += rows
			gotBytes += int64(rawLength)
			client.counters.rawBytes.Add(int64(rawLength))
			client.counters.wireBytes.Add(int64(len(payload)) + 5)
			client.counters.rows.Add(rows)
			if err := onBlock(block, rows); err != nil {
				return trailer, err
			}
		case frameFinish:
			if err := json.Unmarshal(payload, &trailer); err != nil {
				return trailer, fmt.Errorf("канал: итог: %w", err)
			}
			if trailer.Rows != gotRows || trailer.RawBytes != gotBytes {
				return trailer, fmt.Errorf("канал: читатель отдал %d строк (%d байт), получено %d (%d байт)",
					trailer.Rows, trailer.RawBytes, gotRows, gotBytes)
			}
			client.counters.parts.Add(1)
			return trailer, nil
		case frameError:
			return trailer, fmt.Errorf("читатель: %s", payload)
		default:
			return trailer, fmt.Errorf("канал: неожиданный кадр %q", kind)
		}
	}
}

// readEnvFromStdin читает переменные окружения NAME=value со stdin до пустой строки или конца:
// так пароль и токен попадают в процесс на удаленном хосте через stdin ssh, минуя командную
// строку и файлы.
func readEnvFromStdin(input io.Reader) error {
	scanner := bufio.NewScanner(input)
	scanner.Buffer(make([]byte, 64<<10), 1<<20)
	for scanner.Scan() {
		line := strings.TrimRight(scanner.Text(), "\r")
		if line == "" {
			return nil
		}
		name, value, found := strings.Cut(line, "=")
		if !found || !validEnvName(name) {
			return fmt.Errorf("-env-stdin: строка без NAME=value (имя %q)", name)
		}
		if err := os.Setenv(name, value); err != nil {
			return err
		}
	}
	return scanner.Err()
}

func validEnvName(name string) bool {
	if name == "" {
		return false
	}
	for position, symbol := range name {
		isLetter := symbol == '_' || (symbol >= 'A' && symbol <= 'Z') || (symbol >= 'a' && symbol <= 'z')
		if !isLetter && (position == 0 || symbol < '0' || symbol > '9') {
			return false
		}
	}
	return true
}
