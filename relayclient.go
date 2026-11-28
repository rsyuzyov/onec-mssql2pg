package main

import (
	"bufio"
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/klauspost/compress/zstd"
)

// ---------- заливка (-relay) ----------
//
// -relay принимает один читатель или список: host1:port,host2:port. Части раздаются тому, у кого
// меньше активных частей на единицу веса (вес — суффикс =N: host:port=2 берет вдвое больше).
// Сбой соединения с читателем (не дозвонились, оборвалось посреди части) — читатель на
// relayDownPeriod считается недоступным, а часть переходит к другому:
//   - если до обрыва заливка не получила ни одного блока — прозрачно, внутри fetch;
//   - если блоки уже ушли в COPY — fetch возвращает relayTransportError{delivered: true}, и часть
//     повторяет целиком тот, кто ее запускал (runTask — новым COPY, fanin — всей таблицей заново,
//     транзакция старой попытки откатывается). Недолитых таблиц так не остается.
// Ошибку, о которой сообщил сам читатель (кадр E: ошибка SQL, bcp), не повторяем: на другом
// читателе она та же. С одним читателем повторов нет — поведение прежнее.

// relayDownPeriod — сколько читатель после сбоя соединения не получает новых частей, пока есть другие.
var relayDownPeriod = 30 * time.Second

// relayEndpoint — один читатель у источника.
type relayEndpoint struct {
	address   string
	weight    float64
	tlsConfig *tls.Config
	counters  relayCounters
	failures  atomic.Int64 // сбоев соединения
	downUntil atomic.Int64 // UnixNano: до этого момента читатель обходим
}

func (endpoint *relayEndpoint) down(now time.Time) bool {
	return now.UnixNano() < endpoint.downUntil.Load()
}

// relayClient — подключение заливки к читателям.
type relayClient struct {
	endpoints []*relayEndpoint
	token     []byte
	compress  string
	counters  relayCounters // по всем читателям
	tuning    readTuning    // MAXDOP и приоритет — уходят читателю в запросе; limiter — общий предел приема по сети здесь
	pickMutex sync.Mutex
}

// relay — читатель (читатели), через которого заливка берет строки (nil — читает MS SQL сама).
var relay *relayClient

// relayTarget — адрес и вес из списка -relay.
type relayTarget struct {
	address string
	weight  float64
}

// parseRelayList разбирает -relay: адреса host:port через запятую, у адреса — необязательный вес =N.
func parseRelayList(list string) ([]relayTarget, error) {
	var targets []relayTarget
	seen := map[string]bool{}
	for _, item := range strings.Split(list, ",") {
		item = strings.TrimSpace(item)
		if item == "" {
			continue
		}
		address, weightText, hasWeight := strings.Cut(item, "=")
		weight := 1.0
		if hasWeight {
			parsed, err := strconv.ParseFloat(strings.TrimSpace(weightText), 64)
			if err != nil || parsed <= 0 {
				return nil, fmt.Errorf("-relay: вес %q у %s — нужно положительное число", weightText, address)
			}
			weight = parsed
		}
		address = strings.TrimSpace(address)
		if _, _, err := net.SplitHostPort(address); err != nil {
			return nil, fmt.Errorf("-relay: %q — нужно host:port: %w", address, err)
		}
		if seen[address] {
			return nil, fmt.Errorf("-relay: адрес %s указан дважды", address)
		}
		seen[address] = true
		targets = append(targets, relayTarget{address: address, weight: weight})
	}
	if len(targets) == 0 {
		return nil, errors.New("-relay: пустой список читателей")
	}
	return targets, nil
}

// newRelayClient — клиент читателей из списка -relay; caFile — сертификат (или УЦ) читателей для TLS,
// пусто — без TLS. serverName — имя в сертификате; пусто — хост из адреса каждого читателя.
func newRelayClient(addressList, compress, caFile, serverName string) (*relayClient, error) {
	token, err := relayToken()
	if err != nil {
		return nil, err
	}
	if _, _, err := compressLevel(compress); err != nil {
		return nil, err
	}
	targets, err := parseRelayList(addressList)
	if err != nil {
		return nil, err
	}
	var pool *x509.CertPool
	if caFile != "" {
		pemData, err := os.ReadFile(caFile)
		if err != nil {
			return nil, fmt.Errorf("-relay-ca: %w", err)
		}
		pool = x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pemData) {
			return nil, fmt.Errorf("-relay-ca: в %s нет сертификатов PEM", caFile)
		}
	}
	client := &relayClient{token: token, compress: compress}
	for _, target := range targets {
		endpoint := &relayEndpoint{address: target.address, weight: target.weight}
		if pool != nil {
			name := serverName
			if name == "" {
				name, _, _ = net.SplitHostPort(target.address)
			}
			endpoint.tlsConfig = &tls.Config{RootCAs: pool, ServerName: name, MinVersion: tls.VersionTLS13}
		}
		client.endpoints = append(client.endpoints, endpoint)
	}
	return client, nil
}

// addresses — адреса читателей через запятую (для описи плана и журнала).
func (client *relayClient) addresses() string {
	var list []string
	for _, endpoint := range client.endpoints {
		list = append(list, endpoint.address)
	}
	return strings.Join(list, ",")
}

// relayAttempts — какие читатели уже пробовали для одной части (между повторами).
type relayAttempts struct {
	tried map[*relayEndpoint]bool
}

func newRelayAttempts() *relayAttempts { return &relayAttempts{tried: map[*relayEndpoint]bool{}} }

// exhausted — все читатели уже пробовали.
func (attempts *relayAttempts) exhausted(client *relayClient) bool {
	return attempts != nil && len(attempts.tried) >= len(client.endpoints)
}

// relayTransportError — сбой соединения с читателем (не ошибка, о которой сообщил он сам).
type relayTransportError struct {
	address   string
	delivered bool // заливка уже получила блоки этой части
	err       error
}

func (failure *relayTransportError) Error() string {
	return fmt.Sprintf("канал %s: %v", failure.address, failure.err)
}

func (failure *relayTransportError) Unwrap() error { return failure.err }

// retryablePart — часть стоит повторить целиком на другом читателе.
func retryablePart(err error, attempts *relayAttempts) bool {
	var transport *relayTransportError
	return relay != nil && errors.As(err, &transport) && !attempts.exhausted(relay)
}

// pick выбирает читатель для новой части и сразу засчитывает ему активную часть: наименьшая
// загрузка active/weight среди доступных и еще не пробованных; недоступные — только если других нет.
func (client *relayClient) pick(attempts *relayAttempts) *relayEndpoint {
	client.pickMutex.Lock()
	defer client.pickMutex.Unlock()
	now := time.Now()
	var best *relayEndpoint
	bestDown, bestLoad := true, 0.0
	for _, endpoint := range client.endpoints {
		if attempts != nil && attempts.tried[endpoint] {
			continue
		}
		isDown := endpoint.down(now)
		load := float64(endpoint.counters.active.Load()) / endpoint.weight
		if best == nil || (bestDown && !isDown) || (bestDown == isDown && load < bestLoad) {
			best, bestDown, bestLoad = endpoint, isDown, load
		}
	}
	if best != nil {
		best.counters.active.Add(1)
	}
	return best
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
func (client *relayClient) connect(ctx context.Context, endpoint *relayEndpoint) (*relaySession, error) {
	transport := func(err error) error { return &relayTransportError{address: endpoint.address, err: err} }
	dialer := net.Dialer{Timeout: relayHandshakeTO, KeepAlive: 30 * time.Second}
	rawConn, err := dialer.DialContext(ctx, "tcp", endpoint.address)
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, transport(err)
	}
	conn := rawConn
	if endpoint.tlsConfig != nil {
		conn = tls.Client(rawConn, endpoint.tlsConfig)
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
		var certificateErr *tls.CertificateVerificationError
		if errors.As(err, &certificateErr) {
			return fmt.Errorf("канал %s: %w", endpoint.address, err)
		}
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			return transport(errors.New("соединение с читателем оборвалось до конца части"))
		}
		return transport(err)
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
		return fail(fmt.Errorf("читатель %s: %s", endpoint.address, payload))
	}
	if kind != frameHello || len(payload) != len(relayMagic)+relayNonceSize || string(payload[:len(relayMagic)]) != relayMagic {
		return fail(fmt.Errorf("канал %s: на том конце не читатель onec-mssql2pg этой версии", endpoint.address))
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
		return fail(fmt.Errorf("читатель %s: %s", endpoint.address, payload))
	}
	if kind != frameAuthOK || !hmac.Equal(payload, relayProof(client.token, "server", serverNonce, clientNonce)) {
		return fail(fmt.Errorf("канал %s: читатель не подтвердил токен", endpoint.address))
	}
	return session, nil
}

// ping — каждый читатель доступен и токен подходит (запроса не шлет: читатель просто закроет
// соединение). Вернет ошибки по адресам; пустая карта — все доступны.
func (client *relayClient) ping(ctx context.Context) map[string]string {
	problems := map[string]string{}
	for _, endpoint := range client.endpoints {
		session, err := client.connect(ctx, endpoint)
		if err != nil {
			problems[endpoint.address] = err.Error()
			continue
		}
		session.close()
	}
	return problems
}

// fetch читает часть у наименее загруженного читателя (см. fetchWith) — для замера и тестов.
func (client *relayClient) fetch(ctx context.Context, task Task, yearOffset int, onBlock func(block []byte, rows int64) error) (relayTrailer, error) {
	return client.fetchWith(ctx, task, yearOffset, nil, onBlock)
}

// fetchWith читает часть и отдает блоки целых строк в onBlock (блок из blockPool переходит во
// владение onBlock). Сбой соединения до первого блока — часть уходит следующему читателю здесь же;
// после первого блока — relayTransportError{delivered: true}, повтор за вызывающим (attempts помнит,
// кого уже пробовали). attempts nil — новый набор на этот вызов.
func (client *relayClient) fetchWith(ctx context.Context, task Task, yearOffset int, attempts *relayAttempts,
	onBlock func(block []byte, rows int64) error) (relayTrailer, error) {
	if attempts == nil {
		attempts = newRelayAttempts()
	}
	var lastErr error
	for {
		endpoint := client.pick(attempts)
		if endpoint == nil {
			if lastErr == nil {
				lastErr = errors.New("канал: нет читателей")
			}
			return relayTrailer{}, lastErr
		}
		attempts.tried[endpoint] = true
		delivered := false
		trailer, err := client.fetchFrom(ctx, endpoint, task, yearOffset, func(block []byte, rows int64) error {
			delivered = true
			return onBlock(block, rows)
		})
		endpoint.counters.active.Add(-1)
		if err == nil {
			return trailer, nil
		}
		var transport *relayTransportError
		if ctx.Err() != nil || !errors.As(err, &transport) {
			return trailer, err
		}
		endpoint.failures.Add(1)
		endpoint.downUntil.Store(time.Now().Add(relayDownPeriod).UnixNano())
		transport.delivered = delivered
		lastErr = err
		if delivered || attempts.exhausted(client) {
			if !attempts.exhausted(client) {
				log.Printf("канал: %s [%d/%d]: %v — часть будет повторена целиком на другом читателе", task.T.Name, task.Part, task.Parts, err)
			}
			return trailer, err
		}
		log.Printf("канал: %s [%d/%d]: %v — часть переходит к другому читателю", task.T.Name, task.Part, task.Parts, err)
	}
}

// fetchFrom — одна попытка у одного читателя.
func (client *relayClient) fetchFrom(ctx context.Context, endpoint *relayEndpoint, task Task, yearOffset int,
	onBlock func(block []byte, rows int64) error) (relayTrailer, error) {
	var trailer relayTrailer
	session, err := client.connect(ctx, endpoint)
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
			wire := int64(len(payload)) + 5
			for _, counters := range []*relayCounters{&client.counters, &endpoint.counters} {
				counters.rawBytes.Add(int64(rawLength))
				counters.wireBytes.Add(wire)
				counters.rows.Add(rows)
			}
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
			endpoint.counters.parts.Add(1)
			return trailer, nil
		case frameError:
			return trailer, fmt.Errorf("читатель %s: %s", endpoint.address, payload)
		default:
			return trailer, fmt.Errorf("канал: неожиданный кадр %q", kind)
		}
	}
}

// summaryLines — сводка канала: итог и по каждому читателю (частей, строк, байт по сети, сбоев).
func (client *relayClient) summaryLines() []string {
	lines := []string{client.counters.summary()}
	if len(client.endpoints) < 2 && client.endpoints[0].failures.Load() == 0 {
		return lines
	}
	for _, endpoint := range client.endpoints {
		line := fmt.Sprintf("читатель %s: %s", endpoint.address, endpoint.counters.summary())
		if failures := endpoint.failures.Load(); failures > 0 {
			line += fmt.Sprintf(", сбоев соединения %d", failures)
		}
		lines = append(lines, line)
	}
	return lines
}
