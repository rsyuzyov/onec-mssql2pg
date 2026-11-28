package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"fmt"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

// fakeSource — строки двоичного COPY без MS SQL: строка i — две колонки, int4 i и текст.
type fakeSource struct {
	total, produced int
	failAt          int // >0 — ошибка чтения на этой строке
}

func (source *fakeSource) writeRow(output wr) (bool, error) {
	if source.produced >= source.total {
		return false, nil
	}
	if source.failAt > 0 && source.produced == source.failAt {
		return false, errors.New("сбой источника")
	}
	output.Write([]byte{0, 2})
	putInt(output, 4, uint64(source.produced))
	text := fmt.Sprintf("строка %d повторяющийся текст повторяющийся текст", source.produced)
	putLen(output, len(text))
	output.WriteString(text)
	source.produced++
	return true, nil
}
func (source *fakeSource) finish() error { return nil }
func (source *fakeSource) abort()        {}

// expectedRows — те же строки, что отдает fakeSource, одним куском.
func expectedRows(total int) []byte {
	buffer := bytes.NewBuffer(nil)
	source := &fakeSource{total: total}
	for {
		more, _ := source.writeRow(buffer)
		if !more {
			return buffer.Bytes()
		}
	}
}

func startTestServer(t *testing.T, server *relayServer, listener net.Listener) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	finished := make(chan struct{})
	go func() {
		server.serve(ctx, listener)
		close(finished)
	}()
	t.Cleanup(func() {
		cancel()
		<-finished
	})
}

func newTestPair(t *testing.T, rows, failAt int, compress string) (*relayServer, *relayClient) {
	t.Helper()
	return newConfiguredTestPair(t, rows, failAt, compress, nil)
}

// newConfiguredTestPair — как newTestPair, но configure меняет читателя ДО запуска serve: поля relayServer
// читаются горутинами соединений без блокировок, и правка после старта — гонка (go test -race).
func newConfiguredTestPair(t *testing.T, rows, failAt int, compress string, configure func(*relayServer)) (*relayServer, *relayClient) {
	t.Helper()
	token := []byte("test-token-0123456789")
	server := &relayServer{token: token, openSource: func(ctx context.Context, task Task, yearOffset int, fx *fixes, tuning readTuning) (rowSource, error) {
		fx.nulChars = 3
		return &fakeSource{total: rows, failAt: failAt}, nil
	}}
	if configure != nil {
		configure(server)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	startTestServer(t, server, listener)
	client := testClient(token, compress, listener.Addr().String())
	return server, client
}

// testClient — клиент к читателям по адресам, без TLS.
func testClient(token []byte, compress string, addresses ...string) *relayClient {
	client := &relayClient{token: token, compress: compress}
	for _, address := range addresses {
		client.endpoints = append(client.endpoints, &relayEndpoint{address: address, weight: 1})
	}
	return client
}

func testTask() Task {
	return Task{T: &Table{Name: "_test", MsName: "_Test", Cols: []Col{{Name: "a"}, {Name: "b"}}}, Part: 1, Parts: 1}
}

// collect получает часть и склеивает блоки.
func collect(client *relayClient) ([]byte, int64, relayTrailer, error) {
	var received bytes.Buffer
	var rows int64
	trailer, err := client.fetch(context.Background(), testTask(), 0, func(block []byte, blockRows int64) error {
		received.Write(block)
		rows += blockRows
		blockPool.Put(block[:0])
		return nil
	})
	return received.Bytes(), rows, trailer, err
}

func TestRelayRoundTrip(t *testing.T) {
	for _, compress := range []string{"fastest", "default", "none"} {
		t.Run(compress, func(t *testing.T) {
			const rowCount = 60000 // ~4 МБ — несколько блоков
			_, client := newTestPair(t, rowCount, 0, compress)
			received, rows, trailer, err := collect(client)
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(received, expectedRows(rowCount)) {
				t.Fatalf("данные разошлись: получено %d байт, ожидалось %d", len(received), len(expectedRows(rowCount)))
			}
			if rows != rowCount || trailer.Rows != rowCount || trailer.NulChars != 3 {
				t.Fatalf("строк в блоках %d, в итоге %d, исправлений %d", rows, trailer.Rows, trailer.NulChars)
			}
			raw, wire := client.counters.rawBytes.Load(), client.counters.wireBytes.Load()
			if compress != "none" && wire*3 > raw {
				t.Fatalf("сжатие слабее ожидаемого: %d -> %d", raw, wire)
			}
			if compress == "none" && wire < raw {
				t.Fatalf("без сжатия по сети меньше, чем данных: %d < %d", wire, raw)
			}
		})
	}
}

func TestRelayEmptyPart(t *testing.T) {
	_, client := newTestPair(t, 0, 0, "fastest")
	received, rows, trailer, err := collect(client)
	if err != nil || len(received) != 0 || rows != 0 || trailer.Rows != 0 {
		t.Fatalf("пустая часть: %d байт, %d строк, err %v", len(received), rows, err)
	}
}

func TestRelayWrongToken(t *testing.T) {
	_, client := newTestPair(t, 10, 0, "fastest")
	client.token = []byte("other-token-0123456789")
	_, _, _, err := collect(client)
	if err == nil || !strings.Contains(err.Error(), "токен") {
		t.Fatalf("ожидалась ошибка токена, получено %v", err)
	}
}

func TestRelayFakeServerRejected(t *testing.T) {
	// Читатель с другим токеном, но принимающий любой (подмена): заливка не должна брать у него данные.
	server, client := newTestPair(t, 10, 0, "fastest")
	_ = server
	impostor := &relayServer{token: []byte("impostor-token-0123456"), openSource: server.openSource}
	listener, _ := net.Listen("tcp", "127.0.0.1:0")
	startTestServer(t, impostor, listener)
	client.endpoints[0].address = listener.Addr().String()
	if _, _, _, err := collect(client); err == nil {
		t.Fatal("заливка приняла чужого читателя")
	}
}

func TestRelayAllowList(t *testing.T) {
	allowed, err := parseAllowed("10.0.0.0/8, 192.168.1.5")
	if err != nil {
		t.Fatal(err)
	}
	server, client := newConfiguredTestPair(t, 10, 0, "fastest", func(server *relayServer) { server.allowed = allowed })
	if _, _, _, err := collect(client); err == nil {
		t.Fatal("адрес не из списка пропущен")
	}
	if !server.permitted(&net.TCPAddr{IP: net.ParseIP("192.168.1.5")}) || server.permitted(&net.TCPAddr{IP: net.ParseIP("192.168.1.6")}) {
		t.Fatal("разбор списка адресов")
	}
}

func TestRelaySourceErrorReachesClient(t *testing.T) {
	_, client := newTestPair(t, 50000, 30000, "fastest")
	_, _, _, err := collect(client)
	if err == nil || !strings.Contains(err.Error(), "сбой источника") {
		t.Fatalf("ожидалась ошибка источника, получено %v", err)
	}
}

// cutListener обрывает соединения читателя после limit отданных байт — как упавший читатель или сеть.
type cutListener struct {
	net.Listener
	limit int
}

func (listener cutListener) Accept() (net.Conn, error) {
	conn, err := listener.Listener.Accept()
	if err != nil {
		return nil, err
	}
	return &cutConn{Conn: conn, left: listener.limit}, nil
}

type cutConn struct {
	net.Conn
	mu   sync.Mutex
	left int
}

func (conn *cutConn) Write(data []byte) (int, error) {
	conn.mu.Lock()
	defer conn.mu.Unlock()
	if len(data) >= conn.left {
		written, _ := conn.Conn.Write(data[:conn.left])
		conn.left = 0
		conn.Conn.Close()
		return written, errors.New("обрыв")
	}
	conn.left -= len(data)
	return conn.Conn.Write(data)
}

func TestRelayCutConnectionIsError(t *testing.T) {
	token := []byte("test-token-0123456789")
	server := &relayServer{token: token, openSource: func(ctx context.Context, task Task, yearOffset int, fx *fixes, tuning readTuning) (rowSource, error) {
		return &fakeSource{total: 200000}, nil
	}}
	for _, limit := range []int{10, 200, 100000, 600000} {
		listener, _ := net.Listen("tcp", "127.0.0.1:0")
		startTestServer(t, server, cutListener{Listener: listener, limit: limit})
		client := testClient(token, "none", listener.Addr().String())
		received, _, _, err := collect(client)
		if err == nil {
			t.Fatalf("обрыв после %d байт: ошибки нет, получено %d байт", limit, len(received))
		}
	}
}

func TestRelayCancelStopsServer(t *testing.T) {
	server, client := newTestPair(t, 5_000_000, 0, "fastest")
	ctx, cancel := context.WithCancel(context.Background())
	blocks := 0
	_, err := client.fetch(ctx, testTask(), 0, func(block []byte, rows int64) error {
		blockPool.Put(block[:0])
		blocks++
		if blocks == 2 {
			cancel()
		}
		return nil
	})
	if err == nil {
		t.Fatal("отмена не дала ошибки")
	}
	deadline := time.Now().Add(5 * time.Second)
	for server.counters.active.Load() != 0 {
		if time.Now().After(deadline) {
			t.Fatal("читатель не бросил часть после обрыва заливки")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestRelayTLS(t *testing.T) {
	directory := t.TempDir()
	certFile, keyFile := writeTestCertificate(t, directory)
	tlsConfig, err := serverTLS(certFile, keyFile)
	if err != nil {
		t.Fatal(err)
	}
	savedTimeout := relayHandshakeTO
	relayHandshakeTO = 2 * time.Second                    // до запуска читателя: его соединения читают переменную без блокировок
	t.Cleanup(func() { relayHandshakeTO = savedTimeout }) // очистки идут в обратном порядке: сначала остановится читатель
	_, client := newConfiguredTestPair(t, 1000, 0, "fastest", func(server *relayServer) { server.tlsConfig = tlsConfig })
	// Без TLS у заливки — ошибка, а не данные.
	if _, _, _, err := collect(client); err == nil {
		t.Fatal("заливка без TLS получила данные у читателя с TLS")
	}
	os.Setenv("RELAY_TOKEN", string(client.token))
	defer os.Unsetenv("RELAY_TOKEN")
	tlsClient, err := newRelayClient(client.endpoints[0].address, "fastest", certFile, "relay.test")
	if err != nil {
		t.Fatal(err)
	}
	received, _, _, err := collect(tlsClient)
	if err != nil || !bytes.Equal(received, expectedRows(1000)) {
		t.Fatalf("TLS: %d байт, err %v", len(received), err)
	}
	wrongName, _ := newRelayClient(client.endpoints[0].address, "fastest", certFile, "other.test")
	if _, _, _, err := collect(wrongName); err == nil {
		t.Fatal("сертификат с чужим именем принят")
	}
}

func writeTestCertificate(t *testing.T, directory string) (string, string) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "relay.test"},
		DNSNames: []string{"relay.test"}, NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		IsCA: true, BasicConstraintsValid: true}
	certificate, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	keyBytes, _ := x509.MarshalECPrivateKey(key)
	certFile, keyFile := filepath.Join(directory, "relay.crt"), filepath.Join(directory, "relay.key")
	os.WriteFile(certFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: certificate}), 0o600)
	os.WriteFile(keyFile, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyBytes}), 0o600)
	return certFile, keyFile
}

func TestFrameRoundTrip(t *testing.T) {
	var stream bytes.Buffer
	output := bufio.NewWriter(&stream)
	writeFrame(output, frameData, []byte("ab"), []byte("cde"))
	writeFrame(output, frameFinish, nil)
	output.Flush()
	input := bufio.NewReader(&stream)
	kind, payload, err := readFrame(input, nil)
	if err != nil || kind != frameData || string(payload) != "abcde" {
		t.Fatalf("кадр 1: %c %q %v", kind, payload, err)
	}
	kind, payload, err = readFrame(input, payload[:0])
	if err != nil || kind != frameFinish || len(payload) != 0 {
		t.Fatalf("кадр 2: %c %q %v", kind, payload, err)
	}
	if _, _, err := readFrame(input, nil); err == nil {
		t.Fatal("конец потока не дал ошибки")
	}
	// Обрезанный кадр — ошибка, а не короткое содержимое.
	truncated := bytes.NewBuffer([]byte{frameData, 0, 0, 0, 10, 'x', 'y'})
	if _, _, err := readFrame(bufio.NewReader(truncated), nil); err == nil {
		t.Fatal("обрезанный кадр принят")
	}
	tooLong := bytes.NewBuffer([]byte{frameData, 0xff, 0xff, 0xff, 0xff})
	if _, _, err := readFrame(bufio.NewReader(tooLong), nil); err == nil {
		t.Fatal("кадр больше предела принят")
	}
}

func TestReadEnvFromStdin(t *testing.T) {
	input := strings.NewReader("TEST_RELAY_A=one=two\r\nTEST_RELAY_B=\n\nTEST_RELAY_C=after-empty\n")
	if err := readEnvFromStdin(input); err != nil {
		t.Fatal(err)
	}
	if os.Getenv("TEST_RELAY_A") != "one=two" || os.Getenv("TEST_RELAY_C") != "" {
		t.Fatalf("A=%q C=%q", os.Getenv("TEST_RELAY_A"), os.Getenv("TEST_RELAY_C"))
	}
	if err := readEnvFromStdin(strings.NewReader("bad line\n")); err == nil {
		t.Fatal("строка без = принята")
	}
	if err := readEnvFromStdin(strings.NewReader("1BAD=x\n")); err == nil {
		t.Fatal("имя с цифры принято")
	}
}

func TestParseBcpDSNVersion(t *testing.T) {
	login18, err := parseBcpDSN("sqlserver://user:secret@host:1433?database=base&encrypt=disable", 18)
	if err != nil {
		t.Fatal(err)
	}
	login14, _ := parseBcpDSN("sqlserver://user:secret@host:1433?database=base&encrypt=disable", 14)
	if !strings.Contains(strings.Join(login18.extraArgs, " "), "-Yo") || strings.Contains(strings.Join(login14.extraArgs, " "), "-Y") ||
		strings.Contains(strings.Join(login14.extraArgs, " "), "-u") {
		t.Fatalf("ключи bcp 18: %v, bcp 14: %v", login18.extraArgs, login14.extraArgs)
	}
}

func TestChooseReader(t *testing.T) {
	const dsn = "sqlserver://user:secret@host:1433?database=base"
	found := func() (string, int, error) { return "/opt/bcp", 18, nil }
	missing := func() (string, int, error) { return "", 0, errors.New("executable file not found") }
	cases := []struct {
		name, requested, dsn string
		binary               bool
		probe                func() (string, int, error)
		wantKind             string
		wantErr, wantNote    bool
	}{
		{"auto с bcp", "auto", dsn, true, found, "bcp", false, false},
		{"auto без bcp", "auto", dsn, true, missing, "driver", false, true},
		{"auto, вход Windows", "auto", "sqlserver://host?database=base", true, found, "driver", false, true},
		{"auto, текстовый COPY", "auto", dsn, false, found, "driver", false, true},
		{"bcp без bcp", "bcp", dsn, true, missing, "", true, false},
		{"bcp есть", "bcp", dsn, true, found, "bcp", false, false},
		{"driver", "driver", dsn, true, found, "driver", false, false},
		{"неизвестный", "odbc", dsn, true, found, "", true, false},
	}
	for _, testCase := range cases {
		choice, err := chooseReader(testCase.requested, testCase.binary, testCase.dsn, testCase.probe)
		if (err != nil) != testCase.wantErr || choice.kind != testCase.wantKind || (choice.note != "") != testCase.wantNote {
			t.Errorf("%s: %+v, err %v", testCase.name, choice, err)
		}
		if choice.kind == "bcp" && (choice.login == nil || choice.path != "/opt/bcp") {
			t.Errorf("%s: нет входа или пути bcp", testCase.name)
		}
	}
	choice, _ := chooseReader("auto", true, dsn, missing)
	if !strings.Contains(choice.note, "bcp не найден") || !strings.Contains(choice.note, "чтение драйвером") {
		t.Errorf("строка журнала: %q", choice.note)
	}
}

// Предел приема у заливки и отдачи у читателя: поток идет не быстрее заданного, данные целы,
// а MAXDOP и приоритет доходят до читателя в запросе.
func TestRelayRateLimitAndTuning(t *testing.T) {
	const rowCount = 30000 // ~2 МБ без сжатия
	expected := expectedRows(rowCount)
	for _, side := range []string{"client", "server"} {
		t.Run(side, func(t *testing.T) {
			limit := float64(len(expected)) / 0.6 // весь поток — около 0,6 с
			tuningSeen := make(chan readTuning, 1)
			_, client := newConfiguredTestPair(t, rowCount, 0, "none", func(server *relayServer) {
				plainOpen := server.openSource
				server.openSource = func(ctx context.Context, task Task, yearOffset int, fx *fixes, tuning readTuning) (rowSource, error) {
					select {
					case tuningSeen <- tuning:
					default:
					}
					return plainOpen(ctx, task, yearOffset, fx, tuning)
				}
				if side == "server" {
					server.limiter = newRateLimiter(limit)
				}
			})
			client.tuning = readTuning{maxDop: 1, lowPriority: true}
			if side == "client" {
				client.tuning.limiter = newRateLimiter(limit)
			}
			started := time.Now()
			received, _, _, err := collect(client)
			elapsed := time.Since(started)
			if err != nil || !bytes.Equal(received, expected) {
				t.Fatalf("ошибка %v, получено %d байт из %d", err, len(received), len(expected))
			}
			if elapsed < 400*time.Millisecond {
				t.Fatalf("%d байт при пределе %.0f байт/с пришли за %s — предел не держится", len(expected), limit, elapsed)
			}
			var gotTuning readTuning
			select {
			case gotTuning = <-tuningSeen:
			default:
				t.Fatal("читатель не открыл источник")
			}
			if gotTuning.maxDop != 1 || !gotTuning.lowPriority {
				t.Fatalf("до читателя дошло %+v", gotTuning)
			}
		})
	}
}
