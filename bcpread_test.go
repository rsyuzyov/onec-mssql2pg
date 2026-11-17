package main

import (
	"bytes"
	"encoding/binary"
	"math/big"
	"testing"
	"time"
)

// msNumeric — numeric в раскладке bcp из десятичной строки без точки и масштаба.
func msNumeric(t *testing.T, magnitude string, scale int, negative bool) []byte {
	value, ok := new(big.Int).SetString(magnitude, 10)
	if !ok {
		t.Fatalf("плохое число %q", magnitude)
	}
	encoded := make([]byte, 19)
	encoded[0], encoded[1] = 38, byte(scale)
	if !negative {
		encoded[2] = 1
	}
	bigEndian := value.Bytes()
	for index := range bigEndian {
		encoded[3+index] = bigEndian[len(bigEndian)-1-index]
	}
	return encoded
}

func TestNumericFromMsMatchesText(t *testing.T) {
	cases := []struct {
		magnitude string
		scale     int
		negative  bool
		text      string
	}{
		{"150", 2, false, "1.50"},
		{"150", 2, true, "-1.50"},
		{"0", 0, false, "0"},
		{"0", 3, true, "0.000"},
		{"1", 4, true, "-0.0001"},
		{"1234567890123", 5, false, "12345678.90123"},
		{"99999999999999999999999999999999999999", 0, false, "99999999999999999999999999999999999999"},
		{"12345678901234567890123", 10, false, "1234567890123.4567890123"},
		{"10000000000000000000", 0, false, "10000000000000000000"},
		{"5", 38, false, "0.00000000000000000000000000000000000005"},
	}
	for _, testCase := range cases {
		got, err := numericFromMs(msNumeric(t, testCase.magnitude, testCase.scale, testCase.negative), nil)
		if err != nil {
			t.Fatalf("%s: %v", testCase.text, err)
		}
		want, err := numericBin([]byte(testCase.text), nil)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got, want) {
			t.Errorf("%s: %x, а по тексту %x", testCase.text, got, want)
		}
	}
}

// encodeField прогоняет значение через кодировщик поля и возвращает микросекунды PG.
func pgMicros(t *testing.T, field bcpField, value []byte) int64 {
	var output bytes.Buffer
	if err := field.encode(&output, value); err != nil {
		t.Fatal(err)
	}
	encoded := output.Bytes()
	if len(encoded) != 12 {
		t.Fatalf("длина %d", len(encoded))
	}
	return int64(binary.BigEndian.Uint64(encoded[4:]))
}

func TestDatetime2MatchesAddDate(t *testing.T) {
	moments := []time.Time{
		time.Date(2001, 1, 1, 0, 0, 0, 0, time.UTC),
		time.Date(4024, 2, 29, 23, 59, 59, 999_999_900, time.UTC),
		time.Date(3999, 12, 31, 12, 30, 0, 0, time.UTC),
		time.Date(1753, 1, 1, 0, 0, 0, 100, time.UTC),
	}
	for _, yearOffset := range []int{0, 2000, 1} {
		var fx fixes
		_, field, ok := makeBcpField(Col{Name: "d", MsName: "d", MsType: "datetime2", PgType: "timestamp"}, yearOffset, &fx)
		if !ok {
			t.Fatal("datetime2 не поддержан")
		}
		for _, moment := range moments {
			dayStart := time.Date(moment.Year(), moment.Month(), moment.Day(), 0, 0, 0, 0, time.UTC)
			days := (dayStart.Unix() - time.Date(1, 1, 1, 0, 0, 0, 0, time.UTC).Unix()) / 86400
			ticks := moment.Sub(dayStart).Nanoseconds() / 100
			value := make([]byte, 8)
			for index := 0; index < 5; index++ {
				value[index] = byte(ticks >> (8 * index))
			}
			for index := 0; index < 3; index++ {
				value[5+index] = byte(days >> (8 * index))
			}
			want := moment.AddDate(-yearOffset, 0, 0).UnixMicro() - pgEpoch
			if got := pgMicros(t, field, value); got != want {
				t.Errorf("%s сдвиг %d: %d, а AddDate дает %d", moment, yearOffset, got, want)
			}
		}
	}
}

func TestDatetimeMatchesDriver(t *testing.T) {
	var fx fixes
	_, field, _ := makeBcpField(Col{Name: "d", MsName: "d", MsType: "datetime", PgType: "timestamp"}, 0, &fx)
	for _, threeHundredths := range []uint32{0, 1, 2, 299, 300*86399 + 299} {
		value := make([]byte, 8)
		binary.LittleEndian.PutUint32(value, 45000)
		binary.LittleEndian.PutUint32(value[4:], threeHundredths)
		driverMoment := decodeDateTimeLikeDriver(value)
		want := driverMoment.UnixMicro() - pgEpoch
		if got := pgMicros(t, field, value); got != want {
			t.Errorf("%d: %d, у драйвера %d", threeHundredths, got, want)
		}
	}
}

// decodeDateTimeLikeDriver — копия decodeDateTime из go-mssqldb v1.11.2.
func decodeDateTimeLikeDriver(buf []byte) time.Time {
	days := int32(binary.LittleEndian.Uint32(buf))
	tm := binary.LittleEndian.Uint32(buf[4:])
	ns := int(float64(tm%300)/0.3+0.5) * 1000000
	secs := int(tm / 300)
	return time.Date(1900, 1, 1+int(days), 0, 0, secs, ns, time.UTC)
}

func TestNativeReaderNullsAndGrowth(t *testing.T) {
	var stream bytes.Buffer
	stream.Write([]byte{0xFF})       // NULL, префикс 1
	stream.Write([]byte{0xFF, 0xFF}) // NULL, префикс 2
	big := bytes.Repeat([]byte{7}, 3<<20)
	var prefix [8]byte
	binary.LittleEndian.PutUint64(prefix[:], uint64(len(big)))
	stream.Write(prefix[:])
	stream.Write(big)
	stream.Write([]byte{0, 0}) // пустое значение, префикс 2
	reader := nativeReader{source: &stream, buffer: make([]byte, 1<<20)}
	if value, err := reader.field(1); err != nil || value != nil {
		t.Fatalf("ждали NULL: %v %v", value, err)
	}
	if value, err := reader.field(2); err != nil || value != nil {
		t.Fatalf("ждали NULL: %v %v", value, err)
	}
	if value, err := reader.field(8); err != nil || !bytes.Equal(value, big) {
		t.Fatalf("большое значение: %d байт, %v", len(value), err)
	}
	if value, err := reader.field(2); err != nil || value == nil || len(value) != 0 {
		t.Fatalf("ждали пустое, не NULL: %v %v", value, err)
	}
	if more, err := reader.more(); more || err != nil {
		t.Fatalf("ждали конец: %v %v", more, err)
	}
}

func TestBcpRowsCopiedLocalized(t *testing.T) {
	for text, want := range map[string]string{
		"\n176184 rows copied.\nNetwork packet size (bytes): 32576\n":              "176184",
		"\nСкопировано строк: 176184.\nРазмер сетевого пакета (в байтах): 32576\n": "176184",
	} {
		match := bcpRowsCopied.FindStringSubmatch(text)
		if match == nil || match[1]+match[2] != want {
			t.Errorf("%q: %v", text, match)
		}
	}
}
