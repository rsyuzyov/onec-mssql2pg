package main

import (
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
)

// Временный каталог и предохранитель заливки.
//
// bcp получает раскладку полей файлом формата (-f), и этот файл утилита пишет во временный каталог
// на каждую часть таблицы. Если каталога нет или в него нельзя писать (TMP службы sshd в Windows
// указывает на удаленный профиль, диск переполнен), каждая часть падает за миллисекунды одной и той
// же ошибкой — и заливка перебирает все части, засыпая журнал тысячами одинаковых строк.

// bcpTempDir — каталог файлов формата bcp; пусто — os.TempDir() (TMPDIR в Linux, TMP/TEMP в Windows).
var bcpTempDir string

// prepareTempDir выбирает временный каталог (requested, иначе системный), создает его, если нет,
// и проверяет запись пробным файлом. Ошибка — одна и понятная, до начала заливки.
func prepareTempDir(requested string) (string, error) {
	directory := requested
	source := "-temp-dir"
	if directory == "" {
		directory, source = os.TempDir(), "TMP/TEMP (TMPDIR)"
	}
	if absolute, err := filepath.Abs(directory); err == nil {
		directory = absolute
	}
	explain := func(err error) error {
		return fmt.Errorf("временный каталог %s (из %s; нужен для файлов формата bcp): %w — укажи рабочий каталог флагом -temp-dir или переменной TMP/TEMP",
			directory, source, err)
	}
	info, err := os.Stat(directory)
	switch {
	case errors.Is(err, os.ErrNotExist):
		if err := os.MkdirAll(directory, 0o700); err != nil {
			return "", explain(fmt.Errorf("каталога нет, создать не удалось: %w", err))
		}
		log.Printf("временный каталог %s не существовал — создан", directory)
	case err != nil:
		return "", explain(err)
	case !info.IsDir():
		return "", explain(errors.New("это не каталог"))
	}
	probe, err := os.CreateTemp(directory, "onec-mssql2pg-probe-*.tmp")
	if err != nil {
		return "", explain(fmt.Errorf("пробный файл не создается: %w", err))
	}
	probePath := probe.Name()
	_, writeErr := probe.WriteString("onec-mssql2pg: проверка записи\n")
	closeErr := probe.Close()
	removeErr := os.Remove(probePath)
	if writeErr != nil {
		return "", explain(fmt.Errorf("пробный файл не пишется: %w", writeErr))
	}
	if closeErr != nil {
		return "", explain(fmt.Errorf("пробный файл не закрывается: %w", closeErr))
	}
	if removeErr != nil {
		return "", explain(fmt.Errorf("пробный файл не удаляется: %w", removeErr))
	}
	return directory, nil
}

// failureStreak — предохранитель: limit частей подряд упали с одной и той же ошибкой (имя таблицы,
// номер части и числа не в счет) — заливка останавливается с этой ошибкой. Удачная часть или другая
// ошибка обнуляет счет. limit <= 0 — предохранитель выключен.
type failureStreak struct {
	limit     int
	mutex     sync.Mutex
	key       string
	count     int
	sample    string
	triggered bool
}

// observe учитывает упавшую часть; true — порог достигнут именно сейчас (сработал один раз).
func (streak *failureStreak) observe(err error, tableNames ...string) bool {
	if streak == nil || streak.limit <= 0 || err == nil {
		return false
	}
	key := normalizeFailure(err.Error(), tableNames...)
	streak.mutex.Lock()
	defer streak.mutex.Unlock()
	if streak.triggered {
		return false
	}
	if key == streak.key {
		streak.count++
	} else {
		streak.key, streak.count, streak.sample = key, 1, err.Error()
	}
	if streak.count >= streak.limit {
		streak.triggered = true
		return true
	}
	return false
}

// success — часть прошла: счет с начала.
func (streak *failureStreak) success() {
	if streak == nil {
		return
	}
	streak.mutex.Lock()
	streak.key, streak.count = "", 0
	streak.mutex.Unlock()
}

// fired — предохранитель сработал.
func (streak *failureStreak) fired() bool {
	if streak == nil {
		return false
	}
	streak.mutex.Lock()
	defer streak.mutex.Unlock()
	return streak.triggered
}

// failure — ошибка остановки (nil — не срабатывал).
func (streak *failureStreak) failure() error {
	if !streak.fired() {
		return nil
	}
	return fmt.Errorf("заливка остановлена: %d частей подряд упали с одной ошибкой (порог -fail-streak), последняя: %s",
		streak.count, streak.sample)
}

var (
	partNumberPattern = regexp.MustCompile(`\[\d+/\d+\]`)
	digitsPattern     = regexp.MustCompile(`\d+`)
	spacesPattern     = regexp.MustCompile(`\s+`)
)

// normalizeFailure — текст ошибки без имен таблиц, номеров частей и чисел (случайные имена
// временных файлов, номера строк): одинаковая причина дает одинаковый ключ.
func normalizeFailure(text string, tableNames ...string) string {
	normalized := strings.ToLower(text)
	for _, name := range tableNames {
		if name != "" {
			normalized = strings.ReplaceAll(normalized, strings.ToLower(name), "<таблица>")
		}
	}
	normalized = partNumberPattern.ReplaceAllString(normalized, "")
	normalized = digitsPattern.ReplaceAllString(normalized, "#")
	return strings.TrimSpace(spacesPattern.ReplaceAllString(normalized, " "))
}
