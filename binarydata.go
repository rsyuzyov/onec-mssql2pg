package main

import (
	"context"
	"database/sql"
	"encoding/hex"
	"fmt"
	"log"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// Проверка блочного хранилища двоичных данных (служебная таблица BinaryData у баз на 8.5).
//
// Значения полей-хранилищ, вынесенные в блочное хранилище, начинаются с 0x0201, за которыми следует
// 16-байтовый идентификатор записи хранилища. Если таблица binarydata в PostgreSQL пустая или неполная,
// 1С на чтении такого значения падает с «Ошибка блочного хранения двоичных данных».
//
// Формат ключа записи BinaryData платформа не документирует. Поэтому колонка ключа определяется по источнику:
// идентификаторы из ссылок ищутся в каждой короткой двоичной колонке BinaryData в MS SQL, и колонка, где они
// нашлись, проверяется в PostgreSQL. Не нашлось ни в одной — проверяется только число строк, о чем пишется явно.

const blockStoragePrefix = "\x02\x01"

// blockRef — ссылка на запись блочного хранилища, найденная в поле таблицы данных.
type blockRef struct {
	table, column string
	key           []byte
}

func (ref blockRef) String() string {
	return fmt.Sprintf("%s.%s -> %s", ref.table, ref.column, hex.EncodeToString(ref.key))
}

// sampleBlockRefs берет из PostgreSQL до sampleSize ссылок 0x0201<guid> по каждой колонке-хранилищу
// (в MS SQL — image или varbinary(max)). Колонка, которую не просмотрели за timeout, попадает в skipped.
func sampleBlockRefs(ctx context.Context, pg *pgxpool.Pool, tables []*Table, sampleSize, workers int, timeout time.Duration) (refs []blockRef, scanned int, skipped []string) {
	type storageColumn struct{ table, column string }
	var columns []storageColumn
	for _, table := range tables {
		if isServiceTable(table.Name) {
			continue
		}
		for _, column := range table.Cols {
			if column.PgType == "bytea" && (column.MsType == "image" || (column.MsType == "varbinary" && column.MsLen == -1)) {
				columns = append(columns, storageColumn{table.Name, column.Name})
			}
		}
	}
	columnQueue := make(chan storageColumn)
	var mu sync.Mutex
	var wg sync.WaitGroup
	for workerIndex := 0; workerIndex < workers; workerIndex++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for column := range columnQueue {
				found, err := sampleColumn(ctx, pg, column.table, column.column, sampleSize, timeout)
				mu.Lock()
				if err != nil {
					skipped = append(skipped, fmt.Sprintf("%s.%s: %v", column.table, column.column, err))
				} else {
					scanned++
					refs = append(refs, found...)
				}
				mu.Unlock()
			}
		}()
	}
	for _, column := range columns {
		columnQueue <- column
	}
	close(columnQueue)
	wg.Wait()
	sort.Strings(skipped)
	return refs, scanned, skipped
}

func sampleColumn(ctx context.Context, pg *pgxpool.Pool, table, column string, sampleSize int, timeout time.Duration) ([]blockRef, error) {
	transaction, err := pg.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer transaction.Rollback(ctx)
	if _, err := transaction.Exec(ctx, fmt.Sprintf("set local statement_timeout = %d", timeout.Milliseconds())); err != nil {
		return nil, err
	}
	rows, err := transaction.Query(ctx, fmt.Sprintf(
		`select substring(%[1]s from 3 for 16) from %[2]s where substring(%[1]s from 1 for 2) = $1 and length(%[1]s) >= 18 limit %[3]d`,
		qpg(column), qpgTable(table), sampleSize), []byte(blockStoragePrefix))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var found []blockRef
	for rows.Next() {
		var key []byte
		if err := rows.Scan(&key); err != nil {
			return nil, err
		}
		found = append(found, blockRef{table: table, column: column, key: key})
	}
	return found, rows.Err()
}

// msBinaryKeyColumns — короткие двоичные колонки таблицы BinaryData в MS SQL: кандидаты в ключ записи.
func msBinaryKeyColumns(columns []msCol) []msCol {
	var candidates []msCol
	for _, column := range columns {
		if (column.typ == "binary" || column.typ == "varbinary") && column.maxLen >= 16 && column.maxLen <= 64 {
			candidates = append(candidates, column)
		}
	}
	return candidates
}

func distinctKeys(refs []blockRef) [][]byte {
	seen := map[string]bool{}
	var keys [][]byte
	for _, ref := range refs {
		if !seen[string(ref.key)] {
			seen[string(ref.key)] = true
			keys = append(keys, ref.key)
		}
	}
	return keys
}

// msMatchingKeys — какие из keys есть в колонке column таблицы BinaryData источника.
func msMatchingKeys(ctx context.Context, db *sql.DB, table, column string, keys [][]byte) (map[string]bool, error) {
	matched := map[string]bool{}
	const chunkSize = 500
	for chunkStart := 0; chunkStart < len(keys); chunkStart += chunkSize {
		chunkEnd := min(chunkStart+chunkSize, len(keys))
		var literals []string
		for _, key := range keys[chunkStart:chunkEnd] {
			literals = append(literals, "0x"+hex.EncodeToString(key))
		}
		rows, err := db.QueryContext(ctx, fmt.Sprintf("select %[1]s from %[2]s with (nolock) where %[1]s in (%[3]s)",
			qms(column), qms(table), strings.Join(literals, ",")))
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			var key []byte
			if err := rows.Scan(&key); err != nil {
				rows.Close()
				return nil, err
			}
			matched[string(key)] = true
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return nil, err
		}
	}
	return matched, nil
}

// pgMatchingKeys — какие из keys есть в колонке column таблицы binarydata целевой базы.
func pgMatchingKeys(ctx context.Context, pg *pgxpool.Pool, column string, keys [][]byte) (map[string]bool, error) {
	rows, err := pg.Query(ctx, fmt.Sprintf("select %[1]s from binarydata where %[1]s = any($1)", qpg(column)), keys)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	matched := map[string]bool{}
	for rows.Next() {
		var key []byte
		if err := rows.Scan(&key); err != nil {
			return nil, err
		}
		matched[string(key)] = true
	}
	return matched, rows.Err()
}

// verifyBinaryData — режим verify-binarydata.
func verifyBinaryData(ctx context.Context, db *sql.DB, pg *pgxpool.Pool, pgCols map[string][]pgCol, msCols map[string][]msCol,
	tables []*Table, sampleSize, workers int, timeout time.Duration) error {
	var problems []string
	msColumns, sourceHas := msCols["binarydata"]
	_, targetHas := pgCols["binarydata"]
	var sourceRows, targetRows int64
	if sourceHas {
		if err := db.QueryRowContext(ctx, "select count_big(*) from "+qms(msColumns[0].table)+" with (nolock)").Scan(&sourceRows); err != nil {
			return fmt.Errorf("BinaryData в MS SQL: %w", err)
		}
	}
	if targetHas {
		if err := pg.QueryRow(ctx, "select count(*) from binarydata").Scan(&targetRows); err != nil {
			return fmt.Errorf("binarydata в PG: %w", err)
		}
	}
	log.Printf("блочное хранилище: MS SQL %s, PG %s", presence(sourceHas, sourceRows), presence(targetHas, targetRows))
	switch {
	case sourceHas && sourceRows > 0 && !targetHas:
		problems = append(problems, fmt.Sprintf("в MS SQL BinaryData %d строк, в PG таблицы binarydata нет", sourceRows))
	case sourceHas && sourceRows != targetRows:
		problems = append(problems, fmt.Sprintf("BinaryData: MS SQL %d строк, PG %d", sourceRows, targetRows))
	}

	refs, scanned, skipped := sampleBlockRefs(ctx, pg, tables, sampleSize, workers, timeout)
	for _, line := range skipped {
		log.Print("не просмотрено: ", line)
	}
	keys := distinctKeys(refs)
	log.Printf("ссылки 0x0201<guid>: колонок-хранилищ просмотрено %d, не просмотрено %d, ссылок %d (разных %d)",
		scanned, len(skipped), len(refs), len(keys))
	if len(keys) > 0 && targetRows == 0 {
		problems = append(problems, fmt.Sprintf("в данных есть ссылки на блочное хранилище (например %s), а binarydata в PG пустая или ее нет", refs[0]))
	}

	if len(keys) > 0 && sourceHas && targetHas {
		keyColumn := ""
		for _, candidate := range msBinaryKeyColumns(msColumns) {
			matched, err := msMatchingKeys(ctx, db, msColumns[0].table, candidate.name, keys)
			if err != nil {
				return fmt.Errorf("BinaryData.%s в MS SQL: %w", candidate.name, err)
			}
			if len(matched) > 0 {
				keyColumn = strings.ToLower(candidate.name)
				log.Printf("ключ блочного хранилища — колонка %s: в MS SQL найдено %d из %d", candidate.name, len(matched), len(keys))
				break
			}
		}
		if keyColumn == "" {
			log.Print("ВНИМАНИЕ формат ключа не установлен: идентификаторы из ссылок не нашлись ни в одной короткой двоичной колонке " +
				"BinaryData источника; проверено только число строк")
		} else {
			matched, err := pgMatchingKeys(ctx, pg, keyColumn, keys)
			if err != nil {
				return fmt.Errorf("binarydata.%s в PG: %w", keyColumn, err)
			}
			var missing []string
			for _, ref := range refs {
				if !matched[string(ref.key)] {
					missing = append(missing, ref.String())
				}
			}
			log.Printf("ссылки в PG: найдено в binarydata %d из %d разных", len(matched), len(keys))
			if len(missing) > 0 {
				sort.Strings(missing)
				for index, line := range missing {
					if index >= 20 {
						log.Printf("... и еще %d", len(missing)-index)
						break
					}
					log.Print("нет в binarydata: ", line)
				}
				problems = append(problems, fmt.Sprintf("ссылок без записи в binarydata: %d", len(missing)))
			}
		}
	}

	for _, problem := range problems {
		log.Print("РАСХОЖДЕНИЕ ", problem)
	}
	if len(problems) > 0 {
		return fmt.Errorf("блочное хранилище: расхождений %d", len(problems))
	}
	log.Print("блочное хранилище: расхождений нет")
	return nil
}

func presence(exists bool, rows int64) string {
	if !exists {
		return "таблицы нет"
	}
	return fmt.Sprintf("%d строк", rows)
}
