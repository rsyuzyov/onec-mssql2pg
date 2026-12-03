package main

import (
	"context"
	"database/sql"
	"fmt"
	"log"
	"sort"
	"strings"
	"sync"

	"github.com/jackc/pgx/v5/pgxpool"
)

type tableSum struct {
	rows int64
	hash string
}

// pgTableSum — число строк и не зависящая от порядка сумма хешей строк таблицы.
func pgTableSum(ctx context.Context, pool *pgxpool.Pool, table string, ignore []string) (tableSum, error) {
	var s tableSum
	var h *string
	row := "t::text"
	if len(ignore) > 0 {
		row = "(to_jsonb(t) - array['" + strings.Join(ignore, "','") + "'])::text"
	}
	err := pool.QueryRow(ctx, fmt.Sprintf(
		"select count(*), sum(hashtextextended(%s, 0)::numeric)::text from %s t", row, qpgTable(table))).Scan(&s.rows, &h)
	if h != nil {
		s.hash = *h
	}
	return s, err
}

// verifyPg сравнивает построчно две базы PG (перенос против эталона) по всем таблицам.
func verifyPg(ctx context.Context, a, b *pgxpool.Pool, tables []string, workers int, ignore []string) error {
	type res struct {
		name   string
		sa, sb tableSum
		err    error
	}
	ch := make(chan string)
	out := make(chan res)
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for t := range ch {
				r := res{name: t}
				r.sa, r.err = pgTableSum(ctx, a, t, ignore)
				if r.err == nil {
					r.sb, r.err = pgTableSum(ctx, b, t, ignore)
				}
				out <- r
			}
		}()
	}
	go func() {
		for _, t := range tables {
			ch <- t
		}
		close(ch)
		wg.Wait()
		close(out)
	}()
	var diff []string
	ok := 0
	for r := range out {
		switch {
		case r.err != nil:
			diff = append(diff, fmt.Sprintf("%s: ошибка: %v", r.name, r.err))
		case r.sa != r.sb:
			diff = append(diff, fmt.Sprintf("%s: строк %d / %d, хеш совпал: %v", r.name, r.sa.rows, r.sb.rows, r.sa.hash == r.sb.hash))
		default:
			ok++
		}
	}
	sort.Strings(diff)
	for _, d := range diff {
		log.Print("РАСХОЖДЕНИЕ ", d)
	}
	log.Printf("сверка: совпало %d таблиц, расходится %d", ok, len(diff))
	if len(diff) > 0 {
		return fmt.Errorf("расхождений: %d", len(diff))
	}
	return nil
}

// countPair — таблица для сверки числа строк: имя в PG и в MS SQL.
type countPair struct {
	pgName, msName string
	service        bool // служебная таблица платформы (имя без «_» в начале, а также _yearoffset)
}

// isServiceTable — служебная таблица платформы, а не таблица данных 1С.
func isServiceTable(name string) bool {
	return !strings.HasPrefix(name, "_") || name == "_yearoffset"
}

// serviceCountPairs — служебные таблицы, которые есть в обеих базах, и списки тех, что есть только в одной.
// Состав служебных таблиц у платформ разный (у PostgreSQL-платформы свои, например binarydatastorage*,
// в MS SQL бывают посторонние вроде журнала обслуживания), поэтому таблица только в одной базе — не расхождение.
func serviceCountPairs(pgCols map[string][]pgCol, msCols map[string][]msCol) (pairs []countPair, onlyPg, onlyMs []string) {
	for name := range pgCols {
		if !isServiceTable(name) {
			continue
		}
		if columns, ok := msCols[name]; ok {
			pairs = append(pairs, countPair{pgName: name, msName: columns[0].table, service: true})
		} else {
			onlyPg = append(onlyPg, name)
		}
	}
	for name, columns := range msCols {
		if _, ok := pgCols[name]; !ok && isServiceTable(name) {
			onlyMs = append(onlyMs, columns[0].table)
		}
	}
	sort.Slice(pairs, func(left, right int) bool { return pairs[left].pgName < pairs[right].pgName })
	sort.Strings(onlyPg)
	sort.Strings(onlyMs)
	return pairs, onlyPg, onlyMs
}

// verifyCounts сравнивает точное число строк в MS SQL и PG.
func verifyCounts(ctx context.Context, db *sql.DB, pg *pgxpool.Pool, pairs []countPair, workers int) error {
	pairQueue := make(chan countPair)
	var mu sync.Mutex
	var diff []string
	matchedData, matchedService := 0, 0
	var wg sync.WaitGroup
	for workerIndex := 0; workerIndex < workers; workerIndex++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for pair := range pairQueue {
				var msRows, pgRows int64
				err := db.QueryRowContext(ctx, "select count_big(*) from "+qms(pair.msName)+" with (nolock)").Scan(&msRows)
				if err == nil {
					err = pg.QueryRow(ctx, "select count(*) from "+qpgTable(pair.pgName)).Scan(&pgRows)
				}
				kind := ""
				if pair.service {
					kind = " (служебная)"
				}
				mu.Lock()
				switch {
				case err != nil:
					diff = append(diff, fmt.Sprintf("%s%s: ошибка: %v", pair.pgName, kind, err))
				case msRows != pgRows:
					diff = append(diff, fmt.Sprintf("%s%s: MS SQL %d, PG %d", pair.pgName, kind, msRows, pgRows))
				case pair.service:
					matchedService++
				default:
					matchedData++
				}
				mu.Unlock()
			}
		}()
	}
	for _, pair := range pairs {
		pairQueue <- pair
	}
	close(pairQueue)
	wg.Wait()
	sort.Strings(diff)
	for _, line := range diff {
		log.Print("РАСХОЖДЕНИЕ ", line)
	}
	log.Printf("сверка числа строк: совпало %d таблиц (данных %d, служебных %d), расходится %d",
		matchedData+matchedService, matchedData, matchedService, len(diff))
	if len(diff) > 0 {
		return fmt.Errorf("расхождений: %d", len(diff))
	}
	return nil
}
