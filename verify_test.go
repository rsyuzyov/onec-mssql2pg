package main

import (
	"reflect"
	"testing"
)

func TestServiceCountPairs(t *testing.T) {
	pgCols := map[string][]pgCol{
		"config": {{table: "config"}}, "binarydata": {{table: "binarydata"}}, "binarydatastorage": {{table: "binarydatastorage"}},
		"_document1": {{table: "_document1"}}, "_yearoffset": {{table: "_yearoffset"}},
	}
	msCols := map[string][]msCol{
		"config": {{table: "Config"}}, "binarydata": {{table: "BinaryData"}}, "commandlog": {{table: "CommandLog"}},
		"_document1": {{table: "_Document1"}}, "_yearoffset": {{table: "_YearOffset"}},
	}
	pairs, onlyPg, onlyMs := serviceCountPairs(pgCols, msCols)
	wantPairs := []countPair{
		{pgName: "_yearoffset", msName: "_YearOffset", service: true},
		{pgName: "binarydata", msName: "BinaryData", service: true},
		{pgName: "config", msName: "Config", service: true},
	}
	if !reflect.DeepEqual(pairs, wantPairs) {
		t.Errorf("pairs = %+v, want %+v", pairs, wantPairs)
	}
	if !reflect.DeepEqual(onlyPg, []string{"binarydatastorage"}) {
		t.Errorf("onlyPg = %v", onlyPg)
	}
	if !reflect.DeepEqual(onlyMs, []string{"CommandLog"}) {
		t.Errorf("onlyMs = %v", onlyMs)
	}
}
