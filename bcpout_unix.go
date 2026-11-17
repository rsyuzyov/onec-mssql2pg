//go:build !windows

package main

import (
	"io"
	"os"
	"os/exec"
)

// bcpOutput — канал, в который bcp пишет queryout. В Linux — анонимный канал, который bcp видит
// как /dev/fd/3.
type bcpOutput interface {
	target() string                                    // путь, который получает bcp после queryout
	attach(command *exec.Cmd)                          // до запуска bcp
	started(exited <-chan struct{}) (io.Reader, error) // после запуска: откуда читать поток
	close()
}

type pipeOutput struct{ reader, writer *os.File }

func newBcpOutput() (bcpOutput, error) {
	reader, writer, err := os.Pipe()
	if err != nil {
		return nil, err
	}
	return &pipeOutput{reader: reader, writer: writer}, nil
}

func (output *pipeOutput) target() string { return "/dev/fd/3" }

func (output *pipeOutput) attach(command *exec.Cmd) { command.ExtraFiles = []*os.File{output.writer} }

// started закрывает свой экземпляр пишущего конца: тогда конец данных bcp виден как EOF.
func (output *pipeOutput) started(exited <-chan struct{}) (io.Reader, error) {
	output.writer.Close()
	return output.reader, nil
}

func (output *pipeOutput) close() {
	output.writer.Close()
	output.reader.Close()
}

// decodeBcpOutput — вывод bcp в Linux уже в UTF-8.
func decodeBcpOutput(text string) string { return text }

// defaultBcpPath — bcp из PATH (mssql-tools18 кладет его в /opt/mssql-tools18/bin).
func defaultBcpPath() string { return "bcp" }
