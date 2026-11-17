//go:build windows

package main

import (
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"sync/atomic"
	"unicode/utf8"

	"golang.org/x/sys/windows"
	"golang.org/x/text/encoding/charmap"
)

// bcpOutput — канал, в который bcp пишет queryout. В Windows — именованный канал \\.\pipe\...:
// bcp открывает его как файл, утилита читает с другого конца.
type bcpOutput interface {
	target() string
	attach(command *exec.Cmd)
	started(exited <-chan struct{}) (io.Reader, error)
	close()
}

var pipeCounter atomic.Int64

type namedPipeOutput struct {
	name   string
	handle windows.Handle
	file   *os.File
}

func newBcpOutput() (bcpOutput, error) {
	name := fmt.Sprintf(`\\.\pipe\onec-mssql2pg-%d-%d`, os.Getpid(), pipeCounter.Add(1))
	namePointer, err := windows.UTF16PtrFromString(name)
	if err != nil {
		return nil, err
	}
	// Один экземпляр и FIRST_PIPE_INSTANCE: никто не займет имя раньше; доступ на запись по
	// умолчанию — только владелец, администраторы и SYSTEM. Двусторонний: bcp открывает файл данных
	// на чтение и запись, к однонаправленному каналу он не подключается («Unable to open BCP host data-file»).
	handle, err := windows.CreateNamedPipe(namePointer,
		windows.PIPE_ACCESS_DUPLEX|windows.FILE_FLAG_FIRST_PIPE_INSTANCE,
		windows.PIPE_TYPE_BYTE|windows.PIPE_WAIT|windows.PIPE_REJECT_REMOTE_CLIENTS,
		1, 0, 1<<20, 0, nil)
	if err != nil {
		return nil, fmt.Errorf("именованный канал %s: %w", name, err)
	}
	return &namedPipeOutput{name: name, handle: handle}, nil
}

func (output *namedPipeOutput) target() string { return output.name }

func (output *namedPipeOutput) attach(command *exec.Cmd) {}

// started ждет, пока bcp откроет канал. Если bcp завершился раньше (ошибка входа, запроса),
// ожидание снимается собственным подключением к каналу.
func (output *namedPipeOutput) started(exited <-chan struct{}) (io.Reader, error) {
	connected := make(chan error, 1)
	go func() {
		err := windows.ConnectNamedPipe(output.handle, nil)
		if errors.Is(err, windows.ERROR_PIPE_CONNECTED) {
			err = nil
		}
		connected <- err
	}()
	select {
	case err := <-connected:
		if err != nil {
			return nil, fmt.Errorf("именованный канал: %w", err)
		}
	case <-exited:
		select {
		case err := <-connected:
			// bcp успел подключиться и сразу завершился — данные, если есть, еще в канале.
			if err == nil {
				break
			}
			return nil, fmt.Errorf("именованный канал: %w", err)
		default:
			if unblock, err := os.OpenFile(output.name, os.O_WRONLY, 0); err == nil {
				unblock.Close()
			}
			<-connected
			return nil, errors.New("bcp завершился, не открыв канал")
		}
	}
	output.file = os.NewFile(uintptr(output.handle), output.name)
	return brokenPipeAsEOF{output.file}, nil
}

func (output *namedPipeOutput) close() {
	if output.file != nil {
		output.file.Close()
		return
	}
	windows.CloseHandle(output.handle)
}

// brokenPipeAsEOF — закрытие канала пишущей стороной ReadFile отдает как ERROR_BROKEN_PIPE.
type brokenPipeAsEOF struct{ file *os.File }

func (reader brokenPipeAsEOF) Read(buffer []byte) (int, error) {
	count, err := reader.file.Read(buffer)
	if err != nil && errors.Is(err, windows.ERROR_BROKEN_PIPE) {
		err = io.EOF
	}
	return count, err
}

// decodeBcpOutput — bcp на русской Windows пишет в кодировке консоли (866).
func decodeBcpOutput(text string) string {
	if utf8.ValidString(text) {
		return text
	}
	decoded, err := charmap.CodePage866.NewDecoder().String(text)
	if err != nil {
		return text
	}
	return decoded
}

// defaultBcpPath — bcp из PATH, иначе самый новый из каталогов Client SDK SQL Server.
func defaultBcpPath() string {
	if path, err := exec.LookPath("bcp.exe"); err == nil {
		return path
	}
	programFiles := os.Getenv("ProgramFiles")
	if programFiles == "" {
		programFiles = `C:\Program Files`
	}
	candidates, _ := filepath.Glob(filepath.Join(programFiles, `Microsoft SQL Server\Client SDK\ODBC\*\Tools\Binn\bcp.exe`))
	if len(candidates) == 0 {
		return "bcp.exe"
	}
	sort.Strings(candidates)
	return candidates[len(candidates)-1]
}
