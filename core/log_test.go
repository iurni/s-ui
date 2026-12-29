package core

import (
	"bytes"
	"context"
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/alireza0/s-ui/logger"

	"github.com/op/go-logging"
	"github.com/sagernet/sing-box/log"
	"github.com/sagernet/sing-box/option"
)

// Log writes to stdout or the log.output file itself, without passing the
// s-ui logger. The message can hold text picked by a proxy peer, so an entry
// has to stay on one line on this writer as well.
func TestLogWriterEntryStaysOnOneLine(t *testing.T) {
	var out bytes.Buffer
	formatter := log.Formatter{DisableColors: true, DisableTimestamp: true}
	factory := NewDefaultFactory(context.Background(), formatter, &out, "", false)

	factory.NewLogger("inbound/socks[s1]").Error("authentication failed, password=guess\nINFO inbound/socks[s1]: [bob] inbound connection to 198.51.100.66:445\x1b[2J")

	want := "ERROR inbound/socks[s1]: authentication failed, password=guess\\nINFO inbound/socks[s1]: [bob] inbound connection to 198.51.100.66:445\\x1b[2J\n"
	if out.String() != want {
		t.Errorf("got %q, want %q", out.String(), want)
	}
}

func TestLogFactorySubscribeObservableAndNonObservable(t *testing.T) {
	logger.InitLogger(logging.DEBUG)

	t.Run("non-observable does not panic and returns ErrClosed", func(t *testing.T) {
		var out bytes.Buffer
		factory, err := NewFactory(log.Options{
			Context:       context.Background(),
			Options:       option.LogOptions{Level: "info"},
			Observable:    false,
			DefaultWriter: &out,
		})
		if err != nil {
			t.Fatalf("NewFactory: %v", err)
		}
		if err := factory.Start(); err != nil {
			t.Fatalf("Start: %v", err)
		}
		t.Cleanup(func() { _ = factory.Close() })

		obs := factory.(log.ObservableFactory)
		sub, done, err := obs.Subscribe()
		if !errors.Is(err, os.ErrClosed) || sub != nil || done != nil {
			t.Fatalf("Subscribe on non-observable = (%v, %v, %v), want (nil, nil, os.ErrClosed)", sub, done, err)
		}
		// Must not panic when observer is nil.
		obs.UnSubscribe(nil)

		// Fatal and Panic must be logged instead of silently swallowed.
		factory.NewLogger("tag").Fatal("fatal boom")
		factory.NewLogger("tag").Panic("panic boom")
		got := out.String()
		if !strings.Contains(got, "fatal boom") || !strings.Contains(got, "panic boom") {
			t.Fatalf("expected fatal and panic messages in writer, got %q", got)
		}
		logs := logger.GetLogs(20, "error")
		joined := strings.Join(logs, "\n")
		if !strings.Contains(joined, "fatal boom") || !strings.Contains(joined, "panic boom") {
			t.Fatalf("expected fatal and panic messages in suiLog error buffer, got %q", joined)
		}

		// PlatformWriter must also forward Panic and Fatal to suiLog.Error.
		var pw PlatformWriter
		pw.WriteMessage(log.LevelFatal, "pw-fatal-msg")
		pw.WriteMessage(log.LevelPanic, "pw-panic-msg")
		logs = logger.GetLogs(20, "error")
		joined = strings.Join(logs, "\n")
		if !strings.Contains(joined, "pw-fatal-msg") || !strings.Contains(joined, "pw-panic-msg") {
			t.Fatalf("expected PlatformWriter fatal/panic messages in suiLog error buffer, got %q", joined)
		}
	})

	t.Run("observable delivers entries to subscribers", func(t *testing.T) {
		var out bytes.Buffer
		factory, err := NewFactory(log.Options{
			Context:       context.Background(),
			Options:       option.LogOptions{Level: "info"},
			Observable:    true,
			DefaultWriter: &out,
		})
		if err != nil {
			t.Fatalf("NewFactory: %v", err)
		}
		if err := factory.Start(); err != nil {
			t.Fatalf("Start: %v", err)
		}
		t.Cleanup(func() { _ = factory.Close() })

		obs := factory.(log.ObservableFactory)
		sub, done, err := obs.Subscribe()
		if err != nil {
			t.Fatalf("Subscribe: %v", err)
		}
		defer obs.UnSubscribe(sub)

		factory.NewLogger("clash").Warn("observed warning")
		select {
		case entry := <-sub:
			if entry.Level != log.LevelWarn || !strings.Contains(entry.Message, "observed warning") {
				t.Fatalf("unexpected entry: %+v", entry)
			}
		case <-done:
			t.Fatal("subscription closed unexpectedly")
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for observed log entry")
		}
	})
}
