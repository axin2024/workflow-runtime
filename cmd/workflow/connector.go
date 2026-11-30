package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"github.com/axin2024/workflow-runtime/internal/connector"
	"github.com/axin2024/workflow-runtime/internal/store"
	"io"
	"os"
	"time"
)

func runConnectorDispatch(ctx context.Context, args []string, out io.Writer) error {
	flags := flag.NewFlagSet("connector-dispatch", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	once := flags.Bool("once", false, "dispatch one scan")
	interval := flags.Duration("interval", time.Second, "idle interval")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 || *interval < time.Second || *interval > time.Minute {
		return errors.New("connector-dispatch requires an interval from 1s to 1m")
	}
	db, err := store.Open(os.Getenv("WORKFLOW_MYSQL_DSN"))
	if err != nil {
		return err
	}
	defer db.Close()
	ready, cancel := context.WithTimeout(ctx, 15*time.Second)
	err = db.Ready(ready)
	cancel()
	if err != nil {
		return err
	}
	adapter := connector.NewAdapter()
	clock := time.NewTicker(*interval)
	defer clock.Stop()
	for {
		attempt, cancel := context.WithTimeout(ctx, 55*time.Second)
		count, err := db.DispatchManagedActions(attempt, adapter, 1)
		cancel()
		if ctx.Err() != nil {
			return nil
		}
		if (*once || count > 0) && err == nil {
			if err = json.NewEncoder(out).Encode(map[string]int{"handled": count}); err != nil {
				return err
			}
		}
		if *once {
			return err
		}
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
		}
		select {
		case <-ctx.Done():
			return nil
		case <-clock.C:
		}
	}
}
