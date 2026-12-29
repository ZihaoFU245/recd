package main

import (
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"path/filepath"
	"recd/recorder"
	"strconv"
	"strings"
	"syscall"
	"time"

	"recd/config"
	"recd/monitor"
)

func main() {
	logLevel := flag.String("log-level", "info", "log level: debug, info, warn, error")
	headersPath := flag.String("extra-headers", "", "path to JSON file with extra HTTP headers (key-value pairs)")
	http3Enabled := flag.Bool("http3", false, "use HTTP/3 for all Resty requests (no HTTP/2 or HTTP/1.1 fallback)")
	pidFile := flag.String("pid-file", "recd.pid", "path to PID file")
	reload := flag.Bool("reload", false, "send SIGHUP to running recd process (reads --pid-file)")
	limits := config.DefaultLimits()
	flag.StringVar(&limits.WorkDir, "work-dir", limits.WorkDir, "private disk-backed directory for tracks and recovery")
	flag.IntVar(&limits.Downloads, "max-downloads", limits.Downloads, "concurrent Go media requests")
	flag.IntVar(&limits.Workers, "workers-per-track", limits.Workers, "download workers per track")
	flag.IntVar(&limits.Finalizers, "max-finalizers", limits.Finalizers, "concurrent merges and validations")
	flag.Int64Var(&limits.SpoolMiB, "max-spool-mib", limits.SpoolMiB, "shared pending storage in MiB")
	flag.Int64Var(&limits.ReserveMiB, "min-free-mib", limits.ReserveMiB, "minimum free space in MiB")
	flag.DurationVar(&limits.FinalizeTimeout, "finalize-timeout", limits.FinalizeTimeout, "deadline per merge and validation")
	flag.DurationVar(&limits.ShutdownTimeout, "shutdown-timeout", limits.ShutdownTimeout, "time for pending finalizations on shutdown")
	flag.Parse()

	// --reload mode: send SIGHUP to the running process and exit.
	if *reload {
		data, err := os.ReadFile(*pidFile)
		if err != nil {
			fmt.Fprintf(os.Stderr, "failed to read pid file %s: %v\n", *pidFile, err)
			os.Exit(1)
		}
		pid, err := strconv.Atoi(strings.TrimSpace(string(data)))
		if err != nil {
			fmt.Fprintf(os.Stderr, "invalid pid in %s: %v\n", *pidFile, err)
			os.Exit(1)
		}
		process, err := os.FindProcess(pid)
		if err != nil {
			fmt.Fprintf(os.Stderr, "failed to find process %d: %v\n", pid, err)
			os.Exit(1)
		}
		if err := process.Signal(syscall.SIGHUP); err != nil {
			fmt.Fprintf(os.Stderr, "failed to send SIGHUP to pid %d: %v\n", pid, err)
			os.Exit(1)
		}
		fmt.Printf("sent SIGHUP to pid %d\n", pid)
		return
	}

	var level slog.Level
	switch *logLevel {
	case "debug":
		level = slog.LevelDebug
	case "warn":
		level = slog.LevelWarn
	case "error":
		level = slog.LevelError
	default:
		level = slog.LevelInfo
	}
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: level}))
	slog.SetDefault(logger)

	if flag.NArg() < 1 {
		fmt.Fprintf(os.Stderr, "Usage: recd [--log-level=<level>] [--extra-headers=<path>] [--http3] [--pid-file=<path>] <config.json>\n")
		os.Exit(1)
	}

	configPath := flag.Arg(0)

	// Ensure the videos output directory exists.
	if err := os.MkdirAll("videos", 0755); err != nil {
		logger.Error("failed to create videos directory", "error", err)
		os.Exit(1)
	}

	var headers map[string]string
	if *headersPath != "" {
		var err error
		headers, err = config.ParseHeaders(*headersPath)
		if err != nil {
			logger.Error("failed to parse headers file", "path", *headersPath, "error", err)
			os.Exit(1)
		}
		logger.Info("loaded extra headers", "count", len(headers))
	}

	allConfigs, err := config.ParseConfig(configPath)
	if err != nil {
		logger.Error("failed to parse config", "error", err)
		os.Exit(1)
	}

	var targets []config.ChannelConfig
	for _, c := range allConfigs {
		if !c.IsPaused {
			targets = append(targets, c)
		}
	}

	logger.Info("master loaded channels", "total", len(allConfigs), "active", len(targets))

	ctx := config.NewAppContext(logger, headers, *http3Enabled)
	defer func() {
		if err := ctx.Close(); err != nil {
			logger.Warn("failed to close HTTP transport", "error", err)
		}
	}()
	logger.Info("HTTP client configured", "http3", *http3Enabled)

	resources, err := config.NewResources(limits)
	if err != nil {
		logger.Error("resource configuration", "error", err)
		os.Exit(1)
	}
	ctx.Resources = resources
	workspace, err := recorder.OpenWorkspace(ctx)
	if err != nil {
		logger.Error("open recording workspace", "error", err)
		os.Exit(1)
	}
	defer workspace.Close()
	recovery, err := recorder.StartRecovery(ctx, workspace)
	if err != nil {
		logger.Error("read recording workspace", "error", err)
		os.Exit(1)
	}
	// Write PID file.
	pidDir := filepath.Dir(*pidFile)
	if pidDir != "." {
		if err := os.MkdirAll(pidDir, 0755); err != nil {
			logger.Error("failed to create pid file directory", "path", pidDir, "error", err)
			os.Exit(1)
		}
	}
	if err := os.WriteFile(*pidFile, []byte(fmt.Sprintf("%d\n", os.Getpid())), 0644); err != nil {
		logger.Error("failed to write pid file", "path", *pidFile, "error", err)
		os.Exit(1)
	}
	defer os.Remove(*pidFile)
	defer func() { ctx.Abort(); <-recovery }()

	metrics := time.NewTicker(time.Minute)
	defer metrics.Stop()
	lastReport := time.Now()
	mon := monitor.New(ctx, targets)

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM, syscall.SIGHUP)
	defer signal.Stop(sigCh)
	go mon.Run()

	for {
		var sig os.Signal
		select {
		case now := <-metrics.C:
			ctx.Report(logger, now.Sub(lastReport))
			lastReport = now
			continue
		case <-mon.Done():
			logger.Error("monitor stopped unexpectedly")
			return
		case sig = <-sigCh:
		}

		switch sig {
		case syscall.SIGHUP:
			newAllConfigs, err := config.ParseConfig(configPath)
			if err != nil {
				logger.Error("reload: config parse failed, keeping old config", "error", err)
				continue
			}

			delta := config.ComputeDelta(allConfigs, newAllConfigs)
			allConfigs = newAllConfigs

			targets = nil
			for _, c := range newAllConfigs {
				if !c.IsPaused {
					targets = append(targets, c)
				}
			}

			mon.Reload(delta)
			logger.Info("reload complete", "delta_total", len(delta),
				"active", len(targets), "total", len(allConfigs))

		case syscall.SIGINT, syscall.SIGTERM:
			logger.Info("received signal, shutting down", "signal", sig)
			mon.Stop()
			<-mon.Done()
			logger.Info("shutdown complete")
			return
		}
	}
}
