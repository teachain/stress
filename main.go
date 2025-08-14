package main

import (
	"flag"
	"github.com/teachain/deepseek/log"
	"github.com/teachain/stress/internal"
	"os"
	"os/signal"
	"runtime"
	"strings"
)

var (
	builderSize    *int    = flag.Int("builderSize", 10, "Number of builders")
	workerSize     *int    = flag.Int("WorkerSize", runtime.NumCPU(), "Number of Workers")
	queueSize      *int    = flag.Int("queueSize", 10000, "Number of queue")
	endpoint       *string = flag.String("endpoint", "ws://192.168.4.32:29546", "endpoint")
	dataSize       *int    = flag.Int("dataSize", 5*1024, "data size")
	logLevel       *int    = flag.Int("logLevel", 5, "log level :1-error  2-warning 3-info 4-debug 5-trace")
	realWorkerSize *int    = flag.Int("realWorkerSize", 20, "realWorkerSize")
)

func main() {
	flag.Parse()
	log.DefaultHandler(*logLevel)
	var protocol string
	if strings.HasPrefix(*endpoint, "ws://") || strings.HasPrefix(*endpoint, "wss://") {
		protocol = "ws"
	} else {
		protocol = "http"
	}
	config := internal.Config{
		BuilderSize:    *builderSize,
		WorkerSize:     *workerSize,
		QueueSize:      *queueSize,
		Protocol:       protocol,
		Endpoint:       *endpoint,
		DataSize:       *dataSize,
		RealWorkerSize: *realWorkerSize,
	}
	manager, err := internal.NewManager(config)
	if err != nil {
		panic(err)
	}
	stopSignal := make(chan os.Signal, 1)
	signal.Notify(stopSignal, os.Interrupt)
	manager.Start()
	<-stopSignal
	manager.Stop()
	log.Info("Shutting down...")
}
