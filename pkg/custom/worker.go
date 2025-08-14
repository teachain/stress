package custom

import (
	"context"
	"fmt"
	"github.com/ethereum/go-ethereum/ethclient"
	"github.com/teachain/deepseek/log"
	"sync/atomic"
	"time"
)

// Worker Worker结构体
// WorkerPool随机选取一个Worker，将Job发送给Worker去执行
type Worker struct {
	// 不需要带缓冲的任务队列
	jobQueue chan Job
	//退出标志
	stop chan struct{}

	running int32

	index int32

	endpoint    string
	chainClient *ethclient.Client
}

// NewWorker 创建一个新的Worker对象
func NewWorker(index int32, endpoint string) *Worker {
	chainClient, err := ethclient.DialContext(context.TODO(), endpoint)
	if err != nil {
		panic(err)
	}
	return &Worker{
		jobQueue:    make(chan Job),
		stop:        make(chan struct{}),
		running:     0,
		index:       index,
		endpoint:    endpoint,
		chainClient: chainClient,
	}
}

// Start 启动一个Worker，来监听Job事件
func (w *Worker) Start(workerPool *Dispatcher) {
	if atomic.CompareAndSwapInt32(&w.running, 0, 1) {
		log.Info(fmt.Sprintf("Worker %d started", w.index))
		// 需要启动一个新的协程，从而不会阻塞
		go func() {
			for {
				// 将worker注册到线程池
				workerPool.workerQueue <- w
				select {
				case job := <-w.jobQueue:
				loop:
					for i := 0; i < 5; i++ {
						err := job.Execute(w.chainClient)
						if err != nil {
							log.Error("job execution failed: ", "error", err.Error())
							time.Sleep(10 * time.Millisecond)
							continue
						} else {
							break loop
						}
					}
				// 终止当前worker
				case <-w.stop:
					return
				}
			}
		}()
	}
}

func (w *Worker) Stop() {
	if atomic.CompareAndSwapInt32(&w.running, 1, 0) {
		close(w.stop)
		log.Info(fmt.Sprintf("Worker %d stopped", w.index))
	}
}
