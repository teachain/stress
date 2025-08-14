package custom

import (
	"github.com/teachain/deepseek/log"
	"sync/atomic"
)

// Dispatcher 线程池
type Dispatcher struct {
	// 线程池大小
	workerSize int
	// 不带缓冲的任务队列，任务到达后，从workerQueue随机选取一个Worker来执行Job
	jobQueue    chan Job
	workerQueue chan *Worker
	stop        chan struct{}
	running     int32
	workers     []*Worker
	endpoint    string
}

func NewDispatcher(workerSize, jobQueueLen int, endpoint string) *Dispatcher {
	return &Dispatcher{
		workerSize:  workerSize,
		jobQueue:    make(chan Job, jobQueueLen),
		workerQueue: make(chan *Worker, workerSize),
		running:     0,
		stop:        make(chan struct{}),
		workers:     make([]*Worker, 0, workerSize),
		endpoint:    endpoint,
	}
}

func (d *Dispatcher) Start() {
	if atomic.CompareAndSwapInt32(&d.running, 0, 1) {
		// 将所有worker启动
		for i := 0; i < d.workerSize; i++ {
			worker := NewWorker(int32(i), d.endpoint)
			d.workers = append(d.workers, worker)
			worker.Start(d)
		}
		// 监听JobQueue，如果接收到请求，随机取一个Worker，然后将Job发送给该Worker的JobQueue
		// 需要启动一个新的协程，来保证不阻塞
		go func() {
			for {
				select {
				case job := <-d.jobQueue:
					worker := <-d.workerQueue
					worker.jobQueue <- job
				}
			}
		}()
	}
}

func (d *Dispatcher) Enqueue(job Job) {
	select {
	case d.jobQueue <- job:
	default:
		log.Debug("check Dispatcher queue is full")
	}
}
func (d *Dispatcher) Stop() {
	if atomic.CompareAndSwapInt32(&d.running, 1, 0) {
		close(d.stop)
		for i := 0; i < len(d.workers); i++ {
			d.workers[i].Stop()
		}
		log.Info("Dispatcher stopped")
	}
}
