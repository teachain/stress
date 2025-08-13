package internal

import (
	"context"
	"github.com/simplechain-org/client/common"
	"github.com/simplechain-org/client/ethclient"
	"github.com/teachain/deepseek/log"
	"github.com/teachain/stress/pkg/chain"
	"github.com/teachain/stress/pkg/helper"
	"math/big"
	"strings"
	"time"
)

type Config struct {
	BuilderSize int
	WorkerSize  int
	QueueSize   int
	Protocol    string
	Endpoint    string
	DataSize    int
}

type Manager struct {
	config     Config
	chainId    *big.Int
	txJobChan  chan *TransactionJob
	txChan     chan common.Hash
	dispatcher *helper.Dispatcher
	started    time.Time
}

func NewManager(config Config) (*Manager, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	chainClient, err := ethclient.DialContext(ctx, config.Endpoint)
	if err != nil {
		return nil, err
	}
	chainId, err := chainClient.ChainID(ctx)
	if err != nil {
		return nil, err
	}
	dispatcher := helper.NewDispatcher(config.WorkerSize, config.QueueSize)
	return &Manager{
		chainId:    chainId,
		dispatcher: dispatcher,
		config:     config,
		txJobChan:  make(chan *TransactionJob, config.QueueSize),
		txChan:     make(chan common.Hash, config.QueueSize),
	}, nil
}

func (m *Manager) Start() {
	log.Info("Starting workers...")
	//分配员工，构建交易
	m.buildTx()
	m.checkTx()
	time.Sleep(time.Millisecond * 100)
	log.Info("Starting dispatcher...")
	m.started = time.Now()
	//分配任务，发送交易
	m.dispatcher.Start()
}

// 分配员工，构建交易
func (m *Manager) buildTx() {
	for i := 0; i < m.config.BuilderSize; i++ {
		go func(i int) {
			log.Info("Starting transaction builder ", "builder", i)
			var chainClient *ethclient.Client
			var err error
			if strings.EqualFold(m.config.Protocol, "ws") {
				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				defer cancel()
				chainClient, err = ethclient.DialContext(ctx, m.config.Endpoint)
				if err != nil {
					panic(err)
				}
			}
			for {
				privateKey, err := chain.GenerateKey()
				if err != nil {
					log.Error("generate private key failed", "error", err.Error())
					continue
				}
				toPrivateKey, err := chain.GenerateKey()
				if err != nil {
					log.Error("generate private key failed", "error", err.Error())
					continue
				}
				data, err := chain.GenerateData(m.config.DataSize)
				if err != nil {
					log.Error("GenerateData", "error", err.Error())
					continue
				}
				to := chain.GetAddress(toPrivateKey)
				if strings.EqualFold(m.config.Protocol, "ws") {
					tx, err := chain.BuildTx(chainClient, privateKey, m.chainId, 0, to, data)
					if err != nil {
						log.Error("BuildTx", "error", err.Error())
						continue
					}
					m.dispatcher.Enqueue(NewTransactionJob(chainClient, false, tx, m.txChan))
				} else {
					ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
					chainClient, err = ethclient.DialContext(ctx, m.config.Endpoint)
					if err != nil {
						cancel()
						log.Error("eth client DialContext failed", "error", err.Error())
					}
					cancel()
					tx, err := chain.BuildTx(chainClient, privateKey, m.chainId, 0, to, data)
					if err != nil {
						log.Error("BuildTx", "error", err.Error())
						continue
					}
					m.dispatcher.Enqueue(NewTransactionJob(chainClient, true, tx, m.txChan))
				}
			}
		}(i)
	}
}
func (m *Manager) checkTx() {
	go func() {
		var success int64
		var fail int64
		for {
			select {
			case tx := <-m.txChan:
				if tx == (common.Hash{}) {
					fail++
					log.Debug("Received tx", "fail", fail)
				} else {
					success++
					elapsed := int64(time.Now().Sub(m.started).Seconds())
					if elapsed <= 0 {
						elapsed = 1
					}
					log.Debug("Received tx", "success", success, "tps", success/elapsed)
				}
			}
		}
	}()
}

func (m *Manager) Stop() {
	m.dispatcher.Stop()
}
