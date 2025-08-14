package internal

import (
	"context"
	"crypto/ecdsa"
	"fmt"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/common/hexutil"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/crypto"
	"github.com/ethereum/go-ethereum/ethclient"
	"github.com/ethereum/go-ethereum/rpc"
	"github.com/teachain/deepseek/log"
	"github.com/teachain/stress/pkg/custom"
	"github.com/teachain/stress/pkg/helper"
	"golang.org/x/time/rate"
	"math/big"
	"math/rand"
	"time"
)

type Config struct {
	BuilderSize    int
	WorkerSize     int
	QueueSize      int
	Protocol       string
	Endpoint       string
	DataSize       int
	RealWorkerSize int
}

type Manager struct {
	config       Config
	chainId      *big.Int
	txJobChan    chan *TransactionJob
	txChan       chan common.Hash
	dispatcher   *helper.Dispatcher
	started      time.Time
	FromAccounts []*ecdsa.PrivateKey
	ToAccounts   []common.Address

	checkDispatcher *custom.Dispatcher
	checkTxChan     chan common.Hash
	startCount      bool
	startCountTime  time.Time
	successFinish   uint64
	limiter         *rate.Limiter
	maxTPS          uint64
	minTPS          uint64
	blockCount      uint64

	successTx int64
	failTx    int64
	totalTx   int64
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
	privateKeys := []string{
		"0xaecd1fd2df271bf26031aafb749f9952c8387c03a39a0d476c8e8309dddadb02",
		"0xf9bf025f78826d2a0378c7e770ee32408e4a99ee261310ae88384d9f8fc638d2",
		"0xb17771e3844f74704c015288ec9a2d826e2142871f7764b0ec1055d27346b964",
		"0xe1ac8aca36274d44edbe3a9fc10a0482a42310fc64c395ed7241fa9dafd92803",
		"0x25a99e7ee9ec2172d43b1112d9756c494cc4cdabbc13923d7a6bbb7625b16348",
		"0x513671ed91b00e39cf352dd58445e3665948dbaf8b1752421284bdc87c2802c4",
		"0x9485680255bb36e86194786758167f9f66468e76922839fd494787d13e1b8f99",
		"0x92e319ae3a02f77e6e5012e1655fcbe8937d8c677b0bfc8d46b872d736cd5fb4",
		"0xc2ce5b2d0b4ffab91d94abeec495aac2b7c8df9f67157d7247c97b6f1f262899",
		"0x5f1a32e68c3ebea37f9a2840b101b2d85432284546bfeae1790bb8c1772377a9",

		"0xdfede817d61f7417d4c6f7145d4d42576ede0caf9fb17c6741c7cad423aef2c1",
		"0xe5abddbd6b4adb6fa2822b6ec7eae82899d5b8bc833a3e7f3dd861846748b2b7",
		"0xdd4195edbbeb9b7b19678cd6d2fef4d5a53863ffabecf800ff7545869ede1230",
		"0x3bc6dd42f0fc46deeea4aaca5d6ed5471dcb28ce78fde517697dec4a2e86112b",
		"0x49b907b0387492b0f38692b148f4f3c786c7b1627f64cbed45df2d8adcd29aed",
		"0x6e821d4efa57f849073a7059d10e0cf273e75564993e6f41f097f1f4e0bc42a1",
		"0x8d5cfcc8923b0ede5799299fef9ca24faaece29219889459bc35de3e26b92cde",
		"0x8271efe60e901070224ad6ae1f1c88b5fdc24869013d4f9a4b801b64a6a2223c",
		"0xd12caf3a25b803267597782a51f24dfa79782b218f6c19fa49656703259dff05",
		"0xa0328afc2daa457bb4980e6f72f2d3aa9d55d1c5b5620155706eb6b33a2fbba8",
	}
	fromAccounts := make([]*ecdsa.PrivateKey, 0, 10)
	for _, v := range privateKeys {
		privateKey, err := crypto.HexToECDSA(v[2:])
		if err == nil {
			fromAccounts = append(fromAccounts, privateKey)
		} else {
			log.Error("HexToECDSA", "err", err)
		}
	}
	accounts := []common.Address{
		common.HexToAddress("0xB98753E67F36d9E34FC5B89e31c37ADB1Dac3f87"),
		common.HexToAddress("0xb9D3453dEbA7116Ee035e4e66676F0E1CAeEB3D8"),
		common.HexToAddress("0x6caF5822d95cF5E74CDFa78b6C8535cBFdD72239"),
		common.HexToAddress("0xFA94C5E08347829bedEd94D0C17EBc8671A69eAD"),
		common.HexToAddress("0x74f6FE0eF8c7f2f9D10D1445Ff0220ed0f49C3c5"),
		common.HexToAddress("0x18bA89E02950A73Be25d063eb0eaf7c96d79C09b"),
		common.HexToAddress("0x72130b08EF53AA622669Ba6f4B56944963A240C2"),
		common.HexToAddress("0xD4AE4560AdD578F667da0dB09903C6A6812aAe5E"),
		common.HexToAddress("0x1A4314065cB2A707B5d80d526fc8ea0C12698E29"),
		common.HexToAddress("0xB9843Ea6fD1E03940BB84e007CdeB8ffA99A989E"),
	}
	if config.RealWorkerSize > len(fromAccounts) {
		config.RealWorkerSize = len(fromAccounts)
	}
	fromAccounts = fromAccounts[:config.RealWorkerSize]
	dispatcher := helper.NewDispatcher(4, config.QueueSize)
	checkDispatcher := custom.NewDispatcher(config.WorkerSize*2, config.QueueSize*10, config.Endpoint)
	return &Manager{
		chainId:         chainId,
		dispatcher:      dispatcher,
		config:          config,
		txJobChan:       make(chan *TransactionJob, config.QueueSize),
		txChan:          make(chan common.Hash, config.QueueSize),
		FromAccounts:    fromAccounts,
		ToAccounts:      accounts,
		checkDispatcher: checkDispatcher,
		checkTxChan:     make(chan common.Hash, 30000000),
		limiter:         rate.NewLimiter(100, 20),
	}, nil
}

func (m *Manager) Start() {
	log.Info("Starting workers...")
	//分配员工，构建交易
	m.buildTx()
	m.checkTx()
	m.statTx()
	time.Sleep(time.Millisecond * 100)
	log.Info("Starting dispatcher...")
	m.started = time.Now()
	//分配任务，发送交易
	m.dispatcher.Start()
	m.checkDispatcher.Start()
	m.subscribeNewHead()
	m.startCount = true
	m.minTPS = 1000

}

// 分配员工，构建交易
func (m *Manager) buildTx() {
	for i := 0; i < len(m.FromAccounts); i++ {
		privateKey := m.FromAccounts[i]
		to := m.ToAccounts[rand.Intn(len(m.ToAccounts))]
		launcher := NewLauncher(m.config.Endpoint, privateKey, to, i, m.limiter, m.txChan)
		err := launcher.Start()
		if err != nil {
			log.Error("Launcher Start", "err", err)
		}
	}
}
func (m *Manager) statTx() {
	go func() {
		var last time.Time = time.Now()
		for {
			select {
			case tx := <-m.txChan:
				m.totalTx++
				if tx == (common.Hash{}) {
					m.failTx++
					if time.Now().Sub(last).Seconds() >= 1 {
						log.Debug("send tx", "total", m.totalTx, "fail", m.failTx)
						last = time.Now()
					}
				} else {
					m.successTx++
					if time.Now().Sub(last).Seconds() >= 1 {
						elapsed := int64(time.Now().Sub(m.started).Seconds())
						if elapsed <= 0 {
							elapsed = 1
						}
						log.Debug("Send tx", "total", m.totalTx, "success", m.successTx, "fail", m.failTx, "tps", m.successTx/elapsed)
						last = time.Now()
					}
				}
			}
		}
	}()
}
func (m *Manager) checkTx() {
	go func() {
		var success int64
		var last time.Time = time.Now()
		for {
			select {
			case <-m.checkTxChan:
				success++
				elapsed := int64(time.Now().Sub(m.started).Seconds())
				if elapsed <= 0 {
					elapsed = 1
				}
				if time.Now().Sub(last).Seconds() >= 1 {
					log.Debug("finished tx", "success", success, "tps", success/elapsed)
					last = time.Now()
				}
			}
		}
	}()
}

func (m *Manager) subscribeNewHead() {
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		rpcClient, err := rpc.DialContext(ctx, m.config.Endpoint)
		client := ethclient.NewClient(rpcClient)
		if err != nil {
			panic(err)
		}
		defer client.Close()

		// 创建区块头订阅
		headers := make(chan *types.Header)
		sub, err := client.SubscribeNewHead(context.Background(), headers)
		if err != nil {
			panic(err)
		}
		defer sub.Unsubscribe()
		// 处理订阅事件
		for {
			select {
			case err := <-sub.Err():
				log.Error("订阅错误:", "error", err)
			case header := <-headers:
				m.tryStatTx(rpcClient, header)
			}
		}
	}()
}

func (m *Manager) tryStatTx(client *rpc.Client, header *types.Header) {
	if m.startCount {
		m.blockCount++
		if m.startCountTime.IsZero() {
			m.startCountTime = time.Now()
		}

		block, err := BlockByNumberWithoutTx(client, header.Number)
		if err != nil {
			log.Error("BlockByNumber", "error", err.Error())
		} else {
			txCount := len(block.Transactions)
			m.successFinish = m.successFinish + uint64(txCount)
			log.Info("block", "number", header.Number, "txCount", txCount, "gasLimit", block.GasLimit.ToInt().String(), "gasUsed", block.GasUsed.ToInt().String())
			seconds := time.Now().Sub(m.startCountTime).Seconds()
			if seconds >= 1 {
				tps := m.successFinish / uint64(seconds)
				if tps > m.maxTPS {
					m.maxTPS = tps
				}
				if tps < m.minTPS {
					m.minTPS = tps
				}
				log.Info("runtime tps",
					"total", m.totalTx, "success", m.successTx, "fail", m.failTx,
					"tps", tps, "maxTPS", m.maxTPS, "minTPS", m.minTPS, "seconds", uint64(seconds), "blockCount", m.blockCount)
			}
		}
	}
}

func printHeader(client *ethclient.Client, header *types.Header) {
	block, _ := client.BlockByHash(context.Background(), header.Hash())
	for _, tx := range block.Transactions() {
		fmt.Println("交易哈希:", tx.Hash().Hex())
	}
}

func (m *Manager) Stop() {
	m.dispatcher.Stop()
}

func create(url string) (*rpc.Client, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	return rpc.DialContext(ctx, url)
}
func getLatestNonce(client *rpc.Client, account common.Address) (uint64, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	var result hexutil.Uint64
	err := client.CallContext(ctx, &result, "eth_getTransactionCount", account, "latest")
	return uint64(result), err
}
