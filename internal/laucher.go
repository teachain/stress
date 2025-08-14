package internal

import (
	"crypto/ecdsa"
	"github.com/ethereum/go-ethereum/common"
	"github.com/teachain/deepseek/log"
	"github.com/teachain/stress/pkg/chain"
	"golang.org/x/time/rate"
	"strings"
)

type Launcher struct {
	endpoint   string
	privateKey *ecdsa.PrivateKey
	from       common.Address
	to         common.Address
	index      int
	limiter    *rate.Limiter
	txChan     chan common.Hash
}

func NewLauncher(endpoint string,
	privateKey *ecdsa.PrivateKey,
	to common.Address,
	index int,
	limiter *rate.Limiter,
	txChan chan common.Hash) *Launcher {
	from := chain.GetAddress(privateKey)
	return &Launcher{
		endpoint:   endpoint,
		privateKey: privateKey,
		from:       from,
		to:         to,
		index:      index,
		limiter:    limiter,
		txChan:     txChan,
	}
}

func (l *Launcher) Start() error {
	chainClient, err := NewClient(l.endpoint)
	if err != nil {
		return err
	}
	//获取chainId
	chainID, err := ChainID(chainClient)
	if err != nil {
		return err
	}
	nonce, err := PendingNonceAt(chainClient, l.from)
	if err != nil {
		return err
	}
	go func() {
		log.Debug("Launcher start", "index", l.index, "from", l.from, "to", l.to, "nonce", nonce)
		defer func() {
			chainClient.Close()
		}()
		for {
			tx, err := chain.BuildTx(chainClient, l.privateKey, chainID, nonce, l.to, nil)
			if err != nil {
				log.Error("BuildTx", "error", err.Error())
				continue
			}
			err = SendTransaction(chainClient, tx)
			if err == nil {
				//log.Info("Send transaction success", "nonce", nonce, "from", l.from)
				nonce++
				select {
				case l.txChan <- tx.Hash():
				default:
					log.Error("Launcher txChan is full")
				}
			} else {
				select {
				case l.txChan <- common.Hash{}:
				default:
					log.Error("Launcher txChan is full")
				}
				log.Error("SendTransaction", "nonce", nonce, "from", l.from, "error", err.Error())
				if strings.Contains(err.Error(), "replacement transaction underpriced") {
					nonce++
				}
				if strings.Contains(err.Error(), "nonce too low") {
					nonce++
				}
			}
		}
	}()
	return nil
}
