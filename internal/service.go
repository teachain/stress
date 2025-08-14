package internal

import (
	"context"
	"errors"
	"github.com/ethereum/go-ethereum"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/ethclient"
	"github.com/teachain/deepseek/log"
	"time"
)

type TransactionJob struct {
	client    *ethclient.Client
	needClose bool
	tx        *types.Transaction
	txChan    chan common.Hash
}

func NewTransactionJob(client *ethclient.Client, needClose bool, tx *types.Transaction, txChan chan common.Hash) *TransactionJob {
	return &TransactionJob{
		client:    client,
		needClose: needClose,
		tx:        tx,
		txChan:    txChan,
	}
}

func (t *TransactionJob) Execute() error {
	defer func() {
		if t.needClose {
			t.client.Close()
		}
	}()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second*5)
	defer cancel()
	err := t.client.SendTransaction(ctx, t.tx)
	if err != nil {
		t.txChan <- common.Hash{}
		return err
	}
	t.txChan <- t.tx.Hash()
	return nil
}

type CheckTxJob struct {
	tx     common.Hash
	txChan chan common.Hash
}

func NewCheckTxJob(tx common.Hash, txChan chan common.Hash) *CheckTxJob {
	return &CheckTxJob{
		tx:     tx,
		txChan: txChan,
	}
}
func (t *CheckTxJob) Execute(chainClient *ethclient.Client) error {
	maxTries := 5
	for i := 0; i < maxTries; i++ {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second*1)
		receipt, err := chainClient.TransactionReceipt(ctx, t.tx)
		if err != nil {
			cancel()
			if errors.Is(err, ethereum.NotFound) {
				time.Sleep(time.Millisecond * 100)
				continue
			}
			log.Error("transaction receipt check failed", "err", err)
		}
		if receipt != nil {
			cancel()
			if receipt.Status == types.ReceiptStatusSuccessful {
				t.txChan <- t.tx
				break
			} else {
				break
			}
		} else {
			time.Sleep(time.Millisecond * 100)
		}
		cancel()
	}
	return nil

}
