package internal

import (
	"context"
	"github.com/simplechain-org/client/common"
	"github.com/simplechain-org/client/core/types"
	"github.com/simplechain-org/client/ethclient"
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
