package internal

import (
	"context"
	"github.com/ethereum/go-ethereum/rpc"
	"math/big"
	"testing"
	"time"
)

func TestBlockByNumberWithoutTx(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	url := "ws://192.168.4.32:29546"
	client, err := rpc.DialContext(ctx, url)
	if err != nil {
		t.Error(err)
		return
	}
	defer client.Close()
	block, err := BlockByNumberWithoutTx(client, big.NewInt(42493))
	if err != nil {
		t.Error(err)
		return
	}
	t.Log(block.Number.ToInt().String())
	t.Log(block.Hash.String())
	t.Log(len(block.Transactions))
}
