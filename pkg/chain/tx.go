package chain

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/rand"
	"math/big"
	"time"

	"github.com/ethereum/go-ethereum"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/crypto"
)

type Client interface {
	Close()
	ChainID(ctx context.Context) (*big.Int, error)
	PendingNonceAt(ctx context.Context, address common.Address) (uint64, error)
	EstimateGas(ctx context.Context, msg ethereum.CallMsg) (uint64, error)
	SendTransaction(ctx context.Context, tx *types.Transaction) error
	TransactionReceipt(ctx context.Context, txHash common.Hash) (*types.Receipt, error)
	SuggestGasPrice(ctx context.Context) (*big.Int, error)
}

func BuildTx(chainClient Client, privateKey *ecdsa.PrivateKey, chainID *big.Int, nonce uint64, to common.Address, data []byte) (*types.Transaction, error) {
	//accountAddress := GetAddress(privateKey)
	//msg := client.CallMsg{From: accountAddress, To: &to, Value: big.NewInt(0), Data: data}
	//gasLimit, err := chainClient.EstimateGas(context.TODO(), msg)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	gasPrice, err := chainClient.SuggestGasPrice(ctx)
	var gasLimit uint64 = 21000
	if err != nil {
		return nil, err
	}
	tx := types.NewTransaction(nonce,
		to,
		big.NewInt(1), //amount=0
		gasLimit,
		gasPrice,
		data,
	)
	tx = types.NewTx(&types.LegacyTx{
		Nonce:    nonce,
		GasPrice: gasPrice,
		Gas:      gasLimit,
		To:       &to,
		Value:    big.NewInt(1),
		Data:     nil,
	})
	return types.SignTx(tx, types.NewEIP155Signer(chainID), privateKey)
}

// GetAddress 获取私钥对应的账户地址
func GetAddress(privateKey *ecdsa.PrivateKey) common.Address {
	return crypto.PubkeyToAddress(privateKey.PublicKey)
}

// GenerateKey 产生私钥
func GenerateKey() (*ecdsa.PrivateKey, error) {
	randBytes := make([]byte, 64)
	_, err := rand.Reader.Read(randBytes)
	if err != nil {
		return nil, err
	}
	reader := bytes.NewReader(randBytes)
	return ecdsa.GenerateKey(crypto.S256(), reader)
}
func GenerateData(dataSize int) ([]byte, error) {
	data := make([]byte, dataSize)
	n, err := rand.Read(data)
	if err != nil {
		return nil, err
	}
	return data[:n], nil
}
