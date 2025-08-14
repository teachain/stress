package internal

import (
	"context"
	"encoding/json"
	"github.com/ethereum/go-ethereum"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/common/hexutil"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/ethclient"
	"github.com/ethereum/go-ethereum/rpc"
	"math/big"
	"time"
)

func NewClient(endpoint string) (*ethclient.Client, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	return ethclient.DialContext(ctx, endpoint)
}
func ChainID(chainClient *ethclient.Client) (*big.Int, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	return chainClient.ChainID(ctx)
}
func PendingNonceAt(chainClient *ethclient.Client, account common.Address) (uint64, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	return chainClient.PendingNonceAt(ctx, account)
}

func SendTransaction(chainClient *ethclient.Client, tx *types.Transaction) error {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	return chainClient.SendTransaction(ctx, tx)
}

func BlockByNumberWithoutTx(rpcClient *rpc.Client, number *big.Int) (*Block, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	return getBlock(rpcClient, ctx, "eth_getBlockByNumber", toBlockNumArg(number), false)
}

type rpcTransaction struct {
	tx *types.Transaction
	txExtraInfo
}

type txExtraInfo struct {
	BlockNumber *string         `json:"blockNumber,omitempty"`
	BlockHash   *common.Hash    `json:"blockHash,omitempty"`
	From        *common.Address `json:"from,omitempty"`
}
type rpcBlock struct {
	Hash         common.Hash   `json:"hash"`
	Transactions []string      `json:"transactions"`
	UncleHashes  []common.Hash `json:"uncles"`
}

func getBlock(rpcClient *rpc.Client, ctx context.Context, method string, args ...interface{}) (*Block, error) {
	var raw json.RawMessage
	err := rpcClient.CallContext(ctx, &raw, method, args...)
	if err != nil {
		return nil, err
	} else if len(raw) == 0 {
		return nil, ethereum.NotFound
	}
	var block Block

	if err := json.Unmarshal(raw, &block); err != nil {
		return nil, err
	}
	return &block, nil
}
func toBlockNumArg(number *big.Int) string {
	if number == nil {
		return "latest"
	}
	pending := big.NewInt(-1)
	if number.Cmp(pending) == 0 {
		return "pending"
	}
	return hexutil.EncodeBig(number)
}

// Block 区块数据结构
type Block struct {
	BaseFeePerGas         *hexutil.Big   `json:"baseFeePerGas"`
	BlobGasUsed           *hexutil.Big   `json:"blobGasUsed"`
	Difficulty            *hexutil.Big   `json:"difficulty"`
	ExcessBlobGas         *hexutil.Big   `json:"excessBlobGas"`
	ExtraData             hexutil.Bytes  `json:"extraData"`
	GasLimit              *hexutil.Big   `json:"gasLimit"`
	GasUsed               *hexutil.Big   `json:"gasUsed"`
	Hash                  common.Hash    `json:"hash"`
	LogsBloom             hexutil.Bytes  `json:"logsBloom"`
	Miner                 common.Address `json:"miner"`
	MixHash               common.Hash    `json:"mixHash"`
	Nonce                 hexutil.Bytes  `json:"nonce"`
	Number                *hexutil.Big   `json:"number"`
	ParentBeaconBlockRoot common.Hash    `json:"parentBeaconBlockRoot"`
	ParentHash            common.Hash    `json:"parentHash"`
	ReceiptsRoot          common.Hash    `json:"receiptsRoot"`
	RequestsHash          common.Hash    `json:"requestsHash"`
	Sha3Uncles            common.Hash    `json:"sha3Uncles"`
	Size                  *hexutil.Big   `json:"size"`
	StateRoot             common.Hash    `json:"stateRoot"`
	Timestamp             *hexutil.Big   `json:"timestamp"`
	Transactions          []common.Hash  `json:"transactions"`
	TransactionsRoot      common.Hash    `json:"transactionsRoot"`
	Uncles                []common.Hash  `json:"uncles"`
	Withdrawals           []Withdrawal   `json:"withdrawals"`
	WithdrawalsRoot       common.Hash    `json:"withdrawalsRoot"`
}

// Withdrawal 提款数据结构 (Withdrawal)
type Withdrawal struct {
	Index          *hexutil.Big   `json:"index"`
	ValidatorIndex *hexutil.Big   `json:"validatorIndex"`
	Address        common.Address `json:"address"`
	Amount         *hexutil.Big   `json:"amount"`
}

// RPCResponse RPC 响应结构
type RPCResponse struct {
	Jsonrpc string      `json:"jsonrpc"`
	ID      interface{} `json:"id"`
	Result  Block       `json:"result"`
}
