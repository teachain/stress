package custom

import "github.com/ethereum/go-ethereum/ethclient"

type Job interface {
	Execute(chainClient *ethclient.Client) error
}
