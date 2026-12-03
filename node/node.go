package node

import (
	"fmt"
	"sync"
	"time"

	gtronlog "github.com/tronprotocol/go-tron/common/log"
)

var log = gtronlog.NewModule("node")

const slowComponentStopThreshold = 500 * time.Millisecond

type Node struct {
	config     *Config
	lifecycles []Lifecycle
	running    bool
	lock       sync.Mutex
	stop       chan struct{}
}

func New(config *Config) (*Node, error) {
	return &Node{
		config: config,
		stop:   make(chan struct{}),
	}, nil
}

func (n *Node) Config() *Config {
	return n.config
}

func (n *Node) RegisterLifecycle(lc Lifecycle) {
	n.lock.Lock()
	defer n.lock.Unlock()
	n.lifecycles = append(n.lifecycles, lc)
}

func (n *Node) Start() error {
	n.lock.Lock()
	defer n.lock.Unlock()

	var started []Lifecycle
	for _, lc := range n.lifecycles {
		if err := lc.Start(); err != nil {
			for i := len(started) - 1; i >= 0; i-- {
				if stopErr := started[i].Stop(); stopErr != nil {
					log.Warn("Component rollback stop failed", "component", fmt.Sprintf("%T", started[i]), "err", stopErr)
				}
			}
			return err
		}
		started = append(started, lc)
	}
	n.running = true
	return nil
}

func (n *Node) Stop() {
	n.lock.Lock()
	defer n.lock.Unlock()

	if !n.running {
		return
	}
	for i := len(n.lifecycles) - 1; i >= 0; i-- {
		lc := n.lifecycles[i]
		started := time.Now()
		err := lc.Stop()
		elapsed := time.Since(started)
		if err != nil {
			log.Warn("Component stop failed", "component", fmt.Sprintf("%T", lc), "err", err, "elapsed", gtronlog.Duration(elapsed))
		} else if elapsed >= slowComponentStopThreshold {
			log.Info("Component stopped", "component", fmt.Sprintf("%T", lc), "elapsed", gtronlog.Duration(elapsed))
		}
	}
	n.running = false
	close(n.stop)
}

func (n *Node) Wait() {
	<-n.stop
}
