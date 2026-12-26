package node

import (
	"errors"
	"fmt"
	"sync"
	"time"

	gtronlog "github.com/tronprotocol/go-tron/common/log"
)

var log = gtronlog.NewModule("node")

const slowComponentStopThreshold = 500 * time.Millisecond

var (
	// ErrNodeRunning is returned by Start when the node is already running.
	ErrNodeRunning = errors.New("node already running")
	// ErrNodeStopped is returned by Start when the node has already been stopped.
	ErrNodeStopped = errors.New("node already stopped")
)

type nodeState int

const (
	nodeInitial nodeState = iota
	nodeRunning
	nodeStopped
)

type Node struct {
	config     *Config
	lifecycles []Lifecycle
	state      nodeState
	lock       sync.Mutex
	stop       chan struct{}
	stopOnce   sync.Once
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
	if lc == nil {
		return
	}
	n.lock.Lock()
	defer n.lock.Unlock()
	if n.state != nodeInitial {
		log.Warn("Ignoring lifecycle registration after node start/stop", "component", fmt.Sprintf("%T", lc))
		return
	}
	n.lifecycles = append(n.lifecycles, lc)
}

func (n *Node) Start() error {
	n.lock.Lock()
	defer n.lock.Unlock()

	switch n.state {
	case nodeRunning:
		return ErrNodeRunning
	case nodeStopped:
		return ErrNodeStopped
	}

	var started []Lifecycle
	for _, lc := range n.lifecycles {
		if err := lc.Start(); err != nil {
			for i := len(started) - 1; i >= 0; i-- {
				if stopErr := started[i].Stop(); stopErr != nil {
					log.Warn("Component rollback stop failed", "component", fmt.Sprintf("%T", started[i]), "err", stopErr)
				}
			}
			n.state = nodeStopped
			n.stopOnce.Do(func() {
				close(n.stop)
			})
			return err
		}
		started = append(started, lc)
	}
	n.state = nodeRunning
	return nil
}

func (n *Node) Stop() error {
	n.lock.Lock()
	defer n.lock.Unlock()

	if n.state == nodeStopped {
		return nil
	}
	wasRunning := n.state == nodeRunning
	n.state = nodeStopped
	var stopErr error
	if wasRunning {
		for i := len(n.lifecycles) - 1; i >= 0; i-- {
			lc := n.lifecycles[i]
			started := time.Now()
			err := lc.Stop()
			elapsed := time.Since(started)
			if err != nil {
				stopErr = errors.Join(stopErr, fmt.Errorf("stop %T: %w", lc, err))
				log.Warn("Component stop failed", "component", fmt.Sprintf("%T", lc), "err", err, "elapsed", gtronlog.Duration(elapsed))
			} else if elapsed >= slowComponentStopThreshold {
				log.Info("Component stopped", "component", fmt.Sprintf("%T", lc), "elapsed", gtronlog.Duration(elapsed))
			}
		}
	}
	n.stopOnce.Do(func() {
		close(n.stop)
	})
	return stopErr
}

func (n *Node) Wait() {
	<-n.stop
}
