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
	nodeStarting
	nodeRunning
	nodeStopping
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
	if n.state != nodeInitial {
		n.lock.Unlock()
		log.Warn("Ignoring lifecycle registration after node start/stop", "component", fmt.Sprintf("%T", lc))
		return
	}
	n.lifecycles = append(n.lifecycles, lc)
	n.lock.Unlock()
}

func (n *Node) Start() error {
	n.lock.Lock()
	switch n.state {
	case nodeStarting, nodeRunning:
		n.lock.Unlock()
		return ErrNodeRunning
	case nodeStopping, nodeStopped:
		n.lock.Unlock()
		return ErrNodeStopped
	}
	// Registration is now frozen. Start owns the started prefix until it
	// either commits nodeRunning or finishes rolling that prefix back.
	n.state = nodeStarting
	n.lock.Unlock()

	started := 0
	running := false
	defer func() {
		if !running {
			n.lock.Lock()
			n.state = nodeStopping
			n.lock.Unlock()
			n.shutdown(started, recover())
		}
	}()

	for {
		n.lock.Lock()
		if n.state == nodeStopping {
			n.lock.Unlock()
			return ErrNodeStopped
		}
		if started == len(n.lifecycles) {
			n.state = nodeRunning
			running = true
			n.lock.Unlock()
			return nil
		}
		n.lock.Unlock()
		if err := n.lifecycles[started].Start(); err != nil {
			return err
		}
		started++
	}
}

// Stop requests shutdown. During startup or an ongoing shutdown the transition
// owner completes cleanup, so even a callback can call Stop. Use Wait outside
// callbacks to wait for that cleanup to finish.
func (n *Node) Stop() error {
	n.lock.Lock()
	switch n.state {
	case nodeStarting:
		n.state = nodeStopping
		n.lock.Unlock()
		return nil
	case nodeStopping, nodeStopped:
		n.lock.Unlock()
		return nil
	}
	count := 0
	if n.state == nodeRunning {
		count = len(n.lifecycles)
	}
	n.state = nodeStopping
	n.lock.Unlock()
	return n.shutdown(count, nil)
}

// shutdown unwinds all successfully started components. Preserve the first
// panic (including a Start panic) until the remaining callbacks have run.
func (n *Node) shutdown(count int, firstPanic any) error {
	defer func() {
		n.lock.Lock()
		n.state = nodeStopped
		n.stopOnce.Do(func() { close(n.stop) })
		n.lock.Unlock()
	}()

	var stopErr error
	for i := count - 1; i >= 0; i-- {
		lc := n.lifecycles[i]
		started := time.Now()
		err, panicked := stopLifecycle(lc)
		elapsed := time.Since(started)
		if panicked != nil {
			if firstPanic == nil {
				firstPanic = panicked
			}
			log.Warn("Component stop panicked", "component", fmt.Sprintf("%T", lc), "panic", panicked)
		} else if err != nil {
			stopErr = errors.Join(stopErr, fmt.Errorf("stop %T: %w", lc, err))
			log.Warn("Component stop failed", "component", fmt.Sprintf("%T", lc), "err", err, "elapsed", gtronlog.Duration(elapsed))
		} else if elapsed >= slowComponentStopThreshold {
			log.Info("Component stopped", "component", fmt.Sprintf("%T", lc), "elapsed", gtronlog.Duration(elapsed))
		}
	}
	if firstPanic != nil {
		panic(firstPanic)
	}
	return stopErr
}

func stopLifecycle(lc Lifecycle) (err error, panicked any) {
	defer func() { panicked = recover() }()
	return lc.Stop(), nil
}

func (n *Node) Wait() {
	<-n.stop
}
