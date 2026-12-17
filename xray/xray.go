package xray

import (
	"errors"
	"runtime/debug"
	"strings"
	"sync"

	"github.com/xtls/libxray/memory"
	"github.com/xtls/xray-core/core"
	_ "github.com/xtls/xray-core/main/distro/all"
)

var (
	coreServerMu  sync.Mutex
	coreServer    *core.Instance
	livePolicy    *autoFailover
	lifecycleDone chan struct{}
)

var ErrAlreadyRunning = errors.New("xray is already running")

func newXrayInstance(xrayJSON string) (*core.Instance, error) {
	server, _, err := loadInstance(xrayJSON)
	return server, err
}

func loadInstance(xrayJSON string) (*core.Instance, *core.Config, error) {
	config, err := core.LoadConfig("json", strings.NewReader(xrayJSON))
	if err != nil {
		return nil, nil, err
	}
	server, err := core.New(config)
	return server, config, err
}

// Reserve the managed slot through Start and Close. Temporary operations
// see a non-nil coreServer throughout and cannot replace process globals.
// Other lifecycle commands wait without holding the mutex.
func lockStableInstance() {
	coreServerMu.Lock()
	for lifecycleDone != nil {
		done := lifecycleDone
		coreServerMu.Unlock()
		<-done
		coreServerMu.Lock()
	}
}

// RunXray starts an instance without a live policy.
func RunXray(xrayJSON string) error {
	return RunXrayWithAutoFailover(xrayJSON, nil)
}

// RunXrayWithAutoFailover installs the optional policy before Start.
func RunXrayWithAutoFailover(xrayJSON string, initial *UpdateAutoFailoverRequest) error {
	lockStableInstance()
	if coreServer != nil {
		coreServerMu.Unlock()
		return ErrAlreadyRunning
	}
	if initial != nil && strings.TrimSpace(initial.InstanceID) == "" {
		coreServerMu.Unlock()
		return errInstance
	}
	memory.InitForceFree()
	server, config, err := loadInstance(xrayJSON)
	if err != nil {
		coreServerMu.Unlock()
		return err
	}
	coreServer = server
	lifecycleDone = make(chan struct{})
	coreServerMu.Unlock()

	var policy *autoFailover
	if initial != nil {
		policy, err = installAutoFailover(server, config, *initial)
	}
	if err == nil {
		err = server.Start()
	}
	if err != nil {
		policy.close()
		_ = server.Close()
		server, policy = nil, nil
	} else {
		debug.FreeOSMemory()
	}
	publishInstance(server, policy)
	return err
}

func publishInstance(server *core.Instance, policy *autoFailover) {
	coreServerMu.Lock()
	defer coreServerMu.Unlock()
	coreServer, livePolicy = server, policy
	close(lifecycleDone)
	lifecycleDone = nil
}

// GetXrayState reports a fully started instance.
func GetXrayState() bool {
	coreServerMu.Lock()
	defer coreServerMu.Unlock()
	return lifecycleDone == nil && coreServer != nil && coreServer.IsRunning()
}

// StopXray cancels and joins all probes before closing their core.
func StopXray() error {
	lockStableInstance()
	server, policy := coreServer, livePolicy
	if server == nil {
		coreServerMu.Unlock()
		return nil
	}
	lifecycleDone = make(chan struct{})
	coreServerMu.Unlock()

	policy.close()
	err := server.Close()
	publishInstance(nil, nil)
	return err
}

// Xray's version
func XrayVersion() string {
	return core.Version()
}
