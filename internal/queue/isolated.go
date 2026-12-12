package queue

// IsolatedServer reserves separate execution capacity for slow model/media
// tasks, so they cannot occupy the slots needed by payments and delivery.
type IsolatedServer struct{ realtime, model *Server }

func NewIsolatedServer(cfg ServerConfig, modelConcurrency int) *IsolatedServer {
	if modelConcurrency <= 0 {
		modelConcurrency = 3
	}
	fast := cfg
	fast.Queues = []string{"default"}
	for _, q := range AllQueues() {
		if q != QOrchestrator && q != QEmbedding {
			fast.Queues = append(fast.Queues, q)
		}
	}
	slow := cfg
	slow.Queues = []string{QOrchestrator, QEmbedding}
	slow.Concurrency = modelConcurrency
	return &IsolatedServer{realtime: NewServer(fast), model: NewServer(slow)}
}
func (s *IsolatedServer) Register(task string, h Handler) {
	if QueueOf(task) == QOrchestrator || QueueOf(task) == QEmbedding {
		s.model.Register(task, h)
	} else {
		s.realtime.Register(task, h)
	}
}
func (s *IsolatedServer) Start() error {
	if err := s.realtime.Start(); err != nil {
		return err
	}
	if err := s.model.Start(); err != nil {
		_ = s.realtime.Stop()
		return err
	}
	return nil
}
func (s *IsolatedServer) Stop() error {
	// Stop both concurrently so graceful draining is bounded by one timeout.
	done := make(chan error, 1)
	go func() { done <- s.model.Stop() }()
	err := s.realtime.Stop()
	other := <-done
	if err != nil {
		return err
	}
	return other
}
func (s *IsolatedServer) Close() error {
	err := s.model.Close()
	other := s.realtime.Close()
	if err != nil {
		return err
	}
	return other
}
