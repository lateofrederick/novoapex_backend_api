package metrics

import (
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"time"
)

var TaskDuration = prometheus.NewHistogramVec(prometheus.HistogramOpts{
	Name: "novoapex_task_duration_seconds", Help: "Queue handler latency by bounded queue name.", Buckets: []float64{.01, .05, .1, .5, 1, 3, 10, 30, 60, 120},
}, []string{"queue"})
var TaskActive = prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: "novoapex_tasks_active", Help: "Active handlers by queue."}, []string{"queue"})
var TaskFailures = prometheus.NewCounterVec(prometheus.CounterOpts{Name: "novoapex_task_failures_total", Help: "Business failures, excluding capacity reschedules."}, []string{"queue"})
var PendingEvents = prometheus.NewGauge(prometheus.GaugeOpts{Name: "novoapex_events_pending", Help: "Durable events awaiting publication."})
var OldestEventAge = prometheus.NewGauge(prometheus.GaugeOpts{Name: "novoapex_oldest_event_age_seconds", Help: "Age of oldest pending durable event."})

func init() {
	Registry.MustRegister(TaskDuration, TaskActive, TaskFailures, PendingEvents, OldestEventAge)
}

func RegisterPool(pool *pgxpool.Pool) {
	Registry.MustRegister(
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{Name: "novoapex_db_connections_acquired", Help: "Currently acquired database pool connections."}, func() float64 { return float64(pool.Stat().AcquiredConns()) }),
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{Name: "novoapex_db_pool_wait_total", Help: "Cumulative acquisitions that had to wait for a pool connection."}, func() float64 { return float64(pool.Stat().EmptyAcquireCount()) }),
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{Name: "novoapex_db_acquire_seconds_total", Help: "Cumulative database acquisition duration."}, func() float64 { return pool.Stat().AcquireDuration().Seconds() }),
	)
}

func TaskStarted(queue string) func(bool) {
	start := time.Now()
	TaskActive.WithLabelValues(queue).Inc()
	return func(failed bool) {
		TaskActive.WithLabelValues(queue).Dec()
		TaskDuration.WithLabelValues(queue).Observe(time.Since(start).Seconds())
		if failed {
			TaskFailures.WithLabelValues(queue).Inc()
		}
	}
}
