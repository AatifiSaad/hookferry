package worker

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var (
	deliveriesTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "hookferry_deliveries_total",
		Help: "Processed jobs by outcome: delivered, retry, dead, postponed, duplicate_skipped.",
	}, []string{"outcome"})

	requestSeconds = promauto.NewHistogram(prometheus.HistogramOpts{
		Name:    "hookferry_request_seconds",
		Help:    "Time taken by customer endpoints to answer.",
		Buckets: []float64{.005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10},
	})

	queueDepth = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "hookferry_queue_depth",
		Help: "Messages in the Redis stream.",
	})

	oldestDue = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "hookferry_oldest_due_seconds",
		Help: "How long the most overdue delivery has been waiting.",
	})

	reclaimedTotal = promauto.NewCounter(prometheus.CounterOpts{
		Name: "hookferry_reclaimed_total",
		Help: "Messages taken over from workers that stopped responding.",
	})

	logFailures = promauto.NewCounter(prometheus.CounterOpts{
		Name: "hookferry_log_failures_total",
		Help: "Attempts that could not be saved by the logs service.",
	})
)
