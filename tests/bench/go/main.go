// Loopback h2c reference for the bodyless HTTP/2 benchmark.
package main

import (
	"log"
	"net/http"
	"os"
	"runtime"
	"strconv"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/common/expfmt"
)

func handler(enabled bool) http.Handler {
	registry := prometheus.NewRegistry()
	counter := func(name, help string) prometheus.Counter {
		c := prometheus.NewCounter(prometheus.CounterOpts{Name: name, Help: help})
		registry.MustRegister(c)
		return c
	}
	responses := counter("rattle_http_responses_total", "Completed HTTP responses.")
	errors := counter("rattle_http_server_errors_total", "Completed HTTP 5xx responses.")
	duration := prometheus.NewHistogram(prometheus.HistogramOpts{
		Name:    "rattle_http_duration_seconds",
		Help:    "Time until local completion.",
		Buckets: []float64{0.001, 0.01, 0.1, 1},
	})
	registry.MustRegister(duration)

	// The common scraper expects these series. This benchmark has no OTLP
	// worker, reset detection, try-lock misses or overflow simulation.
	counter("rattle_http_resets_total", "Streams reset before completion.")
	counter("rattle_http_missed_total", "Observations skipped.")
	counter("rattle_export_skipped_total", "Completions omitted before export.")
	counter("rattle_export_failed_total", "Completions missing export acknowledgments.")
	counter("rattle_export_deadlines_total", "Signal RPCs that exceeded their deadline.")
	counter("rattle_export_settled_total", "Completions whose export attempt finished.")
	registry.MustRegister(prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "rattle_http_recorder_full", Help: "Counts frozen after overflow.",
	}))

	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.RequestURI == "/metrics" {
			if r.Method != http.MethodGet {
				w.Header().Set("Allow", "GET")
				w.WriteHeader(http.StatusMethodNotAllowed)
				return
			}
			families, err := registry.Gather()
			if err != nil {
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
			w.Header().Set("Cache-Control", "no-store")
			for _, family := range families {
				if _, err := expfmt.MetricFamilyToText(w, family); err != nil {
					return
				}
			}
			return
		}

		var start time.Time
		if enabled {
			start = time.Now()
		}
		status := http.StatusNotFound
		switch r.RequestURI {
		case "/":
			status = http.StatusNoContent
		case "/fail":
			status = http.StatusServiceUnavailable
		}
		// Suppress the extra Date header on the measured responses.
		w.Header()["Date"] = nil
		w.WriteHeader(status)
		if enabled {
			// WriteHeader commits the local status. Peer delivery is not measured.
			micros := time.Since(start).Microseconds()
			responses.Inc()
			if status >= 500 {
				errors.Inc()
			}
			duration.Observe(float64(micros) / 1e6)
		}
	})
}

func main() {
	runtime.GOMAXPROCS(1)
	if len(os.Args) < 2 || len(os.Args) > 3 || (len(os.Args) == 3 && os.Args[2] != "--disabled") {
		log.Fatal("usage: server PORT [--disabled]")
	}
	port, err := strconv.ParseUint(os.Args[1], 10, 16)
	if err != nil || port == 0 {
		log.Fatal("expected a port in 1..65535")
	}
	protocols := new(http.Protocols)
	protocols.SetUnencryptedHTTP2(true)
	server := &http.Server{
		Addr:      "127.0.0.1:" + os.Args[1],
		Protocols: protocols,
		HTTP2:     &http.HTTP2Config{MaxConcurrentStreams: 100},
		Handler:   handler(len(os.Args) == 2),
	}
	log.Fatal(server.ListenAndServe())
}
