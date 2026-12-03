// Package workflow runs durable Go functions with named steps, timers, and signals.
// A store retains progress between worker executions. An application can advance
// due runs directly or delegate each advancement to its job queue.
package workflow
