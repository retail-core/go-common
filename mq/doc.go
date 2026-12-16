// Package mq is a self-healing RabbitMQ client for Oja services.
//
// A Client keeps one connection alive and reconnects with backoff.
// Consumers and publishers declare their own topology on every (re)connect,
// so a RabbitMQ restart or data loss heals without restarting the service.
package mq
