"""
EventFlow - Production-grade Event-Driven Backend

A scalable, fault-tolerant event streaming platform for real-time
visibility into user actions and system events.

Architecture:
    ┌─────────────┐     ┌─────────────┐     ┌─────────────┐
    │  Producers  │────▶│   Broker    │────▶│  Consumers  │
    │  (API/SDK)  │     │  (Redis)    │     │  (Workers)  │
    └─────────────┘     └─────────────┘     └─────────────┘
           │                   │                   │
           ▼                   ▼                   ▼
    ┌─────────────┐     ┌─────────────┐     ┌─────────────┐
    │   Metrics   │     │    DLQ      │     │  Storage    │
    │ (Prometheus)│     │ (Recovery)  │     │ (PostgreSQL)│
    └─────────────┘     └─────────────┘     └─────────────┘
"""

__version__ = "1.0.0"
__author__ = "EventFlow Team"
__all__ = ["__version__"]
