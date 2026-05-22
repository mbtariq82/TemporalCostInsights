# TemporalCostInsights

A middleware plugin for Temporal .NET SDK that provides visibility into:

- Workflow execution cost drivers
- Activity-level execution patterns
- Retry amplification
- Workflow load hotspots

## Why this exists

Temporal gives durability and reliability out of the box, but:
- Cost per workflow is opaque
- Retry amplification is hard to detect
- Activity-level cost attribution is missing

This plugin adds execution intelligence on top of existing Temporal deployments.

## Features (MVP)

- Workflow execution tracking
- Activity execution counting
- Retry tracking per workflow
- Lightweight in-process metrics store

## Architecture

Built using Temporal .NET Interceptors:

- ClientInterceptor → workflow start/queries/signals
- WorkerInterceptor → execution tracking
- ActivityInterceptor → activity-level metrics

## Example

```csharp
var plugin = new CostInsightsPlugin();

connectOptions.Interceptors = new[] { plugin };
workerOptions.Interceptors = new[] { plugin };
