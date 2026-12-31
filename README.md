# Agent Harness

This is an agent harness built on top of [Temporal](https://github.com/temporalio/temporal): an agent loop that both accepts human input and is pluggable into workflows with no human in them, a provider-agnostic LLM client, streaming of progress and results, sandboxes for running arbitrary code, schedules and maintenance tasks. It is meant to be a companion repository to [this article](https://dansvetlov.me/agent-harness/).

The code is written in Python and is separated into two parts: [`harness`](./harness/) contains the building blocks, and [`demo`](./demo/) contains example agents and workflows that are built with them, along with a worker and an API process. The specs in [`tests`](./tests/) reproduce the behaviors described in the article against a local Temporal server and Redis, with scripted model providers in place of the real ones.

This exact setup was not run in production, while code inspired by some of its constituent parts was.

## Running the Suite

[mise](https://mise.jdx.dev/) installs Python, uv, Redis and the Temporal CLI:

```shell
mise install
mise run setup
```

The linter, the type checker and the specs can then be run via:

```shell
mise run check
```

The specs that run real sandboxes need a local Kubernetes cluster, the context of which is set in `KUBERNETES_CONTEXT` in [`mise.toml`](./mise.toml):

```shell
mise run sandboxes-setup
mise run test-sandboxes
```

## Running the Demo

Each of these is a long-running process. The worker needs the cluster from above and the API keys of both model providers:

```shell
mise run temporal
mise run redis
mise run worker
mise run api
```
