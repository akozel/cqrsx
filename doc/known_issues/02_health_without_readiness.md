# 02. The health check tells only that the process is alive

**What.** The framework has no check of its stores. A health endpoint an application routes can only answer without
touching storage. While PostgreSQL or MongoDB is down, the process stays up and healthy: commands answer 503, the task
runtime and the projection processors log their failures and retry, the views stop moving. A load balancer or
Kubernetes keeps sending it requests.

**Cost.** During an outage of a store every request routed to the process fails instead of going to a node that can
serve it; a node with a broken connection (its own network, its own pool) is not taken out of rotation. The state of the
read side is visible only in `Views::status` (failures and lag of each projection) and in the log.

**Why it stays.** A readiness answer is a decision of the application: which stores a request needs (a command needs the
journal, a read the views), how stale a view may be before the node is not ready, how often to ask the stores without
loading them. The framework does not know these yet, and the demo, one process next to its stores, does not need it to.

**What would change it.** Several nodes behind a balancer that should drop the one that cannot serve, or a Kubernetes
deployment with a readiness probe: then the framework gives a readiness check of its stores (a cheap query on each pool
and a ping of MongoDB, with a short timeout and a cached answer) for the application to expose.
