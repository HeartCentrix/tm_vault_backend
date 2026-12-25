# Retiring the idle search service

New deployments omit the standalone search image, Service and Deployment. Compose already omits them. Resource search and snapshot search go through the gateway to their respective services. Keep the database indexes and search columns intact.

Applying a smaller manifest leaves existing Kubernetes objects in place. Before a rollout, inventory any direct clients of the old Service and check access logs over a normal usage cycle. If any callers remain, pause retirement and migrate them to scoped routes. Keep the prior manifest and pinned image available for rollback.

After change approval, scale only the old search Deployment to zero, verify resource and recovery search with synthetic fixtures and watch error rates. Restore the previous replica count if consumers fail. Once verified, retire only the legacy Service and Deployment through the cluster's normal change process. Avoid broad namespace pruning. The source and its regression tests remain in the repository for reference.
