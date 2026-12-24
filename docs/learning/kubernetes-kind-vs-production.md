# Kubernetes: kind in Docker vs production

Short picture of how a cluster looks in our lab (kind) and in production.

Words:
- **Node** = one machine that runs Kubernetes programs. In kind, a node is a Docker container.
- **Cluster** = a group of nodes.
- **Pod** = a small unit with your app inside. A node runs many pods.
- **Control plane** = the brain (API server, etcd, scheduler). **Worker** = a node that runs app pods.

## 1. Our lab: kind on the Linux server

Our cluster has only one node, so the control plane and the app pods share it.

```
Linux server (ast-lab)
└── Docker
    ├── kafka, postgres, mongo, ...        (normal containers, not Kubernetes)
    └── kind-control-plane                 <- 1 container = 1 node
        ├── pod: kube-apiserver, etcd, scheduler, controller-manager   (brain)
        ├── pod: coredns, kube-proxy, kindnet
        ├── pod: ms-api-gateway x2
        └── pod: ms-user-service x4
```

## 2. kind with workers (possible, we do not use it)

Each node is its own Docker container. They sit side by side, not inside each other.

```
Linux server
└── Docker
    ├── kind-control-plane     <- node 1 (brain)
    │   └── pods: apiserver, etcd, ...
    ├── kind-worker            <- node 2
    │   └── pods: app pods
    └── kind-worker2           <- node 3
        └── pods: app pods
```

## 3. Production cluster

Each node is a real or virtual machine, not a Docker container. Usually 3 control-plane
nodes (so the cluster survives a failure) and many workers. Each worker runs many pods.

```
Production cluster
├── control-plane node 1  (brain)
├── control-plane node 2  (brain)
├── control-plane node 3  (brain)
├── worker node 1:  pod  pod  pod  pod
├── worker node 2:  pod  pod  pod
├── worker node 3:  pod  pod  pod  pod  pod
└── ...
```

## Main differences

| | kind (lab) | Production |
|---|---|---|
| A node is | a Docker container | a machine (physical or VM) |
| Nodes | 1 (kind can make more) | many |
| Control plane | same node as the apps | separate nodes, usually 3 |
| Pods per node | many | many |
| Images come from | `kind load docker-image` copies it into the node | a registry (ECR, Harbor), pulled by each node |
| Goal | learning, testing | stability, scale |
