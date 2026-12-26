```
DONE so far                          NEXT (spark-submit)
───────────                          ───────────────────
image ──kind load──► kind node       spark-submit ── "run billing-spark:0.1, main class X, 2 executors" ──► K8s API
                     (image stored,                                                                        │
                      nothing runs)                         K8s starts the driver pod from the image ◄─────┘
                                                                         │
                                                                         ▼
                                                            driver runs main() ──► asks K8s for executor pods
                                                                         │
                                                            job ends ──► executors deleted, driver pod "Completed"
```


# Spark on Kubernetes: the flow (cheat sheet)

Two parts: **1. prepare the image** (nothing runs) and **2. run the job** (spark-submit).

## Part 1: prepare the image (nothing runs yet)

```
 MAC                                 LINUX SERVER (ast-lab)
 ───                                 ──────────────────────────────────────────────
                                     Docker
 mvn package                         ┌────────────────────────────────────────────┐
 -Dspark.scope=provided              │                                            │
   │                                 │  docker build                              │
   ▼                                 │  ┌──────────────────────┐                  │
 billing-spark.jar ─── jar + ──────► │  │ image                │                  │
 (our code only,       Dockerfile    │  │ billing-spark:0.1    │                  │
  no Spark inside)                   │  │ = apache/spark:4.3.0 │                  │
                                     │  │   + our jar          │                  │
                                     │  └──────────┬───────────┘                  │
                                     │             │ kind load docker-image       │
                                     │             ▼ (copy, not run)              │
                                     │  ┌────────────────────────────────────┐    │
                                     │  │ kind node  (= one Docker container)│    │
                                     │  │  Kubernetes cluster                │    │
                                     │  │  image stored  ✔                   │    │
                                     │  │  pods running  ✘  (nothing yet)    │    │
                                     │  └────────────────────────────────────┘    │
                                     └────────────────────────────────────────────┘
 Ready once (k8s/spark-rbac.yaml):   namespace "spark" + ServiceAccount "spark-driver"
                                     + Role: may create/delete pods, services, configmaps
```

> Image = a recipe on a shelf. Pod = the recipe being cooked. Part 1 only fills the shelf.

## Part 2: run the job (spark-submit)

```
 MAC                                   KIND CLUSTER, namespace "spark"
 ───                                   ───────────────────────────────────────────────

 spark-submit                    ①     ┌──────────────┐
 --master k8s://localhost:33907 ─────► │ Kubernetes   │  spark-submit only TELLS the API
 --deploy-mode cluster    (SSH tunnel) │ API server   │  what to create. It runs no Spark
 image, main class, jar path,          └──────┬───────┘  code itself.
 2 executors, service account                 │ ②  creates
                                              ▼
                              ┌───────────────────────────────┐
                              │ DRIVER pod  (Spark driver)    │  + service (address of the
                              │ - runs our main()             │    driver for executors)
                              │ - builds the plan             │  + configmap (Spark config)
                              │ - splits it into tasks        │
                              │ - runs as SA "spark-driver"   │
                              └──────┬────────────────────────┘
                                     │ ③  driver itself calls the K8s API:
                                     │    "create 2 executor pods"  (needs the RBAC)
                         ┌───────────┴───────────┐
                         ▼                       ▼
                  ┌──────────────┐        ┌──────────────┐
                  │ EXECUTOR 1   │        │ EXECUTOR 2   │   same image billing-spark:0.1
                  │ runs tasks   │        │ runs tasks   │
                  └──────┬───────┘        └──────┬───────┘
                         │ ④ connect back to the driver (via the service),
                         │   get tasks, send results; shuffle goes executor ↔ executor
                         ▼
                  ⑤ job ends:  executor pods are DELETED by the driver
                               driver pod stays "Completed" → read it: kubectl logs
```

## Part 3: data (a shared volume)

```
                        kind node
 ┌─────────────────────────────────────────────────────┐
 │  driver pod        executor 1        executor 2     │
 │     │ /data            │ /data           │ /data    │  same volume mounted in each pod
 │     └──────────────────┼─────────────────┘          │
 │                 ┌──────▼───────┐                    │
 │                 │ PVC          │ raw/  clean/       │  lives longer than any pod
 │                 │ billing-data │ rejected/ reports/ │
 │                 └──────────────┘                    │
 └─────────────────────────────────────────────────────┘
 PVC = PersistentVolumeClaim: "give me 5 GB". Kubernetes finds the real disk (a PV).
 Executors read and write /data THEMSELVES. The driver sends tasks, not data.

 run order:  GenerateDataJob  →  CleanInvoicesJob  →  MonthlyRevenueJob
             (plain Java,        (Spark: driver +     (Spark: driver +
              driver pod only)    2 executors)         2 executors)
```

## Who does what

```
 spark-submit  → says WHAT to run  (image, class, jar, resources). Then only waits.
 K8s API       → really CREATES the pods (from the image already on the node).
 Spark driver  → the "boss": plan + tasks; asks K8s for its own executors.
 Executors     → the "workers": run tasks on partitions of the data.
```

## Useful commands

```
 kubectl get pods -n spark -w              watch driver and executors appear and go away
 kubectl logs -n spark <driver-pod>        our job output (show(), counts, logs)
 kubectl delete pod -n spark <driver-pod>  clean up a finished driver
```

## Remember

- Pods cannot see files on the Mac. Input and output data need a volume (step 4).
- `imagePullPolicy: IfNotPresent`: kind has no registry, so use the image on the node.
- Spark UI is in the driver pod while it runs:
  `kubectl port-forward -n spark <driver-pod> 4040`.
