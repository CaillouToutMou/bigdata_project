# Kubernetes

No manifest is deployed. Spark runs in `local[*]` mode inside the pod of the Onyxia `vscode-pyspark` service, which Onyxia schedules in our namespace. With 4.56 MB of input, executor pods would add start-up time without any gain: see the benchmark in the report.
