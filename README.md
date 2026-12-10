# Spark Under the Hood

An interactive simulator that shows what a Spark cluster does when an action fires: the driver asks the cluster manager for executors, the DAG scheduler cuts the job into stages at each shuffle, and the task scheduler runs one task per partition on executor cores.

Type a PySpark-style program (RDD or DataFrame API), size the cluster, and step through the animation. The code is parsed, never executed.

Run locally with `npm start` (Node 18+, no dependencies) and open http://localhost:3000.
