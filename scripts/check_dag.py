"""Parse the DAG folder the way the scheduler does and fail on any import error.

Runs inside the Airflow image (the dag job in .github/workflows/ci.yml), so the test
environment doesn't need a full Airflow install.
"""

import sys

from airflow.dag_processing.dagbag import DagBag

bag = DagBag(dag_folder="/opt/airflow/project/dags")
if bag.import_errors:
    for path, error in bag.import_errors.items():
        print(f"{path}:\n{error}")
    sys.exit(1)

dag = bag.dags["print_shop_cdc"]
print(f"{dag.dag_id}: {len(dag.tasks)} tasks: {', '.join(t.task_id for t in dag.tasks)}")
