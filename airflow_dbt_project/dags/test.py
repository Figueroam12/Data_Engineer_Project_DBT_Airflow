from databricks.sdk import WorkspaceClient
from databricks.sdk.service.jobs import RunLifeCycleState, RunResultState
import time

ws = WorkspaceClient(
    host = "dbc-e64b4142-4dcc.cloud.databricks.com",
    token = "YOUR_DATABRICKS_TOKEN"
)

job_trigger = ws.jobs.run_now(
    job_id = 280441493604920)

while True:
    job_status = ws.jobs.get_run(run_id=job_trigger.run_id)
    print("Estado actual:", job_status.state.life_cycle_state)
    if job_status.state.life_cycle_state in [RunLifeCycleState.TERMINATED, RunLifeCycleState.SKIPPED, RunLifeCycleState.INTERNAL_ERROR]:
        if job_status.state.result_state == RunResultState.SUCCESS:
            print("Job completed successfully")
            break
        else:
            raise Exception(f"Job failed with state: {job_status.state.result_state}")

    time.sleep(5)
