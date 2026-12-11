import time
from databricks.sdk import WorkspaceClient
from databricks.sdk.service.jobs import RunLifeCycleState, RunResultState


def trigger_databricks_job(host, token, job_id):
    """Trigger a Databricks job and wait until it finishes."""
    ws = WorkspaceClient(
        host=host,
        token=token
    )

    job_trigger = ws.jobs.run_now(job_id=job_id)

    while True:
        job_run = ws.jobs.get_run(job_trigger.run_id)
        state = job_run.state.life_cycle_state

        if state in [RunLifeCycleState.TERMINATED, RunLifeCycleState.SKIPPED, RunLifeCycleState.INTERNAL_ERROR]:
            if job_run.state.result_state == RunResultState.SUCCESS:
                print("Job completed successfully!")
                break
            else:
                raise Exception(f"Job failed with state: {job_run.state.result_state}")

        time.sleep(5)  # Wait 5 seconds before checking the job status again

    return "CDC Ingestion Completed"