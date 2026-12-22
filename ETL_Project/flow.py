from prefect import flow
from pipeline.main import run_pipeline

@flow(name="Snapshot CDC Pipeline")
def snapshot_cdc_flow():
    run_pipeline()

if __name__ == "__main__":
    snapshot_cdc_flow.serve(
        name="snapshot-cdc-5-min",
        cron="*/5 * * * *"
    )
