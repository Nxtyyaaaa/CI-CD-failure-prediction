import pandas as pd


def prepare_model_input(
    error_count,
    warning_count,
    exception_count,
    timeout_count,
    failed_count,
    success_count,
    build_count,
    job_count,
    hour,
    day_of_week,
):
    """
    Prepare dashboard inputs using the exact feature schema
    expected by the trained machine learning model.
    """

    # Estimate log-level features because they are not
    # entered directly by the dashboard user.
    line_count = max(
        1,
        error_count
        + warning_count
        + exception_count
        + timeout_count
        + failed_count
        + success_count
    )

    log_length = line_count * 100

    return pd.DataFrame(
        [
            {
                "log_length": log_length,
                "line_count": line_count,
                "error_count": error_count,
                "warning_count": warning_count,
                "exception_count": exception_count,
                "timeout_count": timeout_count,
                "failed_count": failed_count,
                "success_count": success_count,
                "build_count": build_count,
                "job_count": job_count,
            }
        ]
    )