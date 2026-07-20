import docker

SPARK_CONTAINER_NAME = "spark"


def run_spark_script(script_path: str) -> str:
    client = docker.from_env()
    container = client.containers.get(SPARK_CONTAINER_NAME)

    exit_code, output = container.exec_run(
        f"python3 -u {script_path}",
        stdout=True,
        stderr=True,
    )
    log = output.decode("utf-8", errors="replace")
    print(log)

    if exit_code != 0:
        raise RuntimeError(
            f"Script {script_path} falhou no container '{SPARK_CONTAINER_NAME}' "
            f"(exit code {exit_code}).\n--- log ---\n{log}"
        )
    return log
