import os
from dataclasses import dataclass

from pyhocon import ConfigFactory

DEFAULT_CONFIG_FILE = "/etc/configs/application.conf"


@dataclass(frozen=True)
class Environment:
    name: str
    uri: str
    token: str
    token_env_var: str


def _parse_config(path: str | None):
    return ConfigFactory.parse_file(
        path or os.environ.get("APP_CONFIG_PATH", DEFAULT_CONFIG_FILE)
    )


def load_report_output_uri(path: str | None = None) -> str | None:
    value = _parse_config(path).get_string("reports.output-uri", None)

    if value is None or not value.strip():
        return None

    value = value.strip()

    if "://" not in value:
        raise ValueError(
            "reports.output-uri must be a full URI such as "
            "'s3a://bucket/prefix'."
        )

    return value


def load_environments(path: str | None = None) -> list[Environment]:
    """
    environments[].token-env-var names the environment variable a Marketplace
    envVars entry (value `${secrets.<name>}`) resolves the token into at
    deploy time. The config file itself carries no secret material.
    """
    config = _parse_config(path)

    raw_environments = config.get("environments", [])

    if not raw_environments:
        raise ValueError(
            "No environments configured. 'environments' in application.conf "
            "must list at least one environment."
        )

    environments = []

    for entry in raw_environments:
        name = entry["name"]
        token_env_var = entry["token-env-var"]
        token = os.environ.get(token_env_var)

        if not token:
            raise ValueError(
                f"Environment '{name}' references token-env-var "
                f"'{token_env_var}', which is not set. Configure it as a "
                "Marketplace environment variable with value "
                "'${secrets.<name>}'."
            )

        environments.append(
            Environment(
                name=name,
                uri=entry["uri"],
                token=token,
                token_env_var=token_env_var,
            )
        )

    return environments
