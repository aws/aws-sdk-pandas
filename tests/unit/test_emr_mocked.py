from __future__ import annotations

import inspect
from typing import Any
from unittest.mock import patch

from awswrangler import emr


def _default_pars() -> dict[str, Any]:
    params = inspect.signature(emr.create_cluster).parameters
    pars = {name: p.default for name, p in params.items() if p.default is not inspect.Parameter.empty}
    pars["subnet_id"] = "subnet-123"
    pars["logging_s3_path"] = "s3://my-logs/emr/"
    return pars


def test_build_cluster_args_does_not_mutate_spark_defaults() -> None:
    spark_defaults = {"a": "b"}
    pars = _default_pars()
    pars.update(spark_defaults=spark_defaults, spark_pyarrow=True, spark_jars_path=["s3://x.jar"])

    with patch("awswrangler.emr.sts.get_account_id", return_value="123456789012"), patch(
        "awswrangler.emr._utils.get_region_from_session", return_value="us-east-1"
    ):
        args = emr._build_cluster_args(**pars)

    assert spark_defaults == {"a": "b"}

    props = next(c["Properties"] for c in args["Configurations"] if c["Classification"] == "spark-defaults")
    assert props == {
        "a": "b",
        "spark.sql.execution.arrow.enabled": "true",
        "spark.jars": "s3://x.jar",
    }
