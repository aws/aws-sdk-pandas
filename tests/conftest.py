from __future__ import annotations

import base64
import json
import os
import uuid
from datetime import datetime
from importlib import reload
from types import ModuleType
from typing import Iterator

import boto3
import botocore.exceptions
import pyarrow.parquet.encryption as pe
import pytest

import awswrangler as wr

from ._utils import (
    ATHENA_ENGINE_DUCKDB,
    ATHENA_ENGINE_V3,
    create_workgroup,
    extract_cloudformation_outputs,
    get_time_str_with_random_suffix,
    path_generator,
)

ATHENA_ENGINES = ("v3", "duckdb")
# Athena DuckDB needs a botocore with GetQueryResultStream, which the locked dependencies can't have until
# aiobotocore supports it
DEFAULT_ATHENA_ENGINES = ("v3",)


def pytest_addoption(parser: pytest.Parser) -> None:
    parser.addoption(
        "--athena-engines",
        default=os.environ.get("AWS_SDK_PANDAS_TEST_ATHENA_ENGINES", ",".join(DEFAULT_ATHENA_ENGINES)),
        help="Comma-separated Athena engines to run the Athena tests on (v3, duckdb). "
        f"Defaults to $AWS_SDK_PANDAS_TEST_ATHENA_ENGINES, or {','.join(DEFAULT_ATHENA_ENGINES)}.",
    )


def pytest_configure(config: pytest.Config) -> None:
    config.addinivalue_line(
        "markers", "skip_on_duckdb(reason): skip the Athena DuckDB variant of a test, for unsupported features"
    )


def _athena_engine(item: pytest.Item) -> str | None:
    callspec = getattr(item, "callspec", None)
    if callspec is not None and "athena_workgroup" in callspec.params:
        return str(callspec.params["athena_workgroup"])
    if "duckdb_s3_workgroup" in getattr(item, "fixturenames", ()):
        return "duckdb"
    return None


def pytest_collection_modifyitems(config: pytest.Config, items: list[pytest.Item]) -> None:
    enabled_engines = {engine.strip() for engine in config.getoption("athena_engines").split(",") if engine.strip()}
    unknown_engines = enabled_engines - set(ATHENA_ENGINES)
    if unknown_engines:
        raise pytest.UsageError(f"Unknown Athena engines {sorted(unknown_engines)}, choose from {ATHENA_ENGINES}")
    selected, deselected = [], []
    for item in items:
        engine = _athena_engine(item)
        if engine is not None and engine not in enabled_engines:
            deselected.append(item)
            continue
        skip_marker = item.get_closest_marker("skip_on_duckdb")
        if engine == "duckdb" and skip_marker is not None:
            reason = skip_marker.kwargs.get("reason") or (skip_marker.args[0] if skip_marker.args else "")
            item.add_marker(pytest.mark.skip(reason=f"Not supported on Athena DuckDB: {reason}"))
        selected.append(item)
    if deselected:
        config.hook.pytest_deselected(items=deselected)
        items[:] = selected


@pytest.fixture(scope="session")
def cloudformation_outputs():
    return extract_cloudformation_outputs()


@pytest.fixture(scope="session")
def region(cloudformation_outputs):
    return cloudformation_outputs["Region"]


@pytest.fixture(scope="session")
def bucket(cloudformation_outputs):
    return cloudformation_outputs["BucketName"]


@pytest.fixture(scope="session")
def bucket_access_point(cloudformation_outputs):
    return cloudformation_outputs["BucketAccessPointArn"]


@pytest.fixture(scope="session")
def glue_database(cloudformation_outputs):
    return cloudformation_outputs["GlueDatabaseName"]


@pytest.fixture(scope="session")
def kms_key(cloudformation_outputs):
    return cloudformation_outputs["KmsKeyArn"]


@pytest.fixture(scope="session")
def kms_key_id(kms_key):
    return kms_key.split("/", 1)[1]


@pytest.fixture(scope="session")
def loggroup(cloudformation_outputs):
    loggroup_name = cloudformation_outputs["LogGroupName"]
    logstream_name = cloudformation_outputs["LogStream"]
    client = boto3.client("logs")
    response = client.describe_log_streams(logGroupName=loggroup_name, logStreamNamePrefix=logstream_name)
    token = response["logStreams"][0].get("uploadSequenceToken")
    events = []
    for i in range(5):
        events.append({"timestamp": int(1000 * datetime.now().timestamp()), "message": str(i)})
    args = {"logGroupName": loggroup_name, "logStreamName": logstream_name, "logEvents": events}
    if token:
        args["sequenceToken"] = token
    try:
        client.put_log_events(**args)
    except client.exceptions.DataAlreadyAcceptedException:
        pass  # Concurrency
    while True:
        results = wr.cloudwatch.run_query(log_group_names=[loggroup_name], query="fields @timestamp | limit 5")
        if len(results) >= 5:
            break
    yield loggroup_name


@pytest.fixture(scope="session")
def v3_workgroup(bucket):
    """Athena engine version 3 workgroup with results in S3 and client-side settings allowed."""
    return create_workgroup(
        wkg_name="aws_sdk_pandas_v3",
        config={
            "ResultConfiguration": {"OutputLocation": f"s3://{bucket}/athena_workgroup_v3/"},
            "EnforceWorkGroupConfiguration": False,
            "PublishCloudWatchMetricsEnabled": True,
            "RequesterPaysEnabled": False,
            "EngineVersion": ATHENA_ENGINE_V3,
        },
    )


@pytest.fixture(scope="session")
def duckdb_managed_workgroup():
    """Athena DuckDB workgroup with managed query results and client-side settings allowed."""
    return create_workgroup(
        wkg_name="aws_sdk_pandas_duckdb",
        config={
            "ManagedQueryResultsConfiguration": {"Enabled": True},
            "EnforceWorkGroupConfiguration": False,
            "PublishCloudWatchMetricsEnabled": True,
            "RequesterPaysEnabled": False,
            "EngineVersion": ATHENA_ENGINE_DUCKDB,
        },
    )


@pytest.fixture(scope="session", params=ATHENA_ENGINES)
def athena_workgroup(request: pytest.FixtureRequest) -> str:
    """The default workgroup for Athena tests, once per engine in its default configuration.

    ``v3``: Athena engine version 3 with results in S3. ``duckdb``: Athena DuckDB with managed query results.
    """
    workgroup_fixture = {"v3": "v3_workgroup", "duckdb": "duckdb_managed_workgroup"}[request.param]
    return str(request.getfixturevalue(workgroup_fixture))


@pytest.fixture
def athena_engine(request: pytest.FixtureRequest, athena_workgroup: str) -> str:
    """The engine (``v3`` or ``duckdb``) of the ``athena_workgroup`` variant the test runs with."""
    return str(request.node.callspec.params["athena_workgroup"])


@pytest.fixture(scope="session")
def duckdb_s3_workgroup(bucket):
    """Athena DuckDB workgroup with results in S3 and client-side settings allowed."""
    return create_workgroup(
        wkg_name="aws_sdk_pandas_duckdb_s3",
        config={
            "ResultConfiguration": {"OutputLocation": f"s3://{bucket}/athena_workgroup_duckdb_s3/"},
            "EnforceWorkGroupConfiguration": False,
            "PublishCloudWatchMetricsEnabled": True,
            "RequesterPaysEnabled": False,
            "EngineVersion": ATHENA_ENGINE_DUCKDB,
        },
    )


@pytest.fixture(scope="session")
def workgroup0(bucket):
    return create_workgroup(
        wkg_name="aws_sdk_pandas_0",
        config={
            "ResultConfiguration": {"OutputLocation": f"s3://{bucket}/athena_workgroup0/"},
            "EnforceWorkGroupConfiguration": True,
            "PublishCloudWatchMetricsEnabled": True,
            "BytesScannedCutoffPerQuery": 100_000_000,
            "RequesterPaysEnabled": False,
            "EngineVersion": ATHENA_ENGINE_V3,
        },
    )


@pytest.fixture(scope="session")
def workgroup1(bucket):
    return create_workgroup(
        wkg_name="aws_sdk_pandas_1",
        config={
            "ResultConfiguration": {
                "OutputLocation": f"s3://{bucket}/athena_workgroup1/",
                "EncryptionConfiguration": {"EncryptionOption": "SSE_S3"},
            },
            "EnforceWorkGroupConfiguration": True,
            "PublishCloudWatchMetricsEnabled": True,
            "BytesScannedCutoffPerQuery": 100_000_000,
            "RequesterPaysEnabled": False,
            "EngineVersion": ATHENA_ENGINE_V3,
        },
    )


@pytest.fixture(scope="session")
def workgroup2(bucket, kms_key):
    return create_workgroup(
        wkg_name="aws_sdk_pandas_2",
        config={
            "ResultConfiguration": {
                "OutputLocation": f"s3://{bucket}/athena_workgroup2/",
                "EncryptionConfiguration": {"EncryptionOption": "SSE_KMS", "KmsKey": kms_key},
            },
            "EnforceWorkGroupConfiguration": False,
            "PublishCloudWatchMetricsEnabled": True,
            "BytesScannedCutoffPerQuery": 100_000_000,
            "RequesterPaysEnabled": False,
            "EngineVersion": ATHENA_ENGINE_V3,
        },
    )


@pytest.fixture(scope="session")
def workgroup3(bucket, kms_key):
    return create_workgroup(
        wkg_name="aws_sdk_pandas_3",
        config={
            "ResultConfiguration": {
                "OutputLocation": f"s3://{bucket}/athena_workgroup3/",
                "EncryptionConfiguration": {"EncryptionOption": "SSE_KMS", "KmsKey": kms_key},
            },
            "EnforceWorkGroupConfiguration": True,
            "PublishCloudWatchMetricsEnabled": True,
            "BytesScannedCutoffPerQuery": 100_000_000,
            "RequesterPaysEnabled": False,
            "EngineVersion": ATHENA_ENGINE_V3,
        },
    )


@pytest.fixture(scope="session")
def workgroup_managed():
    return create_workgroup(
        wkg_name="aws_sdk_pandas_managed",
        config={
            "ManagedQueryResultsConfiguration": {"Enabled": True},
            "EnforceWorkGroupConfiguration": True,
            "PublishCloudWatchMetricsEnabled": True,
            "RequesterPaysEnabled": False,
            "EngineVersion": ATHENA_ENGINE_V3,
        },
    )


@pytest.fixture(scope="session")
def databases_parameters(cloudformation_outputs, db_password):
    parameters = dict(
        postgresql={},
        mysql={},
        redshift={},
        sqlserver={},
        mysql_serverless={},
        oracle={},
        redshift_serverless={},
        postgresql_serverless={},
    )
    parameters["postgresql"]["host"] = cloudformation_outputs.get("PostgresqlAddress")
    parameters["postgresql"]["port"] = cloudformation_outputs.get("PostgresqlPort")
    parameters["postgresql"]["schema"] = cloudformation_outputs.get("PostgresqlSchema")
    parameters["postgresql"]["database"] = cloudformation_outputs.get("PostgresqlDatabase")
    parameters["mysql"]["host"] = cloudformation_outputs.get("MysqlAddress")
    parameters["mysql"]["port"] = cloudformation_outputs.get("MysqlPort")
    parameters["mysql"]["schema"] = cloudformation_outputs.get("MysqlDatabase")
    parameters["mysql"]["database"] = cloudformation_outputs.get("MysqlSchema")
    parameters["redshift"]["secret_arn"] = cloudformation_outputs.get("RedshiftSecretArn")
    parameters["redshift"]["host"] = cloudformation_outputs.get("RedshiftAddress")
    parameters["redshift"]["port"] = cloudformation_outputs.get("RedshiftPort")
    parameters["redshift"]["identifier"] = cloudformation_outputs.get("RedshiftIdentifier")
    parameters["redshift"]["schema"] = cloudformation_outputs.get("RedshiftSchema")
    parameters["redshift"]["database"] = cloudformation_outputs.get("RedshiftDatabase")
    parameters["redshift"]["role"] = cloudformation_outputs.get("RedshiftRole")
    parameters["password"] = db_password
    parameters["user"] = "test"
    parameters["sqlserver"]["host"] = cloudformation_outputs.get("SqlServerAddress")
    parameters["sqlserver"]["port"] = cloudformation_outputs.get("SqlServerPort")
    parameters["sqlserver"]["schema"] = cloudformation_outputs.get("SqlServerSchema")
    parameters["sqlserver"]["database"] = cloudformation_outputs.get("SqlServerDatabase")
    parameters["mysql_serverless"]["secret_arn"] = cloudformation_outputs.get("MysqlServerlessSecretArn")
    parameters["mysql_serverless"]["schema"] = cloudformation_outputs.get("MysqlServerlessSchema")
    parameters["mysql_serverless"]["database"] = cloudformation_outputs.get("MysqlServerlessDatabase")
    parameters["mysql_serverless"]["arn"] = cloudformation_outputs.get("MysqlServerlessClusterArn")
    parameters["postgresql_serverless"]["secret_arn"] = cloudformation_outputs.get("PostgresqlServerlessSecretArn")
    parameters["postgresql_serverless"]["schema"] = cloudformation_outputs.get("PostgresqlServerlessSchema")
    parameters["postgresql_serverless"]["database"] = cloudformation_outputs.get("PostgresqlServerlessDatabase")
    parameters["postgresql_serverless"]["arn"] = cloudformation_outputs.get("PostgresqlServerlessClusterArn")
    parameters["oracle"]["host"] = cloudformation_outputs.get("OracleAddress")
    parameters["oracle"]["port"] = cloudformation_outputs.get("OraclePort")
    parameters["oracle"]["schema"] = cloudformation_outputs.get("OracleSchema")
    parameters["oracle"]["database"] = cloudformation_outputs.get("OracleDatabase")
    parameters["redshift_serverless"]["secret_arn"] = cloudformation_outputs.get("RedshiftServerlessSecretArn")
    parameters["redshift_serverless"]["workgroup"] = cloudformation_outputs.get("RedshiftServerlessWorkgroup")
    parameters["redshift_serverless"]["database"] = cloudformation_outputs.get("RedshiftServerlessDatabase")
    return parameters


@pytest.fixture(scope="session")
def redshift_external_schema(cloudformation_outputs, databases_parameters, glue_database):
    region = cloudformation_outputs.get("Region")
    sql = f"""
    CREATE EXTERNAL SCHEMA IF NOT EXISTS aws_sdk_pandas_external FROM data catalog
    DATABASE '{glue_database}'
    IAM_ROLE '{databases_parameters["redshift"]["role"]}'
    REGION '{region}';
    """
    with wr.redshift.connect(connection="aws-sdk-pandas-redshift") as con:
        with con.cursor() as cursor:
            cursor.execute(sql)
            con.commit()
    return "aws_sdk_pandas_external"


@pytest.fixture(scope="session")
def account_id():
    return boto3.client("sts").get_caller_identity().get("Account")


@pytest.fixture(scope="session")
def db_password():
    return boto3.client("secretsmanager").get_secret_value(SecretId="aws-sdk-pandas/db_password")["SecretString"]


@pytest.fixture(scope="function")
def dynamodb_table(params) -> str:
    name = f"tbl_{get_time_str_with_random_suffix()}"
    print(f"Table name: {name}")

    params.update({"TableName": name, "BillingMode": "PAY_PER_REQUEST"})
    dynamodb_client = boto3.client("dynamodb")
    dynamodb_client.create_table(**params)

    dynamodb_client.get_waiter("table_exists").wait(TableName=name)

    yield name

    dynamodb_client.delete_table(TableName=name)
    dynamodb_client.get_waiter("table_not_exists").wait(TableName=name)
    print(f"Table {name} deleted.")


@pytest.fixture(scope="function")
def glue_ctas_database():
    name = f"db_{get_time_str_with_random_suffix()}"
    print(f"Database name: {name}")
    wr.catalog.create_database(name=name)
    yield name
    wr.catalog.delete_database(name=name)
    print(f"Database {name} deleted.")


@pytest.fixture(scope="function")
def glue_table(glue_database: str) -> str:
    name = f"tbl_{get_time_str_with_random_suffix()}"
    print(f"Table name: {name}")
    wr.catalog.delete_table_if_exists(database=glue_database, table=name)
    yield name
    wr.catalog.delete_table_if_exists(database=glue_database, table=name)
    print(f"Table {glue_database}.{name} deleted.")


@pytest.fixture(scope="function")
def glue_table_with_hyphenated_name(glue_database: str) -> str:
    name = f"tbl-{get_time_str_with_random_suffix()}"
    print(f"Table name: {name}")
    wr.catalog.delete_table_if_exists(database=glue_database, table=name)
    yield name
    wr.catalog.delete_table_if_exists(database=glue_database, table=name)
    print(f"Table {glue_database}.{name} deleted.")


@pytest.fixture(scope="function")
def glue_table2(glue_database) -> str:
    name = f"tbl_{get_time_str_with_random_suffix()}"
    print(f"Table name: {name}")
    wr.catalog.delete_table_if_exists(database=glue_database, table=name)
    yield name
    wr.catalog.delete_table_if_exists(database=glue_database, table=name)


@pytest.fixture(scope="function")
def quicksight_datasource() -> str:
    name = f"test{str(uuid.uuid4())[:8]}"
    print(f"Quicksight Data Source: {name}")
    yield name
    wr.quicksight.delete_all_data_sources(regex_filter=name)
    print(f"Quicksight Data Source: {name} deleted")


@pytest.fixture(scope="function")
def quicksight_dataset() -> str:
    name = f"test{str(uuid.uuid4())[:8]}"
    print(f"Quicksight Dataset: {name}")
    yield name
    # Tests create datasets named after the fixture (e.g. f"{name}-sql"), and the filter is anchored,
    # so match the suffixes too: otherwise a failing test leaves its datasets behind.
    wr.quicksight.delete_all_datasets(regex_filter=f"{name}(-.*)?")
    print(f"Quicksight Dataset: {name} deleted")


@pytest.fixture(scope="function")
def path(bucket):
    yield from path_generator(bucket)


@pytest.fixture(scope="function")
def path2(bucket):
    yield from path_generator(bucket)


@pytest.fixture(scope="function")
def path3(bucket):
    yield from path_generator(bucket)


@pytest.fixture(scope="function")
def access_point_path_path(bucket_access_point):
    yield from path_generator(bucket_access_point)


@pytest.fixture(scope="function")
def redshift_table():
    name = f"tbl_{get_time_str_with_random_suffix()}"
    print(f"Table name: {name}")
    yield name
    with wr.redshift.connect("aws-sdk-pandas-redshift") as con:
        with con.cursor() as cursor:
            cursor.execute(f"DROP TABLE IF EXISTS public.{name}")
        con.commit()


@pytest.fixture(scope="function")
def redshift_table_with_hyphenated_name():
    name = f"tbl-{get_time_str_with_random_suffix()}"
    print(f"Table name: {name}")
    yield name
    with wr.redshift.connect("aws-sdk-pandas-redshift") as con:
        with con.cursor() as cursor:
            cursor.execute(f'DROP TABLE IF EXISTS public."{name}"')
        con.commit()


@pytest.fixture(scope="function")
def postgresql_table():
    name = f"tbl_{get_time_str_with_random_suffix()}"
    print(f"Table name: {name}")
    yield name
    with wr.postgresql.connect("aws-sdk-pandas-postgresql") as con:
        with con.cursor() as cursor:
            cursor.execute(f"DROP TABLE IF EXISTS public.{name}")
        con.commit()


@pytest.fixture(scope="function")
def mysql_table():
    name = f"tbl_{get_time_str_with_random_suffix()}"
    print(f"Table name: {name}")
    yield name
    con = wr.mysql.connect("aws-sdk-pandas-mysql")
    with con.cursor() as cursor:
        cursor.execute(f"DROP TABLE IF EXISTS test.{name}")
    con.commit()
    con.close()


@pytest.fixture(scope="function")
def sqlserver_table():
    name = f"tbl_{get_time_str_with_random_suffix()}"
    print(f"Table name: {name}")
    yield name
    con = wr.sqlserver.connect("aws-sdk-pandas-sqlserver")
    with con.cursor() as cursor:
        cursor.execute(f"IF OBJECT_ID(N'dbo.{name}', N'U') IS NOT NULL DROP TABLE dbo.{name}")
    con.commit()
    con.close()


@pytest.fixture(scope="function")
def oracle_table() -> str:
    name = f"tbl_{get_time_str_with_random_suffix()}"
    print(f"Table name: {name}")
    yield name
    with wr.oracle.connect("aws-sdk-pandas-oracle") as con:
        sql = f"""
BEGIN
    EXECUTE IMMEDIATE 'DROP TABLE "TEST"."{name}"';
EXCEPTION
    WHEN OTHERS THEN
        IF SQLCODE != -942 THEN
            RAISE;
        END IF;
END;
        """
        with con.cursor() as cursor:
            cursor.execute(sql)
        con.commit()


@pytest.fixture(scope="session")
def s3_table_bucket():
    suffix = uuid.uuid4().hex[:8]
    bucket_name = f"test-s3tables-{suffix}"
    print(f"S3 Table bucket: {bucket_name}")
    bucket_arn = wr.s3.create_table_bucket(name=bucket_name)
    yield bucket_arn
    try:
        wr.s3.delete_table_bucket(table_bucket_arn=bucket_arn)
    except botocore.exceptions.ClientError:
        pass


@pytest.fixture(scope="function")
def s3_table_namespace(s3_table_bucket):
    namespace = f"ns_{uuid.uuid4().hex[:8]}"
    print(f"S3 Tables namespace: {namespace}")
    wr.s3.create_namespace(table_bucket_arn=s3_table_bucket, namespace=namespace)
    yield s3_table_bucket, namespace
    try:
        # Clean up tables in the namespace
        s3tables_client = boto3.client("s3tables")
        resp = s3tables_client.list_tables(tableBucketARN=s3_table_bucket, namespace=namespace)
        for table in resp.get("tables", []):
            try:
                wr.s3.delete_table(table_bucket_arn=s3_table_bucket, namespace=namespace, table_name=table["name"])
            except botocore.exceptions.ClientError:
                pass
    except botocore.exceptions.ClientError:
        pass
    try:
        wr.s3.delete_namespace(table_bucket_arn=s3_table_bucket, namespace=namespace)
    except botocore.exceptions.ClientError:
        pass


@pytest.fixture(scope="session")
def vector_bucket():
    suffix = uuid.uuid4().hex[:8]
    bucket_name = f"test-s3vectors-{suffix}"
    print(f"S3 Vector bucket: {bucket_name}")
    wr.s3.create_vector_bucket(name=bucket_name)
    yield bucket_name
    try:
        wr.s3.delete_vector_bucket(name=bucket_name)
    except botocore.exceptions.ClientError:
        pass


@pytest.fixture(scope="function")
def vector_index(vector_bucket):
    index_name = f"idx-{uuid.uuid4().hex[:8]}"
    print(f"S3 Vector index: {index_name}")
    wr.s3.create_vector_index(
        vector_bucket=vector_bucket,
        name=index_name,
        dimension=4,
        distance_metric="cosine",
    )
    yield vector_bucket, index_name
    try:
        wr.s3.delete_vector_index(name=index_name, vector_bucket=vector_bucket)
    except botocore.exceptions.ClientError:
        pass


@pytest.fixture(scope="function")
def timestream_database():
    name = f"tbl_{get_time_str_with_random_suffix()}"
    print(f"Timestream name: {name}")
    wr.timestream.create_database(name)
    yield name
    try:
        wr.timestream.delete_database(name)
    except botocore.exceptions.ClientError as err:
        if err.response["Error"]["Code"] == "ResourceNotFound":
            pass


@pytest.fixture(scope="function")
def timestream_database_and_table():
    name = f"tbl_{get_time_str_with_random_suffix()}"
    print(f"Timestream name: {name}")
    wr.timestream.create_database(name)
    wr.timestream.create_table(name, name, 1, 1)
    yield name
    try:
        wr.timestream.delete_table(name, name)
    except botocore.exceptions.ClientError as err:
        if err.response["Error"]["Code"] == "ResourceNotFound":
            pass
    try:
        wr.timestream.delete_database(name)
    except botocore.exceptions.ClientError as err:
        if err.response["Error"]["Code"] == "ResourceNotFound":
            pass


@pytest.fixture(scope="function")
def compare_filename_prefix():
    def assert_filename_prefix(filename, filename_prefix, test_prefix):
        if filename_prefix:
            assert filename.startswith(test_prefix)
        else:
            assert not filename.startswith(test_prefix)

    return assert_filename_prefix


@pytest.fixture(scope="function")
def random_glue_database():
    database_name = get_time_str_with_random_suffix()
    yield database_name
    wr.catalog.delete_database(database_name)


@pytest.fixture(scope="function")
def redshift_con():
    with wr.redshift.connect("aws-sdk-pandas-redshift") as con:
        yield con


@pytest.fixture(scope="function")
def glue_ruleset() -> str:
    name = f"ruleset_{get_time_str_with_random_suffix()}"
    print(f"Ruleset name: {name}")
    yield name


@pytest.fixture(scope="function")
def emr_security_configuration():
    name = f"emr_{get_time_str_with_random_suffix()}"
    print(f"EMR Security Configuration: {name}")
    security_configuration = {
        "EncryptionConfiguration": {"EnableInTransitEncryption": False, "EnableAtRestEncryption": False},
        "InstanceMetadataServiceConfiguration": {
            "MinimumInstanceMetadataServiceVersion": 2,
            "HttpPutResponseHopLimit": 1,
        },
    }
    boto3.client("emr").create_security_configuration(
        Name=name, SecurityConfiguration=json.dumps(security_configuration)
    )
    yield name
    boto3.client("emr").delete_security_configuration(Name=name)
    print(f"Security Configuration: {name} deleted.")


@pytest.fixture(scope="session")
def emr_serverless_execution_role_arn(cloudformation_outputs):
    return cloudformation_outputs["EMRServerlessExecutionRoleArn"]


@pytest.fixture(scope="session")
def glue_data_quality_role(cloudformation_outputs):
    return cloudformation_outputs["GlueDataQualityRole"]


@pytest.fixture(scope="session")
def cleanrooms_membership_id(cloudformation_outputs):
    return cloudformation_outputs["CleanRoomsMembershipId"]


@pytest.fixture(scope="session")
def cleanrooms_analysis_template_arn(cloudformation_outputs):
    return cloudformation_outputs["CleanRoomsAnalysisTemplateArn"]


@pytest.fixture(scope="session")
def cleanrooms_glue_database_name(cloudformation_outputs):
    return cloudformation_outputs["CleanRoomsGlueDatabaseName"]


@pytest.fixture(scope="function")
def local_filename() -> Iterator[str]:
    filename = os.path.join(".", f"{get_time_str_with_random_suffix()}.data")

    yield filename

    try:
        os.remove(filename)
    except OSError:
        pass


@pytest.fixture(scope="function", name="wr")
def awswrangler_import() -> Iterator[ModuleType]:
    import awswrangler

    awswrangler.config.reset()

    yield reload(awswrangler)

    # Reset for future tests
    awswrangler.config.reset()


@pytest.fixture(scope="function")
def data_gen_bucket() -> str | None:
    try:
        ssm_parameter = boto3.client("ssm").get_parameter(Name="/SDKPandas/GlueRay/DataGenBucketName")
    except botocore.exceptions.ClientError:
        return None
    return ssm_parameter["Parameter"]["Value"]  # type: ignore


@pytest.fixture(scope="function")
def client_encryption_materials(
    kms_key_id, columns
) -> tuple[pe.CryptoFactory, pe.KmsConnectionConfig, pe.EncryptionConfiguration]:
    class AwsKmsClientException(Exception):
        pass

    class AwsKmsClient(pe.KmsClient):
        def __init__(self, kms_connection_config):
            pe.KmsClient.__init__(self)
            self.kms_client = boto3.client(
                "kms",
                region_name=kms_connection_config.custom_kms_conf["aws_region_name"],
            )

        def wrap_key(self, key_bytes: bytes, master_key_identifier: str) -> bytes:
            try:
                response = self.kms_client.encrypt(KeyId=master_key_identifier, Plaintext=key_bytes)
                cipher_text_blob = response["CiphertextBlob"]
                return base64.b64encode(cipher_text_blob)
            except Exception as e:
                raise AwsKmsClientException(f"Failed to wrap key with master key {master_key_identifier}. Error: {e}")

        def unwrap_key(self, wrapped_key: str, master_key_identifier: str) -> str:
            try:
                wrapped_key = base64.b64decode(wrapped_key)
                response = self.kms_client.decrypt(
                    CiphertextBlob=wrapped_key,
                    KeyId=master_key_identifier,
                )
                return response["Plaintext"]
            except Exception as e:
                raise AwsKmsClientException(f"Failed to unwrap key with master key {master_key_identifier}. Error: {e}")

    kms_connection_config = pe.KmsConnectionConfig(
        custom_kms_conf={"aws_region_name": os.environ["AWS_DEFAULT_REGION"]}
    )

    def kms_factory(kms_connection_configuration):
        return AwsKmsClient(kms_connection_configuration)

    crypto_factory = pe.CryptoFactory(kms_factory)
    encryption_config = pe.EncryptionConfiguration(
        plaintext_footer=True,
        footer_key=kms_key_id,
        column_keys={
            kms_key_id: columns,
        },
    )
    return crypto_factory, kms_connection_config, encryption_config
