#!/usr/bin/env bash
set -ex

cp ../../pyproject.toml .
cp ../../uv.lock .

export DOCKER_BUILDKIT=1

PYTHON_VERSION=${1:-ALL}

# Python 3.11
if [[ $PYTHON_VERSION == "ALL" || $PYTHON_VERSION == "3.11" ]]
then
  docker build \
    --pull \
    --tag awswrangler-build-py311 \
    --build-arg base_image=public.ecr.aws/lambda/python:3.11 \
    .
fi

# Python 3.12
if [[ $PYTHON_VERSION == "ALL" || $PYTHON_VERSION == "3.12" ]]
then
  docker build \
    --pull \
    --tag awswrangler-build-py312 \
    --build-arg base_image=public.ecr.aws/lambda/python:3.12 \
    --file Dockerfile.al2023 \
    .
fi

# Python 3.13
if [[ $PYTHON_VERSION == "ALL" || $PYTHON_VERSION == "3.13" ]]
then
  docker build \
    --pull \
    --tag awswrangler-build-py313 \
    --build-arg base_image=public.ecr.aws/lambda/python:3.13 \
    --file Dockerfile.al2023 \
    .
fi

# Python 3.14
if [[ $PYTHON_VERSION == "ALL" || $PYTHON_VERSION == "3.14" ]]
then
  docker build \
    --pull \
    --tag awswrangler-build-py314 \
    --build-arg base_image=public.ecr.aws/lambda/python:3.14 \
    --file Dockerfile.al2023 \
    .
fi

# Python 3.15
if [[ $PYTHON_VERSION == "ALL" || $PYTHON_VERSION == "3.15" ]]
then
  docker build \
    --pull \
    --tag awswrangler-build-py315 \
    --build-arg base_image=public.ecr.aws/lambda/python:3.15 \
    --file Dockerfile.al2023 \
    .
fi

rm -rf pyproject.toml uv.lock
