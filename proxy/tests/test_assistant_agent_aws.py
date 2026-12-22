# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Scoped agent credentials: the agent path uses a
role-scoped ``ClientFactory`` when ``BEDROCK_AGENT_ROLE_ARN`` is set, and the
library's default factory otherwise. Assuming the role and refreshing its
credentials are ``ClientFactory.from_role``'s job and are tested with it
(``tests/clients/test_client_factory.py``); here the factory is mocked, so there
are no AWS calls."""

from types import SimpleNamespace
from unittest.mock import patch

import pytest
from nx_neptune.clients.client_factory import ClientFactory

from nx_neptune_proxy.assistant.aws import credentials as aws_credentials

AWS = "nx_neptune_proxy.assistant.aws.credentials"
ROLE = "arn:aws:iam::1:role/ro"


@pytest.fixture(autouse=True)
def _clear_cache():
    aws_credentials.reset_agent_credentials_cache()
    yield
    aws_credentials.reset_agent_credentials_cache()


def _settings(role_arn="", region="us-east-1"):
    return SimpleNamespace(bedrock_agent_role_arn=role_arn, region=region)


# --- fallback (no role configured) ---------------------------------------


@patch(f"{AWS}.get_settings")
def test_no_role_uses_the_default_factory_and_no_session(mock_settings):
    mock_settings.return_value = _settings(role_arn="")

    assert aws_credentials.agent_client_factory() is ClientFactory()
    assert aws_credentials.agent_boto_session() is None


@patch.object(ClientFactory, "athena")
@patch(f"{AWS}.get_settings")
def test_no_role_clients_come_from_the_default_factory(mock_settings, mock_athena):
    mock_settings.return_value = _settings(role_arn="")
    assert aws_credentials.agent_athena_client() is mock_athena.return_value


# --- role configured ------------------------------------------------------


@patch(f"{AWS}.ClientFactory")
@patch(f"{AWS}.get_settings")
def test_role_builds_a_role_scoped_factory(mock_settings, mock_cf):
    mock_settings.return_value = _settings(role_arn=ROLE, region="us-east-1")

    factory = aws_credentials.agent_client_factory()

    assert factory is mock_cf.from_role.return_value
    mock_cf.from_role.assert_called_once_with(
        ROLE, region="us-east-1", session_name="nx-neptune-assistant"
    )


@patch(f"{AWS}.ClientFactory")
@patch(f"{AWS}.get_settings")
def test_empty_region_is_passed_as_none(mock_settings, mock_cf):
    mock_settings.return_value = _settings(role_arn=ROLE, region="")
    aws_credentials.agent_client_factory()
    assert mock_cf.from_role.call_args.kwargs["region"] is None


@patch(f"{AWS}.ClientFactory")
@patch(f"{AWS}.get_settings")
def test_role_factory_is_built_once_and_reused(mock_settings, mock_cf):
    mock_settings.return_value = _settings(role_arn=ROLE)

    aws_credentials.agent_athena_client()
    aws_credentials.agent_s3_client()
    aws_credentials.agent_neptune_client()
    aws_credentials.agent_boto_session()

    mock_cf.from_role.assert_called_once()


@patch(f"{AWS}.ClientFactory")
@patch(f"{AWS}.get_settings")
def test_role_clients_and_session_come_from_the_role_factory(mock_settings, mock_cf):
    mock_settings.return_value = _settings(role_arn=ROLE)
    factory = mock_cf.from_role.return_value

    assert aws_credentials.agent_athena_client() is factory.athena.return_value
    assert aws_credentials.agent_s3_client() is factory.s3.return_value
    assert aws_credentials.agent_neptune_client() is factory.neptune.return_value
    assert aws_credentials.agent_boto_session() is factory.session
    # Nothing went through the shared default factory (the proxy's own role).
    mock_cf.assert_not_called()


@patch(f"{AWS}.ClientFactory")
@patch(f"{AWS}.get_settings")
def test_a_changed_role_arn_builds_a_new_factory(mock_settings, mock_cf):
    mock_settings.return_value = _settings(role_arn=ROLE)
    aws_credentials.agent_client_factory()
    mock_settings.return_value = _settings(role_arn="arn:aws:iam::1:role/other")
    aws_credentials.agent_client_factory()

    assert mock_cf.from_role.call_count == 2


@patch(f"{AWS}.ClientFactory")
@patch(f"{AWS}.get_settings")
def test_reset_drops_the_role_factory(mock_settings, mock_cf):
    mock_settings.return_value = _settings(role_arn=ROLE)
    aws_credentials.agent_client_factory()
    aws_credentials.reset_agent_credentials_cache()
    aws_credentials.agent_client_factory()

    assert mock_cf.from_role.call_count == 2
