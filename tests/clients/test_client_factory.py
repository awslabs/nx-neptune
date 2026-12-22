"""ClientFactory: the session parameter and ``from_role``. No real AWS calls:
clients are built offline and STS is a fake."""

from datetime import datetime, timedelta, timezone
from unittest.mock import MagicMock, patch

import boto3
import pytest
from botocore.exceptions import NoCredentialsError
from botocore.session import Session as BotocoreSession

from nx_neptune.clients.client_factory import ClientFactory
from nx_neptune.clients.neptune_constants import APP_ID_NX

ROLE_ARN = "arn:aws:iam::123456789012:role/read-only"


@pytest.fixture
def ambient_credentials(monkeypatch):
    """Static ambient credentials, so assuming a role has a source to use."""
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "AKIAAMBIENT")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "ambient-secret")
    monkeypatch.delenv("AWS_SESSION_TOKEN", raising=False)


def _session(region="us-west-2"):
    return boto3.Session(
        aws_access_key_id="AKIASESSION",
        aws_secret_access_key="session-secret",
        region_name=region,
    )


def _fake_sts(expiry):
    sts = MagicMock()
    sts.assume_role.return_value = {
        "Credentials": {
            "AccessKeyId": "AKIAROLE",
            "SecretAccessKey": "role-secret",
            "SessionToken": "role-token",
            "Expiration": expiry,
        },
        "AssumedRoleUser": {"AssumedRoleId": "AROA:s", "Arn": ROLE_ARN},
    }
    return sts


# --- singleton isolation --------------------------------------------------


def test_default_factory_is_a_shared_singleton_without_a_session():
    assert ClientFactory() is ClientFactory()
    assert ClientFactory().session is None


def test_a_session_never_returns_the_shared_default():
    # With region/timeout/attempts all unset, a session alone must still create
    # a new instance; otherwise the session would be silently ignored.
    session = _session()
    factory = ClientFactory(session=session)

    assert factory is not ClientFactory()
    assert factory.session is session
    assert ClientFactory().session is None


def test_each_session_gets_its_own_client_cache(monkeypatch):
    # The default factory reads its region from the environment; CI sets none.
    monkeypatch.setenv("AWS_DEFAULT_REGION", "us-west-2")
    first = ClientFactory(session=_session())
    second = ClientFactory(session=_session())

    assert first.athena() is first.athena()  # cached within a factory
    assert first.athena() is not second.athena()  # never shared across factories
    assert first.athena() is not ClientFactory().athena()


# --- clients come from the session ---------------------------------------


def test_clients_use_the_session_and_keep_the_usual_config():
    factory = ClientFactory(session=_session(region="eu-west-1"))

    assert factory.athena().meta.region_name == "eu-west-1"
    assert factory.s3().meta.region_name == "eu-west-1"
    # The Neptune client still gets the library's user agent and retry settings.
    neptune = factory.neptune()
    assert neptune.meta.region_name == "eu-west-1"
    assert neptune.meta.config.user_agent_appid == APP_ID_NX


def test_explicit_region_overrides_the_sessions():
    factory = ClientFactory(region="us-east-2", session=_session(region="eu-west-1"))
    assert factory.athena().meta.region_name == "us-east-2"


# --- from_role ------------------------------------------------------------


def test_from_role_is_a_separate_instance_that_leaves_the_default_alone(
    ambient_credentials,
):
    factory = ClientFactory.from_role(ROLE_ARN, region="us-east-1")

    assert factory is not ClientFactory()
    assert factory.session is not None
    assert ClientFactory().session is None


def test_from_role_assumes_the_role_with_ambient_credentials(ambient_credentials):
    sts = _fake_sts(datetime.now(timezone.utc) + timedelta(hours=1))
    with patch.object(BotocoreSession, "create_client", return_value=sts) as create:
        factory = ClientFactory.from_role(
            ROLE_ARN, region="us-east-1", session_name="reader", duration_seconds=900
        )
        # Nothing is assumed until a credential is needed.
        sts.assume_role.assert_not_called()
        frozen = factory.session.get_credentials().get_frozen_credentials()

    assert (frozen.access_key, frozen.secret_key, frozen.token) == (
        "AKIAROLE",
        "role-secret",
        "role-token",
    )
    sts.assume_role.assert_called_once()
    kwargs = sts.assume_role.call_args.kwargs
    assert kwargs["RoleArn"] == ROLE_ARN
    assert kwargs["RoleSessionName"] == "reader"
    assert kwargs["DurationSeconds"] == 900
    # The STS call itself was made with the ambient credentials.
    assert create.call_args.kwargs["aws_access_key_id"] == "AKIAAMBIENT"


def test_from_role_credentials_are_reused_until_near_expiry(ambient_credentials):
    sts = _fake_sts(datetime.now(timezone.utc) + timedelta(hours=1))
    with patch.object(BotocoreSession, "create_client", return_value=sts):
        credentials = ClientFactory.from_role(ROLE_ARN).session.get_credentials()
        credentials.get_frozen_credentials()
        credentials.get_frozen_credentials()

    sts.assume_role.assert_called_once()


def test_from_role_credentials_refresh_when_about_to_expire(ambient_credentials):
    # Inside botocore's refresh window, so each use must fetch fresh credentials.
    sts = _fake_sts(datetime.now(timezone.utc) + timedelta(minutes=1))
    with patch.object(BotocoreSession, "create_client", return_value=sts):
        credentials = ClientFactory.from_role(ROLE_ARN).session.get_credentials()
        credentials.get_frozen_credentials()
        credentials.get_frozen_credentials()

    assert sts.assume_role.call_count == 2


def test_from_role_without_ambient_credentials_raises(monkeypatch, tmp_path):
    for name in ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("AWS_SHARED_CREDENTIALS_FILE", str(tmp_path / "none"))
    monkeypatch.setenv("AWS_CONFIG_FILE", str(tmp_path / "none"))
    monkeypatch.setenv("AWS_EC2_METADATA_DISABLED", "true")

    with pytest.raises(NoCredentialsError):
        ClientFactory.from_role(ROLE_ARN)
