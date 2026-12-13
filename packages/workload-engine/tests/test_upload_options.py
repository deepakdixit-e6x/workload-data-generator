"""Upload options of object-store output (offline: they are checked before any request is made)."""

from __future__ import annotations

import pytest
from test_arrow_avro import _plan

from workload_engine import generate


def test_upload_options_need_an_object_store(tmp_path):
    for opt in ({"upload_requests": 4}, {"request_timeout": 60}):
        with pytest.raises(ValueError, match="object-store output only"):
            generate(_plan("small_plan.json"), tmp_path, **opt)


@pytest.mark.parametrize(
    ("opt", "msg"),
    [
        ({"upload_requests": 0}, "upload_requests"),
        ({"upload_requests": True}, "upload_requests"),
        ({"request_timeout": 0}, "request_timeout"),
        ({"request_timeout": -5}, "request_timeout"),
    ],
)
def test_upload_options_are_checked(opt, msg, monkeypatch):
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "AKIAEXAMPLEOFFLINE00")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "offline-test-secret")
    monkeypatch.setenv("AWS_REGION", "us-east-1")
    with pytest.raises(ValueError, match=msg):
        generate(_plan("small_plan.json"), "s3://wdg-offline-test/x", **opt)
