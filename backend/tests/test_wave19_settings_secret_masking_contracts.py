"""Wave 19D contracts for settings encryption, secret masking, and placeholder overwrite prevention."""

from __future__ import annotations

import json
import logging
from typing import Any

from cryptography.fernet import Fernet
from fastapi import FastAPI
from fastapi.testclient import TestClient
import pytest
import sqlalchemy as sa
from sqlalchemy import create_engine
from sqlalchemy.orm import Session, sessionmaker
from sqlalchemy.pool import StaticPool

from app.ai import llm_client
from app.api import settings as settings_api
from app.config import settings
from app.database import get_db
from app.models.app_runtime_settings import AppRuntimeSettings
from app.security import ENC_PREFIX, SecretCipher, encrypt_existing_runtime_api_keys
from app.services import ai_runtime_settings_service as runtime_service
from app.services.ai_runtime_settings_service import (
    AIRuntimeSettingsService,
    RuntimeSettingsValidationError,
)


def _settings_test_env(monkeypatch: pytest.MonkeyPatch) -> tuple[TestClient, Any, sessionmaker[Session]]:
    engine = create_engine(
        "sqlite://",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    AppRuntimeSettings.__table__.create(engine)
    factory = sessionmaker(bind=engine)
    monkeypatch.setattr(runtime_service, "SessionLocal", factory)
    monkeypatch.setattr(llm_client, "SessionLocal", factory)
    llm_client.reset_client()

    def _override_db() -> Any:
        with factory() as db:
            yield db

    app = FastAPI()
    app.include_router(settings_api.router)
    app.dependency_overrides[get_db] = _override_db
    return TestClient(app), engine, factory


def _raw_secret(engine: Any, column: str) -> str | None:
    with engine.connect() as conn:
        row = conn.execute(
            sa.text(f"SELECT {column} FROM app_runtime_settings WHERE id = 1")
        ).mappings().one()
        val = row[column]
        return str(val) if val is not None else None


def test_mask_secret_length_boundaries_and_serialized_shape(monkeypatch: pytest.MonkeyPatch) -> None:
    assert AIRuntimeSettingsService._mask_secret(None) is None
    assert AIRuntimeSettingsService._mask_secret("") is None
    assert AIRuntimeSettingsService._mask_secret("abcd") == "****"
    assert AIRuntimeSettingsService._mask_secret("12345678") == "********"
    assert AIRuntimeSettingsService._mask_secret("123456789") == "1234...6789"
    assert AIRuntimeSettingsService._mask_secret("sk-ant-hk-9988") == "sk-a...9988"

    monkeypatch.setattr(settings, "app_secret_key", Fernet.generate_key().decode("ascii"))
    client, engine, _factory = _settings_test_env(monkeypatch)
    try:
        with client:
            put_resp = client.put(
                "/api/settings/ai",
                json={
                    "llm_provider": "anthropic",
                    "anthropic_api_key": "12345678",
                    "anthropic_model": "claude-sonnet-4-5",
                    "company_llm_provider": "custom",
                    "company_custom_api_key": "sk-comp-long-secret-7766",
                    "company_custom_model": "deepseek-chat",
                    "company_custom_base_url": "https://api.example.com/v1",
                    "company_custom_api_format": "openai_responses",
                },
            )
            assert put_resp.status_code == 200
            body = put_resp.json()
            assert body["persisted_config"]["anthropic"]["api_key_preview"] == "********"
            assert body["persisted_config"]["company_custom"]["api_key_preview"] == "sk-c...7766"
            # Effective config for jobs omits api_key_preview altogether; neither leaks plaintext/ciphertext.
            assert "api_key_preview" not in body["effective_config"]["anthropic"]
            assert body["effective_config"]["company_custom"]["api_key_preview"] == "sk-c...7766"
            dumped = json.dumps(body)
            assert "12345678" not in dumped
            assert "sk-comp-long-secret-7766" not in dumped
            assert ENC_PREFIX not in dumped
    finally:
        llm_client.reset_client()
        engine.dispose()


def test_placeholder_and_ciphertext_submits_never_overwrite_saved_or_unreadable_secrets(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    key_v1 = Fernet.generate_key().decode("ascii")
    key_v2 = Fernet.generate_key().decode("ascii")
    monkeypatch.setattr(settings, "app_secret_key", key_v1)

    client, engine, factory = _settings_test_env(monkeypatch)
    try:
        with client:
            # Cannot satisfy required api_key on initial save with a masked placeholder or enc token.
            for bad_initial in ("••••••••", "********", f"{ENC_PREFIX}fake-token"):
                bad_resp = client.put(
                    "/api/settings/ai",
                    json={
                        "llm_provider": "anthropic",
                        "anthropic_api_key": bad_initial,
                        "anthropic_model": "claude-sonnet-4-5",
                    },
                )
                assert bad_resp.status_code == 422

            real_secret = "sk-ant-real-prod-key-1234"
            assert (
                client.put(
                    "/api/settings/ai",
                    json={
                        "llm_provider": "anthropic",
                        "anthropic_api_key": real_secret,
                        "anthropic_model": "claude-sonnet-4-5",
                    },
                ).status_code
                == 200
            )
            saved_cipher = _raw_secret(engine, "anthropic_api_key")
            assert saved_cipher is not None and saved_cipher.startswith(ENC_PREFIX)

            with factory() as db:
                svc = AIRuntimeSettingsService(db)
                fp = svc.build_config_fingerprint("jobs", svc._row_values(svc.get_or_create()))
                svc.record_profile_test_result(
                    "jobs",
                    ok=True,
                    configured_provider="anthropic",
                    model="claude-sonnet-4-5",
                    latency_ms=11,
                    config_fingerprint=fp,
                    error_message=None,
                )
                db.commit()

            # Resubmitting preview/bullet/asterisk/ciphertext/blank keeps ciphertext & readiness intact.
            for placeholder in (
                "sk-a...1234",
                "sk-a••••1234",
                "••••••••",
                "********",
                saved_cipher,
                "   ",
                "",
                None,
            ):
                resp = client.put(
                    "/api/settings/ai",
                    json={
                        "llm_provider": "anthropic",
                        "anthropic_api_key": placeholder,
                        "anthropic_model": "claude-sonnet-4-5",
                    },
                )
                assert resp.status_code == 200
                assert resp.json()["runtime_status"]["is_ready"] is True
                assert _raw_secret(engine, "anthropic_api_key") == saved_cipher

            with factory() as db:
                svc = AIRuntimeSettingsService(db)
                assert svc.get_effective_settings("jobs").anthropic_api_key == real_secret
                # Draft test payloads with placeholders must resolve to decrypted real secret, never mask!
                for draft_placeholder in ("sk-a...1234", "sk-a••••1234", "••••••••", saved_cipher):
                    draft = svc.draft_profile_values_from_payload(
                        "jobs",
                        {
                            "llm_provider": "anthropic",
                            "anthropic_api_key": draft_placeholder,
                            "anthropic_model": "claude-sonnet-4-5",
                        },
                    )
                    assert draft["anthropic_api_key"] == real_secret

                # Draft with an actual new key overrides draft only without touching DB ciphertext.
                new_draft = svc.draft_profile_values_from_payload(
                    "jobs",
                    {
                        "llm_provider": "anthropic",
                        "anthropic_api_key": "sk-ant-override-9999",
                        "anthropic_model": "claude-sonnet-4-5",
                    },
                )
                assert new_draft["anthropic_api_key"] == "sk-ant-override-9999"
                assert _raw_secret(engine, "anthropic_api_key") == saved_cipher

            # Rotate APP_SECRET_KEY so saved ciphertext is unreadable; placeholder submit must NOT overwrite it with "••••••••".
            monkeypatch.setattr(settings, "app_secret_key", key_v2)
            llm_client.reset_client()
            preserve_resp = client.put(
                "/api/settings/ai",
                json={"anthropic_api_key": "••••••••"},
            )
            assert preserve_resp.status_code == 422
            assert _raw_secret(engine, "anthropic_api_key") == saved_cipher
            unrelated_resp = client.put(
                "/api/settings/ai",
                json={"ai_enrichment_run_concurrency": 4},
            )
            assert unrelated_resp.status_code == 200
            assert _raw_secret(engine, "anthropic_api_key") == saved_cipher
            assert unrelated_resp.json()["persisted_config"]["anthropic"]["api_key_unreadable"] is True

            # Replacing with an actual new key re-encrypts cleanly under key_v2.
            rotate_resp = client.put(
                "/api/settings/ai",
                json={"anthropic_api_key": "sk-ant-rotated-4321"},
            )
            assert rotate_resp.status_code == 200
            rotated_body = rotate_resp.json()
            assert rotated_body["persisted_config"]["anthropic"]["api_key_unreadable"] is False
            assert rotated_body["persisted_config"]["anthropic"]["api_key_preview"] == "sk-a...4321"
            new_cipher = _raw_secret(engine, "anthropic_api_key")
            assert new_cipher is not None and new_cipher != saved_cipher
            assert SecretCipher(key_v2).decrypt(new_cipher) == ("sk-ant-rotated-4321", False)
    finally:
        llm_client.reset_client()
        engine.dispose()


def test_secret_cipher_whitespace_non_utf8_and_partial_migration_edges(
    caplog: pytest.LogCaptureFixture,
) -> None:
    raw_key = Fernet.generate_key()
    cipher = SecretCipher(raw_key)
    padded_token = f"  {cipher.encrypt('sk-padded-7788')}  "
    assert cipher.is_encrypted(padded_token) is True
    assert cipher.decrypt(padded_token) == ("sk-padded-7788", False)

    # Raw Fernet payload whose decrypted bytes are invalid UTF-8 triggers unreadable=True without crashing.
    bad_utf8_token = f"{ENC_PREFIX}{Fernet(raw_key).encrypt(b'\xff\xfe\xfd').decode('ascii')}"
    with caplog.at_level(logging.WARNING, logger="app.security.secret_cipher"):
        assert cipher.decrypt(bad_utf8_token, field_name="custom_api_key") == (None, True)
    assert "custom_api_key" in caplog.text

    # Partial table lacking some columns still migrates present secret columns safely & idempotently.
    engine = create_engine("sqlite:///:memory:")
    try:
        with engine.begin() as conn:
            conn.execute(
                sa.text(
                    "CREATE TABLE app_runtime_settings (id INTEGER PRIMARY KEY, anthropic_api_key TEXT)"
                )
            )
            conn.execute(
                sa.text(
                    "INSERT INTO app_runtime_settings (id, anthropic_api_key) VALUES (1, 'sk-partial-1122')"
                )
            )
            assert encrypt_existing_runtime_api_keys(conn, secret_key=raw_key.decode("ascii")) == 1
            assert encrypt_existing_runtime_api_keys(conn, secret_key=raw_key.decode("ascii")) == 0
            stored = conn.execute(
                sa.text("SELECT anthropic_api_key FROM app_runtime_settings WHERE id = 1")
            ).scalar_one()
            assert cipher.decrypt(stored) == ("sk-partial-1122", False)
    finally:
        engine.dispose()


def test_settings_ai_test_endpoint_never_leaks_draft_secret_in_error_or_response(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(settings, "app_secret_key", Fernet.generate_key().decode("ascii"))
    client, engine, factory = _settings_test_env(monkeypatch)
    try:
        captured_keys: list[str] = []

        class _LeakingClient:
            model = "custom-test"

            async def generate_structured(self, *_args: Any, **_kwargs: Any) -> Any:
                raise RuntimeError("Upstream 401 rejected Bearer sk-secret-must-not-leak-9999")

        def _fake_build_draft_client(
            _self: AIRuntimeSettingsService, _scope: str, draft_values: dict[str, Any]
        ) -> _LeakingClient:
            captured_keys.append(str(draft_values.get("custom_api_key") or ""))
            return _LeakingClient()

        monkeypatch.setattr(AIRuntimeSettingsService, "build_draft_client", _fake_build_draft_client)

        with factory() as db:
            svc = AIRuntimeSettingsService(db)
            svc.update_settings(
                {
                    "llm_provider": "custom",
                    "custom_api_key": "sk-secret-must-not-leak-9999",
                    "custom_model": "custom-test",
                    "custom_base_url": "https://api.example.com/v1",
                    "custom_api_format": "openai_responses",
                }
            )
            db.commit()

        with client:
            resp = client.post(
                "/api/settings/ai/test",
                json={
                    "scope": "jobs",
                    "profile": {
                        "llm_provider": "custom",
                        "custom_api_key": "sk-s...9999",
                        "custom_model": "custom-test",
                        "custom_base_url": "https://api.example.com/v1",
                        "custom_api_format": "openai_responses",
                    },
                },
            )
        assert resp.status_code == 422
        # Draft test resolved the masked preview back to the real secret cleanly.
        assert captured_keys == ["sk-secret-must-not-leak-9999"]
        assert "sk-secret-must-not-leak-9999" not in resp.text

        with factory() as db:
            svc = AIRuntimeSettingsService(db)
            with pytest.raises(RuntimeSettingsValidationError):
                svc.update_settings(
                    {"gemini_api_key": "••••••••", "llm_provider": "gemini", "gemini_model": "g"}
                )
    finally:
        llm_client.reset_client()
        engine.dispose()
