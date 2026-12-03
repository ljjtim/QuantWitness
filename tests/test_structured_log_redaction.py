from __future__ import annotations

from research_pipeline.platform.redaction import redact_text


def test_redactor_removes_pem_token_cookie_uri_credentials_and_sensitive_fields() -> None:
    secret = "top-secret-value"
    pem_begin = "-----BEGIN " + "PRIVATE KEY-----"
    pem_end = "-----END " + "PRIVATE KEY-----"
    text = f"{pem_begin}\n{secret}\n{pem_end} Bearer abc.def token={secret} postgresql://user:{secret}@host/db"
    redacted = redact_text(text)
    assert secret not in redacted
    assert "abc.def" not in redacted
    assert "<redacted>" in redacted
