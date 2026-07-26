# Security policy

## Reporting

Do not report credential exposure or exploitable vulnerabilities in a public
issue. Use GitHub's private vulnerability reporting for this repository.

## Credential handling

API credentials are secret material. Never log them, include them in URLs,
commit them to fixtures, or pass them as command-line arguments. Prefer
environment variables or a dedicated secret manager, grant only the required
read/trade permissions, and do not grant withdrawal permission.

If a credential is exposed, revoke it at OKX immediately and issue a new one;
removing it from Git history is not sufficient.

Only the latest released minor version receives security fixes while the
project is pre-1.0.
