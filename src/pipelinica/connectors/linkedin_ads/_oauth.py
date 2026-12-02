"""LinkedIn's OAuth endpoints and the stored access's shape, shared by the connector's token
refresh (connector.py) and the web app's connect flow (web/linkedin.py).

Stored access (users/{email}.accesses.linkedin_ads.{member e-mail}.access):
`{"access_token", "expires_at", "refresh_token", "refresh_token_expires_at"}`, the times as
epoch seconds (LinkedIn's access tokens live 60 days, its refresh tokens 365 days from consent,
not extended by a refresh). Legacy's entries hold LinkedIn's raw token response instead
(`access_token`, `expires_in`, `refresh_token`, `refresh_token_expires_in`, `scope`), without
the time it was issued: their access token counts as expired, so the first run refreshes it.
"""

AUTH_URL = "https://www.linkedin.com/oauth/v2/authorization"
TOKEN_URL = "https://www.linkedin.com/oauth/v2/accessToken"
API = "https://api.linkedin.com"
# Legacy's lookup of the member's primary e-mail (r_emailaddress), then the older endpoint.
EMAIL_URLS = (
    f"{API}/v2/clientAwareMemberHandles?q=members&projection=(elements*(primary,type,handle~))",
    f"{API}/v2/emailAddress?q=members&projection=(elements*(handle~))",
)
